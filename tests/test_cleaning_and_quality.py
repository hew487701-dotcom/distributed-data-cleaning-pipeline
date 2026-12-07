"""
核心清洗逻辑与数据质量门禁的 pytest 自动化单元测试
运行方式：uv run pytest -v
"""

import json
from pathlib import Path
import pandas as pd
import pytest

from data_quality import (
    DataQualityError,
    check_no_pii_leakage_in_texts,
    check_orders_excel,
)
from python_stream_cleaner import (
    clean_chunk,
    clean_excel_orders,
    clean_jsonl_with_quarantine,
)


def test_clean_chunk_masks_phone_email_and_strips_script_html_url():
    """验证正常日志的结构化提取、手机号/邮箱脱敏、恶意 script 整段清除与 URL 替换"""
    raw_lines = [
        "2026-12-07 10:00:00 | WARN | user=usr_1001 | phone=13812345678 | email=alice99@example.com | "
        "content=<script>alert('xss')</script><div>反馈<br/>请访问 https://www.example.com 联系 bob123@qq.com</div>",
        "###BROKEN_LINE###",  # 非法行应被安全忽略
    ]
    cleaned = clean_chunk(raw_lines)
    assert len(cleaned) == 1

    rec = json.loads(cleaned[0])
    assert rec["level"] == "WARN"
    assert rec["user"] == "usr_1001"
    assert rec["phone"] == "138****5678"
    assert rec["email"] == "al***@example.com"
    # 确认恶意脚本里的 alert('xss') 已连锅端，且正文隐藏邮箱也已脱敏
    assert "alert" not in rec["content"]
    assert "<div" not in rec["content"]
    assert "[URL]" in rec["content"]
    assert "bob123@qq.com" not in rec["content"]
    assert "bo***@qq.com" in rec["content"]


def test_clean_jsonl_isolates_corrupted_and_invalid_rows(tmp_path: Path):
    """验证坏 JSON 不会导致任务崩溃，且不合格记录被精准隔离到 bad_events.jsonl"""
    src = tmp_path / "sample.jsonl"
    out_dir = tmp_path / "out"
    out_dir.mkdir()

    lines = [
        '{"event_id": "bad_1", "broken": TRUE',  # 语法损坏 JSON
        json.dumps({  # 缺少 uid -> 应隔离
            "event_id": "e2", "timestamp": "2026-12-07T10:00:00",
            "user": {"uid": None, "city": "深圳"},
            "device": {"model": "Phone-Pro", "os_ver": "MobileOS 15"},
            "metrics": {"duration_ms": 120},
            "raw_text": "有效正文",
        }, ensure_ascii=False),
        json.dumps({  # 合法记录（含 HTML 与手机号 -> 应脱敏入库）
            "event_id": "e3", "timestamp": "2026-12-07T10:05:00",
            "user": {"uid": "u_888", "city": "东莞"},
            "device": {"model": "Phone-Air", "os_ver": "MobileOS 15"},
            "metrics": {"duration_ms": 88},
            "raw_text": "<p>请联系 13987654321 核实</p>",
        }, ensure_ascii=False),
    ]
    src.write_text("\n".join(lines) + "\n", encoding="utf-8")

    clean_jsonl_with_quarantine(src, out_dir)

    good_df = pd.read_csv(out_dir / "good_events.csv")
    bad_lines = (out_dir / "bad_events.jsonl").read_text(encoding="utf-8").strip().splitlines()

    assert len(good_df) == 1
    assert good_df.loc[0, "uid"] == "u_888"
    assert good_df.loc[0, "clean_text"] == "请联系 139****4321 核实"
    assert len(bad_lines) == 2


def test_clean_excel_orders_dedup_normalize_and_filter(tmp_path: Path):
    """验证 Excel 清洗：按 order_id 去重、渠道归一、脏价格提纯、混合日期统一"""
    src = tmp_path / "orders.xlsx"
    out_dir = tmp_path / "out"
    out_dir.mkdir()

    raw_df = pd.DataFrame([
        {"order_id": "ORD1", "user_id": "u1", "product": "Phone-Pro", "channel": " jd ", "price": "￥5999", "order_date": "2026/12/01"},
        {"order_id": "ORD1", "user_id": "u1", "product": "Phone-Pro", "channel": "京东", "price": "5999", "order_date": "2026-12-01"},  # 重复单号
        {"order_id": "ORD2", "user_id": "u2", "product": "Earbuds-X", "channel": " 官网 ", "price": "899.00元", "order_date": "20261202"},
        {"order_id": "ORD3", "user_id": "u3", "product": "SmartWatch-2", "channel": "天猫", "price": "-500", "order_date": "2026-12-03"},  # 负价格
        {"order_id": "ORD4", "user_id": "u4", "product": "Tablet-Pro", "channel": "官网", "price": "free", "order_date": "invalid_date"},  # 脏价格+坏日期
    ])
    raw_df.to_excel(src, index=False)

    clean_excel_orders(src, out_dir)
    res = pd.read_excel(out_dir / "clean_orders.xlsx")

    assert len(res) == 2
    assert set(res["channel"]) == {"京东", "官网"}
    assert set(res["order_date_clean"]) == {"2026-12-01", "2026-12-02"}
    assert (res["price_num"] > 0).all()


def test_quality_gate_blocks_phone_leakage():
    """负面测试：只要混入 1 条未脱敏手机号，门禁必须立刻抛异常拦截！"""
    check_no_pii_leakage_in_texts(["用户手机号已脱敏 138****5678，订单号 138123456789012"], "clean_sample")

    with pytest.raises(DataQualityError, match="未脱敏明文手机号"):
        check_no_pii_leakage_in_texts(["漏网之鱼 13812345678 请联系"], "leaked_sample")


def test_quality_gate_blocks_script_residue():
    """负面测试：只要残留 <script> 标签，门禁必须拦截！"""
    with pytest.raises(DataQualityError, match="残留 <script>"):
        check_no_pii_leakage_in_texts(["正常文本 <SCRIPT>evil()</SCRIPT>"], "xss_sample")


def test_quality_gate_blocks_duplicate_order_id(tmp_path: Path):
    """负面测试：Excel 订单主键出现重复时，门禁必须拦截！"""
    bad_xlsx = tmp_path / "dup.xlsx"
    pd.DataFrame([
        {"order_id": "ORD1", "user_id": "u1", "channel": "官网", "price_num": 1999, "order_date_clean": "2026-12-07"},
        {"order_id": "ORD1", "user_id": "u2", "channel": "京东", "price_num": 2999, "order_date_clean": "2026-12-07"},
    ]).to_excel(bad_xlsx, index=False)

    with pytest.raises(DataQualityError, match="重复记录"):
        check_orders_excel(bad_xlsx, min_rows=1)
