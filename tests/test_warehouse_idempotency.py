"""
PySpark 三层数仓动态分区幂等覆写集成测试
当本地环境具备 Java 17 + PySpark 时自动运行真集群测试；轻量 CI 无 Java 时优雅跳过。
"""

import json
from pathlib import Path
import shutil
import pytest


@pytest.mark.skipif(shutil.which("java") is None, reason="需要 Java 运行环境才执行 PySpark 集成测试")
def test_dynamic_partition_overwrite_is_idempotent(tmp_path: Path):
    from spark_warehouse_layers import build_spark, run_three_layer_etl

    raw_jsonl = tmp_path / "events.jsonl"
    records = [
        '{"event_id": "bad_1", "broken": TRUE',
        json.dumps({
            "event_id": "e1", "timestamp": "2026-12-07T10:00:00",
            "user": {"uid": "u_1001", "city": "深圳"},
            "device": {"model": "Phone-Pro", "os_ver": "MobileOS 15"},
            "metrics": {"duration_ms": "120"},
            "raw_text": "<p>联系 13812345678 反馈</p>",
        }, ensure_ascii=False),
        json.dumps({
            "event_id": "e2", "timestamp": "2026-12-07T10:05:00",
            "user": {"uid": "u_1002", "city": "成都"},
            "device": {"model": "Phone-Air", "os_ver": "MobileOS 15"},
            "metrics": {"duration_ms": "250"},
            "raw_text": "运行流畅",
        }, ensure_ascii=False),
    ]
    raw_jsonl.write_text("\n".join(records) + "\n", encoding="utf-8")

    wh_root = tmp_path / "wh"
    spark = build_spark("Test-Idempotency")
    try:
        # 1. 写入两个日期分区，并重跑 2026-12-07 一次
        run_three_layer_etl(spark, raw_jsonl, wh_root, biz_dt="2026-12-06")
        run_three_layer_etl(spark, raw_jsonl, wh_root, biz_dt="2026-12-07")
        run_three_layer_etl(spark, raw_jsonl, wh_root, biz_dt="2026-12-07")

        # 2. 校验两个分区均精确为 2 条（无误删、无翻倍），且手机号已脱敏
        dwd = spark.read.parquet(str(wh_root / "dwd/dwd_events"))
        assert dwd.filter("dt = '2026-12-06'").count() == 2
        assert dwd.filter("dt = '2026-12-07'").count() == 2
        texts = [row["clean_text"] for row in dwd.filter("dt = '2026-12-07'").collect()]
        assert any("138****5678" in t for t in texts)
        assert all("13812345678" not in t for t in texts)
    finally:
        spark.stop()
