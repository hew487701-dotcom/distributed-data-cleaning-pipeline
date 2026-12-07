#!/usr/bin/env python3
"""
多源脏数据生成器：生成 TXT 日志、半结构化嵌套 JSONL、脏 Excel (.xlsx)
"""

import json
from pathlib import Path
import random
import pandas as pd

random.seed(2026)

RAW_DIR = Path("data/raw")
RAW_DIR.mkdir(parents=True, exist_ok=True)


def gen_messy_txt(n_lines: int = 50_000) -> None:
    path = RAW_DIR / "server_messy.txt"
    templates = [
        "2026-12-07 {t} | INFO | user={u} | phone={p} | email={e} | content=<div>欢迎访问 https://www.example.com/news/ 查看最新技术文档</div>",
        "2026-12-07 {t} | WARN | user={u} | phone={p} | email={e} | content=用户反馈<br/>App 启动稍慢，联系邮箱 {e}",
        "2026-12-07 {t} | ERROR | user={u} | phone={p} | email={e} | content=<script>bad()</script>解析失败：timeout=3200ms URL=http://api.internal.service/v1/sync?token=abc123",
        "   ",
        "###BROKEN_RECORD_NO_DELIMITER###",
    ]
    domains = ["qq.com", "163.com", "example.com", "gmail.com"]
    prefixes = ["138", "139", "150", "177", "186", "199"]

    with open(path, "w", encoding="utf-8", newline="\n") as f:
        for _ in range(n_lines):
            t = f"{random.randint(0,23):02d}:{random.randint(0,59):02d}:{random.randint(0,59):02d}"
            u = f"usr_{random.randint(1000, 9999)}"
            p = random.choice(prefixes) + f"{random.randint(10000000, 99999999)}"
            e = f"user{random.randint(100,9999)}@{random.choice(domains)}"

            r = random.random()
            if r < 0.03:
                line = templates[3]
            elif r < 0.05:
                line = templates[4]
            elif r < 0.70:
                line = templates[0].format(t=t, u=u, p=p, e=e)
            elif r < 0.88:
                line = templates[1].format(t=t, u=u, p=p, e=e)
            else:
                line = templates[2].format(t=t, u=u, p=p, e=e)

            f.write(line + "\n")
            if r > 0.96:
                f.write(line + "\n")
    print(f"[OK] TXT 原始脏日志: {path} ({path.stat().st_size / 1024 / 1024:.2f} MB)")


def gen_messy_jsonl(n_lines: int = 10_000) -> None:
    path = RAW_DIR / "nested_events.jsonl"
    cities = ["深圳", "东莞", "成都", "上海", "北京", None, ""]
    devices = ["Phone-Pro", "Phone-Air", "Phone-Max", "Pad-11", "unknown"]

    with open(path, "w", encoding="utf-8", newline="\n") as f:
        for i in range(1, n_lines + 1):
            if random.random() < 0.02:
                f.write('{"event_id": "bad_' + str(i) + '", "payload": BROKEN_JSON\n')
                continue
            rec = {
                "event_id": f"evt_{i:06d}",
                "timestamp": f"2026-12-07T{random.randint(0,23):02d}:{random.randint(0,59):02d}:00",
                "user": {
                    "uid": f"u_{random.randint(1000, 5000)}" if random.random() > 0.08 else None,
                    "city": random.choice(cities),
                },
                "device": {
                    "model": random.choice(devices),
                    "os_ver": random.choice(["MobileOS 15", "MobileOS 14", "Android 15", ""]),
                },
                "metrics": {
                    "duration_ms": random.choice([random.randint(10, 5000), -100, "N/A", None]),
                },
                "raw_text": random.choice([
                    "  新版本系统流畅度和拍照效果都很不错！  ",
                    "<p>系统更新后续航提升了 20%</p>",
                    "联系手机号 13987654321 反馈闪退问题",
                    "",
                    "   ",
                ]),
            }
            if random.random() < 0.05:
                del rec["metrics"]
            f.write(json.dumps(rec, ensure_ascii=False) + "\n")
    print(f"[OK] JSONL 半结构化脏数据: {path} ({n_lines} 行)")


def gen_messy_excel(n_rows: int = 3_000) -> None:
    path = RAW_DIR / "user_orders.xlsx"
    products = ["Phone-Pro", "Phone-Air", "Earbuds-X", "SmartWatch-2", "Tablet-Pro"]
    channels = ["官网", "京东", "天猫", "线下门店", " 官网 ", "jd", None]

    rows = []
    for i in range(1, n_rows + 1):
        order_id = f"ORD{i - 1:05d}" if (i > 10 and random.random() < 0.03) else f"ORD{i:05d}"
        rows.append({
            "order_id": order_id,
            "user_id": f"u_{random.randint(100, 999)}" if random.random() > 0.05 else "",
            "product": random.choice(products),
            "channel": random.choice(channels) or "",
            "price": random.choice([
                str(random.randint(299, 6999)),
                f"￥{random.randint(299, 6999)}",
                f"{random.randint(299, 6999)}.00元",
                "-500",
                "free",
                "",
            ]),
            "order_date": random.choice([
                f"2026-12-{random.randint(1,7):02d}",
                f"2026/12/{random.randint(1,7):02d}",
                f"202612{random.randint(1,7):02d}",
                "invalid_date",
            ]),
        })

    pd.DataFrame(rows).to_excel(path, index=False)
    print(f"[OK] Excel 脏订单数据: {path} ({len(rows)} 行)")


if __name__ == "__main__":
    gen_messy_txt()
    gen_messy_jsonl()
    gen_messy_excel()
    print("[DONE] 全部多源测试数据生成完成！")
