#!/usr/bin/env python3
"""
单机高效清洗与多进程并行压测模块：
1. 生成器 yield 流式读取 TXT（防 OOM）+ 哈希去重
2. JSONL 容错解析与脏数据死信隔离
3. Pandas 清洗脏 Excel 订单并汇总渠道销售额
4. ProcessPoolExecutor 批次切块多进程压测
"""

import argparse
from collections.abc import Iterator
from concurrent.futures import ProcessPoolExecutor
import csv
import json
import logging
import os
from pathlib import Path
import re
import time
import pandas as pd

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger(__name__)

LOG_PAT = re.compile(
    r"^(?P<time>\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2})\s*\|\s*"
    r"(?P<level>INFO|WARN|ERROR)\s*\|\s*"
    r"user=(?P<user>usr_\d+)\s*\|\s*"
    r"phone=(?P<phone>1[3-9]\d{9})\s*\|\s*"
    r"email=(?P<email>[^|\s]+)\s*\|\s*"
    r"content=(?P<content>.*)$"
)
PHONE_PAT = re.compile(r"(1[3-9]\d)\d{4}(\d{4})")
EMAIL_PAT = re.compile(r"([a-zA-Z0-9_.+-]{2})[a-zA-Z0-9_.+-]*(@[a-zA-Z0-9-]+\.[a-zA-Z0-9-.]+)")
SCRIPT_PAT = re.compile(r"<script.*?>.*?</script>", re.IGNORECASE)
HTML_TAG_PAT = re.compile(r"<[^>]+>")
URL_PAT = re.compile(r"https?://[^\s<>]+")
MULTI_SPACE_PAT = re.compile(r"\s+")


def read_lines_stream(filepath: Path) -> Iterator[str]:
    with open(filepath, "r", encoding="utf-8", errors="replace") as f:
        for line in f:
            yield line.strip()


def clean_chunk(lines: list[str]) -> list[str]:
    out: list[str] = []
    for line in lines:
        m = LOG_PAT.match(line)
        if not m:
            continue
        rec = m.groupdict()
        rec["phone"] = PHONE_PAT.sub(r"\1****\2", rec["phone"])
        rec["email"] = EMAIL_PAT.sub(r"\1***\2", rec["email"])
        text = SCRIPT_PAT.sub("", rec["content"])
        text = HTML_TAG_PAT.sub("", text)
        text = URL_PAT.sub("[URL]", text)
        text = EMAIL_PAT.sub(r"\1***\2", text)
        rec["content"] = MULTI_SPACE_PAT.sub(" ", text).strip()
        out.append(json.dumps(rec, ensure_ascii=False))
    return out


def clean_jsonl_with_quarantine(src: Path, out_dir: Path) -> None:
    good_csv = out_dir / "good_events.csv"
    bad_jsonl = out_dir / "bad_events.jsonl"
    stats = {"total": 0, "json_err": 0, "invalid": 0, "good": 0}
    fields = ["event_id", "timestamp", "uid", "city", "model", "os_ver", "duration_ms", "clean_text"]

    with (
        open(src, "r", encoding="utf-8", errors="replace") as in_f,
        open(good_csv, "w", encoding="utf-8", newline="") as good_f,
        open(bad_jsonl, "w", encoding="utf-8", newline="\n") as bad_f,
    ):
        writer = csv.DictWriter(good_f, fieldnames=fields)
        writer.writeheader()
        for line_no, raw in enumerate(in_f, start=1):
            stats["total"] += 1
            raw = raw.strip()
            try:
                rec = json.loads(raw)
            except json.JSONDecodeError:
                stats["json_err"] += 1
                bad_f.write(json.dumps({"line_no": line_no, "reason": "json_decode_error", "raw": raw}, ensure_ascii=False) + "\n")
                continue

            uid = (rec.get("user") or {}).get("uid")
            duration = (rec.get("metrics") or {}).get("duration_ms")
            text = PHONE_PAT.sub(r"\1****\2", HTML_TAG_PAT.sub("", str(rec.get("raw_text") or "")).strip())
            valid_dur = isinstance(duration, (int, float)) and duration >= 0

            if not uid or not text or not valid_dur:
                stats["invalid"] += 1
                bad_f.write(json.dumps({"line_no": line_no, "reason": "invalid_field", "record": rec}, ensure_ascii=False) + "\n")
                continue

            writer.writerow({
                "event_id": rec.get("event_id"),
                "timestamp": rec.get("timestamp"),
                "uid": uid,
                "city": (rec.get("user") or {}).get("city") or "未知",
                "model": (rec.get("device") or {}).get("model") or "unknown",
                "os_ver": (rec.get("device") or {}).get("os_ver") or "unknown",
                "duration_ms": duration,
                "clean_text": text,
            })
            stats["good"] += 1

    logger.info(
        "[JSONL清洗] 总计=%d | 语法坏行=%d | 字段异常=%d | 合格入库=%d (%.2f%%)",
        stats["total"], stats["json_err"], stats["invalid"], stats["good"], stats["good"] / stats["total"] * 100,
    )


def clean_excel_orders(src: Path, out_dir: Path) -> None:
    df = pd.read_excel(src, dtype=str)
    raw_n = len(df)
    df = df.drop_duplicates(subset=["order_id"], keep="first").copy()
    df["user_id"] = df["user_id"].fillna("").str.strip()
    df["channel"] = df["channel"].fillna("").str.strip().replace({"jd": "京东"})
    df = df[(df["user_id"] != "") & (df["channel"] != "")]

    df["price_num"] = pd.to_numeric(
        df["price"].fillna("").str.replace(r"[￥元,\s]", "", regex=True), errors="coerce"
    )
    df = df[df["price_num"].notna() & (df["price_num"] > 0)]

    df["order_date_clean"] = pd.to_datetime(df["order_date"], format="mixed", errors="coerce")
    df = df[df["order_date_clean"].notna()].copy()
    df["order_date_clean"] = df["order_date_clean"].dt.strftime("%Y-%m-%d")

    dst = out_dir / "clean_orders.xlsx"
    df[["order_id", "user_id", "product", "channel", "price_num", "order_date_clean"]].to_excel(dst, index=False)
    logger.info("[Excel清洗] 原始订单=%d -> 有效订单=%d (%.2f%%) | 输出=%s", raw_n, len(df), len(df) / raw_n * 100, dst)


def run_parallel_benchmark(src_txt: Path, workers: int, repeat: int, chunk_size: int) -> None:
    seen: set[str] = set()
    clean_lines: list[str] = []
    for line in read_lines_stream(src_txt):
        if not line or line.startswith("###BROKEN_RECORD") or line in seen:
            continue
        seen.add(line)
        clean_lines.append(line)

    all_lines = clean_lines * repeat
    chunks = [all_lines[i : i + chunk_size] for i in range(0, len(all_lines), chunk_size)]

    t0 = time.perf_counter()
    single_out = [r for c in chunks for r in clean_chunk(c)]
    t_single = time.perf_counter() - t0

    t1 = time.perf_counter()
    multi_out: list[str] = []
    with ProcessPoolExecutor(max_workers=workers) as ex:
        for res in ex.map(clean_chunk, chunks):
            multi_out.extend(res)
    t_multi = time.perf_counter() - t1

    assert len(single_out) == len(multi_out)
    logger.info(
        "[多进程压测] 样本=%d 行 | 单进程=%.2fs (%d 行/秒) | %d进程=%.2fs (%d 行/秒) | 加速比=%.2fx",
        len(all_lines), t_single, int(len(single_out) / t_single),
        workers, t_multi, int(len(multi_out) / t_multi), t_single / t_multi,
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="多源单机清洗与多进程并行压测")
    parser.add_argument("--workers", type=int, default=min(4, os.cpu_count() or 2))
    parser.add_argument("--repeat", type=int, default=5)
    parser.add_argument("--chunk-size", type=int, default=10_000)
    args = parser.parse_args()

    out_dir = Path("data/clean")
    out_dir.mkdir(parents=True, exist_ok=True)

    clean_jsonl_with_quarantine(Path("data/raw/nested_events.jsonl"), out_dir)
    clean_excel_orders(Path("data/raw/user_orders.xlsx"), out_dir)
    run_parallel_benchmark(Path("data/raw/server_messy.txt"), args.workers, args.repeat, args.chunk_size)


if __name__ == "__main__":
    main()
