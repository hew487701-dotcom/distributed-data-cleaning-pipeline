#!/usr/bin/env python3
"""
数据质量门禁模块（Data Quality Gate）
在清洗产物进入下游数仓或归档前执行自动化断言校验：
1. 隐私合规红线：明文手机号泄露条数必须为 0、恶意 <script> 标签残留必须为 0
2. 完整性校验：必填字段空值率不超阈值、有效记录数不低于下限
3. 唯一性与数值合法性校验：订单主键 100% 唯一、金额全部 > 0
任何一项不达标即抛出 DataQualityError 阻断流水线！
"""

import csv
import logging
from pathlib import Path
import re
import sys
import pandas as pd

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger(__name__)

# 独立 11 位中国大陆手机号（前后不能紧挨其他数字，避免误伤 12+ 位长编号）
RAW_PHONE_PAT = re.compile(r"(?<!\d)1[3-9]\d{9}(?!\d)")
SCRIPT_TAG_PAT = re.compile(r"<script\b", re.IGNORECASE)


class DataQualityError(Exception):
    """数据质量门禁拦截异常"""


def check_no_pii_leakage_in_texts(texts: list[str], source_name: str) -> None:
    """校验清洗后文本集合中零明文手机号泄露、零 <script> 残留"""
    phone_leaks = 0
    script_leaks = 0
    for text in texts:
        if RAW_PHONE_PAT.search(text):
            phone_leaks += 1
        if SCRIPT_TAG_PAT.search(text):
            script_leaks += 1

    if phone_leaks > 0:
        raise DataQualityError(f"[{source_name}] 隐私红线失败：检测到 {phone_leaks} 条未脱敏明文手机号！")
    if script_leaks > 0:
        raise DataQualityError(f"[{source_name}] 安全红线失败：检测到 {script_leaks} 条残留 <script> 标签！")
    logger.info("[PASS] %s 隐私与安全红线校验通过（扫描 %d 条，明文手机号=0，script残留=0）", source_name, len(texts))


def check_orders_excel(excel_path: Path, min_rows: int = 100) -> None:
    """校验清洗后的 Excel 订单表：行数下限、主键 100% 唯一、关键列零空值、价格全正"""
    if not excel_path.exists():
        raise DataQualityError(f"订单产物不存在: {excel_path}")

    df = pd.read_excel(excel_path)
    total = len(df)
    if total < min_rows:
        raise DataQualityError(f"[Excel门禁] 有效订单仅 {total} 行，低于最低阈值 {min_rows}！")

    dup_cnt = int(df["order_id"].duplicated().sum())
    if dup_cnt > 0:
        raise DataQualityError(f"[Excel门禁] 主键 order_id 存在 {dup_cnt} 条重复记录！")

    required_cols = ["order_id", "user_id", "channel", "price_num", "order_date_clean"]
    for col in required_cols:
        null_cnt = int(df[col].isna().sum())
        if null_cnt > 0:
            raise DataQualityError(f"[Excel门禁] 必填列 {col} 存在 {null_cnt} 个空值！")

    bad_price = int((df["price_num"] <= 0).sum())
    if bad_price > 0:
        raise DataQualityError(f"[Excel门禁] 存在 {bad_price} 条非正价格记录！")

    logger.info(
        "[PASS] Excel 订单质量门禁通过（总行数=%d，主键唯一率=100%%，空值=0，异常价格=0）",
        total,
    )


def check_good_events_csv(csv_path: Path, min_rows: int = 1000) -> None:
    """校验 JSONL 清洗后的 CSV 产物：行数达标、零明文手机号、零空文本"""
    if not csv_path.exists():
        raise DataQualityError(f"事件产物不存在: {csv_path}")

    texts: list[str] = []
    empty_uid = 0
    with open(csv_path, "r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            if not (row.get("uid") or "").strip():
                empty_uid += 1
            texts.append(row.get("clean_text") or "")

    if len(texts) < min_rows:
        raise DataQualityError(f"[Events门禁] 有效事件仅 {len(texts)} 条，低于最低阈值 {min_rows}！")
    if empty_uid > 0:
        raise DataQualityError(f"[Events门禁] 发现 {empty_uid} 条缺失 uid 记录！")

    check_no_pii_leakage_in_texts(texts, source_name="good_events.csv")


def run_all_gates(data_dir: Path = Path("data")) -> None:
    logger.info("========== 开始执行数据质量门禁检查 (Data Quality Gate) ==========")
    check_good_events_csv(data_dir / "clean/good_events.csv")
    check_orders_excel(data_dir / "clean/clean_orders.xlsx")
    logger.info("========== 全部数据质量门禁校验通过，允许放行归档！ ==========")


if __name__ == "__main__":
    try:
        run_all_gates()
    except DataQualityError as exc:
        logger.error("🚨 数据质量门禁拦截：%s", exc)
        sys.exit(1)
