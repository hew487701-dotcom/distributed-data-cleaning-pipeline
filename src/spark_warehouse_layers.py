#!/usr/bin/env python3
"""
三层离线数仓管道（ODS -> DWD -> DWS）与动态分区幂等覆写实战

核心架构与面试亮点：
1. ODS（原始贴源层）：按 dt 日期分区保留原始数据，并通过 Spark PERMISSIVE + _corrupt_record 隔离语法坏行；
2. DWD（明细清洗层）：展平嵌套 JSON、正则脱敏手机号、去除 HTML 标签、过滤非法耗时并精确去重；
3. DWS（汇总宽表层）：多表 Join（事件明细 + 用户订单聚合 + Broadcast 城市等级维表），计算活跃用户、平均/P95 耗时与关联 GMV；
4. 幂等性保障（Idempotency）：开启 spark.sql.sources.partitionOverwriteMode=dynamic，
   仅动态覆写当前业务日期 dt 分区，同一天任意重跑结果零翻倍，且绝不误删其他历史日期分区！
"""

import argparse
import logging
from pathlib import Path
import time
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, LongType, StringType, StructField, StructType

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger(__name__)

# 显式定义 Schema + _corrupt_record，避免推演全表扫描并精准捕获损坏 JSON 行
EVENT_SCHEMA = StructType([
    StructField("event_id", StringType(), True),
    StructField("timestamp", StringType(), True),
    StructField("user", StructType([
        StructField("uid", StringType(), True),
        StructField("city", StringType(), True),
    ]), True),
    StructField("device", StructType([
        StructField("model", StringType(), True),
        StructField("os_ver", StringType(), True),
    ]), True),
    StructField("metrics", StructType([
        StructField("duration_ms", StringType(), True),
    ]), True),
    StructField("raw_text", StringType(), True),
    StructField("_corrupt_record", StringType(), True),
])


def build_spark(app_name: str = "ThreeLayer-Warehouse-Pipeline") -> SparkSession:
    """构建开启动态分区幂等覆写的 SparkSession"""
    spark = (
        SparkSession.builder
        .appName(app_name)
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "4")
        # 关键配置：动态分区覆写（重跑单日 dt 分区时，不影响其他历史 dt 分区！）
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def write_dynamic_partition(df: DataFrame, target_path: Path, partition_col: str = "dt") -> None:
    """按业务日期 dt 动态幂等写入 Parquet 分区"""
    (
        df.coalesce(1)
        .write
        .mode("overwrite")
        .partitionBy(partition_col)
        .parquet(str(target_path))
    )


def _clean_str_col(col_expr: str, default_val: str):
    """去首尾空格，若为 NULL 或空串则填充默认值"""
    trimmed = F.trim(F.col(col_expr))
    return F.when(trimmed.isNull() | (trimmed == ""), F.lit(default_val)).otherwise(trimmed)


def run_three_layer_etl(
    spark: SparkSession,
    raw_jsonl: Path,
    warehouse_root: Path,
    biz_dt: str,
) -> dict[str, int]:
    """执行指定业务日期 biz_dt 的 ODS -> DWD -> DWS 全链路，返回各层行数统计"""
    t0 = time.perf_counter()
    logger.info("========== 开始执行三层数仓 ETL | 业务日期 dt=%s ==========", biz_dt)

    # -------------------------------------------------------------------------
    # 1. ODS 层：贴源读取（PERMISSIVE 模式捕获坏行至 _corrupt_record）
    # -------------------------------------------------------------------------
    ods_raw = (
        spark.read
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", "_corrupt_record")
        .schema(EVENT_SCHEMA)
        .json(str(raw_jsonl))
        .withColumn("dt", F.lit(biz_dt))
    ).cache()

    ods_total = ods_raw.count()
    corrupt_df = ods_raw.filter(F.col("_corrupt_record").isNotNull()).select("_corrupt_record", "dt")
    corrupt_cnt = corrupt_df.count()

    write_dynamic_partition(ods_raw, warehouse_root / "ods/ods_events")
    if corrupt_cnt > 0:
        write_dynamic_partition(corrupt_df, warehouse_root / "ods/ods_events_dead_letter")

    # -------------------------------------------------------------------------
    # 2. DWD 层：展平嵌套结构 + 正则脱敏/去噪 + 类型校验 + 主键去重
    # -------------------------------------------------------------------------
    dwd_events = (
        ods_raw
        .filter(F.col("_corrupt_record").isNull())
        .select(
            F.col("event_id"),
            F.col("timestamp").alias("event_time"),
            F.col("user.uid").alias("user_id"),
            _clean_str_col("user.city", "未知").alias("city"),
            _clean_str_col("device.model", "unknown").alias("device_model"),
            _clean_str_col("device.os_ver", "unknown").alias("os_ver"),
            F.col("metrics.duration_ms").cast(LongType()).alias("duration_ms"),
            F.col("raw_text"),
            F.col("dt"),
        )
        # 清洗 HTML 标签与手机号脱敏（Spark Java 正则使用 $1 / $2）
        .withColumn("clean_text", F.trim(F.regexp_replace(F.coalesce(F.col("raw_text"), F.lit("")), r"<[^>]+>", "")))
        .withColumn("clean_text", F.regexp_replace("clean_text", r"(1[3-9]\d)\d{4}(\d{4})", "$1****$2"))
        .drop("raw_text")
        # 规则过滤：user_id 非空、正文非空、耗时为非负整数
        .filter(
            F.col("user_id").isNotNull()
            & (F.col("clean_text") != "")
            & F.col("duration_ms").isNotNull()
            & (F.col("duration_ms") >= 0)
        )
        .dropDuplicates(["event_id"])
    ).cache()

    dwd_cnt = dwd_events.count()
    write_dynamic_partition(dwd_events, warehouse_root / "dwd/dwd_events")

    # 构造当日订单明细模拟（确保 user_id 与 dwd_events 存在真实重叠，便于 DWS 多表 Join）
    dwd_orders = (
        dwd_events
        .select("user_id")
        .distinct()
        .sample(withReplacement=False, fraction=0.25, seed=42)
        .withColumn("order_amount", ((F.abs(F.hash("user_id")) % 50) * 100 + 299).cast(DoubleType()))
        .withColumn("dt", F.lit(biz_dt))
    )
    write_dynamic_partition(dwd_orders, warehouse_root / "dwd/dwd_orders")

    # -------------------------------------------------------------------------
    # 3. DWS 层：多表 Join（事件明细 + 订单事实 + Broadcast 城市等级维表）产出日度汇总宽表
    # -------------------------------------------------------------------------
    dim_city = spark.createDataFrame(
        [
            ("北京", "一线"), ("上海", "一线"), ("深圳", "一线"),
            ("成都", "新一线"), ("东莞", "新一线"), ("未知", "其他"),
        ],
        ["city", "city_tier"],
    )

    dws_daily = (
        dwd_events.alias("e")
        .join(dwd_orders.select("user_id", "order_amount").alias("o"), on="user_id", how="left")
        .join(F.broadcast(dim_city).alias("c"), on="city", how="left")
        .groupBy("city", "city_tier", "device_model", "dt")
        .agg(
            F.count("event_id").alias("event_cnt"),
            F.countDistinct("user_id").alias("active_users"),
            F.round(F.avg("duration_ms"), 2).alias("avg_duration_ms"),
            F.expr("percentile_approx(duration_ms, 0.95)").alias("p95_duration_ms"),
            F.round(F.coalesce(F.sum("order_amount"), F.lit(0.0)), 2).alias("linked_gmv"),
        )
    ).cache()

    dws_cnt = dws_daily.count()
    write_dynamic_partition(dws_daily, warehouse_root / "dws/dws_city_device_daily")

    logger.info("DWS 城市×机型日度汇总宽表 Top 8 预览（dt=%s）：", biz_dt)
    dws_daily.orderBy(F.desc("linked_gmv")).show(8, truncate=False)

    ods_raw.unpersist()
    dwd_events.unpersist()
    dws_daily.unpersist()

    logger.info(
        "dt=%s 三层数仓完成: ODS=%d (坏行隔离=%d) -> DWD=%d -> DWS=%d 聚合行 | 耗时=%.2fs",
        biz_dt, ods_total, corrupt_cnt, dwd_cnt, dws_cnt, time.perf_counter() - t0,
    )
    return {"ods": ods_total, "corrupt": corrupt_cnt, "dwd": dwd_cnt, "dws": dws_cnt}


def verify_dynamic_idempotency(spark: SparkSession, raw_jsonl: Path, warehouse_root: Path) -> None:
    """
    幂等性自验：
    1. 先写入 dt=2026-12-06 和 dt=2026-12-07 两个历史分区；
    2. 模拟线上故障恢复，重复重跑 dt=2026-12-07；
    3. 断言验证：dt=2026-12-07 行数零翻倍，且 dt=2026-12-06 历史分区完好无损！
    """
    logger.info("========== 启动动态分区幂等性自验 ==========")
    run_three_layer_etl(spark, raw_jsonl, warehouse_root, biz_dt="2026-12-06")
    stats_first = run_three_layer_etl(spark, raw_jsonl, warehouse_root, biz_dt="2026-12-07")
    # 重跑同一天 2026-12-07
    stats_rerun = run_three_layer_etl(spark, raw_jsonl, warehouse_root, biz_dt="2026-12-07")

    dwd_all = spark.read.parquet(str(warehouse_root / "dwd/dwd_events"))
    cnt_06 = dwd_all.filter(F.col("dt") == "2026-12-06").count()
    cnt_07 = dwd_all.filter(F.col("dt") == "2026-12-07").count()

    assert cnt_06 == stats_first["dwd"], f"历史分区 2026-12-06 被误覆盖！期望 {stats_first['dwd']} 实际 {cnt_06}"
    assert cnt_07 == stats_rerun["dwd"], f"重跑分区 2026-12-07 发生重复翻倍！期望 {stats_rerun['dwd']} 实际 {cnt_07}"
    logger.info(
        "✅ 幂等性自验通过！dt=2026-12-06 保留 %d 行（未受影响），dt=2026-12-07 重跑后仍为 %d 行（零翻倍）！",
        cnt_06, cnt_07,
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="ODS -> DWD -> DWS 三层离线数仓与动态分区幂等覆写")
    parser.add_argument("--dt", default="2026-12-07", help="业务日期分区 (YYYY-MM-DD)")
    parser.add_argument("--raw-jsonl", default="data/raw/nested_events.jsonl", help="原始事件 JSONL 路径")
    parser.add_argument("--warehouse-root", default="data/warehouse_v2", help="三层数仓根目录")
    parser.add_argument("--verify-idempotency", action="store_true", help="运行跨日+重跑动态分区幂等自验")
    args = parser.parse_args()

    spark = build_spark()
    try:
        if args.verify_idempotency:
            verify_dynamic_idempotency(spark, Path(args.raw_jsonl), Path(args.warehouse_root))
        else:
            run_three_layer_etl(spark, Path(args.raw_jsonl), Path(args.warehouse_root), biz_dt=args.dt)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
