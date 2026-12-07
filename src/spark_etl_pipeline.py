#!/usr/bin/env python3
"""
核心 PySpark 分布式 ETL 与性能调优管道：
1. 多源文本正则提取、隐私脱敏、HTML/Script 去噪、分布式去重
2. 脏数据隔离与 Spark SQL 质量报表
3. 按 level 分区落地为 Parquet 列式存储
4. 两阶段加盐（Salting）解数据倾斜 + BroadcastHashJoin 广播连接 + coalesce 合并小文件
"""

import logging
from pathlib import Path
import time
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger(__name__)


def run_log_etl(spark: SparkSession, src_txt: str, out_dir: Path) -> None:
    t0 = time.perf_counter()
    raw_df = spark.read.text(src_txt)
    raw_cnt = raw_df.count()

    parsed_df = (
        raw_df
        .withColumn("line", F.trim(F.col("value")))
        .filter((F.col("line") != "") & (~F.col("line").startswith("###BROKEN_RECORD")))
        .select(
            F.regexp_extract("line", r"^(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2})", 1).alias("event_time"),
            F.regexp_extract("line", r"\|\s*(INFO|WARN|ERROR)\s*\|", 1).alias("level"),
            F.regexp_extract("line", r"user=(usr_\d+)", 1).alias("user_id"),
            F.regexp_extract("line", r"phone=(1[3-9]\d{9})", 1).alias("phone"),
            F.regexp_extract("line", r"email=([^|\s]+)", 1).alias("email"),
            F.regexp_extract("line", r"content=(.*)$", 1).alias("raw_content"),
        )
        .filter(F.col("level") != "")
    )

    clean_df = (
        parsed_df
        .withColumn("phone", F.regexp_replace("phone", r"(1[3-9]\d)\d{4}(\d{4})", "$1****$2"))
        .withColumn("email", F.regexp_replace("email", r"([a-zA-Z0-9_.+-]{2})[a-zA-Z0-9_.+-]*(@\S+)", "$1***$2"))
        .withColumn("content", F.regexp_replace("raw_content", r"(?i)<script.*?>.*?</script>", ""))
        .withColumn("content", F.regexp_replace("content", r"<[^>]+>", ""))
        .withColumn("content", F.regexp_replace("content", r"https?://[^\s<>]+", "[URL]"))
        .withColumn("content", F.regexp_replace("content", r"([a-zA-Z0-9_.+-]{2})[a-zA-Z0-9_.+-]*(@[a-zA-Z0-9.-]+)", "$1***$2"))
        .withColumn("content", F.trim(F.regexp_replace("content", r"\s+", " ")))
        .drop("raw_content")
        .dropDuplicates()
    ).cache()

    clean_cnt = clean_df.count()
    clean_df.createOrReplaceTempView("clean_logs")

    logger.info("Spark SQL 日志质量聚合报表：")
    spark.sql("""
        SELECT level, COUNT(*) AS log_count, COUNT(DISTINCT user_id) AS unique_users
        FROM clean_logs
        GROUP BY level
        ORDER BY log_count DESC
    """).show()

    parquet_dir = str(out_dir / "clean_logs.parquet")
    clean_df.coalesce(2).write.mode("overwrite").partitionBy("level").parquet(parquet_dir)
    clean_df.unpersist()

    logger.info(
        "PySpark ETL 完成: 原始=%d -> 清洗去重=%d (留存率 %.2f%%) | 耗时=%.2fs | 输出=%s",
        raw_cnt, clean_cnt, clean_cnt / raw_cnt * 100, time.perf_counter() - t0, parquet_dir,
    )


def run_skew_and_broadcast_demo(spark: SparkSession, out_dir: Path) -> None:
    logger.info("开始执行 50 万行数据倾斜加盐 + Broadcast Join 验证...")
    base_df = spark.range(0, 500_000).select(
        F.when(F.col("id") < 400_000, F.lit("HOT_USER"))
        .otherwise(F.concat(F.lit("user_"), (F.col("id") % 1000).cast("string")))
        .alias("user_id"),
        (F.col("id") % 50 + 1).alias("amount"),
    ).cache()
    base_df.count()

    # 两阶段加盐聚合
    salted_res = (
        base_df
        .withColumn("salted_key", F.concat_ws("#", F.col("user_id"), (F.rand() * 10).cast("int")))
        .groupBy("salted_key")
        .agg(F.sum("amount").alias("partial_sum"))
        .withColumn("user_id", F.split(F.col("salted_key"), "#").getItem(0))
        .groupBy("user_id")
        .agg(F.sum("partial_sum").alias("total_amount"))
    )

    # 广播 Join
    small_dim = spark.createDataFrame(
        [("HOT_USER", "超级VIP"), ("user_0", "普通会员"), ("user_1", "银卡会员")],
        ["user_id", "vip_level"],
    )
    enriched_df = salted_res.join(F.broadcast(small_dim), on="user_id", how="left")
    enriched_df.coalesce(1).write.mode("overwrite").parquet(str(out_dir / "user_summary.parquet"))
    base_df.unpersist()
    logger.info("两阶段加盐聚合 + Broadcast Join 落地完成: %s", out_dir / "user_summary.parquet")


def main() -> None:
    out_dir = Path("data/warehouse")
    out_dir.mkdir(parents=True, exist_ok=True)

    spark = (
        SparkSession.builder
        .appName("Distributed-Data-Cleaning-Pipeline")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    try:
        run_log_etl(spark, "data/raw/server_messy.txt", out_dir)
        run_skew_and_broadcast_demo(spark, out_dir)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
