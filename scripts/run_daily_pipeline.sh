#!/usr/bin/env bash
set -euo pipefail

# 生产级每日数据清洗与分布式 ETL 自动化调度脚本（支持 crontab 无人值守运行）
PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$PROJECT_ROOT"

LOG_DIR="${PROJECT_ROOT}/logs"
ARCHIVE_DIR="${PROJECT_ROOT}/data/archives"
mkdir -p "$LOG_DIR" "$ARCHIVE_DIR"
LOG_FILE="${LOG_DIR}/daily_pipeline.log"

log() {
    echo "[$(date '+%Y-%m-%d %H:%M:%S')] $*" | tee -a "$LOG_FILE"
}

START_TS=$(date +%s)
log "================ 启动每日端到端数据管道 ================"

# 1. 磁盘防爆保护（超过 90% 自动熔断）
DISK_USAGE=$(df -P "$PROJECT_ROOT" | awk 'NR==2 {gsub(/%/, "", $5); print $5}')
log "当前磁盘使用率: ${DISK_USAGE}%"
if (( DISK_USAGE > 90 )); then
    log "[ALERT] 磁盘使用率超过 90%，中止任务！"
    exit 2
fi

# 2. 若原始测试数据不存在则自动生成
if [[ ! -f "${PROJECT_ROOT}/data/raw/server_messy.txt" ]]; then
    log "未检测到原始数据，自动生成多源测试集..."
    uv run src/generate_data.py 2>&1 | tee -a "$LOG_FILE"
fi

# 3. 执行单机多源清洗（JSONL 隔离 + Excel Pandas 清洗 + 多进程压测）
log "Step 1/4: 运行 Python 单机流式与多源清洗..."
uv run src/python_stream_cleaner.py --workers 4 2>&1 | tee -a "$LOG_FILE"

# 4. 通过 spark-submit 提交 PySpark 分布式 ETL 与加盐调优管道
log "Step 2/4: 通过 spark-submit 提交 PySpark 分布式清洗与 Parquet 落地..."
PYSPARK_PYTHON="${PROJECT_ROOT}/.venv/bin/python" uv run spark-submit \
    --master "local[*]" \
    --driver-memory 2g \
    src/spark_etl_pipeline.py 2>&1 | tee -a "$LOG_FILE"

# 5. 数据质量门禁检查（不通过将自动中止流水线，严禁脏数据归档！）
log "Step 3/4: 执行数据质量门禁检查 (Data Quality Gate)..."
uv run src/data_quality.py 2>&1 | tee -a "$LOG_FILE"

# 6. 产物按日期归档并自动清理 7 天前旧归档
log "Step 4/4: 归档数仓产物并清理 7 天前过期归档..."
RUN_TAG=$(date '+%Y%m%d_%H%M%S')
ARCHIVE_FILE="${ARCHIVE_DIR}/warehouse_${RUN_TAG}.tar.gz"
tar -czf "$ARCHIVE_FILE" -C "${PROJECT_ROOT}/data" warehouse clean
find "$ARCHIVE_DIR" -name "warehouse_*.tar.gz" -mtime +7 -delete

RAW_SIZE=$(du -sh "${PROJECT_ROOT}/data/raw/server_messy.txt" | awk '{print $1}')
PARQUET_SIZE=$(du -sh "${PROJECT_ROOT}/data/warehouse/clean_logs.parquet" | awk '{print $1}')
COST=$(( $(date +%s) - START_TS ))

log "压缩对比: 原始 TXT=${RAW_SIZE} -> 分区 Parquet=${PARQUET_SIZE}"
log "归档路径: ${ARCHIVE_FILE} | 总耗时: ${COST}s"
log "================ 每日端到端数据管道执行成功 ================"
