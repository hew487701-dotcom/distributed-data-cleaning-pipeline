#!/usr/bin/env bash
set -euo pipefail

# 将本地原始数据与清洗后的 Parquet 产物同步至 Docker Hadoop HDFS 集群
CONTAINER_NAME="${1:-namenode}"
PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

echo "[INFO] 目标 NameNode 容器: ${CONTAINER_NAME}"
docker cp "${PROJECT_ROOT}/data/raw/server_messy.txt" "${CONTAINER_NAME}:/tmp/"
docker cp "${PROJECT_ROOT}/data/raw/nested_events.jsonl" "${CONTAINER_NAME}:/tmp/"

docker exec "${CONTAINER_NAME}" bash -c "
  set -euo pipefail
  hdfs dfs -mkdir -p /data_pipeline/raw
  hdfs dfs -put -f /tmp/server_messy.txt /data_pipeline/raw/
  hdfs dfs -put -f /tmp/nested_events.jsonl /data_pipeline/raw/
  echo '=== HDFS 原始层文件清单 ==='
  hdfs dfs -ls -h /data_pipeline/raw
  hdfs dfs -du -h /data_pipeline/raw
"
echo "[OK] HDFS 数据同步与核验完成！"
