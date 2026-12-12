# Distributed Data Cleaning & Warehouse Pipeline

面向多源非结构化/半结构化数据的端到端数据清洗、语料质量过滤、分布式离线数仓与自动化调度工程项目（Python + 正则 + SimHash + PySpark + Hadoop HDFS + Bash + GitHub Actions CI）。

---

## 一、 系统架构全景

```text
[多源原始数据: TXT日志 / 嵌套JSONL / 脏Excel / 开源长文本语料]
                          │
                          ▼
              ┌───────────────────────┐
              │   Hadoop HDFS 原始层   │  (hdfs dfs 归档、多副本与块分布管理)
              └───────────┬───────────┘
                          │
         ┌────────────────┴────────────────┐
         ▼                                 ▼
[Python 高效清洗与语料质量引擎]       [PySpark 分布式三层数仓引擎]
• yield 流式读取防OOM (内存降>99%)    • ODS层: PERMISSIVE + _corrupt_record 坏行隔离
• 预编译命名正则提取 & 隐私脱敏        • DWD层: 展平嵌套、正则脱敏、主键去重
• ProcessPoolExecutor 分块并发(3.57x) • DWS层: 多表Join + BroadcastHashJoin + P95延迟
• SimHash + 鸽巢4段索引近似去重(27.9x)• 动态分区幂等覆写 (partitionOverwriteMode=dynamic)
• Gopher风格多维语料质量打分器         • 两阶段加盐 (Salting) 治热点Key倾斜
                                     • coalesce合并小文件 -> Parquet分区压缩 (~88%)
                          │
                          ▼
              ┌───────────────────────┐
              │ Data Quality Gate 门禁 │  (零明文手机号泄露 / 主键唯一 / 空值率断言)
              └───────────┬───────────┘
                          │
                          ▼
              ┌───────────────────────┐
              │ Bash + Crontab + CI   │  (set -euo pipefail / 磁盘熔断 / Ruff + pytest CI)
              └───────────────────────┘
```

---

## 二、 核心工程模块与实测数据

| 模块 | 核心技术与算法 | 本地实测指标 / 工程保障 |
| :--- | :--- | :--- |
| **流式读写与并发清洗** (`src/python_stream_cleaner.py`) | 生成器 `yield` 防 OOM、预编译命名正则、`ProcessPoolExecutor` 1 万行分块批处理 | 23.7 万行文本清洗吞吐由 **9.6 万行/秒** 提升至 **34.0 万行/秒（3.57x）** |
| **近似文本去重算法** (`src/near_dedup_simhash.py`) | 64 位确定性 `blake2b` SimHash + 海明距离 + **鸽巢原理 4 段倒排索引** | 纯查重阶段较 $O(N^2)$ 暴力法提速 **27.9x**，单测断言与暴力法结果 **100% 数学等价** |
| **大模型语料质量打分** (`src/corpus_quality_scorer.py`) | 有效长度、UTF-8 乱码/控制符、行重复率、**n-gram 复读机退化检测**、模板黑名单 | 单篇 $O(L)$ 线性时间评估，输出 `0~100` 得分与可解释淘汰原因 |
| **PySpark 三层数仓** (`src/spark_warehouse_layers.py`) | **ODS → DWD → DWS** 分层、`_corrupt_record` 死信隔离、`BroadcastHashJoin`、`percentile_approx` | 开启 **`dynamic` 动态分区覆写**，集成测试验证单日重跑零翻倍且历史分区无损 |
| **Spark 调优与存储** (`src/spark_etl_pipeline.py`) | 两阶段加盐（Salting）治 80% 热点倾斜、`coalesce` 合并小文件、Parquet 分区存储 | 日志 Parquet 分区落地体积压缩 **~88%**（`8.2 MB → 964 KB`） |
| **质量门禁与自动化运维** (`src/data_quality.py`, `scripts/`) | 零宽断言隐私泄露扫描、主键唯一性门禁、Bash 磁盘>90% 熔断、GitHub Actions CI | **18 项 `pytest` 单元/集成测试 + `ruff` 静态检查 + `bash -n` 语法校验** |

---

## 三、 项目目录结构

```text
distributed-data-cleaning-pipeline/
├── .github/workflows/ci.yml            # GitHub Actions 自动化 CI（Ruff + Bash校验 + pytest）
├── pyproject.toml                      # uv 现代项目配置（Python 3.12 + PySpark 3.5.5 + Pandas + Ruff + pytest）
├── scripts/
│   ├── run_daily_pipeline.sh           # 生产级每日调度脚本（支持 crontab 定时运行）
│   └── sync_to_hdfs.sh                 # Docker Hadoop HDFS 数据上传与核验脚本
├── src/
│   ├── generate_data.py                # 多源脏数据生成器（TXT / JSONL / Excel）
│   ├── python_stream_cleaner.py        # 单机流式清洗、JSONL死信隔离、Excel清洗与多进程压测
│   ├── near_dedup_simhash.py           # SimHash + 鸽巢原理 4 段索引近似去重引擎
│   ├── corpus_quality_scorer.py        # 大模型预训练语料多维启发式质量打分器
│   ├── real_corpus_benchmark.py        # 大规模语料 tracemalloc 内存峰值与端到端压测脚本
│   ├── spark_etl_pipeline.py           # PySpark 分布式清洗、Parquet 分区与加盐/广播调优
│   ├── spark_warehouse_layers.py       # PySpark ODS -> DWD -> DWS 三层数仓与动态分区幂等覆写
│   └── data_quality.py                 # 下游入库前数据质量门禁（Data Quality Gate）
└── tests/                              # 覆盖清洗、质量门禁、SimHash、语料打分与Spark幂等的测试套件
```

---

## 四、 快速运行指南（Linux / WSL2 + `uv`）

```bash
# 1. 一键同步环境与全部依赖（Python 3.12 + PySpark 3.5.5 + Pandas + Ruff + pytest）
uv sync --default-index https://pypi.tuna.tsinghua.edu.cn/simple

# 2. 运行代码规范检查与全部单元/集成测试
uv run ruff check src tests
PYSPARK_PYTHON=.venv/bin/python uv run pytest -v

# 3. 一键运行端到端每日数据管道（生成数据 -> 清洗 -> PySpark -> 质量门禁 -> 归档）
chmod +x scripts/*.sh
./scripts/run_daily_pipeline.sh

# 4. 运行 PySpark 三层数仓与跨日动态分区幂等自验
PYSPARK_PYTHON=.venv/bin/python uv run spark-submit \
  --master "local[*]" --driver-memory 2g \
  src/spark_warehouse_layers.py --verify-idempotency

# 5. 运行大规模语料内存峰值 (tracemalloc) 与端到端清洗压测（支持 --input-file 接入外部真实开源 JSONL/TXT）
uv run src/real_corpus_benchmark.py --generate-mb 50
```
