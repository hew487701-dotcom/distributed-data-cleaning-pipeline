# 面向多源非结构化/半结构化数据的分布式清洗与自动化调度管道

本项目是一套端到端的数据工程实践项目，覆盖 **多源脏数据生成（TXT / JSONL / Excel） → Python 流式与多进程清洗 → PySpark 分布式 ETL 与性能调优 → Parquet 分区数仓落地 → Hadoop HDFS 存储管理 → Bash + Crontab 无人值守调度** 完整链路。

---

## 一、 系统架构

```text
[多源原始数据: TXT日志 / 嵌套JSONL / 脏Excel]
                    │
                    ▼
        ┌───────────────────────┐
        │   Hadoop HDFS 原始层   │  (hdfs dfs 归档与副本管理)
        └───────────┬───────────┘
                    │
      ┌─────────────┴─────────────┐
      ▼                           ▼
[单机轻量清洗引擎]          [分布式 PySpark ETL 引擎]
• 生成器 yield 流式防OOM     • 分布式正则提取 & 隐私脱敏
• 预编译命名正则提取         • 脏数据隔离 (Good / Dead-Letter)
• ProcessPoolExecutor       • 两阶段加盐 (Salting) 治数据倾斜
  分块多进程加速 (3.57x)     • BroadcastHashJoin 消灭小表Shuffle
                            • Spark SQL 质量统计
                            • coalesce 合并小文件 -> Parquet分区存储
                    │
                    ▼
        ┌───────────────────────┐
        │  Bash + Crontab 调度层 │  (set -euo pipefail / 磁盘熔断 / 留存率日志 / 7天旧包清理)
        └───────────────────────┘
```

---

## 二、 核心工程亮点与本地压测数据

1. **多源脏数据清洗与隐私合规脱敏**
   * 覆盖 `TXT` 文本日志、含损坏语法的嵌套 `JSONL`、含混合日期/脏价格的 `Excel (.xlsx)`；
   * 使用预编译正则与非贪婪规则，实现 `<script>` 恶意代码段清除、HTML 标签剥离、URL 归一替换、手机号与正文隐藏邮箱脱敏，以及不合格记录的**死信隔离（Dead-Letter Quarantine）**。
2. **单机内存安全与多核并发优化**
   * 采用 `yield` 生成器流式读写（$O(1)$ 读取内存）+ 哈希 `set` $O(1)$ 保序去重；
   * 采用 `ProcessPoolExecutor` + 10,000 行批次切块（Chunking）降低跨进程 IPC 开销，在 23.7 万行脏文本本地压测中，吞吐量由单进程 **9.6 万行/秒** 提升至多进程 **34.0 万行/秒（加速比 3.57x）**，同时实测验证了多核并发的边际收益递减特性。
3. **PySpark 分布式处理与生产级调优**
   * 清洗去重后按 `level` 分区落地为 **Parquet 列式存储**，本地实测存储体积由 **`8.2 MB` 压缩至 `964 KB`（压缩率 ~88%）**；
   * 针对 50 万行含 80% 热点 Key 的严重倾斜场景，实现**两阶段加盐聚合（Salting）**打散单分区瓶颈，并完成结果精确性校验；
   * 通过 **`F.broadcast()`** 将小维表广播至各 Executor，经 `.explain()` 物理执行计划验证生效 **`BroadcastHashJoin`**，消除跨节点 Shuffle；写入前使用 **`coalesce(1)`** 避免 HDFS 小文件膨胀。
4. **Linux 生产级自动化运维与调度**
   * 编写带 `set -euo pipefail` 严格防错头的 Bash 调度脚本，内置**磁盘使用率 > 90% 熔断保护**、带时间戳的 `tee` 双路日志、任务耗时统计与 7 天前旧归档自动清理，并支持 `crontab` 无人值守定时触发。

---

## 三、 快速运行指南（Linux / WSL2 + `uv`）

### 环境要求
* Ubuntu / Linux（WSL2 即可）
* Java 17 (`openjdk-17-jre-headless`)
* `uv`（现代 Python 环境管理工具）
* Docker（可选，用于联动本地 5 节点 Hadoop HDFS 集群）

### 一键运行步骤

```bash
# 1. 初始化依赖环境（自动安装 Python 3.12 + PySpark 3.5.5 + Pandas + OpenPyXL）
uv sync --default-index https://pypi.tuna.tsinghua.edu.cn/simple

# 2. 生成全套多源模拟脏数据（TXT / JSONL / Excel）
uv run src/generate_data.py

# 3. 运行单机流式防 OOM + 多进程加速压测
uv run src/python_stream_cleaner.py --workers 4

# 4. 通过生产级 Bash 脚本一键触发 PySpark 分布式清洗、调优校验与自动归档
chmod +x scripts/run_daily_pipeline.sh scripts/sync_to_hdfs.sh
./scripts/run_daily_pipeline.sh
```

### 可选：同步原始数据与 Parquet 产物至 Docker Hadoop HDFS
```bash
./scripts/sync_to_hdfs.sh namenode
```
