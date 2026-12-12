#!/usr/bin/env python3
"""
大规模语料内存安全（tracemalloc 峰值对比）与端到端清洗质量压测脚本

支持两种运行方式：
1. 接入任意真实开源 JSONL/TXT 数据集（如 HuggingFace / Kaggle 下载的语料）：
   uv run src/real_corpus_benchmark.py --input-file /path/to/real_corpus.jsonl --text-field text
2. 一键生成指定体积（默认 50MB，可设 200MB）的多源真实风格语料进行本地压测：
   uv run src/real_corpus_benchmark.py --generate-mb 50

核心输出（可直接写入项目 README 与简历）：
- readlines() 一次性加载 vs 生成器 yield 流式读取的真实内存峰值（tracemalloc）对比；
- 端到端串联：正则去噪脱敏 -> 多维语料质量打分（CorpusQualityScorer）-> SimHash 近似去重；
- 打印完整留存率、各类低质淘汰分布与吞吐速度（条/秒 & MB/s）。
"""

import argparse
from collections import Counter
from collections.abc import Iterator
import json
from pathlib import Path
import random
import re
import time
import tracemalloc

from corpus_quality_scorer import CorpusQualityScorer
from near_dedup_simhash import SimHashDeduplicator

SCRIPT_PAT = re.compile(r"<script.*?>.*?</script>", re.IGNORECASE)
HTML_TAG_PAT = re.compile(r"<[^>]+>")
URL_PAT = re.compile(r"https?://[^\s<>]+")
PHONE_PAT = re.compile(r"(?<!\d)(1[3-9]\d)\d{4}(\d{4})(?!\d)")


def generate_large_corpus_jsonl(out_path: Path, target_mb: int = 50) -> int:
    """生成指定 MB 体积的多源混合非结构化 JSONL 语料（模拟真实网页抓取分布）"""
    out_path.parent.mkdir(parents=True, exist_ok=True)
    rng = random.Random(2026)

    paragraphs = [
        "在分布式数据处理系统中，存储层采用列式格式结合字典编码和游程压缩，能显著减少磁盘扫描开销，并通过按日期分区实现高效裁剪。",
        "流式数据处理利用生成器按需加载磁盘数据块，将读取阶段的内存占用稳定在常数级别，彻底规避单机处理百吉字节文本时的内存溢出风险。",
        "在构建预训练语料清洗流水线时，除了基础的标点归一与隐私脱敏外，还需引入局部敏感哈希近似去重与多维启发式质量打分过滤低质网页。",
        "当离线任务遭遇严重数据倾斜时，热点键会导致单个执行分区耗时远超其他节点，通过两阶段随机加盐与局部预聚合可将压力均匀分摊至集群。",
        "工程实践中通过静态代码检查、自动化单元测试与质量门禁联动，能够在代码合入阶段提前阻断规则回退，大幅降低线上数仓静默失败的概率。",
        "图遍历与拓扑排序被广泛应用于有向无环图任务编排引擎中，系统通过维护节点入度队列能够在线性时间内检测循环依赖并输出合法调度序列。",
        "容器化部署能够将运行时依赖与操作系统配置完整封装在镜像中，保证本地开发、持续集成测试与线上集群执行环境的一致性，减少运维排错成本。",
        "合理的缓存策略与分块批处理能有效平衡计算密集型任务的跨进程通信开销，在实际压测中应结合物理核心数观察加速比的边际递减拐点。",
    ]

    target_bytes = target_mb * 1024 * 1024
    written_bytes = 0
    doc_cnt = 0

    with open(out_path, "w", encoding="utf-8", newline="\n") as f:
        while written_bytes < target_bytes:
            doc_cnt += 1
            r = rng.random()
            if r < 0.05:
                # 5% 过短无信息片段
                text = "转发分享"
            elif r < 0.09:
                # 4% 乱码损坏文本
                text = "抓取失败导致编码异常\ufffd\ufffd\ufffd\ufffd\x00\x01无法正常解码的残缺网页正文内容。"
            elif r < 0.14:
                # 5% 复读机退化文本
                text = "高质量数据清洗管道工程实践" * 12
            elif r < 0.20:
                # 6% 模板广告引流文本
                text = rng.choice(paragraphs) + " 详情访问 https://www.example.com 点击关注如有侵权请联系删除"
            else:
                # 80% 正常多段组合长文（部分夹带 HTML / 手机号噪声，部分为近重复）
                body = "".join(rng.sample(paragraphs, 3))
                if r > 0.90:
                    body = f"<div>{body}</div> 咨询热线 138{rng.randint(10000000, 99999999)}"
                elif r > 0.80:
                    body = paragraphs[0] + paragraphs[1] + paragraphs[2] + f"（编号{doc_cnt % 5}）"
                text = body

            line = json.dumps({"doc_id": f"doc_{doc_cnt:07d}", "text": text}, ensure_ascii=False) + "\n"
            f.write(line)
            written_bytes += len(line.encode("utf-8"))

    return doc_cnt


def iter_texts_stream(filepath: Path, text_field: str = "text") -> Iterator[str]:
    """流式读取任意 JSONL 或纯 TXT 语料，恒定 O(1) 读取内存"""
    is_jsonl = filepath.suffix.lower() in (".jsonl", ".json")
    with open(filepath, "r", encoding="utf-8", errors="replace") as f:
        for line in f:
            raw = line.strip()
            if not raw:
                continue
            if is_jsonl:
                try:
                    obj = json.loads(raw)
                    val = obj.get(text_field)
                    if isinstance(val, str):
                        yield val
                except json.JSONDecodeError:
                    continue
            else:
                yield raw


def clean_text_basic(text: str) -> str:
    text = SCRIPT_PAT.sub("", text)
    text = HTML_TAG_PAT.sub("", text)
    text = URL_PAT.sub("[URL]", text)
    text = PHONE_PAT.sub(r"\1****\2", text)
    return text.strip()


def benchmark_memory_readlines_vs_stream(filepath: Path) -> tuple[float, float]:
    """使用 tracemalloc 实测对比 readlines() 全量加载 vs 流式逐行扫描的内存峰值 (MB)"""
    # 1. 反面教材：readlines() 一次性全读进内存
    tracemalloc.start()
    with open(filepath, "r", encoding="utf-8", errors="replace") as f:
        all_lines = f.readlines()
        _ = len(all_lines)
    _, peak_readlines = tracemalloc.get_traced_memory()
    del all_lines
    tracemalloc.stop()

    # 2. 正面实践：生成器流式逐行扫描
    tracemalloc.start()
    line_cnt = 0
    with open(filepath, "r", encoding="utf-8", errors="replace") as f:
        for _ in f:
            line_cnt += 1
    _, peak_stream = tracemalloc.get_traced_memory()
    tracemalloc.stop()

    return peak_readlines / (1024 * 1024), peak_stream / (1024 * 1024)


def run_corpus_benchmark(filepath: Path, text_field: str = "text", max_simhash_docs: int = 10_000) -> None:
    size_mb = filepath.stat().st_size / (1024 * 1024)
    print(f"=== 开始大规模语料压测: {filepath} ({size_mb:.2f} MB) ===")

    # 1. 内存峰值实测对比
    peak_all_mb, peak_stream_mb = benchmark_memory_readlines_vs_stream(filepath)
    mem_saving = (1 - peak_stream_mb / peak_all_mb) * 100 if peak_all_mb > 0 else 0
    print(
        f"[内存对比] readlines() 峰值={peak_all_mb:.2f} MB | "
        f"流式读取峰值={peak_stream_mb:.3f} MB (内存峰值降低 {mem_saving:.2f}%)"
    )

    # 2. 端到端串联：正则清洗 -> 多维质量打分 -> SimHash 近似去重（取前 max_simhash_docs 条测近似去重）
    scorer = CorpusQualityScorer()
    deduper = SimHashDeduplicator(max_distance=3)
    reject_reasons: Counter[str] = Counter()

    total_docs = 0
    quality_passed = 0
    near_dup_dropped = 0
    final_kept = 0

    t0 = time.perf_counter()
    for raw_text in iter_texts_stream(filepath, text_field=text_field):
        total_docs += 1
        cleaned = clean_text_basic(raw_text)
        q_res = scorer.evaluate(cleaned)
        if not q_res.passed:
            primary_reason = q_res.reasons[0].split("(")[0] if q_res.reasons else "low_score"
            reject_reasons[primary_reason] += 1
            continue

        quality_passed += 1
        if quality_passed <= max_simhash_docs:
            is_dup, _ = deduper.is_duplicate_and_add(cleaned)
            if is_dup:
                near_dup_dropped += 1
                continue
        final_kept += 1

    cost = time.perf_counter() - t0
    print("\n=== 端到端语料清洗质量与吞吐报告 ===")
    print(f"扫描总文档数   : {total_docs} 条 ({size_mb:.2f} MB)")
    print(f"质量打分拦截   : {total_docs - quality_passed} 条 | Top 淘汰原因: {dict(reject_reasons.most_common(5))}")
    print(f"SimHash 近似去重: 拦截 {near_dup_dropped} 条（前 {min(quality_passed, max_simhash_docs)} 条启用近似查重）")
    print(f"最终高质留存   : {final_kept} 条 ({final_kept / total_docs * 100:.2f}%)")
    print(f"总耗时         : {cost:.2f} s | 吞吐速度: {total_docs / cost:.0f} 条/秒 ({size_mb / cost:.2f} MB/s)")


def main() -> None:
    parser = argparse.ArgumentParser(description="大规模真实语料内存峰值与端到端清洗压测")
    parser.add_argument("--input-file", type=str, default="", help="外部真实 JSONL/TXT 语料路径（留空则自动生成压测集）")
    parser.add_argument("--text-field", type=str, default="text", help="JSONL 中的正文文本字段名")
    parser.add_argument("--generate-mb", type=int, default=30, help="未指定外部文件时，自动生成压测语料的体积 (MB)")
    parser.add_argument("--max-simhash-docs", type=int, default=5000, help="启用 SimHash 近似去重的文档上限")
    args = parser.parse_args()

    if args.input_file:
        target = Path(args.input_file)
    else:
        target = Path(f"data/raw/corpus_bench_{args.generate_mb}mb.jsonl")
        if not target.exists():
            print(f"[INFO] 正在生成 {args.generate_mb}MB 压测语料: {target} ...")
            cnt = generate_large_corpus_jsonl(target, target_mb=args.generate_mb)
            print(f"[OK] 生成完成，共 {cnt} 篇文档")

    run_corpus_benchmark(target, text_field=args.text_field, max_simhash_docs=args.max_simhash_docs)


if __name__ == "__main__":
    main()
