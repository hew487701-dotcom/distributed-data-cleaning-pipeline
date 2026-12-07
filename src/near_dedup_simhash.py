#!/usr/bin/env python3
"""
大规模非结构化文本近似去重引擎：SimHash + 海明距离 + 鸽巢原理分段倒排索引

核心算法思想（Google 网页去重 & 大模型预训练语料清洗经典方案）：
1. 文本标准化 + 字符 n-gram (Shingling) 提取局部特征，中英文通用且零外部依赖；
2. 64 位 SimHash 局部敏感哈希（LSH）：文本越相似，64 位指纹的海明距离越小；
3. 鸽巢原理（Pigeonhole Principle）分段倒排索引：
   - 若要求召回所有海明距离 <= k（默认 k=3）的近似重复文档，将 64 位指纹均匀切为 k+1=4 段（每段 16 位）；
   - 由鸽巢原理，若两指纹至多有 3 位不同，则 4 段中至少有 1 段完全相同！
   - 查询时仅检索 4 张哈希桶中的少量候选指纹，将全局去重复杂度由暴力 O(N^2) 降至近 O(N)。
"""

from collections import defaultdict
import hashlib
import re
import time

CLEAN_PUNCT_PAT = re.compile(r"[^\w\u4e00-\u9fff]+")


def extract_ngrams(text: str, n: int = 3) -> list[str]:
    """去除标点空白后提取字符 n-gram 特征（兼容中英文）"""
    normalized = CLEAN_PUNCT_PAT.sub("", text.lower())
    if not normalized:
        return []
    if len(normalized) <= n:
        return [normalized]
    return [normalized[i : i + n] for i in range(len(normalized) - n + 1)]


def _token_hash64(token: str) -> int:
    """使用确定性 blake2b 生成稳定 64 位无符号哈希（跨进程/重启结果完全一致）"""
    digest = hashlib.blake2b(token.encode("utf-8"), digest_size=8).digest()
    return int.from_bytes(digest, byteorder="big", signed=False)


def compute_simhash(text: str, ngram_size: int = 3) -> int:
    """计算文本的 64 位 SimHash 指纹，时间复杂度 O(L)，L 为文本长度"""
    features = extract_ngrams(text, n=ngram_size)
    if not features:
        return 0

    # 统计词频作为特征权重，并累计 64 维向量
    weights: dict[str, int] = defaultdict(int)
    for feat in features:
        weights[feat] += 1

    vec = [0] * 64
    for feat, w in weights.items():
        h = _token_hash64(feat)
        for bit in range(64):
            if (h >> bit) & 1:
                vec[bit] += w
            else:
                vec[bit] -= w

    fingerprint = 0
    for bit in range(64):
        if vec[bit] > 0:
            fingerprint |= 1 << bit
    return fingerprint


def hamming_distance(fp1: int, fp2: int) -> int:
    """利用按位异或 + 底层 POPCNT 指令在 O(1) 时间计算海明距离"""
    return (fp1 ^ fp2).bit_count()


class SimHashDeduplicator:
    """
    基于鸽巢原理 4 段倒排索引的流式近似去重器（默认 max_distance=3，64 位切 4 段每段 16 位）
    空间复杂度：O(N) 存储已见指纹与倒排桶
    单条查重平均时间复杂度：O(1) 哈希查桶 + O(C) 候选海明距离校验（C << N）
    """

    def __init__(self, max_distance: int = 3, ngram_size: int = 3) -> None:
        if max_distance < 0 or max_distance > 7:
            raise ValueError("max_distance 建议设置在 0 ~ 7 之间")
        self.max_distance = max_distance
        self.ngram_size = ngram_size
        self.num_bands = max_distance + 1
        self.band_bits = 64 // self.num_bands
        self.band_mask = (1 << self.band_bits) - 1

        self._fingerprints: list[int] = []
        # 倒排索引: (band_idx, band_val) -> 候选指纹下标列表
        self._buckets: dict[tuple[int, int], list[int]] = defaultdict(list)

    def _split_bands(self, fp: int) -> list[tuple[int, int]]:
        return [
            (b, (fp >> (b * self.band_bits)) & self.band_mask)
            for b in range(self.num_bands)
        ]

    def is_duplicate_fp_and_add(self, fp: int) -> bool:
        """基于已计算的 64 位指纹执行 O(1) 分段查桶 + 候选海明距离校验，不重复则入库"""
        bands = self._split_bands(fp)
        checked: set[int] = set()
        for key in bands:
            for idx in self._buckets.get(key, ()):
                if idx in checked:
                    continue
                checked.add(idx)
                if hamming_distance(fp, self._fingerprints[idx]) <= self.max_distance:
                    return True

        new_idx = len(self._fingerprints)
        self._fingerprints.append(fp)
        for key in bands:
            self._buckets[key].append(new_idx)
        return False

    def is_duplicate_and_add(self, text: str) -> tuple[bool, int]:
        """
        判断文本是否与历史语料近似重复；若不重复则入库索引。
        返回: (是否近似重复, 该文本的 64 位 SimHash 指纹)
        """
        fp = compute_simhash(text, ngram_size=self.ngram_size)
        return self.is_duplicate_fp_and_add(fp), fp

    def deduplicate(self, texts: list[str]) -> tuple[list[str], int]:
        """批量近似去重，返回 (保留的唯一文本列表, 拦截的近似重复数)"""
        kept: list[str] = []
        dup_count = 0
        for text in texts:
            is_dup, _ = self.is_duplicate_and_add(text)
            if is_dup:
                dup_count += 1
            else:
                kept.append(text)
        return kept, dup_count


def benchmark_index_vs_bruteforce(n_docs: int = 3000) -> None:
    """对比纯查重阶段：O(N^2) 暴力两两比对 vs 鸽巢原理 4 段倒排索引的真实耗时与召回率"""
    import random

    rng = random.Random(42)
    phrases = [
        "分布式存储集群通过多副本机制保障高可用", "内存计算框架利用血缘图加速故障恢复",
        "列式存储结合字典编码大幅降低磁盘开销", "分区裁剪能够跳过大量无关的历史目录",
        "数据倾斜通常由空值或极少数热点键引发", "两阶段加盐策略可将热点均匀打散到多桶",
        "广播连接适合大表关联小维表以消除洗牌", "流式生成器按行读取可避免单机内存溢出",
        "预编译正则表达式能显著降低循环解析开销", "死信队列隔离脏数据保障离线管道稳定",
        "质量门禁自动校验主键唯一与零隐私泄露", "定时调度脚本需开启严格错误熔断机制",
        "多进程分块派发有效压低跨进程通信损耗", "异步队列能够平滑削峰填谷应对突发流量",
        "微服务网关负责限流熔断与灰度流量路由", "图遍历与拓扑排序广泛用于任务依赖编排",
        "动态规划通过复用子问题状态降低复杂度", "滑动窗口让子数组查询保持线性时间开销",
        "容器镜像封装运行时依赖实现环境一致性", "自动化持续集成在每次提交时拦截语法错",
        "搜索引擎依赖倒排索引实现毫秒级关键词查", "布隆过滤器以极低内存支持海量存在性判",
        "哈希分桶可将百吉字节文件拆分单机处理", "监控告警系统实时追踪磁盘内存与吞吐率",
    ]
    # 每篇模拟真实约 220 字技术段落，确保不同文章彼此主题差异大
    base_docs = [
        f"第{i}篇：" + "；".join(rng.sample(phrases, 12)) + "。"
        for i in range(n_docs)
    ]
    # 注入 20% 近重复文档（末尾追加 4 字导流尾巴，精确 set 100% 漏放）
    near_dups = [doc + "欢迎关注" for doc in base_docs[: n_docs // 5]]
    dataset = base_docs + near_dups

    t_fp0 = time.perf_counter()
    fps = [compute_simhash(text) for text in dataset]
    t_fp = time.perf_counter() - t_fp0

    # 1. 鸽巢原理 4 段索引查重（近 O(N)）
    t0 = time.perf_counter()
    deduper = SimHashDeduplicator(max_distance=3)
    dup_idx = sum(1 for fp in fps if deduper.is_duplicate_fp_and_add(fp))
    t_index = time.perf_counter() - t0

    # 2. 暴力 O(N^2) 两两海明距离查重
    t1 = time.perf_counter()
    seen_fps: list[int] = []
    dup_brute = 0
    for fp in fps:
        if any(hamming_distance(fp, old_fp) <= 3 for old_fp in seen_fps):
            dup_brute += 1
        else:
            seen_fps.append(fp)
    t_brute = time.perf_counter() - t1

    assert dup_idx == dup_brute, f"索引结果({dup_idx})与暴力结果({dup_brute})不一致！"
    recall = dup_idx / len(near_dups) * 100
    print("=== SimHash + 鸽巢原理 4 段索引性能报告 ===")
    print(f"样本规模         : {len(dataset)} 篇（{n_docs} 篇独立长文 + {len(near_dups)} 篇末尾加广告近重复）")
    print(f"指纹计算耗时     : {t_fp:.3f} s")
    print(f"精确 set 拦截数  : 0 篇（全部漏放！）")
    print(f"SimHash 拦截数   : {dup_idx} / {len(near_dups)} 篇（近重复召回率 {recall:.1f}%，与暴力法 100% 一致）")
    print(f"查重阶段 O(N^2)  : {t_brute:.4f} s")
    print(f"查重阶段 4段索引 : {t_index:.4f} s | 纯查重提速: {t_brute / t_index:.1f}x")


if __name__ == "__main__":
    benchmark_index_vs_bruteforce()
