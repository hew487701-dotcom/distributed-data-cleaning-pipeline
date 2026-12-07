"""
SimHash 近似文本去重模块单元测试
验证：海明距离性质、近重复文本拦截、异主题文本零误伤、分段索引与暴力 O(N^2) 100% 等价
"""

from near_dedup_simhash import (
    SimHashDeduplicator,
    compute_simhash,
    hamming_distance,
)


def test_identical_text_has_zero_hamming_distance():
    text = "分布式数据处理管道通过列式存储和分区裁剪显著降低磁盘占用并提升查询吞吐量。"
    assert hamming_distance(compute_simhash(text), compute_simhash(text)) == 0


def test_near_duplicate_text_is_caught_while_exact_set_misses():
    doc_a = (
        "在构建大规模离线数据清洗管道时，工程团队通常结合生成器流式读取、预编译正则表达式、"
        "脏数据死信隔离以及分布式列式分区存储，以保障下游数据质量并彻底防止单机内存溢出。"
        "针对海量非结构化网页与业务日志，还需要在落盘前执行敏感信息脱敏、主键唯一性校验"
        "以及多阶段加盐聚合，从而在集群资源受限的情况下兼顾高吞吐量与计算结果的严格精确性。"
        "此外，引入自动化质量门禁与持续集成流水线能够在代码提交阶段提前拦截规则回退与语法隐患，"
        "大幅降低线上离线任务静默失败的风险。"
    )
    # 模拟网页爬虫抓到的近重复文章：只加了末尾导流小尾巴（精确 set 无法识别）
    doc_b = doc_a + "，欢迎转载"
    assert doc_a != doc_b

    dist = hamming_distance(compute_simhash(doc_a), compute_simhash(doc_b))
    assert dist <= 3

    deduper = SimHashDeduplicator(max_distance=3)
    kept, dup_cnt = deduper.deduplicate([doc_a, doc_b])
    assert len(kept) == 1
    assert dup_cnt == 1


def test_different_topic_texts_are_preserved():
    doc_tech = (
        "Spark 集群遇到热点 Key 数据倾斜时，可以采用两阶段加盐局部聚合与全局二次汇总策略打散单分区瓶颈。"
    )
    doc_food = (
        "广式早茶讲究一盅两件，虾饺皇皮薄馅大晶莹剔透，叉烧包松软香甜，搭配普洱茶解腻爽口。"
    )
    deduper = SimHashDeduplicator(max_distance=3)
    kept, dup_cnt = deduper.deduplicate([doc_tech, doc_food])
    assert len(kept) == 2
    assert dup_cnt == 0


def test_banded_index_matches_bruteforce_exactly():
    """核心数学正确性验证：鸽巢原理 4 段索引的拦截结果必须与 O(N^2) 暴力法 100% 等价"""
    import random

    rng = random.Random(100)
    vocab = [
        "分布式", "存储", "内存", "优化", "调度", "并发", "索引", "压缩", "网络", "容错",
        "查询", "分区", "倾斜", "清洗", "脱敏", "日志", "队列", "缓存", "算法", "图谱",
        "聚类", "检索", "向量", "模型", "推理", "训练", "监控", "告警", "容器", "镜像",
        "网关", "路由", "加密", "审计", "指标", "吞吐", "延迟", "快照", "归档", "校验",
    ]
    base_docs = [f"编号{i}：" + "，".join(rng.sample(vocab, 25)) for i in range(60)]
    # 注入 15 篇近重复文档 + 5 篇完全重复文档
    docs = base_docs + [d + "【转发】" for d in base_docs[:15]] + base_docs[:5]

    deduper = SimHashDeduplicator(max_distance=3)
    kept_idx, dup_idx = deduper.deduplicate(docs)

    seen_fps: list[int] = []
    kept_brute: list[str] = []
    dup_brute = 0
    for d in docs:
        fp = compute_simhash(d)
        if any(hamming_distance(fp, old) <= 3 for old in seen_fps):
            dup_brute += 1
        else:
            seen_fps.append(fp)
            kept_brute.append(d)

    assert dup_idx == dup_brute
    assert kept_idx == kept_brute
    assert dup_idx >= 10  # 拦截大量近重复 + 全部完全重复


def test_empty_and_short_text_edge_cases():
    deduper = SimHashDeduplicator(max_distance=3)
    kept, dup_cnt = deduper.deduplicate(["", "   ", "AI"])
    assert len(kept) == 2  # "" 和 "   " 指纹均为 0 被视为重复，"AI" 保留
    assert dup_cnt == 1
