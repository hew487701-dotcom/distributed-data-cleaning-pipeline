"""
大模型语料多维质量打分器单元测试
覆盖：正常优质语料放行、过短文本拦截、乱码/控制符拦截、高符号/高数字拦截、行重复与 n-gram 复读机拦截、黑名单模板拦截
"""

from corpus_quality_scorer import (
    CorpusQualityScorer,
    QualityThresholds,
    compute_dup_line_ratio,
    compute_dup_ngram_ratio,
)


def test_high_quality_corpus_passes():
    text = (
        "在大规模离线数据清洗流水线中，工程团队通常会综合采用流式生成器读取、预编译正则提取、"
        "局部敏感哈希近似去重以及分布式列式存储优化，从而在有限的内存预算下稳定支撑百吉字节级文本处理。"
    )
    scorer = CorpusQualityScorer()
    res = scorer.evaluate(text)
    assert res.passed is True
    assert res.score == 100.0
    assert res.reasons == []


def test_short_and_empty_texts_are_rejected():
    scorer = CorpusQualityScorer()
    assert scorer.evaluate("").reasons == ["empty_text"]
    short_res = scorer.evaluate("太短了")
    assert short_res.passed is False
    assert any(r.startswith("too_short") for r in short_res.reasons)


def test_garbled_and_control_chars_are_rejected():
    text = "正常系统日志混入编码损坏字符\ufffd\ufffd\ufffd\ufffd\x00\x02导致解析异常的脏文本样例"
    scorer = CorpusQualityScorer()
    res = scorer.evaluate(text)
    assert res.passed is False
    assert any(r.startswith("high_garbled_ratio") for r in res.reasons)


def test_ngram_and_line_repetition_degeneration_are_rejected():
    # 1. n-gram 复读机退化文本
    ngram_spam = "机器学习工程化落地" * 10
    assert compute_dup_ngram_ratio(ngram_spam, n=4) > 0.5

    scorer = CorpusQualityScorer()
    res_ngram = scorer.evaluate(ngram_spam)
    assert res_ngram.passed is False
    assert any(r.startswith("high_dup_ngram_ratio") for r in res_ngram.reasons)

    # 2. 行级重复灌水文本
    line_spam = "\n".join([
        "这是一段完全重复的页脚声明内容",
        "这是一段完全重复的页脚声明内容",
        "这是一段完全重复的页脚声明内容",
        "唯一的一行正文介绍分布式调度原理",
    ])
    assert compute_dup_line_ratio(line_spam) == 0.5
    res_line = scorer.evaluate(line_spam)
    assert res_line.passed is False
    assert any(r.startswith("high_dup_line_ratio") for r in res_line.reasons)


def test_high_symbol_and_digit_ratios_are_rejected():
    scorer = CorpusQualityScorer()

    symbol_noise = "###@@@***$$$%%%^^^&&&!!!~~~===+++---///\\\\\\|||"
    res_sym = scorer.evaluate(symbol_noise)
    assert res_sym.passed is False
    assert any(r.startswith("high_symbol_ratio") for r in res_sym.reasons)

    digit_noise = "20261209 13800138000 998877665544 1029384756"
    res_dig = scorer.evaluate(digit_noise)
    assert res_dig.passed is False
    assert any(r.startswith("high_digit_ratio") for r in res_dig.reasons)


def test_boilerplate_filter_and_batch_split():
    scorer = CorpusQualityScorer(QualityThresholds(min_chars=15))
    samples = [
        "分布式计算引擎利用血缘图实现高效容错恢复与并发任务调度。",
        "欢迎阅读今天的技术笔记，点击关注并在评论区留言交流谢谢支持！",
    ]
    kept, rejected = scorer.filter_batch(samples)
    assert len(kept) == 1
    assert len(rejected) == 1
    assert any(r.startswith("boilerplate_hit") for r in rejected[0][1].reasons)
