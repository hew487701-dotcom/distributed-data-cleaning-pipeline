#!/usr/bin/env python3
"""
大模型预训练语料多维启发式质量打分与过滤引擎（参考 Gopher / FineWeb 语料清洗规范）

核心过滤维度（单篇文本复杂度 O(L)，L 为文本长度）：
1. 有效长度校验：过滤过短无信息片段与超长异常拼接文本；
2. 乱码与控制符检测：识别 UTF-8 替换符 (U+FFFD)、不可见控制字符与高符号占比噪声；
3. 重复度（退化文本）检测：
   - 行级重复率（抓复制粘贴灌水段落）；
   - n-gram 重复率（抓 SEO 堆砌、复读机式循环废话）；
4. 数字占比与模板黑名单：拦截纯数据表格碎片、广告引流/无效页脚等低质语料；
5. 综合质量评分 (0~100) 与可解释拒绝原因列表，支持合格语料放行与低质语料隔离归因。
"""

from collections import Counter
from dataclasses import dataclass, field
import re
import unicodedata

# 匹配非空白、非中英文数字的标点/特殊符号
NORMAL_CHAR_PAT = re.compile(r"[\w\u4e00-\u9fff\s]")
MULTI_SPACE_PAT = re.compile(r"\s+")
DEFAULT_BOILERPLATE_TERMS = (
    "点击关注",
    "欢迎点赞转发",
    "扫码领取",
    "如有侵权请联系删除",
    "版权所有未经授权",
    "cookie policy",
    "all rights reserved",
)


@dataclass(frozen=True)
class QualityThresholds:
    """语料质量门禁阈值配置（支持按业务语种/场景调参）"""

    min_chars: int = 20
    max_chars: int = 50_000
    max_garbled_ratio: float = 0.02
    max_symbol_ratio: float = 0.35
    max_digit_ratio: float = 0.40
    max_dup_line_ratio: float = 0.30
    max_dup_ngram_ratio: float = 0.35
    ngram_size: int = 4
    min_score: float = 60.0
    boilerplate_terms: tuple[str, ...] = DEFAULT_BOILERPLATE_TERMS


@dataclass(frozen=True)
class QualityResult:
    """单篇文本多维质量评估结果"""

    passed: bool
    score: float
    reasons: list[str] = field(default_factory=list)
    char_len: int = 0
    garbled_ratio: float = 0.0
    symbol_ratio: float = 0.0
    digit_ratio: float = 0.0
    dup_line_ratio: float = 0.0
    dup_ngram_ratio: float = 0.0


def _is_garbled_or_control(ch: str) -> bool:
    """判断字符是否为解码替换符 (U+FFFD) 或非法控制字符"""
    if ch == "\ufffd":
        return True
    if ch in ("\n", "\r", "\t"):
        return False
    cat = unicodedata.category(ch)
    # Cc: 控制符, Cs: 孤立代理项, Co: 私用区乱码块
    return cat in ("Cc", "Cs", "Co")


def compute_dup_ngram_ratio(text: str, n: int = 4) -> float:
    """
    计算去空白后的字符 n-gram 重复比例（重复出现次数 / 总 n-gram 数）。
    用于捕捉“复读机式循环废话”或关键词堆砌文本，时间复杂度 O(L)。
    """
    compact = MULTI_SPACE_PAT.sub("", text.lower())
    if len(compact) < n * 2:
        return 0.0

    ngrams = [compact[i : i + n] for i in range(len(compact) - n + 1)]
    total = len(ngrams)
    counts = Counter(ngrams)
    repeated_occurrences = sum(cnt - 1 for cnt in counts.values() if cnt > 1)
    return repeated_occurrences / total


def compute_dup_line_ratio(text: str) -> float:
    """计算文本内部非空行的重复比例，时间复杂度 O(L)"""
    lines = [line.strip() for line in text.splitlines() if line.strip()]
    if len(lines) <= 1:
        return 0.0
    unique_lines = len(set(lines))
    return (len(lines) - unique_lines) / len(lines)


class CorpusQualityScorer:
    """面向大模型语料与非结构化文本的多维质量打分器"""

    def __init__(self, thresholds: QualityThresholds | None = None) -> None:
        self.cfg = thresholds or QualityThresholds()

    def evaluate(self, text: str) -> QualityResult:
        cleaned = (text or "").strip()
        char_len = len(cleaned)
        if char_len == 0:
            return QualityResult(passed=False, score=0.0, reasons=["empty_text"], char_len=0)

        garbled_cnt = 0
        symbol_cnt = 0
        digit_cnt = 0

        for ch in cleaned:
            if _is_garbled_or_control(ch):
                garbled_cnt += 1
            elif ch.isdigit():
                digit_cnt += 1
            elif not NORMAL_CHAR_PAT.match(ch):
                symbol_cnt += 1

        garbled_ratio = garbled_cnt / char_len
        symbol_ratio = symbol_cnt / char_len
        digit_ratio = digit_cnt / char_len
        dup_line_ratio = compute_dup_line_ratio(cleaned)
        dup_ngram_ratio = compute_dup_ngram_ratio(cleaned, n=self.cfg.ngram_size)

        reasons: list[str] = []
        penalty = 0.0

        # 1. 长度规则
        if char_len < self.cfg.min_chars:
            reasons.append(f"too_short({char_len}<{self.cfg.min_chars})")
            penalty += 45.0
        elif char_len > self.cfg.max_chars:
            reasons.append(f"too_long({char_len}>{self.cfg.max_chars})")
            penalty += 30.0

        # 2. 乱码与高符号噪声
        if garbled_ratio > self.cfg.max_garbled_ratio:
            reasons.append(f"high_garbled_ratio({garbled_ratio:.2%})")
            penalty += 50.0
        if symbol_ratio > self.cfg.max_symbol_ratio:
            reasons.append(f"high_symbol_ratio({symbol_ratio:.2%})")
            penalty += 30.0

        # 3. 高数字碎片（常见于爬虫抓到的无意义价格表/电话清单）
        if digit_ratio > self.cfg.max_digit_ratio:
            reasons.append(f"high_digit_ratio({digit_ratio:.2%})")
            penalty += 25.0

        # 4. 重复退化检测（行重复 + n-gram 重复）
        if dup_line_ratio > self.cfg.max_dup_line_ratio:
            reasons.append(f"high_dup_line_ratio({dup_line_ratio:.2%})")
            penalty += 35.0
        if dup_ngram_ratio > self.cfg.max_dup_ngram_ratio:
            reasons.append(f"high_dup_ngram_ratio({dup_ngram_ratio:.2%})")
            penalty += 35.0

        # 5. 低质模板黑名单（按命中词条扣分）
        lowered = cleaned.lower()
        hit_terms = [term for term in self.cfg.boilerplate_terms if term in lowered]
        if hit_terms:
            reasons.append(f"boilerplate_hit({','.join(hit_terms[:2])})")
            penalty += min(30.0, 15.0 * len(hit_terms))

        score = max(0.0, round(100.0 - penalty, 2))
        passed = (len(reasons) == 0) and (score >= self.cfg.min_score)

        return QualityResult(
            passed=passed,
            score=score,
            reasons=reasons,
            char_len=char_len,
            garbled_ratio=round(garbled_ratio, 4),
            symbol_ratio=round(symbol_ratio, 4),
            digit_ratio=round(digit_ratio, 4),
            dup_line_ratio=round(dup_line_ratio, 4),
            dup_ngram_ratio=round(dup_ngram_ratio, 4),
        )

    def filter_batch(self, texts: list[str]) -> tuple[list[str], list[tuple[str, QualityResult]]]:
        """批量打分分流，返回 (通过语料列表, 被淘汰语料及诊断详情列表)"""
        kept: list[str] = []
        rejected: list[tuple[str, QualityResult]] = []
        for text in texts:
            res = self.evaluate(text)
            if res.passed:
                kept.append(text)
            else:
                rejected.append((text, res))
        return kept, rejected


def demo_quality_filtering() -> None:
    """演示多类典型低质网页/日志语料的自动拦截与原因归因"""
    samples = [
        "在分布式存储与计算架构中，列式存储能够显著降低磁盘扫描开销，并结合分区裁剪提升查询效率。",
        "短句",
        "正常文本混入大量乱码\ufffd\ufffd\ufffd\ufffd\x00\x01不可解析内容测试数据",
        "好用的工具好用的工具好用的工具好用的工具好用的工具好用的工具好用的工具好用的工具",
        "13800138000 13911112222 15033334444 18655556666 19977778888",
        "本文介绍了流式处理的基本思想与生成器用法，欢迎阅读更多技术专栏。点击关注如有侵权请联系删除",
    ]
    scorer = CorpusQualityScorer()
    kept, rejected = scorer.filter_batch(samples)

    print("=== 大模型语料多维质量过滤演示 ===")
    print(f"输入样本: {len(samples)} 条 -> 放行: {len(kept)} 条 | 拦截: {len(rejected)} 条\n")
    for text, res in rejected:
        preview = text[:28].replace("\n", " ")
        print(f"[拦截] 得分={res.score:5.1f} | 原因={res.reasons} | 片段=\"{preview}...\"")


if __name__ == "__main__":
    demo_quality_filtering()
