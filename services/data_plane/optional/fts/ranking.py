"""
Ranking Algorithms - Phase 16

TF-IDF and BM25 scoring for search results.
"""

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Sequence, Set
from abc import ABC, abstractmethod
import html
from bisect import bisect_left
import math


@dataclass
class SearchResult:
    """A single search result with score."""
    doc_id: str
    score: float
    highlights: Dict[str, List[str]] = field(default_factory=dict)
    metadata: Dict[str, Any] = field(default_factory=dict)
    #: Source row link ``{'table': ..., 'key': ...}`` for documents fed from a
    #: table (``fts_index_table``); ``{'table': None, 'key': None}`` otherwise.
    source: Dict[str, Any] = field(
        default_factory=lambda: {'table': None, 'key': None})

    def __lt__(self, other: 'SearchResult') -> bool:
        return self.score > other.score  # Higher score = better


class Ranker(ABC):
    """Base class for ranking algorithms."""

    @abstractmethod
    def score(
        self,
        terms: List[str],
        doc_id: str,
        index: 'InvertedIndex',
        weights: Optional[Sequence[float]] = None
    ) -> float:
        """Calculate score for a document."""
        pass

    @abstractmethod
    def score_all(
        self,
        terms: List[str],
        doc_ids: Set[str],
        index: 'InvertedIndex',
        weights: Optional[Sequence[float]] = None
    ) -> List[SearchResult]:
        """Score all matching documents."""
        pass


class TFIDFRanker(Ranker):
    """
    TF-IDF (Term Frequency - Inverse Document Frequency) ranker.

    Score = sum(TF * IDF) for each term

    TF = term frequency in document (often log-normalized)
    IDF = log(N / df) where N = total docs, df = docs containing term
    """

    def __init__(
        self,
        use_log_tf: bool = True,
        use_idf: bool = True,
        normalize_length: bool = True
    ):
        self._use_log_tf = use_log_tf
        self._use_idf = use_idf
        self._normalize_length = normalize_length

    def score(
        self,
        terms: List[str],
        doc_id: str,
        index: 'InvertedIndex',
        weights: Optional[Sequence[float]] = None
    ) -> float:
        """Calculate TF-IDF score for a document."""
        if not terms:
            return 0.0

        total_score = 0.0
        doc_length = index.get_doc_length(doc_id)

        if doc_length == 0:
            return 0.0

        for i, term in enumerate(terms):
            tf = index.get_term_frequency(term, doc_id)

            if tf == 0:
                continue

            # Term frequency component
            if self._use_log_tf:
                tf_score = 1 + math.log10(tf) if tf > 0 else 0
            else:
                tf_score = tf

            # IDF component
            if self._use_idf:
                df = index.get_doc_frequency(term)
                n = index.doc_count
                if df > 0 and n > 0:
                    # Smoothed idf: a term in every doc still scores > 0
                    idf = math.log10(1 + n / df)
                else:
                    idf = 0
            else:
                idf = 1.0

            term_score = tf_score * idf
            if weights is not None:
                term_score *= weights[i]
            total_score += term_score

        # Length normalization
        if self._normalize_length and doc_length > 0:
            total_score /= math.sqrt(doc_length)

        return total_score

    def score_all(
        self,
        terms: List[str],
        doc_ids: Set[str],
        index: 'InvertedIndex',
        weights: Optional[Sequence[float]] = None
    ) -> List[SearchResult]:
        """Score all matching documents."""
        results = []

        for doc_id in doc_ids:
            score = self.score(terms, doc_id, index)
            # Keep/drop is decided on the unweighted score so boosts never
            # change the result set; weights only change the reported score
            # (an ``x^0`` doc that matched a positive term stays, at 0).
            if score > 0:
                if weights is not None:
                    score = self.score(terms, doc_id, index, weights)
                results.append(SearchResult(doc_id=doc_id, score=score))

        results.sort()  # Sort by score descending
        return results


def validate_bm25_params(k1: Any, b: Any) -> None:
    """Raise TypeError/ValueError unless k1 > 0 and 0 <= b <= 1 are finite numbers."""
    for name, v in (("k1", k1), ("b", b)):
        if isinstance(v, bool) or not isinstance(v, (int, float)):
            raise TypeError(f"BM25 {name} must be a number, not {type(v).__name__}")
        if not math.isfinite(v):
            raise ValueError(f"BM25 {name} must be finite")
    if not k1 > 0:
        raise ValueError("BM25 k1 must be > 0")
    if not 0 <= b <= 1:
        raise ValueError("BM25 b must be in [0, 1]")


class BM25Ranker(Ranker):
    """
    BM25 (Best Match 25) ranker.

    A probabilistic ranking function that improves on TF-IDF.

    Score = sum(IDF * (tf * (k1 + 1)) / (tf + k1 * (1 - b + b * dl/avgdl)))

    Parameters:
    - k1: Term frequency saturation (default 1.2)
    - b: Length normalization (default 0.75)
    """

    def __init__(self, k1: float = 1.2, b: float = 0.75):
        validate_bm25_params(k1, b)
        self._k1 = k1
        self._b = b

    def score(
        self,
        terms: List[str],
        doc_id: str,
        index: 'InvertedIndex',
        weights: Optional[Sequence[float]] = None
    ) -> float:
        """Calculate BM25 score for a document."""
        if not terms:
            return 0.0

        total_score = 0.0
        # AUD25-FTS-F3: CJK bigrams count half a term (same as the term
        # count for text without CJK bigrams).
        if hasattr(index, 'get_norm_length'):
            doc_length = index.get_norm_length(doc_id)
            avg_doc_length = index.avg_norm_length
        else:
            doc_length = index.get_doc_length(doc_id)
            avg_doc_length = index.avg_doc_length
        n = index.doc_count

        if doc_length == 0 or avg_doc_length == 0:
            return 0.0

        for i, term in enumerate(terms):
            tf = index.get_term_frequency(term, doc_id)

            if tf == 0:
                continue

            # IDF component (Robertson-Sparck Jones IDF)
            df = index.get_doc_frequency(term)
            if df == 0:
                continue

            idf = math.log((n - df + 0.5) / (df + 0.5) + 1)

            # BM25 term score
            numerator = tf * (self._k1 + 1)
            denominator = tf + self._k1 * (1 - self._b + self._b * (doc_length / avg_doc_length))
            term_score = idf * (numerator / denominator)
            if weights is not None:
                term_score *= weights[i]

            total_score += term_score

        return total_score

    def score_all(
        self,
        terms: List[str],
        doc_ids: Set[str],
        index: 'InvertedIndex',
        weights: Optional[Sequence[float]] = None
    ) -> List[SearchResult]:
        """Score all matching documents."""
        results = []

        for doc_id in doc_ids:
            score = self.score(terms, doc_id, index)
            # Keep/drop is decided on the unweighted score so boosts never
            # change the result set; weights only change the reported score
            # (an ``x^0`` doc that matched a positive term stays, at 0).
            if score > 0:
                if weights is not None:
                    score = self.score(terms, doc_id, index, weights)
                results.append(SearchResult(doc_id=doc_id, score=score))

        results.sort()  # Sort by score descending
        return results


class BoostingRanker(Ranker):
    """
    Ranker that combines multiple field scores with boosts.
    """

    def __init__(
        self,
        base_ranker: Ranker,
        field_boosts: Optional[Dict[str, float]] = None
    ):
        self._base_ranker = base_ranker
        self._field_boosts = field_boosts or {}

    def score(
        self,
        terms: List[str],
        doc_id: str,
        index: 'InvertedIndex',
        weights: Optional[Sequence[float]] = None
    ) -> float:
        """Calculate boosted score."""
        # Base implementation uses base ranker
        return self._base_ranker.score(terms, doc_id, index, weights)

    def score_all(
        self,
        terms: List[str],
        doc_ids: Set[str],
        index: 'InvertedIndex',
        weights: Optional[Sequence[float]] = None
    ) -> List[SearchResult]:
        """Score with field boosts applied."""
        return self._base_ranker.score_all(terms, doc_ids, index, weights)


class Highlighter:
    """
    Generates highlighted snippets from search results.
    """

    def __init__(
        self,
        pre_tag: str = "<em>",
        post_tag: str = "</em>",
        max_snippet_length: int = 200,
        max_snippets: int = 3
    ):
        self._pre_tag = pre_tag
        self._post_tag = post_tag
        self._max_snippet_length = max_snippet_length
        self._max_snippets = max_snippets

    #: Bound on the shared surface-word memo (cleared when full).
    MEMO_MAX = 65536

    def highlight(
        self,
        text: str,
        terms: List[str],
        analyzer: 'TextAnalyzer',
        memo: Optional[Dict[str, Any]] = None,
        candidates: Any = None
    ) -> List[str]:
        """
        Generate highlighted snippets.

        Args:
            text: Original text
            terms: Search terms to highlight
            analyzer: Text analyzer
            memo: Optional dict caching surface word -> analysed terms across
                calls (AUD25-FTS-F1); must only be shared for one analyzer.
            candidates: Optional compiled regex of the folded surface words
                of ``terms`` (see ``FTSIndex._highlight_candidates``). For
                ASCII text it replaces the full word scan; each hit is still
                verified by analysing it.

        Returns:
            List of highlighted snippets. Text outside the highlight tags is
            HTML-escaped and snippets never overlap (AUD25-FTS-F4).
        """
        if not text or not terms:
            return []
        # Token offsets refer to the NFC text (AUD25-FTS-3).
        from .analyzer import nfc
        text = nfc(text)
        if memo is None:
            memo = {}
        elif len(memo) > self.MEMO_MAX:
            memo.clear()

        def analysed(word: str):
            got = memo.get(word)
            if got is None:
                got = memo[word] = frozenset(analyzer.get_terms(word))
            return got

        # Analyze terms to get normalized forms
        normalized_terms = set()
        for term in terms:
            normalized_terms |= analysed(term)

        # Find positions of matching terms (no Token objects; memoised
        # analysis per distinct surface word).
        positions = []
        isdisjoint = normalized_terms.isdisjoint
        if candidates is not None and text.isascii():
            for m in candidates.finditer(text):
                if not isdisjoint(analysed(m.group())):
                    positions.append(m.span())
            spans = ()
        else:
            spans = None
        tok = analyzer._tokenizer
        spans_fn = getattr(tok, 'spans', None)
        from .analyzer import Tokenizer
        if spans is not None:
            pass
        elif spans_fn is None or type(tok).tokenize is not Tokenizer.tokenize:
            # A custom tokenizer: use its own tokenize().
            spans = ((t.text, t.start_offset, t.end_offset) for t in tok.tokenize(text))
        else:
            spans = spans_fn(text)
        for piece, a, b in spans:
            # Any analysed term counts: an identifier ("check_error_at")
            # is highlighted whole when one of its parts matched.
            if not isdisjoint(analysed(piece)):
                positions.append((a, b))

        if positions:
            # Overlapping spans (CJK bigrams) merge into one highlight.
            positions.sort()
            merged = [positions[0]]
            for a, b in positions[1:]:
                if a <= merged[-1][1]:
                    if b > merged[-1][1]:
                        merged[-1] = (merged[-1][0], b)
                else:
                    merged.append((a, b))
            positions = merged

        if not positions:
            # Return truncated text if no matches
            if len(text) > self._max_snippet_length:
                return [html.escape(text[:self._max_snippet_length]) + "..."]
            return [html.escape(text)]

        # Generate snippets around matches; a match already inside an
        # earlier snippet starts no new one (no duplicates).
        snippets = []
        covered_to = -1
        starts = [a for a, _ in positions]

        for start, end in positions:
            if start < covered_to:
                continue

            # Calculate snippet boundaries
            snippet_start = max(0, start - 50, covered_to)
            snippet_end = min(len(text), end + 150)

            # Extend to word boundaries
            while snippet_start > max(0, covered_to) and text[snippet_start - 1].isalnum():
                snippet_start -= 1
            while snippet_end < len(text) and text[snippet_end].isalnum():
                snippet_end += 1
            # Never cut a highlighted span in half. Positions are sorted
            # and disjoint, so only the last one starting before
            # snippet_end can straddle it (bisect, not a full rescan).
            j = bisect_left(starts, snippet_end) - 1
            if j >= 0 and positions[j][1] > snippet_end:
                snippet_end = positions[j][1]

            highlighted = self._highlight_snippet(
                text[snippet_start:snippet_end], positions, snippet_start,
                starts)

            # Add ellipsis
            if snippet_start > 0:
                highlighted = "..." + highlighted
            if snippet_end < len(text):
                highlighted = highlighted + "..."

            if highlighted not in snippets:
                snippets.append(highlighted)
            covered_to = snippet_end

            if len(snippets) >= self._max_snippets:
                break

        return snippets

    def _highlight_snippet(
        self,
        snippet: str,
        positions: List[tuple],
        offset: int,
        starts: Optional[List[int]] = None,
    ) -> str:
        """Add highlight tags to snippet; escape every text piece.

        ``positions`` is sorted; only those starting inside
        [offset, offset+len(snippet)) are visited (bisect), so a snippet
        costs O(log m + k), not O(m) (8 MB doc, ~1.6M matches hung).
        """
        n = len(snippet)
        out = []
        cur = 0
        if starts is None:
            starts = [a for a, _ in positions]
        lo = bisect_left(starts, offset)
        hi = bisect_left(starts, offset + n, lo)
        for start, end in positions[lo:hi]:
            a, b = start - offset, end - offset
            if a < cur or a >= n:
                continue
            b = min(b, n)
            out.append(html.escape(snippet[cur:a]))
            out.append(self._pre_tag + html.escape(snippet[a:b]) + self._post_tag)
            cur = b
        out.append(html.escape(snippet[cur:]))
        return ''.join(out)
