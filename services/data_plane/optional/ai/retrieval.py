"""
Hybrid Retrieval - Phase 25 (AI/LLM layer)

Combines dense vector search with lexical BM25 search using Reciprocal Rank
Fusion.

Why fusion rather than filtering: dense and lexical retrieval fail in different
ways. Embeddings miss exact identifiers, rare terms, and negations; BM25 misses
paraphrase and synonymy. Hybrid retrieval works because each rescues the other's
misses — which only happens if the two result sets are *unioned*. Intersecting
them lets either side veto the other, throwing away exactly the results the
second retriever was added to find.

Why RRF rather than a weighted score sum: cosine similarity is bounded in
[-1, 1] while BM25 is unbounded and corpus-dependent, so a weighted blend of the
two raw scores has no stable meaning — the effective weighting drifts with
corpus statistics. RRF fuses *ranks*, which are directly comparable, and needs no
score calibration:

    score(d) = sum over retrievers of  weight_i / (k + rank_i(d))

`k` (conventionally 60) damps the influence of top ranks so a single retriever
cannot dominate on its own.
"""

from dataclasses import dataclass, field
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence, Tuple


# Conventional RRF constant. Larger flattens the curve, giving lower-ranked
# results more influence.
DEFAULT_RRF_K = 60


@dataclass
class ScoredDoc:
    """One result, carrying enough provenance to debug a bad ranking."""

    doc_id: str
    score: float
    text: Optional[str] = None
    metadata: Dict[str, Any] = field(default_factory=dict)
    # Per-retriever ranks (1-based). Absent means that retriever did not return
    # this document at all, which is the interesting case when diagnosing.
    ranks: Dict[str, int] = field(default_factory=dict)
    # Raw per-retriever scores, kept for inspection only; never fused directly.
    raw_scores: Dict[str, float] = field(default_factory=dict)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "doc_id": self.doc_id,
            "score": self.score,
            "text": self.text,
            "metadata": dict(self.metadata),
            "ranks": dict(self.ranks),
            "raw_scores": dict(self.raw_scores),
        }


def reciprocal_rank_fusion(
    ranked_lists: Dict[str, Sequence[Tuple[str, float]]],
    k: int = DEFAULT_RRF_K,
    weights: Optional[Dict[str, float]] = None,
) -> List[ScoredDoc]:
    """Fuse several ranked lists into one.

    Args:
        ranked_lists: Retriever name -> ordered [(doc_id, raw_score), ...], best
            first. Lists may overlap partially or not at all.
        k: RRF damping constant.
        weights: Optional per-retriever multiplier. Defaults to 1.0 each.

    Returns:
        Documents ordered by fused score, best first.
    """
    if k <= 0:
        raise ValueError("k must be positive")

    weights = weights or {}
    fused: Dict[str, ScoredDoc] = {}

    for name, results in ranked_lists.items():
        weight = weights.get(name, 1.0)
        for position, (doc_id, raw) in enumerate(results):
            rank = position + 1                      # RRF ranks are 1-based
            doc = fused.get(doc_id)
            if doc is None:
                doc = ScoredDoc(doc_id=doc_id, score=0.0)
                fused[doc_id] = doc
            doc.score += weight / (k + rank)
            doc.ranks[name] = rank
            doc.raw_scores[name] = raw

    return sorted(fused.values(), key=lambda d: (-d.score, d.doc_id))


class HybridRetriever:
    """Dense + lexical retrieval over the same corpus, fused with RRF.

    Both indexes are injected rather than constructed here, so this composes
    with whichever vector index (brute-force, HNSW, IVF) and FTS configuration
    the caller already has.

    Security (SEC-RETR-VIS): this is a TRUSTED embedded API. Given raw index
    services it applies no row/column security and returns raw scores and
    text. To serve a bound principal, pass adapters over
    ``DatabaseEngine.vector_search`` / ``DatabaseEngine.fts_search``, which
    filter per viewer.

    Args:
        vector_index: Anything with `add_vector(id, vector, metadata)` and
            `search(vector, k, filters) -> [{"vector_id", "score", "metadata"}]`.
        fts_index: Anything with `add_document(doc_id, content, fields, metadata)`
            and `search(query, limit) -> [SearchResult(doc_id, score, ...)]`.
        embed_fn: Maps texts to vectors. Injected to keep this module free of
            model dependencies.
        rrf_k: RRF damping constant.
        weights: Per-retriever weights, keyed "dense" and "lexical".
    """

    DENSE = "dense"
    LEXICAL = "lexical"

    def __init__(
        self,
        vector_index: Any,
        fts_index: Any,
        embed_fn: Callable[[List[str]], List[List[float]]],
        rrf_k: int = DEFAULT_RRF_K,
        weights: Optional[Dict[str, float]] = None,
        allow_conjunctive_lexical: bool = False,
    ):
        # An FTS index defaulting to AND returns nothing for almost every
        # multi-word natural-language query, silently degrading hybrid retrieval
        # to dense-only. Fail loudly instead: this is the exact failure mode
        # fusion exists to prevent.
        if not allow_conjunctive_lexical:
            config = getattr(fts_index, "config", None) or getattr(fts_index, "_config", None)
            operator = getattr(config, "default_operator", None)
            if operator and str(operator).upper() == "AND":
                raise ValueError(
                    "fts_index uses default_operator='AND', so multi-word queries "
                    "will match nothing and the lexical half of hybrid retrieval "
                    "will contribute no results. Build it with "
                    "FTSConfig(ranker='bm25', default_operator='OR') — or use "
                    "create_fts_index() — or pass allow_conjunctive_lexical=True "
                    "if this is deliberate."
                )

        self._vectors = vector_index
        self._fts = fts_index
        self._embed = embed_fn
        self._rrf_k = rrf_k
        self._weights = dict(weights) if weights else {}
        self._texts: Dict[str, str] = {}
        self._metadata: Dict[str, Dict[str, Any]] = {}
        # Kept so a corpus can be persisted and rebuilt without re-embedding,
        # which is the expensive step by a wide margin.
        self._vectors_by_id: Dict[str, List[float]] = {}
        # Bumped on every corpus change; SemanticCache uses it to drop answers
        # grounded in an older corpus.
        self.generation = 0

    # ----------------------------------------------------------------- writing

    def add(
        self,
        doc_id: str,
        text: str,
        metadata: Optional[Dict[str, Any]] = None,
        vector: Optional[List[float]] = None,
    ) -> None:
        """Index one document into both retrievers.

        A document must reach both indexes or hybrid retrieval silently becomes
        single-retriever for it.
        """
        meta = dict(metadata) if metadata else {}
        if vector is None:
            vector = self._embed([text])[0]

        self._vectors.add_vector(doc_id, vector, meta)
        self._fts.add_document(doc_id, text, metadata=meta)
        self._texts[doc_id] = text
        self._metadata[doc_id] = meta
        self._vectors_by_id[doc_id] = list(vector)
        self.generation += 1

    def add_many(self, documents: Iterable[Dict[str, Any]]) -> int:
        """Index a batch, embedding in one call.

        Args:
            documents: Dicts with "doc_id", "text", and optional "metadata".

        Returns:
            Number of documents indexed.
        """
        batch = list(documents)
        if not batch:
            return 0

        vectors = self._embed([d["text"] for d in batch])
        for doc, vector in zip(batch, vectors):
            self.add(doc["doc_id"], doc["text"], doc.get("metadata"), vector=vector)
        return len(batch)

    def remove(self, doc_id: str) -> bool:
        """Remove from both indexes. Returns True if it was present.

        Raises if an index exposes no removal method, rather than reporting a
        deletion that did not happen — a document left in one index and gone
        from the other is worse than a loud failure.
        """
        deleter = getattr(self._vectors, "delete_vector", None) or \
            getattr(self._vectors, "remove_vector", None)
        if deleter is None:
            raise AttributeError(
                f"{type(self._vectors).__name__} exposes no delete_vector/remove_vector; "
                "cannot remove without leaving the indexes inconsistent"
            )
        removed = bool(deleter(doc_id))

        fts_deleter = getattr(self._fts, "remove_document", None)
        if fts_deleter is None:
            raise AttributeError(
                f"{type(self._fts).__name__} exposes no remove_document"
            )
        removed = bool(fts_deleter(doc_id)) or removed

        self._texts.pop(doc_id, None)
        self._metadata.pop(doc_id, None)
        self._vectors_by_id.pop(doc_id, None)
        self.generation += 1
        return removed

    # ----------------------------------------------------------------- reading

    def search(
        self,
        query: str,
        k: int = 10,
        candidates: Optional[int] = None,
        filters: Optional[Dict[str, Any]] = None,
        dense_only: bool = False,
        lexical_only: bool = False,
    ) -> List[ScoredDoc]:
        """Retrieve `k` documents by fusing both retrievers.

        Args:
            query: Natural-language or keyword query.
            k: Results to return.
            candidates: How many to pull from each retriever before fusing.
                Defaults to 4*k, since fusion can only reorder what it is given.
            filters: Metadata filters passed to the vector index.
            dense_only / lexical_only: Disable one side, for A/B measurement.

        Returns:
            Fused results, best first.
        """
        if dense_only and lexical_only:
            raise ValueError("dense_only and lexical_only are mutually exclusive")

        depth = candidates or max(k * 4, 20)
        ranked: Dict[str, Sequence[Tuple[str, float]]] = {}

        if not lexical_only:
            ranked[self.DENSE] = self._dense(query, depth, filters)
        if not dense_only:
            ranked[self.LEXICAL] = self._lexical(query, depth)

        fused = reciprocal_rank_fusion(ranked, k=self._rrf_k, weights=self._weights)

        for doc in fused[:k]:
            doc.text = self._texts.get(doc.doc_id)
            if not doc.metadata:
                doc.metadata = dict(self._metadata.get(doc.doc_id, {}))
        return fused[:k]

    def _dense(self, query: str, depth: int, filters) -> List[Tuple[str, float]]:
        vector = self._embed([query])[0]
        hits = self._vectors.search(vector, depth, filters) or []
        out = []
        for hit in hits:
            doc_id = hit.get("vector_id") or hit.get("id")
            if doc_id is not None:
                out.append((doc_id, float(hit.get("score", 0.0))))
        return out

    def _lexical(self, query: str, depth: int) -> List[Tuple[str, float]]:
        try:
            hits = self._fts.search(query, limit=depth) or []
        except Exception:
            # A malformed lexical query must not take down retrieval; the dense
            # side can still answer.
            return []
        return [(h.doc_id, float(h.score)) for h in hits]

    # --------------------------------------------------------------- inspection

    def explain(self, query: str, k: int = 10) -> Dict[str, Any]:
        """Show what each retriever contributed, for diagnosing a bad ranking."""
        depth = max(k * 4, 20)
        dense = self._dense(query, depth, None)
        lexical = self._lexical(query, depth)
        fused = reciprocal_rank_fusion(
            {self.DENSE: dense, self.LEXICAL: lexical},
            k=self._rrf_k, weights=self._weights,
        )
        dense_ids = {d for d, _ in dense}
        lexical_ids = {d for d, _ in lexical}
        return {
            "query": query,
            "dense_hits": len(dense),
            "lexical_hits": len(lexical),
            "overlap": len(dense_ids & lexical_ids),
            "dense_only": len(dense_ids - lexical_ids),
            "lexical_only": len(lexical_ids - dense_ids),
            "results": [d.to_dict() for d in fused[:k]],
        }

    def count(self) -> int:
        return len(self._texts)

    def documents(self) -> List[Tuple[str, str]]:
        """Every indexed (doc_id, text) pair."""
        return list(self._texts.items())

    def vector_for(self, doc_id: str) -> Optional[List[float]]:
        """The stored embedding, so a corpus can be saved without re-embedding."""
        return self._vectors_by_id.get(doc_id)

    def metadata_for(self, doc_id: str) -> Dict[str, Any]:
        return dict(self._metadata.get(doc_id, {}))


def create_fts_index(**overrides):
    """Build an FTS index configured for retrieval rather than filtering.

    Disjunctive (OR) matching maximises lexical *recall*; RRF then supplies
    precision by ranking. Conjunctive matching would instead discard documents
    missing any single query term.
    """
    from ..fts.fts_index import FTSConfig, FTSIndex

    settings = {"ranker": "bm25", "default_operator": "OR"}
    settings.update(overrides)
    return FTSIndex(FTSConfig(**settings))


class Reranker:
    """Reorder a candidate list with a slower, more accurate scorer.

    A cross-encoder scores (query, document) jointly instead of comparing
    independently computed vectors, which is why it is both more accurate and
    too slow to use as an index. It is a filter over candidates, never a
    retriever: retrieve ~20, rerank to ~5.

    The scoring function is injected, so this stays dependency-free.
    """

    def __init__(self, score_fn: Callable[[str, List[str]], List[float]]):
        self._score = score_fn

    def rerank(self, query: str, docs: List[ScoredDoc], top_k: int = 5) -> List[ScoredDoc]:
        """Rescore `docs` and return the best `top_k`."""
        if not docs:
            return []

        texts = [d.text or "" for d in docs]
        scores = self._score(query, texts)
        if len(scores) != len(docs):
            raise ValueError(
                f"score_fn returned {len(scores)} scores for {len(docs)} documents"
            )

        for doc, score in zip(docs, scores):
            doc.raw_scores["rerank"] = float(score)
            doc.score = float(score)
        return sorted(docs, key=lambda d: -d.score)[:top_k]
