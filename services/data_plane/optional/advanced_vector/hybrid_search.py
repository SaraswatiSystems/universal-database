"""
Hybrid Search - Phase 22

Combines vector similarity with metadata filtering and keyword search.
"""

from dataclasses import dataclass, field
from typing import List, Dict, Optional, Any, Callable, Set
import threading
import re
import copy
import math

from .interface import IHybridSearch, SearchResult, DistanceMetric
from .distance import DistanceCalculator
from .validation import validate_k, validate_metadata, validate_finite_number, MAX_K

_FILTER_OPS = frozenset({'$gt', '$gte', '$lt', '$lte', '$in', '$nin', '$ne', '$eq'})
_SCORE_KEYS = ('vector_score', 'keyword_score', 'combined_score')


def _vector_score(metric: DistanceMetric, distance: float) -> float:
    """Map a distance to a similarity in [0, 1] (AUD24-VEC-6).

    DOT_PRODUCT (distance = -dot, unbounded either way) uses
    0.5 + 0.5 * dot / (1 + |dot|): strictly monotone, bounded in (0, 1),
    0.5 at dot 0, never a division by zero, and (unlike the logistic
    sigmoid, which is 1.0 for every dot above ~37) it keeps distinct
    values far out (dot 40/45/50, -1000/-2000).  Ties that survive float
    rounding are broken by the raw distance in ``search``.  Every other
    metric has distance >= 0 and keeps 1 / (1 + distance).
    """
    if metric is DistanceMetric.DOT_PRODUCT:
        dot = -distance
        return 0.5 + 0.5 * (dot / (1.0 + abs(dot)))
    return 1.0 / (1.0 + distance)


@dataclass
class VectorDocument:
    """Document with vector and metadata."""
    doc_id: str
    vector: List[float]
    metadata: Dict[str, Any] = field(default_factory=dict)
    text: str = ""


class HybridSearchEngine(IHybridSearch):
    """
    Hybrid search combining vector similarity with filters and keywords.

    Supports:
    - Vector similarity search
    - Metadata filtering (equality, range, set membership)
    - Keyword/text search
    - Score fusion with configurable weights
    """

    def __init__(
        self,
        metric: DistanceMetric = DistanceMetric.COSINE,
        text_tokenizer: Optional[Callable[[str], List[str]]] = None
    ):
        """
        Initialize hybrid search engine.

        Args:
            metric: Distance metric for vector search
            text_tokenizer: Function to tokenize text for keyword search
        """
        self._metric = metric
        self._calc = DistanceCalculator(metric)
        self._tokenizer = text_tokenizer or self._default_tokenizer

        self._documents: Dict[str, VectorDocument] = {}
        self._text_index: Dict[str, Set[str]] = {}  # token -> doc_ids
        self._lock = threading.RLock()
        self._dimension: Optional[int] = None  # fixed by the first add()

    def _check_vector(self, vector: List[float], what: str) -> List[float]:
        """Validate finiteness, (once known) dimension, and no all-zero
        vector under COSINE; return a float copy."""
        return self._calc.check(vector, what, self._dimension)

    @staticmethod
    def _default_tokenizer(text: str) -> List[str]:
        """Simple tokenizer: lowercase and split on non-alphanumeric."""
        text = text.lower()
        tokens = re.findall(r'\w+', text)
        return tokens

    def add(
        self,
        doc_id: str,
        vector: List[float],
        metadata: Optional[Dict[str, Any]] = None,
        text: str = ""
    ) -> None:
        """
        Add document to search engine.

        Args:
            doc_id: Document identifier
            vector: Document vector
            metadata: Document metadata for filtering
            text: Document text for keyword search

        Raises:
            ValueError: metadata is not a dict or exceeds MAX_METADATA_BYTES
                (10 MiB estimated); nothing is changed.
        """
        validate_metadata(metadata)
        if not isinstance(doc_id, str) or not doc_id:
            raise ValueError("doc_id must be a non-empty string")
        if not isinstance(text, str):
            raise ValueError("text must be a string")
        metadata = copy.deepcopy(metadata) if metadata else {}
        with self._lock:
            vector = self._check_vector(vector, "Vector")
            if self._dimension is None:
                self._dimension = len(vector)
            if doc_id in self._documents:
                self.remove(doc_id)
            doc = VectorDocument(
                doc_id=doc_id,
                vector=vector,
                metadata=metadata,
                text=text
            )
            self._documents[doc_id] = doc

            # Index text
            if text:
                tokens = self._tokenizer(text)
                for token in tokens:
                    if token not in self._text_index:
                        self._text_index[token] = set()
                    self._text_index[token].add(doc_id)

    def remove(self, doc_id: str) -> bool:
        """Remove document from search engine."""
        with self._lock:
            if doc_id not in self._documents:
                return False

            doc = self._documents[doc_id]

            # Remove from text index
            if doc.text:
                tokens = self._tokenizer(doc.text)
                for token in tokens:
                    ids = self._text_index.get(token)
                    if ids is not None:
                        ids.discard(doc_id)
                        if not ids:
                            del self._text_index[token]

            del self._documents[doc_id]
            return True

    def search(
        self,
        query_vector: List[float],
        k: int = 10,
        filters: Optional[Dict[str, Any]] = None,
        keyword_query: Optional[str] = None,
        vector_weight: float = 0.5
    ) -> List[SearchResult]:
        """
        Hybrid search combining vector similarity with filters.

        Args:
            query_vector: Query vector
            k: Number of results
            filters: Metadata filters
            keyword_query: Keyword search query
            vector_weight: Weight for vector score (0-1), keyword gets (1-weight)

        Returns:
            Search results sorted by combined score
        """
        validate_k(k)
        vector_weight = validate_finite_number(vector_weight, "vector_weight", 0.0, 1.0)
        if keyword_query is not None and not isinstance(keyword_query, str):
            raise ValueError("keyword_query must be a string")
        self._check_filters(filters)
        with self._lock:
            query_vector = self._check_vector(query_vector, "Query vector")
            # Get candidate documents (apply filters first)
            candidates = self._get_filtered_candidates(filters)

            # Apply keyword filter if specified (AND semantics: a keyword
            # query with no matching documents yields no results)
            if keyword_query:
                keyword_matches = self._keyword_search(keyword_query)
                candidates = candidates & keyword_matches

            if not candidates:
                return []

            # Calculate scores
            scored = []

            for doc_id in candidates:
                doc = self._documents[doc_id]

                # Vector similarity score (convert distance to similarity)
                distance = self._calc._distance_fn(query_vector, doc.vector)
                vector_score = _vector_score(self._metric, distance)

                # Keyword score if applicable
                keyword_score = 0.0
                if keyword_query:
                    keyword_score = self._keyword_score(doc_id, keyword_query)

                # Combined score
                if keyword_query:
                    final_score = (
                        vector_weight * vector_score +
                        (1 - vector_weight) * keyword_score
                    )
                else:
                    final_score = vector_score

                scored.append((-final_score, distance, doc_id, SearchResult(
                    doc_id=doc_id,
                    distance=1.0 - final_score,  # Lower is better
                    vector=doc.vector[:],
                    metadata={
                        **copy.deepcopy(doc.metadata),
                        # computed keys win over user metadata (AUD24-VEC-8)
                        'vector_score': vector_score,
                        'keyword_score': keyword_score,
                        'combined_score': final_score,
                    }
                )))

            # Sort by combined score, then raw metric distance (AUD24-VEC-6:
            # scores that round equal still rank by the exact distance),
            # then doc id for a deterministic order.
            scored.sort(key=lambda t: t[:3])
            return [t[3] for t in scored[:k]]

    def _get_filtered_candidates(
        self,
        filters: Optional[Dict[str, Any]]
    ) -> Set[str]:
        """Get document IDs matching filters."""
        candidates = set(self._documents.keys())

        if not filters:
            return candidates

        for key, value in filters.items():
            matching = set()

            for doc_id, doc in self._documents.items():
                if doc_id not in candidates:
                    continue

                doc_value = doc.metadata.get(key)

                if self._matches_filter(doc_value, value):
                    matching.add(doc_id)

            candidates = candidates & matching

        return candidates

    @staticmethod
    def _check_filters(filters: Any) -> None:
        """Fail closed on malformed filters (AUD24-VEC-7).

        ``filters`` is None or a dict.  A dict value is an operator dict
        whose keys must all be in $gt/$gte/$lt/$lte/$in/$nin/$ne/$eq; $in
        and $nin take a list/tuple/set.  Unknown operators raise
        ValueError.  A comparison between incomparable types (e.g. str vs
        int) is no match rather than an error.
        """
        if filters is None:
            return
        if not isinstance(filters, dict):
            raise ValueError("filters must be a dict")
        for key, value in filters.items():
            if not isinstance(key, str):
                raise ValueError("filter field names must be strings")
            if isinstance(value, dict):
                if not value:
                    raise ValueError("empty filter operator dict")
                for op, arg in value.items():
                    if op not in _FILTER_OPS:
                        raise ValueError("unknown filter operator")
                    if op in ('$in', '$nin') and not isinstance(arg, (list, tuple, set, frozenset)):
                        raise ValueError(f"{op} needs a list")

    def _matches_filter(self, doc_value: Any, filter_value: Any) -> bool:
        """Check if document value matches filter (type mismatch: no match)."""
        try:
            return self._matches_filter_raw(doc_value, filter_value)
        except TypeError:
            return False

    def _matches_filter_raw(self, doc_value: Any, filter_value: Any) -> bool:
        """Unguarded filter evaluation."""
        if isinstance(filter_value, dict):
            if '$eq' in filter_value and doc_value != filter_value['$eq']:
                return False
            # Range or comparison filter
            if '$gt' in filter_value:
                if doc_value is None or doc_value <= filter_value['$gt']:
                    return False
            if '$gte' in filter_value:
                if doc_value is None or doc_value < filter_value['$gte']:
                    return False
            if '$lt' in filter_value:
                if doc_value is None or doc_value >= filter_value['$lt']:
                    return False
            if '$lte' in filter_value:
                if doc_value is None or doc_value > filter_value['$lte']:
                    return False
            if '$in' in filter_value:
                if doc_value not in filter_value['$in']:
                    return False
            if '$nin' in filter_value:
                if doc_value in filter_value['$nin']:
                    return False
            if '$ne' in filter_value:
                if doc_value == filter_value['$ne']:
                    return False
            return True

        elif isinstance(filter_value, list):
            # IN filter (shorthand)
            return doc_value in filter_value

        else:
            # Equality filter
            return doc_value == filter_value

    def _keyword_search(self, query: str) -> Set[str]:
        """Find documents matching keyword query."""
        tokens = self._tokenizer(query)

        if not tokens:
            return set()

        # Start with first token's documents
        result = self._text_index.get(tokens[0], set()).copy()

        # Intersect with remaining tokens (AND logic)
        for token in tokens[1:]:
            result = result & self._text_index.get(token, set())

        return result

    def _keyword_score(self, doc_id: str, query: str) -> float:
        """Calculate keyword relevance score (simple TF-based)."""
        doc = self._documents.get(doc_id)
        if not doc or not doc.text:
            return 0.0

        query_tokens = self._tokenizer(query)
        doc_tokens = self._tokenizer(doc.text)

        if not query_tokens or not doc_tokens:
            return 0.0

        # Count query token occurrences in document
        doc_token_counts = {}
        for token in doc_tokens:
            doc_token_counts[token] = doc_token_counts.get(token, 0) + 1

        matches = 0
        for token in query_tokens:
            matches += doc_token_counts.get(token, 0)

        # Normalize by document length
        return matches / len(doc_tokens)

    def vector_search(
        self,
        query_vector: List[float],
        k: int = 10,
        filters: Optional[Dict[str, Any]] = None
    ) -> List[SearchResult]:
        """Pure vector search with optional filters."""
        return self.search(
            query_vector=query_vector,
            k=k,
            filters=filters,
            keyword_query=None,
            vector_weight=1.0
        )

    def keyword_only_search(
        self,
        keyword_query: str,
        k: int = 10,
        filters: Optional[Dict[str, Any]] = None
    ) -> List[SearchResult]:
        """Pure keyword search with optional filters."""
        validate_k(k)
        if not isinstance(keyword_query, str):
            raise ValueError("keyword_query must be a string")
        self._check_filters(filters)
        with self._lock:
            candidates = self._get_filtered_candidates(filters)
            keyword_matches = self._keyword_search(keyword_query)
            candidates = candidates & keyword_matches

            results = []
            for doc_id in candidates:
                doc = self._documents[doc_id]
                score = self._keyword_score(doc_id, keyword_query)

                results.append(SearchResult(
                    doc_id=doc_id,
                    distance=1.0 - score,
                    metadata={
                        **copy.deepcopy(doc.metadata),
                        'keyword_score': score,
                    }
                ))

            results.sort(key=lambda r: r.distance)
            return results[:k]

    def get_document(self, doc_id: str) -> Optional[VectorDocument]:
        """Get a copy of the document (mutating it does not change the index)."""
        with self._lock:
            doc = self._documents.get(doc_id)
            return None if doc is None else VectorDocument(
                doc_id=doc.doc_id, vector=doc.vector[:],
                metadata=copy.deepcopy(doc.metadata), text=doc.text)

    def update_metadata(self, doc_id: str, metadata: Dict[str, Any]) -> bool:
        """Update document metadata (merged result capped like ``add``)."""
        with self._lock:
            if doc_id not in self._documents:
                return False
            if not isinstance(metadata, dict):
                raise ValueError("metadata must be a dict")
            merged = {**self._documents[doc_id].metadata, **copy.deepcopy(metadata)}
            validate_metadata(merged)
            self._documents[doc_id].metadata = merged
            return True

    def count(self, filters: Optional[Dict[str, Any]] = None) -> int:
        """Count documents matching filters."""
        self._check_filters(filters)
        with self._lock:
            return len(self._get_filtered_candidates(filters))

    def get_stats(self) -> Dict[str, Any]:
        """Get search engine statistics."""
        with self._lock:
            return {
                'total_documents': len(self._documents),
                'indexed_tokens': len(self._text_index),
                'documents_with_text': sum(
                    1 for d in self._documents.values() if d.text
                )
            }


class MultiVectorSearch:
    """
    Multi-vector search: query with multiple vectors.

    Supports fusion strategies for combining results.
    """

    def __init__(
        self,
        search_engine: HybridSearchEngine,
        fusion_strategy: str = 'rrf'  # 'rrf', 'average', 'max'
    ):
        """
        Initialize multi-vector search.

        Args:
            search_engine: Underlying search engine
            fusion_strategy: How to combine results
        """
        self._engine = search_engine
        self._fusion_strategy = fusion_strategy

    def search(
        self,
        query_vectors: List[List[float]],
        k: int = 10,
        filters: Optional[Dict[str, Any]] = None
    ) -> List[SearchResult]:
        """
        Search with multiple query vectors.

        Args:
            query_vectors: List of query vectors
            k: Number of results
            filters: Optional filters

        Returns:
            Fused search results
        """
        validate_k(k)
        if not query_vectors:
            return []

        # Search with each vector
        all_results: List[List[SearchResult]] = []
        for vector in query_vectors:
            results = self._engine.vector_search(vector, k=min(k * 2, MAX_K), filters=filters)
            all_results.append(results)

        # Fuse results
        if self._fusion_strategy == 'rrf':
            return self._rrf_fusion(all_results, k)
        elif self._fusion_strategy == 'average':
            return self._average_fusion(all_results, k)
        elif self._fusion_strategy == 'max':
            return self._max_fusion(all_results, k)
        else:
            return self._rrf_fusion(all_results, k)

    def _rrf_fusion(
        self,
        all_results: List[List[SearchResult]],
        k: int,
        rrf_k: int = 60
    ) -> List[SearchResult]:
        """Reciprocal Rank Fusion."""
        doc_scores: Dict[str, float] = {}
        doc_results: Dict[str, SearchResult] = {}

        for results in all_results:
            for rank, result in enumerate(results):
                rrf_score = 1.0 / (rrf_k + rank + 1)
                doc_scores[result.doc_id] = doc_scores.get(result.doc_id, 0) + rrf_score
                doc_results[result.doc_id] = result

        # Sort by RRF score
        sorted_docs = sorted(
            doc_scores.items(),
            key=lambda x: x[1],
            reverse=True
        )

        return [
            SearchResult(
                doc_id=doc_id,
                distance=1.0 - score,  # Convert to distance
                metadata={
                    'rrf_score': score,
                    **(doc_results[doc_id].metadata or {})
                }
            )
            for doc_id, score in sorted_docs[:k]
        ]

    def _average_fusion(
        self,
        all_results: List[List[SearchResult]],
        k: int
    ) -> List[SearchResult]:
        """Average distance fusion."""
        doc_distances: Dict[str, List[float]] = {}
        doc_results: Dict[str, SearchResult] = {}

        for results in all_results:
            for result in results:
                if result.doc_id not in doc_distances:
                    doc_distances[result.doc_id] = []
                doc_distances[result.doc_id].append(result.distance)
                doc_results[result.doc_id] = result

        # Average distances
        avg_distances = {
            doc_id: sum(dists) / len(dists)
            for doc_id, dists in doc_distances.items()
        }

        sorted_docs = sorted(avg_distances.items(), key=lambda x: x[1])

        return [
            SearchResult(
                doc_id=doc_id,
                distance=avg_dist,
                metadata=doc_results[doc_id].metadata
            )
            for doc_id, avg_dist in sorted_docs[:k]
        ]

    def _max_fusion(
        self,
        all_results: List[List[SearchResult]],
        k: int
    ) -> List[SearchResult]:
        """Minimum distance (max similarity) fusion."""
        doc_min_distances: Dict[str, float] = {}
        doc_results: Dict[str, SearchResult] = {}

        for results in all_results:
            for result in results:
                current_min = doc_min_distances.get(result.doc_id, float('inf'))
                if result.distance < current_min:
                    doc_min_distances[result.doc_id] = result.distance
                    doc_results[result.doc_id] = result

        sorted_docs = sorted(doc_min_distances.items(), key=lambda x: x[1])

        return [
            SearchResult(
                doc_id=doc_id,
                distance=min_dist,
                metadata=doc_results[doc_id].metadata
            )
            for doc_id, min_dist in sorted_docs[:k]
        ]
