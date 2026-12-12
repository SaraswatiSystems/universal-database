"""
IVF (Inverted File) Index - Phase 22

Scalable approximate nearest neighbor search using partition-based indexing.
"""

from dataclasses import dataclass, field
from typing import List, Dict, Optional, Tuple, Set
import math
import threading
import heapq
import random

from .interface import (
    IIVFIndex, IVFConfig, SearchResult, DistanceMetric
)
from .distance import DistanceCalculator, compute_centroid
from .quantization import ProductQuantizer, QuantizationConfig
from .validation import validate_k, validate_optional_k, validate_int

MAX_PARTITIONS = 1_000_000
MAX_TRAIN_ITERATIONS = 10_000


def _check_ivf_config(config: IVFConfig) -> IVFConfig:
    """AUD24-VEC-10: num_partitions / num_probes / train_size are ints >= 1."""
    if not isinstance(config, IVFConfig):
        raise ValueError("config must be an IVFConfig")
    validate_int(config.num_partitions, "num_partitions", 1, MAX_PARTITIONS)
    validate_int(config.num_probes, "num_probes", 1, MAX_PARTITIONS)
    validate_int(config.train_size, "train_size", 1)
    return config


def _check_doc_id(doc_id) -> str:
    if not isinstance(doc_id, str) or not doc_id:
        raise ValueError("doc_id must be a non-empty string")
    return doc_id


def _check_train_vectors(calc: DistanceCalculator, vectors) -> List[List[float]]:
    """Non-empty, non-ragged, finite; no zero vectors under COSINE."""
    if isinstance(vectors, (str, bytes, bytearray, dict)) or \
            not hasattr(vectors, '__iter__'):
        raise ValueError("Training vectors must be a list of vectors")
    out: List[List[float]] = []
    for v in vectors:
        out.append(calc.check(v, "Training vector", len(out[0]) if out else None))
    if not out:
        raise ValueError("Need vectors to train")
    return out


def _nearest(calc: DistanceCalculator, v: List[float], centroids) -> int:
    fn = calc._distance_fn
    best, best_d = 0, fn(v, centroids[0])
    for i in range(1, len(centroids)):
        d = fn(v, centroids[i])
        if d < best_d:
            best, best_d = i, d
    return best


@dataclass
class IVFEntry:
    """Entry in IVF list."""
    doc_id: str
    vector: List[float]
    code: Optional[bytes] = None  # Quantized residual


class IVFIndex(IIVFIndex):
    """
    Inverted File Index for large-scale vector search.

    Partitions the vector space using k-means centroids.
    Search only probes nearby partitions for efficiency.
    """

    def __init__(
        self,
        config: Optional[IVFConfig] = None,
        metric: DistanceMetric = DistanceMetric.EUCLIDEAN
    ):
        """
        Initialize IVF Index.

        Args:
            config: IVF configuration
            metric: Distance metric
        """
        self._config = _check_ivf_config(config if config is not None else IVFConfig())
        self._metric = metric
        self._calc = DistanceCalculator(metric)

        # Partition centroids
        self._centroids: List[List[float]] = []

        # Inverted lists: partition_id -> entries
        self._lists: Dict[int, List[IVFEntry]] = {}

        # Document index for removal
        self._doc_index: Dict[str, int] = {}  # doc_id -> partition_id

        self._dimension = 0
        self._trained = False
        self._lock = threading.RLock()

    @property
    def is_trained(self) -> bool:
        """Check if index is trained."""
        return self._trained

    def train(
        self,
        vectors: List[List[float]],
        max_iterations: int = 20
    ) -> None:
        """
        Train partition centroids using k-means.

        Args:
            vectors: Training vectors
            max_iterations: Max k-means iterations

        Re-training keeps every indexed entry: they are re-assigned to the
        new partitions (AUD24-VEC-10).  A new dimension is refused while
        entries exist.

        Raises:
            ValueError: empty/ragged/non-finite input, zero vector under
                COSINE, bad max_iterations, dimension change with entries.
        """
        vectors = _check_train_vectors(self._calc, vectors)
        validate_int(max_iterations, "max_iterations", 1, MAX_TRAIN_ITERATIONS)

        with self._lock:
            if self._doc_index and len(vectors[0]) != self._dimension:
                raise ValueError(
                    "Training vector dimension differs from the indexed vectors")
            old_entries = [e for lst in self._lists.values() for e in lst]
            self._dimension = len(vectors[0])
            n_partitions = min(self._config.num_partitions, len(vectors))

            # Use sample if too many vectors
            if len(vectors) > self._config.train_size:
                train_vectors = random.sample(vectors, self._config.train_size)
            else:
                train_vectors = vectors

            # Run k-means
            self._centroids = self._kmeans(
                train_vectors,
                n_partitions,
                max_iterations
            )

            # Initialize inverted lists and re-assign existing entries
            self._lists = {i: [] for i in range(len(self._centroids))}
            self._doc_index = {}
            for entry in old_entries:
                partition = _nearest(self._calc, entry.vector, self._centroids)
                self._lists[partition].append(entry)
                self._doc_index[entry.doc_id] = partition

            self._trained = True

    def _kmeans(
        self,
        vectors: List[List[float]],
        k: int,
        max_iterations: int
    ) -> List[List[float]]:
        """Run k-means clustering."""
        if len(vectors) <= k:
            return [v[:] for v in vectors]

        # Initialize with random vectors
        indices = random.sample(range(len(vectors)), k)
        centroids = [vectors[i][:] for i in indices]

        for _ in range(max_iterations):
            # Assign vectors to nearest centroid
            assignments: Dict[int, List[List[float]]] = {i: [] for i in range(k)}

            for v in vectors:
                assignments[_nearest(self._calc, v, centroids)].append(v)

            # Update centroids
            new_centroids = []
            for i in range(k):
                if assignments[i]:
                    new_centroids.append(compute_centroid(assignments[i]))
                else:
                    new_centroids.append(centroids[i])

            # Check convergence
            converged = all(
                self._calc._distance_fn(old, new) < 1e-6
                for old, new in zip(centroids, new_centroids)
            )

            centroids = new_centroids

            if converged:
                break

        return centroids

    def add(self, doc_id: str, vector: List[float]) -> None:
        """
        Add vector to index.

        Args:
            doc_id: Document identifier
            vector: Vector to add
        """
        if not self._trained:
            raise RuntimeError("Index not trained")

        _check_doc_id(doc_id)
        vector = self._calc.check(vector, "Vector", self._dimension)
        with self._lock:
            if doc_id in self._doc_index:
                self.remove(doc_id)
            partition = _nearest(self._calc, vector, self._centroids)

            # Add to inverted list
            entry = IVFEntry(doc_id=doc_id, vector=vector)
            self._lists[partition].append(entry)
            self._doc_index[doc_id] = partition

    def search(
        self,
        query: List[float],
        k: int = 10,
        num_probes: Optional[int] = None
    ) -> List[SearchResult]:
        """
        Search for nearest neighbors.

        Args:
            query: Query vector
            k: Number of neighbors to return
            num_probes: Number of partitions to search (default: config value)

        Returns:
            List of search results sorted by distance
        """
        if not self._trained:
            raise RuntimeError("Index not trained")

        if num_probes is None:
            num_probes = self._config.num_probes
        validate_int(num_probes, "num_probes", 1, MAX_PARTITIONS)
        query = self._calc.check(query, "Query vector", self._dimension)
        validate_k(k)

        with self._lock:
            # Find nearest partitions
            centroid_distances = [self._calc._distance_fn(query, c) for c in self._centroids]
            nearest_partitions = heapq.nsmallest(
                num_probes,
                range(len(self._centroids)),
                key=lambda i: centroid_distances[i]
            )

            # Search in selected partitions
            candidates = []

            fn = self._calc._distance_fn
            for partition in nearest_partitions:
                for entry in self._lists[partition]:
                    distance = fn(query, entry.vector)
                    candidates.append(SearchResult(
                        doc_id=entry.doc_id,
                        distance=distance,
                        vector=entry.vector[:]
                    ))

            # Return top k
            candidates.sort(key=lambda r: r.distance)
            return candidates[:k]

    def remove(self, doc_id: str) -> bool:
        """
        Remove vector from index.

        Args:
            doc_id: Document to remove

        Returns:
            True if removed
        """
        with self._lock:
            if doc_id not in self._doc_index:
                return False

            partition = self._doc_index[doc_id]
            self._lists[partition] = [
                e for e in self._lists[partition]
                if e.doc_id != doc_id
            ]
            del self._doc_index[doc_id]

            return True

    def get_stats(self) -> Dict:
        """Get index statistics."""
        with self._lock:
            list_sizes = [len(self._lists[i]) for i in range(len(self._centroids))]

            return {
                'trained': self._trained,
                'num_partitions': len(self._centroids),
                'num_vectors': sum(list_sizes),
                'dimension': self._dimension,
                'avg_list_size': sum(list_sizes) / len(list_sizes) if list_sizes else 0,
                'min_list_size': min(list_sizes) if list_sizes else 0,
                'max_list_size': max(list_sizes) if list_sizes else 0,
                'num_probes': self._config.num_probes
            }


class IVFPQIndex(IIVFIndex):
    """
    IVF index with Product Quantization for memory efficiency.

    Combines IVF partitioning with PQ compression for scalable search.
    """

    def __init__(
        self,
        ivf_config: Optional[IVFConfig] = None,
        pq_config: Optional[QuantizationConfig] = None,
        metric: DistanceMetric = DistanceMetric.EUCLIDEAN
    ):
        """
        Initialize IVF-PQ Index.

        Args:
            ivf_config: IVF configuration
            pq_config: Product quantization configuration
            metric: Distance metric
        """
        self._ivf_config = _check_ivf_config(
            ivf_config if ivf_config is not None else IVFConfig())
        self._pq_config = pq_config if pq_config is not None else QuantizationConfig()
        ProductQuantizer(self._pq_config)  # validates pq_config up front
        self._metric = metric
        self._calc = DistanceCalculator(metric)

        # Partition centroids
        self._centroids: List[List[float]] = []

        # Product quantizer for residuals
        self._pq: Optional[ProductQuantizer] = None

        # Inverted lists with quantized residuals
        self._lists: Dict[int, List[Tuple[str, bytes]]] = {}  # partition -> [(doc_id, code)]

        # Original vectors for exact reranking (optional)
        self._vectors: Dict[str, List[float]] = {}

        self._doc_index: Dict[str, int] = {}
        self._dimension = 0
        self._trained = False
        self._lock = threading.RLock()

    def train(
        self,
        vectors: List[List[float]],
        max_iterations: int = 20
    ) -> None:
        """
        Train IVF partitions and PQ codebook.

        Args:
            vectors: Training vectors
            max_iterations: Max iterations for clustering

        Re-training keeps every indexed entry (AUD24-VEC-10): it is
        re-assigned and re-encoded from its stored original when one was
        kept (``store_original=True``), else from its reconstruction under
        the old model (old centroid + decoded residual; lossy).

        Raises:
            ValueError: as ``IVFIndex.train``.
        """
        vectors = _check_train_vectors(self._calc, vectors)
        validate_int(max_iterations, "max_iterations", 1, MAX_TRAIN_ITERATIONS)

        with self._lock:
            if self._doc_index and len(vectors[0]) != self._dimension:
                raise ValueError(
                    "Training vector dimension differs from the indexed vectors")
            old: List[Tuple[str, List[float]]] = []
            for partition, lst in self._lists.items():
                for doc_id, code in lst:
                    vec = self._vectors.get(doc_id)
                    if vec is None:
                        centroid = self._centroids[partition]
                        vec = [a + b for a, b in zip(centroid, self._pq.decode(code))]
                    old.append((doc_id, vec))
            self._dimension = len(vectors[0])

            # Use sample if too many vectors
            if len(vectors) > self._ivf_config.train_size:
                train_vectors = random.sample(vectors, self._ivf_config.train_size)
            else:
                train_vectors = vectors

            # Train IVF centroids
            n_partitions = min(self._ivf_config.num_partitions, len(train_vectors))
            self._centroids = self._kmeans(
                train_vectors,
                n_partitions,
                max_iterations
            )

            # Compute residuals for PQ training
            residuals = []
            for v in train_vectors:
                centroid = self._centroids[_nearest(self._calc, v, self._centroids)]
                residual = [a - b for a, b in zip(v, centroid)]
                residuals.append(residual)

            # Train PQ on residuals
            self._pq = ProductQuantizer(self._pq_config)
            self._pq.train(residuals)

            # Initialize inverted lists and re-encode existing entries
            self._lists = {i: [] for i in range(len(self._centroids))}
            self._doc_index = {}
            for doc_id, vec in old:
                partition = _nearest(self._calc, vec, self._centroids)
                centroid = self._centroids[partition]
                code = self._pq.encode([a - b for a, b in zip(vec, centroid)])
                self._lists[partition].append((doc_id, code))
                self._doc_index[doc_id] = partition

            self._trained = True

    def _kmeans(
        self,
        vectors: List[List[float]],
        k: int,
        max_iterations: int
    ) -> List[List[float]]:
        """Run k-means clustering."""
        if len(vectors) <= k:
            return [v[:] for v in vectors]

        indices = random.sample(range(len(vectors)), k)
        centroids = [vectors[i][:] for i in indices]

        for _ in range(max_iterations):
            assignments: Dict[int, List[List[float]]] = {i: [] for i in range(k)}

            for v in vectors:
                assignments[_nearest(self._calc, v, centroids)].append(v)

            new_centroids = []
            for i in range(k):
                if assignments[i]:
                    new_centroids.append(compute_centroid(assignments[i]))
                else:
                    new_centroids.append(centroids[i])

            converged = all(
                self._calc._distance_fn(old, new) < 1e-6
                for old, new in zip(centroids, new_centroids)
            )

            centroids = new_centroids

            if converged:
                break

        return centroids

    def add(
        self,
        doc_id: str,
        vector: List[float],
        store_original: bool = False
    ) -> None:
        """
        Add vector to index.

        Args:
            doc_id: Document identifier
            vector: Vector to add
            store_original: Store original for exact reranking
        """
        if not self._trained:
            raise RuntimeError("Index not trained")

        _check_doc_id(doc_id)
        vector = self._calc.check(vector, "Vector", self._dimension)
        with self._lock:
            if doc_id in self._doc_index:
                self.remove(doc_id)
            partition = _nearest(self._calc, vector, self._centroids)

            # Compute residual
            centroid = self._centroids[partition]
            residual = [a - b for a, b in zip(vector, centroid)]

            # Encode residual
            code = self._pq.encode(residual)

            # Add to inverted list
            self._lists[partition].append((doc_id, code))
            self._doc_index[doc_id] = partition

            if store_original:
                self._vectors[doc_id] = vector

    def search(
        self,
        query: List[float],
        k: int = 10,
        num_probes: Optional[int] = None,
        rerank_top: Optional[int] = None
    ) -> List[SearchResult]:
        """
        Search for nearest neighbors.

        Args:
            query: Query vector
            k: Number of results
            num_probes: Partitions to search
            rerank_top: Number to rerank with exact distances (if originals stored)

        Returns:
            Search results sorted by distance
        """
        if not self._trained:
            raise RuntimeError("Index not trained")

        if num_probes is None:
            num_probes = self._ivf_config.num_probes
        validate_int(num_probes, "num_probes", 1, MAX_PARTITIONS)
        query = self._calc.check(query, "Query vector", self._dimension)
        validate_k(k)
        validate_optional_k(rerank_top, "rerank_top")

        with self._lock:
            # Find nearest partitions
            centroid_distances = [self._calc._distance_fn(query, c) for c in self._centroids]
            ordered_partitions = sorted(
                range(len(self._centroids)),
                key=lambda i: centroid_distances[i]
            )
            want = max(k, rerank_top or 0)

            # Search with asymmetric distance. Probe at least num_probes
            # lists, and keep probing (eventually scanning every list) until
            # there are enough candidates to return min(k, n) results.
            candidates = []

            for probed, partition in enumerate(ordered_partitions):
                if probed >= num_probes and len(candidates) >= want:
                    break
                centroid = self._centroids[partition]
                # Query residual for this partition
                query_residual = [a - b for a, b in zip(query, centroid)]

                for doc_id, code in self._lists[partition]:
                    distance = self._pq.asymmetric_distance(query_residual, code)
                    candidates.append((doc_id, distance))

            # Sort by approximate distance
            candidates.sort(key=lambda x: x[1])

            # Optionally rerank with exact distances
            if rerank_top and self._vectors:
                rerank_candidates = candidates[:max(rerank_top, k)]
                reranked = []

                for doc_id, _ in rerank_candidates:
                    if doc_id in self._vectors:
                        exact_dist = self._calc._distance_fn(query, self._vectors[doc_id])
                        reranked.append(SearchResult(
                            doc_id=doc_id,
                            distance=exact_dist,
                            vector=self._vectors[doc_id][:]
                        ))

                reranked.sort(key=lambda r: r.distance)
                return reranked[:k]

            # Return approximate results
            return [
                SearchResult(doc_id=doc_id, distance=distance)
                for doc_id, distance in candidates[:k]
            ]

    def remove(self, doc_id: str) -> bool:
        """Remove vector from index."""
        with self._lock:
            if doc_id not in self._doc_index:
                return False

            partition = self._doc_index[doc_id]
            self._lists[partition] = [
                (did, code) for did, code in self._lists[partition]
                if did != doc_id
            ]
            del self._doc_index[doc_id]

            if doc_id in self._vectors:
                del self._vectors[doc_id]

            return True

    def get_stats(self) -> Dict:
        """Get index statistics."""
        with self._lock:
            list_sizes = [len(self._lists[i]) for i in range(len(self._centroids))]
            total_vectors = sum(list_sizes)

            return {
                'trained': self._trained,
                'num_partitions': len(self._centroids),
                'num_vectors': total_vectors,
                'dimension': self._dimension,
                'compression_ratio': self._pq.get_compression_ratio() if self._pq else 1.0,
                'stored_originals': len(self._vectors),
                'avg_list_size': sum(list_sizes) / len(list_sizes) if list_sizes else 0,
            }
