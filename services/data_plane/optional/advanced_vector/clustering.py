"""
Vector Clustering - Phase 22

K-means and hierarchical clustering for vector data.
"""

from dataclasses import dataclass, field
from typing import List, Dict, Optional, Tuple
import random
import math

from .interface import IVectorCluster, ClusterInfo, DistanceMetric
from .distance import DistanceCalculator, compute_centroid, compute_variance
from .validation import validate_int, validate_finite_number

MAX_ITERATIONS = 100_000
MAX_N_INIT = 1_000


class KMeansClustering(IVectorCluster):
    """
    K-Means clustering for vectors.

    Standard Lloyd's algorithm with k-means++ initialization.
    """

    def __init__(
        self,
        metric: DistanceMetric = DistanceMetric.EUCLIDEAN,
        max_iterations: int = 100,
        tolerance: float = 1e-4,
        n_init: int = 3
    ):
        """
        Initialize K-Means clustering.

        Args:
            metric: Distance metric
            max_iterations: Max iterations per run
            tolerance: Convergence tolerance
            n_init: Number of initializations (best result kept)

        Raises:
            ValueError: bad metric, max_iterations / n_init not an int in
                1..cap, tolerance not a finite number >= 0 (AUD24-VEC-2).
        """
        self._metric = metric
        self._calc = DistanceCalculator(metric)
        self._max_iterations = validate_int(max_iterations, "max_iterations", 1, MAX_ITERATIONS)
        self._tolerance = validate_finite_number(tolerance, "tolerance", lo=0.0)
        self._n_init = validate_int(n_init, "n_init", 1, MAX_N_INIT)

        self._centroids: List[List[float]] = []
        self._labels: List[int] = []
        self._inertia = float('inf')
        self._fitted = False

    def fit(
        self,
        vectors: List[List[float]],
        n_clusters: int
    ) -> List[int]:
        """
        Cluster vectors using K-Means.

        Args:
            vectors: Vectors to cluster
            n_clusters: Number of clusters

        Returns:
            Cluster assignments (0 to n_clusters-1)

        Raises:
            ValueError: empty or ragged input, NaN/inf, an all-zero vector
                under COSINE, or ``n_clusters`` not an int in
                1..len(vectors) (AUD24-VEC-2; it used to be clamped).
        """
        vectors = _check_fit_input(self._calc, vectors, n_clusters)

        best_centroids = None
        best_labels = None
        best_inertia = float('inf')

        # Run multiple times, keep best
        for _ in range(self._n_init):
            centroids, labels, inertia = self._fit_once(vectors, n_clusters)

            if inertia < best_inertia:
                best_centroids = centroids
                best_labels = labels
                best_inertia = inertia

        self._centroids = best_centroids
        self._labels = best_labels
        self._inertia = best_inertia
        self._fitted = True

        return self._labels

    def _fit_once(
        self,
        vectors: List[List[float]],
        n_clusters: int
    ) -> Tuple[List[List[float]], List[int], float]:
        """Single K-Means run."""
        # K-means++ initialization
        centroids = self._kmeans_plus_plus_init(vectors, n_clusters)

        labels = [-1] * len(vectors)
        dist = self._calc._distance_fn

        for iteration in range(self._max_iterations):
            # Assign vectors to nearest centroid
            new_labels = [_nearest(dist, v, centroids) for v in vectors]

            # Check convergence
            if new_labels == labels:
                break

            labels = new_labels

            # Update centroids
            new_centroids = []
            for k in range(n_clusters):
                cluster_vectors = [
                    vectors[i] for i in range(len(vectors))
                    if labels[i] == k
                ]

                if cluster_vectors:
                    new_centroids.append(compute_centroid(cluster_vectors))
                else:
                    # Empty cluster, keep old centroid
                    new_centroids.append(centroids[k])

            # Check centroid movement
            total_movement = sum(
                dist(old, new)
                for old, new in zip(centroids, new_centroids)
            )

            centroids = new_centroids

            if total_movement < self._tolerance:
                break

        # Final assignment against the final centroids (labels must agree
        # with the centroids returned, also when max_iterations ran out).
        labels = [_nearest(dist, v, centroids) for v in vectors]

        # Calculate inertia (sum of squared distances to centroids)
        inertia = 0.0
        for i, v in enumerate(vectors):
            d = dist(v, centroids[labels[i]])
            inertia += d * d

        return centroids, labels, inertia

    def _kmeans_plus_plus_init(
        self,
        vectors: List[List[float]],
        n_clusters: int
    ) -> List[List[float]]:
        """K-means++ initialization for better starting centroids."""
        centroids = []

        # First centroid: random
        first_idx = random.randint(0, len(vectors) - 1)
        centroids.append(vectors[first_idx][:])

        # Remaining centroids: weighted by squared distance
        for _ in range(1, n_clusters):
            distances = []
            for v in vectors:
                min_dist = min(
                    self._calc._distance_fn(v, c) for c in centroids
                )
                distances.append(min_dist * min_dist)

            total = sum(distances)
            if total == 0 or not math.isfinite(total):
                # All vectors are at existing centroids
                idx = random.randint(0, len(vectors) - 1)
            else:
                # Weighted random selection
                probs = [d / total for d in distances]
                r = random.random()
                cumsum = 0
                idx = 0
                for i, p in enumerate(probs):
                    cumsum += p
                    if r <= cumsum:
                        idx = i
                        break

            centroids.append(vectors[idx][:])

        return centroids

    def predict(self, vectors: List[List[float]]) -> List[int]:
        """Predict cluster assignments for new vectors."""
        if not self._fitted:
            raise RuntimeError("Model not fitted")

        dim = len(self._centroids[0])
        checked = _check_vectors_for(self._calc, vectors, dim)
        dist = self._calc._distance_fn
        return [_nearest(dist, v, self._centroids) for v in checked]

    def get_centroids(self) -> List[List[float]]:
        """Get cluster centroids (copies)."""
        return [c[:] for c in self._centroids]

    def get_cluster_info(self, vectors: List[List[float]]) -> List[ClusterInfo]:
        """
        Get detailed cluster information.

        Args:
            vectors: Original vectors (needed for member info)

        Returns:
            List of ClusterInfo for each cluster
        """
        if not self._fitted:
            raise RuntimeError("Model not fitted")

        clusters = []
        for k, centroid in enumerate(self._centroids):
            member_indices = [
                i for i, label in enumerate(self._labels)
                if label == k
            ]

            clusters.append(ClusterInfo(
                cluster_id=k,
                centroid=centroid,
                member_count=len(member_indices),
                member_ids=[str(i) for i in member_indices]
            ))

        return clusters

    @property
    def inertia(self) -> float:
        """Sum of squared distances to nearest centroid."""
        return self._inertia

    def get_stats(self) -> Dict:
        """Get clustering statistics."""
        return {
            'fitted': self._fitted,
            'n_clusters': len(self._centroids),
            'inertia': self._inertia,
            'cluster_sizes': [
                sum(1 for l in self._labels if l == k)
                for k in range(len(self._centroids))
            ] if self._fitted else []
        }


class MiniBatchKMeans(IVectorCluster):
    """
    Mini-batch K-Means for large datasets.

    More efficient than standard K-Means for large datasets.
    """

    def __init__(
        self,
        metric: DistanceMetric = DistanceMetric.EUCLIDEAN,
        batch_size: int = 100,
        max_iterations: int = 100,
        tolerance: float = 1e-4
    ):
        """
        Initialize Mini-batch K-Means.

        Args:
            metric: Distance metric
            batch_size: Size of mini-batches
            max_iterations: Max iterations
            tolerance: Convergence tolerance

        Raises:
            ValueError: bad metric, batch_size / max_iterations not a
                positive int, tolerance not finite >= 0 (AUD24-VEC-2).
        """
        self._metric = metric
        self._calc = DistanceCalculator(metric)
        self._batch_size = validate_int(batch_size, "batch_size", 1)
        self._max_iterations = validate_int(max_iterations, "max_iterations", 1, MAX_ITERATIONS)
        self._tolerance = validate_finite_number(tolerance, "tolerance", lo=0.0)

        self._centroids: List[List[float]] = []
        self._counts: List[int] = []  # Per-centroid update counts
        self._fitted = False

    def fit(
        self,
        vectors: List[List[float]],
        n_clusters: int
    ) -> List[int]:
        """
        Cluster vectors using Mini-batch K-Means.

        Args:
            vectors: Vectors to cluster
            n_clusters: Number of clusters

        Returns:
            Cluster assignments

        Raises:
            ValueError: as ``KMeansClustering.fit``.
        """
        vectors = _check_fit_input(self._calc, vectors, n_clusters)

        # Initialize centroids randomly
        indices = random.sample(range(len(vectors)), n_clusters)
        self._centroids = [vectors[i][:] for i in indices]
        self._counts = [0] * n_clusters

        dim = len(vectors[0])

        for iteration in range(self._max_iterations):
            # Sample mini-batch
            batch_size = min(self._batch_size, len(vectors))
            batch_indices = random.sample(range(len(vectors)), batch_size)
            batch = [vectors[i] for i in batch_indices]

            # Assign batch to nearest centroids
            dist = self._calc._distance_fn
            assignments = [_nearest(dist, v, self._centroids) for v in batch]

            # Update centroids using learning rate
            prev_centroids = [c[:] for c in self._centroids]

            for i, v in enumerate(batch):
                k = assignments[i]
                self._counts[k] += 1
                eta = 1.0 / self._counts[k]

                # Gradient step
                for d in range(dim):
                    self._centroids[k][d] = (
                        (1 - eta) * self._centroids[k][d] +
                        eta * v[d]
                    )

            # Check convergence
            total_movement = sum(
                dist(prev, curr)
                for prev, curr in zip(prev_centroids, self._centroids)
            )

            if total_movement < self._tolerance:
                break

        self._fitted = True

        # Return labels for all vectors
        return self.predict(vectors)

    def predict(self, vectors: List[List[float]]) -> List[int]:
        """Predict cluster assignments."""
        if not self._fitted:
            raise RuntimeError("Model not fitted")

        dim = len(self._centroids[0])
        checked = _check_vectors_for(self._calc, vectors, dim)
        dist = self._calc._distance_fn
        return [_nearest(dist, v, self._centroids) for v in checked]

    def get_centroids(self) -> List[List[float]]:
        """Get cluster centroids (copies)."""
        return [c[:] for c in self._centroids]


def _nearest(dist, v: List[float], centroids: List[List[float]]) -> int:
    """Index of the nearest centroid (first one on ties)."""
    best = 0
    best_d = dist(v, centroids[0])
    for i in range(1, len(centroids)):
        d = dist(v, centroids[i])
        if d < best_d:
            best, best_d = i, d
    return best


def _check_vectors_for(calc: DistanceCalculator, vectors, dim=None) -> List[List[float]]:
    """Validate a non-empty, non-ragged batch for ``calc``'s metric."""
    if isinstance(vectors, (str, bytes, bytearray, dict)) or \
            not hasattr(vectors, '__iter__'):
        raise ValueError("Vectors must be a list of vectors")
    out: List[List[float]] = []
    for v in vectors:
        out.append(calc.check(v, "Vector", dim if dim is not None
                              else (len(out[0]) if out else None)))
    if not out:
        raise ValueError("Vectors must not be empty")
    return out


def _check_fit_input(calc: DistanceCalculator, vectors, n_clusters) -> List[List[float]]:
    """Shared k-means fit validation (AUD24-VEC-2)."""
    checked = _check_vectors_for(calc, vectors)
    validate_int(n_clusters, "n_clusters", 1)
    if n_clusters > len(checked):
        raise ValueError(
            f"n_clusters ({n_clusters}) exceeds the number of vectors ({len(checked)})")
    return checked


def find_optimal_clusters(
    vectors: List[List[float]],
    min_clusters: int = 2,
    max_clusters: int = 10,
    method: str = 'elbow'
) -> int:
    """
    Find optimal number of clusters using elbow or silhouette method.

    Args:
        vectors: Vectors to cluster
        min_clusters: Minimum clusters to try
        max_clusters: Maximum clusters to try
        method: 'elbow' or 'silhouette'

    Returns:
        Optimal number of clusters

    Raises:
        ValueError: bad bounds or method; ``max_clusters`` is capped at
            the number of vectors.
    """
    validate_int(min_clusters, "min_clusters", 1)
    validate_int(max_clusters, "max_clusters", 1)
    if method not in ('elbow', 'silhouette'):
        raise ValueError("method must be 'elbow' or 'silhouette'")
    if not isinstance(vectors, list) or not vectors:
        raise ValueError("Vectors must be a non-empty list of vectors")
    max_clusters = min(max_clusters, len(vectors))
    if min_clusters > max_clusters:
        raise ValueError("min_clusters exceeds max_clusters (or the number of vectors)")
    if method == 'elbow':
        inertias = []

        for k in range(min_clusters, max_clusters + 1):
            kmeans = KMeansClustering(n_init=1)
            kmeans.fit(vectors, k)
            inertias.append(kmeans.inertia)

        # Find elbow (maximum second derivative)
        if len(inertias) < 3:
            return min_clusters

        second_derivatives = []
        for i in range(1, len(inertias) - 1):
            d2 = inertias[i - 1] - 2 * inertias[i] + inertias[i + 1]
            second_derivatives.append(d2)

        elbow_idx = max(range(len(second_derivatives)),
                       key=lambda i: second_derivatives[i])

        return min_clusters + elbow_idx + 1

    else:  # silhouette
        calc = DistanceCalculator(DistanceMetric.EUCLIDEAN)
        best_k = min_clusters
        best_score = float('-inf')

        for k in range(min_clusters, max_clusters + 1):
            kmeans = KMeansClustering(n_init=1)
            labels = kmeans.fit(vectors, k)

            # Calculate silhouette score
            score = _silhouette_score(vectors, labels, calc)

            if score > best_score:
                best_score = score
                best_k = k

        return best_k


def _silhouette_score(
    vectors: List[List[float]],
    labels: List[int],
    calc: DistanceCalculator
) -> float:
    """Calculate average silhouette score."""
    n = len(vectors)
    if n <= 1:
        return 0.0

    # Group vectors by cluster
    clusters: Dict[int, List[int]] = {}
    for i, label in enumerate(labels):
        if label not in clusters:
            clusters[label] = []
        clusters[label].append(i)

    if len(clusters) <= 1:
        return 0.0

    silhouettes = []

    for i in range(n):
        label = labels[i]

        # a(i): mean distance to same-cluster points
        same_cluster = clusters[label]
        if len(same_cluster) <= 1:
            a = 0.0
        else:
            a = sum(
                calc.distance(vectors[i], vectors[j])
                for j in same_cluster if j != i
            ) / (len(same_cluster) - 1)

        # b(i): min mean distance to other clusters
        b = float('inf')
        for other_label, other_indices in clusters.items():
            if other_label == label:
                continue
            if not other_indices:
                continue

            mean_dist = sum(
                calc.distance(vectors[i], vectors[j])
                for j in other_indices
            ) / len(other_indices)

            b = min(b, mean_dist)

        if b == float('inf'):
            b = 0.0

        # Silhouette
        s = (b - a) / max(a, b) if max(a, b) > 0 else 0.0
        silhouettes.append(s)

    return sum(silhouettes) / len(silhouettes)
