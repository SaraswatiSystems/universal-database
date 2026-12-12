"""
Distance Calculators - Phase 22

Multiple distance metrics with optimized batch calculations.
"""

from typing import List, Optional
import math

from .interface import (
    IDistanceCalculator, DistanceMetric,
    euclidean_distance, cosine_distance, dot_product_distance,
    manhattan_distance, hamming_distance, jaccard_distance
)
from .validation import check_vector, check_vectors, max_abs

_SEQ_TYPES = (list, tuple)
_FLOAT_ONLY = {float}


def _sumprod(a, b) -> float:
    """Sum of products (C-level ``math.sumprod`` on 3.12+)."""
    return sum(x * y for x, y in zip(a, b))


if hasattr(math, 'sumprod'):
    _sumprod = math.sumprod  # noqa: F811


_NAN_PROPAGATING = frozenset({DistanceMetric.EUCLIDEAN, DistanceMetric.COSINE,
                              DistanceMetric.DOT_PRODUCT, DistanceMetric.MANHATTAN})


class DistanceCalculator(IDistanceCalculator):
    """
    General-purpose distance calculator.

    Supports multiple distance metrics with batch optimization.

    ``distance`` / ``batch_distance`` validate their input (AUD24-VEC-2):
    every vector must be a non-empty list of finite numbers of the same
    dimension, and COSINE refuses an all-zero vector (its direction is
    undefined).  A violation raises ``ValueError``; a result outside the
    float range (e.g. a DOT_PRODUCT of 1e200-scale vectors) raises
    ``ValueError`` rather than returning inf/nan.  The math is
    overflow-safe: vectors are scaled by their max-abs component when
    the naive sums would overflow or underflow (AUD24-VEC-3, this half).

    Internal hot loops (k-means, IVF) call ``_distance_fn`` directly on
    vectors they have already validated.
    """

    def __init__(self, metric: DistanceMetric = DistanceMetric.EUCLIDEAN):
        if not isinstance(metric, DistanceMetric):
            raise ValueError(
                "metric must be a DistanceMetric "
                f"({', '.join(m.name for m in DistanceMetric)})")
        self._metric = metric
        self._distance_fn = self._get_distance_fn()

    def _get_distance_fn(self):
        """Get appropriate distance function."""
        return {
            DistanceMetric.EUCLIDEAN: self._euclidean,
            DistanceMetric.COSINE: self._cosine,
            DistanceMetric.DOT_PRODUCT: self._dot_product,
            DistanceMetric.MANHATTAN: self._manhattan,
            DistanceMetric.HAMMING: self._hamming,
            DistanceMetric.JACCARD: self._jaccard,
        }[self._metric]

    def check(self, vector: List[float], what: str = "Vector",
              dimension: Optional[int] = None) -> List[float]:
        """Validate ``vector`` for this metric; return a float copy."""
        vec = check_vector(vector, what, dimension)
        if self._metric is DistanceMetric.COSINE and not any(vec):
            raise ValueError(f"{what} is all zeros; cosine distance is undefined")
        return vec

    def _finish(self, d: float) -> float:
        if not math.isfinite(d):
            raise ValueError("Distance is outside the float range")
        return d

    def distance(self, v1: List[float], v2: List[float]) -> float:
        """Calculate distance between two vectors (validated)."""
        a = self.check(v1, "First vector")
        b = self.check(v2, "Second vector", len(a))
        return self._finish(self._distance_fn(a, b))

    def batch_distance(
        self,
        query: List[float],
        vectors: List[List[float]]
    ) -> List[float]:
        """Calculate distances from query to multiple vectors (validated)."""
        q = self.check(query, "Query vector")
        if isinstance(vectors, (str, bytes, bytearray, dict)) or \
                not hasattr(vectors, '__iter__'):
            raise ValueError("Vectors must be a list of vectors")
        # AUD24-VEC-2 perf: an all-float list/tuple of the right length is
        # used as is; a non-finite component always makes the distance
        # non-finite (nan/inf propagate), so only then is the full check run
        # (it raises, or the distance genuinely overflowed).  Anything else
        # takes the full validation first.
        n = len(q)
        fn = self._distance_fn
        cosine = self._metric is DistanceMetric.COSINE
        # Only metrics where a non-finite component always yields a
        # non-finite distance may skip the per-vector check (HAMMING and
        # JACCARD return finite values for nan/inf input).
        fast = self._metric in _NAN_PROPAGATING
        out: List[float] = []
        append = out.append
        for v in vectors:
            if fast and type(v) in _SEQ_TYPES and len(v) == n and \
                    set(map(type, v)) == _FLOAT_ONLY and \
                    (not cosine or any(v)):
                d = fn(q, v)
                if d - d != 0.0:  # nan or inf
                    self.check(v, "Vector", n)
                    d = self._finish(d)
                append(d)
            else:
                append(self._finish(fn(q, self.check(v, "Vector", n))))
        return out

    @staticmethod
    def _euclidean(v1: List[float], v2: List[float]) -> float:
        """L2 distance (overflow/underflow safe)."""
        d = math.dist(v1, v2)
        if math.isfinite(d):
            return d
        m = max(max_abs(v1), max_abs(v2))
        if m == 0.0 or not math.isfinite(m):
            return d
        return math.dist([a / m for a in v1], [b / m for b in v2]) * m

    @staticmethod
    def _cosine(v1: List[float], v2: List[float]) -> float:
        """Cosine distance in [0, 2] (scale-invariant, overflow safe).

        Unvalidated callers get 1.0 for an all-zero vector.
        """
        if len(v1) == len(v2):
            dot = _sumprod(v1, v2)
            norm1_sq = _sumprod(v1, v1)
            norm2_sq = _sumprod(v2, v2)
        else:  # unvalidated caller: zip truncation as before
            dot = 0.0
            norm1_sq = 0.0
            norm2_sq = 0.0
            for a, b in zip(v1, v2):
                dot += a * b
                norm1_sq += a * a
                norm2_sq += b * b
        if not (1e-280 < norm1_sq < 1e280 and 1e-280 < norm2_sq < 1e280
                and math.isfinite(dot)):
            # Rescale: cosine is invariant to positive scaling.
            m1 = max_abs(v1)
            m2 = max_abs(v2)
            if m1 == 0.0 or m2 == 0.0:
                return 1.0
            s1 = [a / m1 for a in v1]
            s2 = [b / m2 for b in v2]
            dot = sum(a * b for a, b in zip(s1, s2))
            norm1_sq = sum(a * a for a in s1)
            norm2_sq = sum(b * b for b in s2)
        similarity = dot / (math.sqrt(norm1_sq) * math.sqrt(norm2_sq))
        if similarity > 1.0:
            similarity = 1.0
        elif similarity < -1.0:
            similarity = -1.0
        return 1.0 - similarity

    @staticmethod
    def _dot_product(v1: List[float], v2: List[float]) -> float:
        """Negative dot product for MIPS (inf when the true value overflows)."""
        if len(v1) == len(v2):
            d = -_sumprod(v1, v2)
        else:  # unvalidated caller: zip truncation as before
            d = -sum(a * b for a, b in zip(v1, v2))
        if math.isfinite(d):
            return d
        m1 = max_abs(v1)
        m2 = max_abs(v2)
        if m1 == 0.0 or m2 == 0.0 or not (math.isfinite(m1) and math.isfinite(m2)):
            return d
        s = -sum((a / m1) * (b / m2) for a, b in zip(v1, v2))
        try:
            return s * m1 * m2
        except OverflowError:  # pragma: no cover - float mul gives inf
            return math.inf

    @staticmethod
    def _manhattan(v1: List[float], v2: List[float]) -> float:
        """L1 distance (inf only when the true value overflows)."""
        d = sum(abs(a - b) for a, b in zip(v1, v2))
        if math.isfinite(d):
            return d
        m = max(max_abs(v1), max_abs(v2))
        if m == 0.0 or not math.isfinite(m):
            return d
        return sum(abs(a / m - b / m) for a, b in zip(v1, v2)) * m

    @staticmethod
    def _hamming(v1: List[float], v2: List[float]) -> float:
        """Hamming distance for binary vectors."""
        return float(sum(1 for a, b in zip(v1, v2) if a != b))

    @staticmethod
    def _jaccard(v1: List[float], v2: List[float]) -> float:
        """Jaccard distance for sparse/set vectors."""
        s1 = set(i for i, v in enumerate(v1) if v > 0)
        s2 = set(i for i, v in enumerate(v2) if v > 0)

        intersection = len(s1 & s2)
        union = len(s1 | s2)

        if union == 0:
            return 0.0

        return 1.0 - (intersection / union)

    @property
    def metric(self) -> DistanceMetric:
        """Current distance metric."""
        return self._metric


class NormalizedDistanceCalculator(DistanceCalculator):
    """
    Distance calculator that normalizes vectors before comparison.

    Useful when vectors have varying magnitudes.
    """

    def __init__(self, metric: DistanceMetric = DistanceMetric.EUCLIDEAN):
        super().__init__(metric)

    @staticmethod
    def _normalize(v: List[float]) -> List[float]:
        """Normalize vector to unit length (overflow safe; zero stays zero)."""
        m = max_abs(v)
        if m == 0.0:
            return list(v)
        s = [x / m for x in v]
        norm = math.sqrt(sum(x * x for x in s))
        return [x / norm for x in s]

    def distance(self, v1: List[float], v2: List[float]) -> float:
        """Calculate distance between normalized vectors."""
        a = self.check(v1, "First vector")
        b = self.check(v2, "Second vector", len(a))
        return super().distance(self._normalize(a), self._normalize(b))

    def batch_distance(
        self,
        query: List[float],
        vectors: List[List[float]]
    ) -> List[float]:
        """Calculate normalized distances."""
        q = self.check(query, "Query vector")
        checked = check_vectors(vectors, "Vectors", len(q), allow_empty=True)
        return super().batch_distance(
            self._normalize(q), [self._normalize(v) for v in checked])


class WeightedDistanceCalculator(DistanceCalculator):
    """
    Distance calculator with dimension weights.

    Allows emphasizing certain dimensions over others.
    """

    def __init__(
        self,
        metric: DistanceMetric = DistanceMetric.EUCLIDEAN,
        weights: Optional[List[float]] = None
    ):
        super().__init__(metric)
        self._weights = None if weights is None else self._check_weights(weights)

    @staticmethod
    def _check_weights(weights: List[float]) -> List[float]:
        """Weights: non-empty list of finite numbers >= 0 (AUD24-VEC-11)."""
        w = check_vector(weights, "Weights")
        if any(x < 0 for x in w):
            raise ValueError("Weights must be non-negative")
        return w

    def set_weights(self, weights: List[float]) -> None:
        """Set dimension weights (validated; ``None`` clears them)."""
        self._weights = None if weights is None else self._check_weights(weights)

    def _apply_weights(self, v: List[float]) -> List[float]:
        """Apply weights to vector (length must equal the weights')."""
        if self._weights is None:
            return v
        if len(v) != len(self._weights):
            raise ValueError(
                f"Vector dimension mismatch: expected {len(self._weights)} "
                f"(weights), got {len(v)}")
        return [x * w for x, w in zip(v, self._weights)]

    def distance(self, v1: List[float], v2: List[float]) -> float:
        """Calculate weighted distance."""
        a = check_vector(v1, "First vector")
        b = check_vector(v2, "Second vector", len(a))
        return super().distance(
            self._apply_weights(a),
            self._apply_weights(b)
        )

    def batch_distance(
        self,
        query: List[float],
        vectors: List[List[float]]
    ) -> List[float]:
        """Calculate weighted distances."""
        q = check_vector(query, "Query vector")
        checked = check_vectors(vectors, "Vectors", len(q), allow_empty=True)
        return super().batch_distance(
            self._apply_weights(q), [self._apply_weights(v) for v in checked])


def compute_centroid(vectors: List[List[float]]) -> List[float]:
    """Compute centroid of vectors.

    Raises ValueError on ragged input (AUD24-VEC-11).  Values are not
    re-validated for finiteness here (callers validate once up front).
    """
    if not vectors:
        return []

    dim = len(vectors[0])
    for v in vectors:
        if len(v) != dim:
            raise ValueError(
                f"Vector dimension mismatch: expected {dim}, got {len(v)}")
    n = len(vectors)

    centroid = [0.0] * dim
    for v in vectors:
        for i in range(dim):
            centroid[i] += v[i]

    out = [c / n for c in centroid]
    if not all(math.isfinite(c) for c in out):
        # Sum overflowed: average of pre-divided values instead.
        out = [sum(v[i] / n for v in vectors) for i in range(dim)]
    return out


def find_nearest_centroid(
    vector: List[float],
    centroids: List[List[float]],
    metric: DistanceMetric = DistanceMetric.EUCLIDEAN
) -> int:
    """Find index of nearest centroid."""
    calc = DistanceCalculator(metric)
    distances = calc.batch_distance(vector, centroids)
    return min(range(len(distances)), key=lambda i: distances[i])


def compute_variance(vectors: List[List[float]]) -> float:
    """Compute total variance of vectors around centroid."""
    if not vectors:
        return 0.0

    centroid = compute_centroid(vectors)
    calc = DistanceCalculator(DistanceMetric.EUCLIDEAN)

    total = 0.0
    for v in vectors:
        d = calc.distance(v, centroid)
        total += d * d

    return total / len(vectors)
