"""
Vector Quantization - Phase 22

Product Quantization (PQ) for memory-efficient vector storage and search.
"""

from dataclasses import dataclass, field
from typing import List, Dict, Optional, Tuple
import math
import random

from .interface import IQuantizer, QuantizationConfig, DistanceMetric
from .distance import DistanceCalculator, compute_centroid
from .validation import check_vector, validate_int

MAX_PQ_ITERATIONS = 10_000


class ProductQuantizer(IQuantizer):
    """
    Product Quantization for vector compression.

    Divides vectors into subvectors and quantizes each subvector
    independently using k-means centroids.
    """

    def __init__(self, config: Optional[QuantizationConfig] = None):
        """
        Initialize Product Quantizer.

        Args:
            config: Quantization configuration

        ``bits_per_code`` (1..8) bounds the codebook: ``num_centroids`` must
        be in 1..2**bits_per_code (AUD24-VEC-9).  Codes are stored one per
        byte, so the cap is 256.  ``num_subvectors`` must be >= 1 and is
        checked to divide the dimension at ``train``.

        Raises:
            ValueError: invalid config.
        """
        config = config if config is not None else QuantizationConfig()
        if not isinstance(config, QuantizationConfig):
            raise ValueError("config must be a QuantizationConfig")
        validate_int(config.bits_per_code, "bits_per_code", 1, 8)
        validate_int(config.num_centroids, "num_centroids", 1,
                     2 ** config.bits_per_code)
        validate_int(config.num_subvectors, "num_subvectors", 1)
        self._config = config
        self._codebooks: List[List[List[float]]] = []  # [subvector][centroid][values]
        self._dimension = 0
        self._subvector_dim = 0
        self._trained = False

        # Precomputed distance tables
        self._distance_tables: Dict[str, List[List[float]]] = {}

    @property
    def is_trained(self) -> bool:
        """Check if quantizer is trained."""
        return self._trained

    def train(
        self,
        vectors: List[List[float]],
        max_iterations: int = 20
    ) -> None:
        """
        Train the quantizer on vectors.

        Args:
            vectors: Training vectors
            max_iterations: Max k-means iterations per subvector

        Raises:
            ValueError: empty/ragged/non-finite input, dimension not
                divisible by num_subvectors, bad max_iterations.  On error
                the quantizer is unchanged.
        """
        if isinstance(vectors, (str, bytes, bytearray, dict)) or \
                not hasattr(vectors, '__iter__'):
            raise ValueError("Training vectors must be a list of vectors")
        checked: List[List[float]] = []
        for v in vectors:
            checked.append(check_vector(v, "Training vector",
                                        len(checked[0]) if checked else None))
        if not checked:
            raise ValueError("Need vectors to train")
        validate_int(max_iterations, "max_iterations", 1, MAX_PQ_ITERATIONS)
        vectors = checked
        dimension = len(vectors[0])
        if dimension % self._config.num_subvectors != 0:
            raise ValueError(
                f"Dimension {dimension} must be divisible by "
                f"num_subvectors {self._config.num_subvectors}"
            )
        self._dimension = dimension
        self._subvector_dim = self._dimension // self._config.num_subvectors

        # Train a codebook for each subvector
        self._codebooks = []

        for m in range(self._config.num_subvectors):
            # Extract subvectors
            start = m * self._subvector_dim
            end = start + self._subvector_dim

            subvectors = [v[start:end] for v in vectors]

            # Run k-means to get centroids
            centroids = self._kmeans(
                subvectors,
                self._config.num_centroids,
                max_iterations
            )

            self._codebooks.append(centroids)

        self._trained = True

    def _kmeans(
        self,
        vectors: List[List[float]],
        k: int,
        max_iterations: int
    ) -> List[List[float]]:
        """Run k-means clustering."""
        if len(vectors) <= k:
            # Not enough vectors, use them as centroids
            return vectors[:k] if len(vectors) >= k else vectors + [
                vectors[0][:] for _ in range(k - len(vectors))
            ]

        # Initialize centroids randomly
        indices = random.sample(range(len(vectors)), k)
        centroids = [vectors[i][:] for i in indices]

        calc = DistanceCalculator(DistanceMetric.EUCLIDEAN)

        for _ in range(max_iterations):
            # Assign vectors to nearest centroid
            assignments: Dict[int, List[List[float]]] = {i: [] for i in range(k)}

            fn = calc._distance_fn
            for v in vectors:
                distances = [fn(v, c) for c in centroids]
                nearest = min(range(k), key=lambda i: distances[i])
                assignments[nearest].append(v)

            # Update centroids
            new_centroids = []
            for i in range(k):
                if assignments[i]:
                    new_centroids.append(compute_centroid(assignments[i]))
                else:
                    # Empty cluster, keep old centroid
                    new_centroids.append(centroids[i])

            # Check convergence
            converged = all(
                fn(old, new) < 1e-6
                for old, new in zip(centroids, new_centroids)
            )

            centroids = new_centroids

            if converged:
                break

        return centroids

    def encode(self, vector: List[float]) -> bytes:
        """
        Encode a vector to compressed form.

        Args:
            vector: Vector to encode

        Returns:
            Bytes representing quantized codes
        """
        if not self._trained:
            raise RuntimeError("Quantizer not trained")

        vector = check_vector(vector, "Vector", self._dimension)

        calc = DistanceCalculator(DistanceMetric.EUCLIDEAN)
        codes = []

        for m in range(self._config.num_subvectors):
            start = m * self._subvector_dim
            end = start + self._subvector_dim

            subvector = vector[start:end]
            centroids = self._codebooks[m]

            # Find nearest centroid
            fn = calc._distance_fn
            distances = [fn(subvector, c) for c in centroids]
            code = min(range(len(centroids)), key=lambda i: distances[i])
            codes.append(code)

        # Pack codes into bytes
        return bytes(codes)

    def decode(self, code: bytes) -> List[float]:
        """
        Decode compressed form to approximate vector.

        Args:
            code: Quantized codes

        Returns:
            Reconstructed vector
        """
        if not self._trained:
            raise RuntimeError("Quantizer not trained")

        self._check_code(code)

        vector = []
        for m, c in enumerate(code):
            centroid = self._codebooks[m][c]
            vector.extend(centroid)  # extend copies the values

        return vector

    def _check_code(self, code: bytes) -> None:
        """A code is bytes of length num_subvectors, each < codebook size."""
        if not isinstance(code, (bytes, bytearray)):
            raise ValueError("code must be bytes")
        if len(code) != self._config.num_subvectors:
            raise ValueError(f"Expected {self._config.num_subvectors} codes")
        for m, c in enumerate(code):
            if c >= len(self._codebooks[m]):
                raise ValueError("code value out of range for the codebook")

    def asymmetric_distance(
        self,
        query: List[float],
        code: bytes
    ) -> float:
        """
        Calculate distance between query and encoded vector.

        Uses asymmetric distance calculation: exact query vs quantized target.
        More accurate than symmetric (both quantized).

        Args:
            query: Query vector (not quantized)
            code: Quantized target vector

        Returns:
            Approximate distance
        """
        if not self._trained:
            raise RuntimeError("Quantizer not trained")
        query = check_vector(query, "Query vector", self._dimension)
        self._check_code(code)

        # Compute distance table for this query
        distance_table = self._compute_distance_table(query)

        # Sum up distances from table
        total = 0.0
        for m, c in enumerate(code):
            total += distance_table[m][c]

        return math.sqrt(total)

    def _compute_distance_table(
        self,
        query: List[float]
    ) -> List[List[float]]:
        """
        Compute distance table for query.

        Table[m][k] = squared distance from query subvector m to centroid k.
        """
        table = []

        for m in range(self._config.num_subvectors):
            start = m * self._subvector_dim
            end = start + self._subvector_dim

            subquery = query[start:end]
            centroids = self._codebooks[m]

            # Squared distances to all centroids
            distances = []
            for centroid in centroids:
                dist_sq = sum((a - b) ** 2 for a, b in zip(subquery, centroid))
                distances.append(dist_sq)

            table.append(distances)

        return table

    def batch_asymmetric_distance(
        self,
        query: List[float],
        codes: List[bytes]
    ) -> List[float]:
        """
        Calculate distances from query to multiple encoded vectors.

        Args:
            query: Query vector
            codes: List of quantized vectors

        Returns:
            List of distances
        """
        if not self._trained:
            raise RuntimeError("Quantizer not trained")
        query = check_vector(query, "Query vector", self._dimension)
        for code in codes:
            self._check_code(code)
        # Precompute distance table once
        distance_table = self._compute_distance_table(query)

        distances = []
        for code in codes:
            total = 0.0
            for m, c in enumerate(code):
                total += distance_table[m][c]
            distances.append(math.sqrt(total))

        return distances

    def get_compression_ratio(self) -> float:
        """Get compression ratio (original size / compressed size)."""
        if not self._trained:
            return 1.0

        original_bytes = self._dimension * 4  # 4 bytes per float
        compressed_bytes = self._config.num_subvectors  # 1 byte per code

        return original_bytes / compressed_bytes

    def get_stats(self) -> Dict:
        """Get quantizer statistics."""
        return {
            'trained': self._trained,
            'dimension': self._dimension,
            'subvector_dim': self._subvector_dim,
            'num_subvectors': self._config.num_subvectors,
            'num_centroids': self._config.num_centroids,
            'compression_ratio': self.get_compression_ratio()
        }


class ScalarQuantizer(IQuantizer):
    """
    Scalar Quantization for simpler vector compression.

    Quantizes each dimension independently to n bits.
    """

    def __init__(self, bits: int = 8):
        """
        Initialize Scalar Quantizer.

        Args:
            bits: Bits per dimension (1-8)
        """
        if isinstance(bits, bool) or not isinstance(bits, int) or not 1 <= bits <= 8:
            raise ValueError("Bits must be 1-8")

        self._bits = bits
        self._levels = 2 ** bits
        self._min_vals: List[float] = []
        self._max_vals: List[float] = []
        self._trained = False

    def train(self, vectors: List[List[float]]) -> None:
        """Train by computing min/max per dimension."""
        if isinstance(vectors, (str, bytes, bytearray, dict)) or \
                not hasattr(vectors, '__iter__'):
            raise ValueError("Training vectors must be a list of vectors")
        checked: List[List[float]] = []
        for v in vectors:
            checked.append(check_vector(v, "Training vector",
                                        len(checked[0]) if checked else None))
        if not checked:
            raise ValueError("Need vectors to train")
        vectors = checked
        dim = len(vectors[0])
        min_vals = [float('inf')] * dim
        max_vals = [float('-inf')] * dim

        for v in vectors:
            for i, val in enumerate(v):
                min_vals[i] = min(min_vals[i], val)
                max_vals[i] = max(max_vals[i], val)
        if not all(math.isfinite(hi - lo) for hi, lo in zip(max_vals, min_vals)):
            raise ValueError("Training vector range exceeds the float range")
        self._min_vals = min_vals
        self._max_vals = max_vals

        self._trained = True

    def encode(self, vector: List[float]) -> bytes:
        """Encode vector to bytes."""
        if not self._trained:
            raise RuntimeError("Quantizer not trained")

        vector = check_vector(vector, "Vector", len(self._min_vals))

        codes = []
        for i, val in enumerate(vector):
            range_val = self._max_vals[i] - self._min_vals[i]
            if range_val == 0:
                code = 0
            else:
                normalized = (val - self._min_vals[i]) / range_val
                code = int(round(normalized * (self._levels - 1)))
                code = max(0, min(self._levels - 1, code))
            codes.append(code)

        return bytes(codes)

    def decode(self, code: bytes) -> List[float]:
        """Decode bytes to approximate vector."""
        if not self._trained:
            raise RuntimeError("Quantizer not trained")
        if not isinstance(code, (bytes, bytearray)):
            raise ValueError("code must be bytes")
        if len(code) != len(self._min_vals):
            raise ValueError(
                f"Expected {len(self._min_vals)} codes, got {len(code)}")
        if any(c >= self._levels for c in code):
            raise ValueError("code value out of range for the bit width")

        vector = []
        for i, c in enumerate(code):
            range_val = self._max_vals[i] - self._min_vals[i]
            val = self._min_vals[i] + (c / (self._levels - 1)) * range_val
            vector.append(val)

        return vector

    def asymmetric_distance(
        self,
        query: List[float],
        code: bytes
    ) -> float:
        """Calculate distance between query and encoded vector."""
        decoded = self.decode(code)
        query = check_vector(query, "Query vector", len(decoded))
        return math.sqrt(sum((a - b) ** 2 for a, b in zip(query, decoded)))
