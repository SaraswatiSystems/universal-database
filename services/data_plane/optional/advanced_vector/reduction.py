"""
Dimensionality Reduction - Phase 22

PCA and random projection for reducing vector dimensions.
"""

from dataclasses import dataclass
from typing import List, Optional, Tuple
import math
import random

from .interface import IDimensionalityReducer
from .validation import check_vector, validate_int

MAX_COMPONENTS = 100_000


def _check_matrix(vectors, what: str = "Vectors", dimension=None, min_rows: int = 1):
    """Non-ragged list of finite vectors (AUD24-VEC-11); float copies."""
    if isinstance(vectors, (str, bytes, bytearray, dict)) or \
            not hasattr(vectors, '__iter__'):
        raise ValueError(f"{what} must be a list of vectors")
    out = []
    for v in vectors:
        out.append(check_vector(v, "Vector", dimension if dimension is not None
                                else (len(out[0]) if out else None)))
    if len(out) < min_rows:
        raise ValueError(f"{what} needs at least {min_rows} vector(s)")
    return out


class PCAReducer(IDimensionalityReducer):
    """
    Principal Component Analysis for dimensionality reduction.

    Uses power iteration for computing principal components
    (pure Python, no external dependencies).
    """

    def __init__(self, n_components: int):
        """
        Initialize PCA reducer.

        Args:
            n_components: Number of output dimensions (int >= 1; must not
                exceed the input dimension at fit)
        """
        self._n_components = validate_int(n_components, "n_components", 1, MAX_COMPONENTS)
        self._components: List[List[float]] = []  # Principal components
        self._mean: List[float] = []
        self._fitted = False

    def fit(self, vectors: List[List[float]]) -> None:
        """
        Fit PCA on vectors.

        Args:
            vectors: Training vectors

        Raises:
            ValueError: fewer than 2 vectors, ragged/non-finite input, or
                n_components > dimension.
        """
        vectors = _check_matrix(vectors, min_rows=2)
        n_samples = len(vectors)
        n_features = len(vectors[0])
        if self._n_components > n_features:
            raise ValueError(
                f"n_components ({self._n_components}) exceeds the input dimension ({n_features})")

        # Compute mean
        self._mean = [0.0] * n_features
        for v in vectors:
            for i in range(n_features):
                self._mean[i] += v[i]

        self._mean = [m / n_samples for m in self._mean]

        # Center data
        centered = [
            [v[i] - self._mean[i] for i in range(n_features)]
            for v in vectors
        ]

        # Compute covariance matrix
        cov = [[0.0] * n_features for _ in range(n_features)]
        for v in centered:
            for i in range(n_features):
                for j in range(i, n_features):
                    cov[i][j] += v[i] * v[j]
                    if i != j:
                        cov[j][i] = cov[i][j]

        for i in range(n_features):
            for j in range(n_features):
                cov[i][j] /= (n_samples - 1)

        # Find principal components using power iteration
        self._components = []
        remaining_cov = [row[:] for row in cov]

        for _ in range(min(self._n_components, n_features)):
            # Power iteration to find top eigenvector
            eigenvector = self._power_iteration(remaining_cov)
            self._components.append(eigenvector)

            # Deflate covariance matrix
            eigenvalue = self._rayleigh_quotient(remaining_cov, eigenvector)
            for i in range(n_features):
                for j in range(n_features):
                    remaining_cov[i][j] -= eigenvalue * eigenvector[i] * eigenvector[j]

        self._fitted = True

    def _power_iteration(
        self,
        matrix: List[List[float]],
        max_iterations: int = 100,
        tolerance: float = 1e-6
    ) -> List[float]:
        """Find top eigenvector using power iteration."""
        n = len(matrix)

        # Random initialization
        vector = [random.gauss(0, 1) for _ in range(n)]
        vector = self._normalize(vector)

        for _ in range(max_iterations):
            # Multiply by matrix
            new_vector = [0.0] * n
            for i in range(n):
                for j in range(n):
                    new_vector[i] += matrix[i][j] * vector[j]

            # Normalize
            new_vector = self._normalize(new_vector)

            # Check convergence
            diff = sum((a - b) ** 2 for a, b in zip(vector, new_vector))
            if diff < tolerance:
                break

            vector = new_vector

        return vector

    def _rayleigh_quotient(
        self,
        matrix: List[List[float]],
        vector: List[float]
    ) -> float:
        """Compute Rayleigh quotient (eigenvalue estimate)."""
        n = len(matrix)

        # Av
        av = [0.0] * n
        for i in range(n):
            for j in range(n):
                av[i] += matrix[i][j] * vector[j]

        # v'Av
        numerator = sum(v * av_i for v, av_i in zip(vector, av))

        # v'v
        denominator = sum(v * v for v in vector)

        return numerator / denominator if denominator > 0 else 0.0

    @staticmethod
    def _normalize(vector: List[float]) -> List[float]:
        """Normalize vector to unit length."""
        norm = math.sqrt(sum(x * x for x in vector))
        if norm == 0:
            return vector
        return [x / norm for x in vector]

    def transform(self, vectors: List[List[float]]) -> List[List[float]]:
        """
        Transform vectors to lower dimension.

        Args:
            vectors: Vectors to transform

        Returns:
            Transformed vectors
        """
        if not self._fitted:
            raise RuntimeError("PCA not fitted")

        vectors = _check_matrix(vectors, dimension=len(self._mean), min_rows=0)
        results = []
        for v in vectors:
            # Center
            centered = [v[i] - self._mean[i] for i in range(len(v))]

            # Project onto components
            transformed = []
            for component in self._components:
                projection = sum(c * x for c, x in zip(centered, component))
                transformed.append(projection)

            results.append(transformed)

        return results

    def fit_transform(self, vectors: List[List[float]]) -> List[List[float]]:
        """Fit and transform in one step."""
        self.fit(vectors)
        return self.transform(vectors)

    @property
    def output_dimension(self) -> int:
        """Output dimensionality."""
        return self._n_components

    def inverse_transform(self, vectors: List[List[float]]) -> List[List[float]]:
        """
        Reconstruct vectors from reduced representation.

        Args:
            vectors: Reduced vectors

        Returns:
            Reconstructed vectors (approximate)
        """
        if not self._fitted:
            raise RuntimeError("PCA not fitted")

        original_dim = len(self._mean)
        vectors = _check_matrix(vectors, dimension=len(self._components), min_rows=0)
        results = []

        for v in vectors:
            reconstructed = self._mean[:]

            for i, coef in enumerate(v):
                for j in range(original_dim):
                    reconstructed[j] += coef * self._components[i][j]

            results.append(reconstructed)

        return results

    def get_explained_variance_ratio(
        self,
        vectors: List[List[float]]
    ) -> List[float]:
        """
        Get explained variance ratio for each component.

        Args:
            vectors: Original vectors

        Returns:
            Variance ratio per component
        """
        if not self._fitted:
            raise RuntimeError("PCA not fitted")

        # Transform to get component scores
        transformed = self.transform(vectors)

        # Variance per component
        variances = []
        n = len(transformed)
        if n < 2:
            raise ValueError("Need at least 2 vectors for variance")

        for i in range(len(self._components)):
            values = [t[i] for t in transformed]
            mean = sum(values) / n
            var = sum((v - mean) ** 2 for v in values) / (n - 1)
            variances.append(var)

        total_var = sum(variances)
        if total_var == 0:
            return [0.0] * len(self._components)

        return [v / total_var for v in variances]


class RandomProjection(IDimensionalityReducer):
    """
    Random Projection for fast dimensionality reduction.

    Uses Johnson-Lindenstrauss lemma: random projections
    approximately preserve distances.
    """

    def __init__(
        self,
        n_components: int,
        density: str = 'auto'  # 'auto', 'dense', 'sparse'
    ):
        """
        Initialize Random Projection.

        Args:
            n_components: Output dimensions
            density: Projection matrix density

        Raises:
            ValueError: n_components not an int >= 1, unknown density.
        """
        self._n_components = validate_int(n_components, "n_components", 1, MAX_COMPONENTS)
        if density not in ('auto', 'dense', 'sparse'):
            raise ValueError("density must be 'auto', 'dense' or 'sparse'")
        self._density = density
        self._projection_matrix: List[List[float]] = []
        self._input_dim = 0
        self._fitted = False

    def fit(self, vectors: List[List[float]]) -> None:
        """
        Fit random projection (generate projection matrix).

        Args:
            vectors: Training vectors (only used for dimensionality)
        """
        vectors = _check_matrix(vectors)

        self._input_dim = len(vectors[0])
        self._projection_matrix = self._generate_projection_matrix()
        self._fitted = True

    def _generate_projection_matrix(self) -> List[List[float]]:
        """Generate random projection matrix."""
        matrix = []

        if self._density == 'sparse':
            # Sparse random projection (Achlioptas, 2003)
            # Values: sqrt(3) * {-1, 0, 1} with prob {1/6, 2/3, 1/6}
            scale = math.sqrt(3.0 / self._n_components)

            for _ in range(self._n_components):
                row = []
                for _ in range(self._input_dim):
                    r = random.random()
                    if r < 1/6:
                        row.append(scale)
                    elif r < 5/6:
                        row.append(0.0)
                    else:
                        row.append(-scale)
                matrix.append(row)

        else:
            # Dense Gaussian random projection
            scale = 1.0 / math.sqrt(self._n_components)

            for _ in range(self._n_components):
                row = [random.gauss(0, scale) for _ in range(self._input_dim)]
                matrix.append(row)

        return matrix

    def transform(self, vectors: List[List[float]]) -> List[List[float]]:
        """
        Transform vectors using random projection.

        Args:
            vectors: Vectors to transform

        Returns:
            Projected vectors
        """
        if not self._fitted:
            raise RuntimeError("Random projection not fitted")

        vectors = _check_matrix(vectors, dimension=self._input_dim, min_rows=0)
        results = []
        for v in vectors:
            projected = []
            for row in self._projection_matrix:
                val = sum(r * x for r, x in zip(row, v))
                projected.append(val)
            results.append(projected)

        return results

    def fit_transform(self, vectors: List[List[float]]) -> List[List[float]]:
        """Fit and transform in one step."""
        self.fit(vectors)
        return self.transform(vectors)

    @property
    def output_dimension(self) -> int:
        """Output dimensionality."""
        return self._n_components

    @staticmethod
    def johnson_lindenstrauss_min_dim(
        n_samples: int,
        eps: float = 0.1
    ) -> int:
        """
        Calculate minimum dimensions to preserve distances.

        Based on Johnson-Lindenstrauss lemma.

        Args:
            n_samples: Number of samples
            eps: Maximum distortion (0.1 = 10%)

        Returns:
            Minimum recommended dimensions
        """
        validate_int(n_samples, "n_samples", 1)
        if isinstance(eps, bool) or not isinstance(eps, (int, float)) or not 0 < eps < 1:
            raise ValueError("eps must be in (0, 1)")
        denominator = (eps ** 2 / 2) - (eps ** 3 / 3)
        return int(4 * math.log(n_samples) / denominator) + 1


class LocallyLinearEmbedding(IDimensionalityReducer):
    """
    Locally Linear Embedding for nonlinear dimensionality reduction.

    Preserves local neighborhood structure.
    """

    def __init__(
        self,
        n_components: int,
        n_neighbors: int = 5
    ):
        """
        Initialize LLE.

        Args:
            n_components: Output dimensions
            n_neighbors: Neighbors for local reconstruction
        """
        self._n_components = validate_int(n_components, "n_components", 1, MAX_COMPONENTS)
        self._n_neighbors = validate_int(n_neighbors, "n_neighbors", 1)
        self._embedding: List[List[float]] = []
        self._fitted = False

    def fit(self, vectors: List[List[float]]) -> None:
        """Fit LLE on vectors (validated like ``PCAReducer.fit``)."""
        vectors = _check_matrix(vectors, min_rows=2)

        n = len(vectors)

        # Find k-nearest neighbors
        neighbors = self._find_neighbors(vectors)

        # Compute reconstruction weights
        weights = self._compute_weights(vectors, neighbors)

        # Compute embedding (simplified version)
        # In practice, this requires solving an eigenvalue problem
        # Here we use a simpler iterative approach

        # Initialize with PCA
        pca = PCAReducer(self._n_components)
        self._embedding = pca.fit_transform(vectors)

        # Refine (simple gradient descent)
        for _ in range(100):
            new_embedding = [e[:] for e in self._embedding]

            for i in range(n):
                # Reconstruct from neighbors
                for d in range(self._n_components):
                    reconstructed = 0.0
                    for j, w in zip(neighbors[i], weights[i]):
                        reconstructed += w * self._embedding[j][d]

                    # Move toward reconstruction
                    new_embedding[i][d] = (
                        0.9 * new_embedding[i][d] +
                        0.1 * reconstructed
                    )

            self._embedding = new_embedding

        self._fitted = True

    def _find_neighbors(
        self,
        vectors: List[List[float]]
    ) -> List[List[int]]:
        """Find k-nearest neighbors for each vector."""
        n = len(vectors)
        neighbors = []

        for i in range(n):
            # Calculate distances to all other vectors
            distances = []
            for j in range(n):
                if i != j:
                    dist = math.sqrt(sum(
                        (a - b) ** 2
                        for a, b in zip(vectors[i], vectors[j])
                    ))
                    distances.append((j, dist))

            # Sort and take k nearest
            distances.sort(key=lambda x: x[1])
            nn = [d[0] for d in distances[:self._n_neighbors]]
            neighbors.append(nn)

        return neighbors

    def _compute_weights(
        self,
        vectors: List[List[float]],
        neighbors: List[List[int]]
    ) -> List[List[float]]:
        """Compute reconstruction weights."""
        n = len(vectors)
        weights = []

        for i in range(n):
            nn = neighbors[i]
            k = len(nn)

            # Compute local covariance matrix
            z = [
                [vectors[nn[j]][d] - vectors[i][d]
                 for d in range(len(vectors[0]))]
                for j in range(k)
            ]

            # C = Z * Z^T
            c = [[0.0] * k for _ in range(k)]
            for a in range(k):
                for b in range(k):
                    c[a][b] = sum(z[a][d] * z[b][d] for d in range(len(z[0])))

            # Regularize
            trace = sum(c[j][j] for j in range(k))
            reg = 0.001 * trace / k if trace > 0 else 0.001
            for j in range(k):
                c[j][j] += reg

            # Solve C * w = 1 (simplified: just normalize row sums)
            row_sums = [sum(c[j]) for j in range(k)]
            total = sum(row_sums)
            if total > 0:
                w = [1.0 / s if s > 0 else 0.0 for s in row_sums]
                w_sum = sum(w)
                w = [wi / w_sum for wi in w]
            else:
                w = [1.0 / k] * k

            weights.append(w)

        return weights

    def transform(self, vectors: List[List[float]]) -> List[List[float]]:
        """Transform not supported for LLE (requires refit)."""
        raise NotImplementedError(
            "LLE does not support transform. Use fit_transform."
        )

    def fit_transform(self, vectors: List[List[float]]) -> List[List[float]]:
        """Fit and transform in one step."""
        self.fit(vectors)
        return self._embedding

    @property
    def output_dimension(self) -> int:
        """Output dimensionality."""
        return self._n_components
