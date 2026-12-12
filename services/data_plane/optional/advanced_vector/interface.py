"""
Advanced Vector Features Interfaces - Phase 22

Defines interfaces for advanced vector operations including quantization,
IVF index, hybrid search, clustering, and dimensionality reduction.
"""

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple, Callable
from enum import Enum, auto
import math


class DistanceMetric(Enum):
    """Supported distance metrics."""
    EUCLIDEAN = auto()      # L2 distance
    COSINE = auto()         # 1 - cosine similarity
    DOT_PRODUCT = auto()    # Negative dot product (for max inner product)
    MANHATTAN = auto()      # L1 distance
    HAMMING = auto()        # Hamming distance (for binary vectors)
    JACCARD = auto()        # Jaccard distance


@dataclass
class SearchResult:
    """Vector search result."""
    doc_id: str
    distance: float
    vector: Optional[List[float]] = None
    metadata: Optional[Dict[str, Any]] = None


@dataclass
class ClusterInfo:
    """Cluster information."""
    cluster_id: int
    centroid: List[float]
    member_count: int
    member_ids: List[str] = field(default_factory=list)


@dataclass
class QuantizationConfig:
    """Configuration for vector quantization."""
    num_subvectors: int = 8        # Number of subvectors for PQ
    num_centroids: int = 256       # Centroids per subvector
    bits_per_code: int = 8         # Bits per quantization code


@dataclass
class IVFConfig:
    """Configuration for IVF index."""
    num_partitions: int = 100      # Number of Voronoi cells
    num_probes: int = 10           # Partitions to search
    train_size: int = 10000        # Vectors for training


class IDistanceCalculator(ABC):
    """Interface for distance calculations."""

    @abstractmethod
    def distance(self, v1: List[float], v2: List[float]) -> float:
        """Calculate distance between two vectors."""
        pass

    @abstractmethod
    def batch_distance(
        self,
        query: List[float],
        vectors: List[List[float]]
    ) -> List[float]:
        """Calculate distances from query to multiple vectors."""
        pass


class IQuantizer(ABC):
    """Interface for vector quantization."""

    @abstractmethod
    def train(self, vectors: List[List[float]]) -> None:
        """Train the quantizer on vectors."""
        pass

    @abstractmethod
    def encode(self, vector: List[float]) -> bytes:
        """Encode a vector to compressed form."""
        pass

    @abstractmethod
    def decode(self, code: bytes) -> List[float]:
        """Decode compressed form to approximate vector."""
        pass

    @abstractmethod
    def asymmetric_distance(
        self,
        query: List[float],
        code: bytes
    ) -> float:
        """Calculate distance between query and encoded vector."""
        pass


class IIVFIndex(ABC):
    """Interface for Inverted File Index."""

    @abstractmethod
    def train(self, vectors: List[List[float]]) -> None:
        """Train partition centroids."""
        pass

    @abstractmethod
    def add(self, doc_id: str, vector: List[float]) -> None:
        """Add vector to index."""
        pass

    @abstractmethod
    def search(
        self,
        query: List[float],
        k: int = 10,
        num_probes: Optional[int] = None
    ) -> List[SearchResult]:
        """Search for nearest neighbors."""
        pass

    @abstractmethod
    def remove(self, doc_id: str) -> bool:
        """Remove vector from index."""
        pass


class IHybridSearch(ABC):
    """Interface for hybrid vector + filter search."""

    @abstractmethod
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
            filters: Metadata filters (e.g., {'category': 'news'})
            keyword_query: Optional keyword search
            vector_weight: Weight for vector score (0-1)
        """
        pass


class IVectorCluster(ABC):
    """Interface for vector clustering."""

    @abstractmethod
    def fit(
        self,
        vectors: List[List[float]],
        n_clusters: int
    ) -> List[int]:
        """
        Cluster vectors.

        Args:
            vectors: Vectors to cluster
            n_clusters: Number of clusters

        Returns:
            Cluster assignments for each vector
        """
        pass

    @abstractmethod
    def predict(self, vectors: List[List[float]]) -> List[int]:
        """Predict cluster assignments for new vectors."""
        pass

    @abstractmethod
    def get_centroids(self) -> List[List[float]]:
        """Get cluster centroids."""
        pass


class IDimensionalityReducer(ABC):
    """Interface for dimensionality reduction."""

    @abstractmethod
    def fit(self, vectors: List[List[float]]) -> None:
        """Fit the reducer on vectors."""
        pass

    @abstractmethod
    def transform(
        self,
        vectors: List[List[float]]
    ) -> List[List[float]]:
        """Transform vectors to lower dimension."""
        pass

    @abstractmethod
    def fit_transform(
        self,
        vectors: List[List[float]]
    ) -> List[List[float]]:
        """Fit and transform in one step."""
        pass

    @property
    @abstractmethod
    def output_dimension(self) -> int:
        """Output dimensionality."""
        pass


# Distance calculation utilities
def euclidean_distance(v1: List[float], v2: List[float]) -> float:
    """Calculate Euclidean (L2) distance."""
    return math.sqrt(sum((a - b) ** 2 for a, b in zip(v1, v2)))


def manhattan_distance(v1: List[float], v2: List[float]) -> float:
    """Calculate Manhattan (L1) distance."""
    return sum(abs(a - b) for a, b in zip(v1, v2))


def cosine_distance(v1: List[float], v2: List[float]) -> float:
    """Calculate cosine distance (1 - cosine similarity)."""
    dot = sum(a * b for a, b in zip(v1, v2))
    norm1 = math.sqrt(sum(a * a for a in v1))
    norm2 = math.sqrt(sum(b * b for b in v2))

    if norm1 == 0 or norm2 == 0:
        return 1.0

    return 1.0 - (dot / (norm1 * norm2))


def dot_product_distance(v1: List[float], v2: List[float]) -> float:
    """Calculate negative dot product (for max inner product search)."""
    return -sum(a * b for a, b in zip(v1, v2))


def hamming_distance(v1: List[float], v2: List[float]) -> float:
    """Calculate Hamming distance (for binary vectors)."""
    return sum(1 for a, b in zip(v1, v2) if a != b)


def jaccard_distance(v1: List[float], v2: List[float]) -> float:
    """Calculate Jaccard distance (for sets)."""
    s1 = set(i for i, v in enumerate(v1) if v > 0)
    s2 = set(i for i, v in enumerate(v2) if v > 0)

    intersection = len(s1 & s2)
    union = len(s1 | s2)

    if union == 0:
        return 0.0

    return 1.0 - (intersection / union)


def get_distance_function(metric: DistanceMetric) -> Callable[[List[float], List[float]], float]:
    """Get distance function for metric."""
    return {
        DistanceMetric.EUCLIDEAN: euclidean_distance,
        DistanceMetric.COSINE: cosine_distance,
        DistanceMetric.DOT_PRODUCT: dot_product_distance,
        DistanceMetric.MANHATTAN: manhattan_distance,
        DistanceMetric.HAMMING: hamming_distance,
        DistanceMetric.JACCARD: jaccard_distance,
    }[metric]
