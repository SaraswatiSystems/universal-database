"""
Advanced Vector Features Module - Phase 22

Provides advanced vector capabilities:
- Multiple distance metrics (Euclidean, Cosine, Dot Product, Manhattan, Hamming, Jaccard)
- Product Quantization for memory-efficient storage
- IVF (Inverted File) Index for billion-scale search
- Hybrid search (vector + filters + keywords)
- Multi-vector search with result fusion
- K-Means and Mini-batch K-Means clustering
- Dimensionality reduction (PCA, Random Projection, LLE)
"""

from .interface import (
    # Enums
    DistanceMetric,

    # Data classes
    SearchResult,
    ClusterInfo,
    QuantizationConfig,
    IVFConfig,

    # Interfaces
    IDistanceCalculator,
    IQuantizer,
    IIVFIndex,
    IHybridSearch,
    IVectorCluster,
    IDimensionalityReducer,

    # Distance utilities
    euclidean_distance,
    manhattan_distance,
    cosine_distance,
    dot_product_distance,
    hamming_distance,
    jaccard_distance,
    get_distance_function,
)

from .distance import (
    DistanceCalculator,
    NormalizedDistanceCalculator,
    WeightedDistanceCalculator,
    compute_centroid,
    find_nearest_centroid,
    compute_variance,
)

from .quantization import (
    ProductQuantizer,
    ScalarQuantizer,
)

from .ivf_index import (
    IVFIndex,
    IVFPQIndex,
    IVFEntry,
)

from .hybrid_search import (
    HybridSearchEngine,
    MultiVectorSearch,
    VectorDocument,
)

from .clustering import (
    KMeansClustering,
    MiniBatchKMeans,
    find_optimal_clusters,
)

from .reduction import (
    PCAReducer,
    RandomProjection,
    LocallyLinearEmbedding,
)

__all__ = [
    # Enums
    'DistanceMetric',

    # Data classes
    'SearchResult',
    'ClusterInfo',
    'QuantizationConfig',
    'IVFConfig',
    'VectorDocument',
    'IVFEntry',

    # Interfaces
    'IDistanceCalculator',
    'IQuantizer',
    'IIVFIndex',
    'IHybridSearch',
    'IVectorCluster',
    'IDimensionalityReducer',

    # Distance utilities
    'euclidean_distance',
    'manhattan_distance',
    'cosine_distance',
    'dot_product_distance',
    'hamming_distance',
    'jaccard_distance',
    'get_distance_function',

    # Distance calculators
    'DistanceCalculator',
    'NormalizedDistanceCalculator',
    'WeightedDistanceCalculator',
    'compute_centroid',
    'find_nearest_centroid',
    'compute_variance',

    # Quantization
    'ProductQuantizer',
    'ScalarQuantizer',

    # IVF Index
    'IVFIndex',
    'IVFPQIndex',

    # Hybrid search
    'HybridSearchEngine',
    'MultiVectorSearch',

    # Clustering
    'KMeansClustering',
    'MiniBatchKMeans',
    'find_optimal_clusters',

    # Dimensionality reduction
    'PCAReducer',
    'RandomProjection',
    'LocallyLinearEmbedding',
]
