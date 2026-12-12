"""Vector Index Service - Similarity search for vector embeddings."""

from services.data_plane.optional.vector_index.vector_service import (
    VectorIndexInterface,
    BruteForceVectorIndex,
    HNSWVectorIndex,
    cosine_similarity,
    dot_product,
    euclidean_distance,
    validate_vector,
)

__all__ = [
    'VectorIndexInterface',
    'BruteForceVectorIndex',
    'HNSWVectorIndex',
    'cosine_similarity',
    'dot_product',
    'euclidean_distance',
    'validate_vector',
]
