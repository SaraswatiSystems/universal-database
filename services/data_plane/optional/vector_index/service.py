"""Compatibility shim: the vector index implementation lives in vector_service.

Older code imported from this module; re-export the real classes so those
imports keep working.
"""

from services.data_plane.optional.vector_index.vector_service import (  # noqa: F401
    VectorIndexInterface,
    BruteForceVectorIndex,
    HNSWVectorIndex,
    cosine_similarity,
    dot_product,
    euclidean_distance,
    validate_vector,
)

__all__ = ['VectorIndexInterface', 'BruteForceVectorIndex', 'HNSWVectorIndex',
           'cosine_similarity', 'dot_product', 'euclidean_distance', 'validate_vector']
