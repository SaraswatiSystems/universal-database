"""
Index Service Module

Provides hash and B-tree indexes for fast record lookups.
"""

from .interface import IndexService
from .local import InProcessIndexService

__all__ = [
    'IndexService',
    'InProcessIndexService',
]
