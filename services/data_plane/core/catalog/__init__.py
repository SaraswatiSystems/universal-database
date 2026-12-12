"""
Catalog Service Module

Manages table schemas, metadata registration,
and schema introspection for both in-memory and file-backed storage.
"""

from .interface import CatalogService
from .local import InProcessCatalogService
from .file_backed import FileBackedCatalogService

__all__ = [
    'CatalogService',
    'InProcessCatalogService',
    'FileBackedCatalogService',
]
