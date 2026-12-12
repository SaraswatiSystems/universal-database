"""
Storage Service Module

Provides row-store, file-backed, LSM-tree, B-tree,
and multi-engine storage backends.
"""

from .interface import StorageService, ScanCursor, StorageSnapshot
from .local import InProcessStorageService
from .file_backed import FileBackedStorageService
from .lsm_storage import LSMStorageService
from .btree_storage import BTreeStorageService
from .multi_engine import MultiEngineStorageService

__all__ = [
    # Interface
    'StorageService',
    'ScanCursor',
    'StorageSnapshot',
    # Implementations
    'InProcessStorageService',
    'FileBackedStorageService',
    'LSMStorageService',
    'BTreeStorageService',
    'MultiEngineStorageService',
]
