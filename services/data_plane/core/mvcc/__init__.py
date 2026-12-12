"""
MVCC (Multi-Version Concurrency Control) Module

Provides snapshot isolation and version management for concurrent transactions.
"""

from .interface import (
    RowVersion,
    Snapshot,
    VersionVisibility,
    WriteConflictError,
    IMVCCVersionStore,
    ISnapshotManager,
    IVersionGarbageCollector,
)
from .version_store import InProcessVersionStore
from .snapshot import SnapshotManager
from .version_gc import VersionGarbageCollector, AggressiveVersionGC

__all__ = [
    'RowVersion',
    'Snapshot',
    'VersionVisibility',
    'WriteConflictError',
    'IMVCCVersionStore',
    'ISnapshotManager',
    'IVersionGarbageCollector',
    'InProcessVersionStore',
    'SnapshotManager',
    'VersionGarbageCollector',
    'AggressiveVersionGC',
]
