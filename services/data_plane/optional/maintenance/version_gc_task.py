"""
Version Garbage Collection Task

Periodically cleans up old MVCC versions.
"""

import logging
from typing import Any, Dict, Optional

from .interface import MaintenanceTask
from services.data_plane.core.mvcc.interface import IMVCCVersionStore, ISnapshotManager
from services.data_plane.core.mvcc.version_gc import VersionGarbageCollector


logger = logging.getLogger(__name__)


class VersionGCTask:
    """
    Factory for creating MVCC version garbage collection maintenance tasks.

    Creates a MaintenanceTask that periodically runs version garbage collection
    to clean up old versions no longer visible to any transaction.

    Usage:
        gc_task = VersionGCTask.create(
            version_store=mvcc_store,
            snapshot_manager=snapshot_mgr,
            interval_seconds=60
        )
        scheduler.schedule(gc_task)
    """

    @staticmethod
    def create(
        version_store: IMVCCVersionStore,
        snapshot_manager: ISnapshotManager,
        interval_seconds: int = 60,
        min_versions_to_keep: int = 1,
        task_id: str = "mvcc_version_gc"
    ) -> MaintenanceTask:
        """
        Create a version GC maintenance task.

        Args:
            version_store: MVCC version store to clean
            snapshot_manager: Provides min active timestamp
            interval_seconds: How often to run GC
            min_versions_to_keep: Minimum versions per row to keep
            task_id: Unique task identifier

        Returns:
            Configured MaintenanceTask for scheduling
        """
        gc = VersionGarbageCollector(
            version_store=version_store,
            snapshot_manager=snapshot_manager,
            min_versions_to_keep=min_versions_to_keep
        )

        def gc_task_fn():
            min_active_ts = snapshot_manager.get_min_active_timestamp()
            collected = gc.collect(min_active_ts)
            logger.debug(f"Version GC collected {collected} versions")
            return collected

        return MaintenanceTask(
            task_id=task_id,
            name="MVCC Version Garbage Collection",
            task_fn=gc_task_fn,
            interval_seconds=interval_seconds,
            run_immediately=False,
            enabled=True,
            metadata={
                'type': 'mvcc_gc',
                'min_versions_to_keep': min_versions_to_keep,
            }
        )


class CacheCleanupTask:
    """
    Factory for creating cache cleanup maintenance tasks.

    Periodically cleans up expired cache entries.
    """

    @staticmethod
    def create(
        cache_service: Any,
        interval_seconds: int = 300,
        task_id: str = "cache_cleanup"
    ) -> MaintenanceTask:
        """
        Create a cache cleanup maintenance task.

        Args:
            cache_service: Cache service with cleanup_expired method
            interval_seconds: How often to run cleanup
            task_id: Unique task identifier

        Returns:
            Configured MaintenanceTask for scheduling
        """
        def cleanup_fn():
            if hasattr(cache_service, 'cleanup_expired'):
                expired = cache_service.cleanup_expired()
                logger.debug(f"Cache cleanup removed {expired} expired entries")
                return expired
            return 0

        return MaintenanceTask(
            task_id=task_id,
            name="Cache Expiration Cleanup",
            task_fn=cleanup_fn,
            interval_seconds=interval_seconds,
            run_immediately=False,
            enabled=True,
            metadata={'type': 'cache_cleanup'}
        )


class StatsCollectionTask:
    """
    Factory for creating statistics collection maintenance tasks.

    Periodically collects and logs database statistics.
    """

    @staticmethod
    def create(
        database_engine: Any,
        interval_seconds: int = 60,
        task_id: str = "stats_collection",
        callback: Optional[callable] = None
    ) -> MaintenanceTask:
        """
        Create a stats collection maintenance task.

        Args:
            database_engine: Database engine to collect stats from
            interval_seconds: How often to collect stats
            task_id: Unique task identifier
            callback: Optional callback function to receive stats

        Returns:
            Configured MaintenanceTask for scheduling
        """
        def collect_stats_fn():
            stats = {}

            # Collect version store stats if available
            if hasattr(database_engine, '_registry') and hasattr(database_engine._registry, 'mvcc_store'):
                mvcc = database_engine._registry.mvcc_store
                if mvcc:
                    stats['mvcc'] = mvcc.get_stats()

            # Collect cache stats if available
            if hasattr(database_engine, 'cache_stats'):
                stats['cache'] = database_engine.cache_stats()

            # Collect concurrency stats if available
            if hasattr(database_engine, 'get_concurrency_stats'):
                stats['concurrency'] = database_engine.get_concurrency_stats()

            logger.debug(f"Collected stats: {stats}")

            if callback:
                callback(stats)

            return stats

        return MaintenanceTask(
            task_id=task_id,
            name="Statistics Collection",
            task_fn=collect_stats_fn,
            interval_seconds=interval_seconds,
            run_immediately=False,
            enabled=True,
            metadata={'type': 'stats_collection'}
        )
