"""
MVCC Version Garbage Collector Implementation

Periodically cleans up old row versions that are no longer visible
to any active transaction.
"""

import threading
import time
from typing import Any, Dict, Optional

from .interface import IVersionGarbageCollector, IMVCCVersionStore, ISnapshotManager


class VersionGarbageCollector(IVersionGarbageCollector):
    """
    Thread-safe garbage collector for MVCC versions.

    Removes old versions that are:
    1. Created before the minimum active transaction timestamp
    2. Have been superseded by a newer version
    3. Are marked as deleted

    The GC runs periodically in a background thread.
    """

    def __init__(
        self,
        version_store: IMVCCVersionStore,
        snapshot_manager: ISnapshotManager,
        min_versions_to_keep: int = 1
    ):
        """
        Initialize the garbage collector.

        Args:
            version_store: The version store to clean
            snapshot_manager: Provides min active timestamp
            min_versions_to_keep: Minimum versions to keep per row (default 1)
        """
        self._version_store = version_store
        self._snapshot_manager = snapshot_manager
        self._min_versions = min_versions_to_keep
        self._clock = getattr(snapshot_manager, 'current_timestamp', None)
        if self._clock is not None and hasattr(version_store, 'set_clock'):
            version_store.set_clock(self._clock)

        self._lock = threading.Lock()
        self._running = False
        self._gc_thread: Optional[threading.Thread] = None
        self._interval_seconds = 60  # Default interval

        self._stats = {
            'total_collected': 0,
            'collection_runs': 0,
            'last_run_time': None,
            'last_run_duration_ms': 0,
            'last_min_active_ts': 0,
        }

    def collect(self, min_active_ts: int) -> int:
        """
        Collect versions older than min_active_ts.

        A version can be collected if:
        1. It has a newer version in the chain (is not the head)
        2. Its created_ts is less than min_active_ts
        3. If deleted, its deleted_ts is less than min_active_ts

        Args:
            min_active_ts: Minimum timestamp of active transactions

        Returns:
            Number of versions collected
        """
        start_time = time.time()
        collected = 0

        with self._lock:
            self._stats['last_min_active_ts'] = min_active_ts

        # Commits made before a clock was wired get a conservative stamp.
        if self._clock is not None and hasattr(self._version_store,
                                               'stamp_unknown_commits'):
            self._version_store.stamp_unknown_commits(self._clock() + 1)
            # With no live snapshot the next one gets clock + 1, so every
            # commit stamped <= clock + 1 is invisible-safe to reclaim.
            active = getattr(self._snapshot_manager,
                             'get_active_transaction_ids', None)
            now = self._clock()
            if active is not None and not active() and min_active_ts >= now:
                min_active_ts = now + 1

        # Get all tables from version store stats
        stats = self._version_store.get_stats()
        tables = stats.get('tables', {}).keys()

        for table in tables:
            row_ids = self._version_store.get_row_ids(table)

            for row_id in row_ids:
                chain = self._version_store.get_version_chain(table, row_id)

                if len(chain) <= self._min_versions:
                    if (chain and chain[0].deleted_ts is not None
                            and hasattr(self._version_store,
                                        'remove_deleted_row')):
                        collected += self._version_store.remove_deleted_row(
                            table, row_id, min_active_ts)
                    continue  # Keep minimum versions

                # Find versions that can be collected
                # Start from index 1 (skip head) to ensure we keep at least one
                # The store is the single source of truth for txn liveness.
                # Uncommitted versions are never reclaimed and never shadow
                # older ones; a committed version is reclaimable only when a
                # newer COMMITTED kept version with created_ts <= min_active_ts
                # shadows it for every active snapshot.
                pending = getattr(self._version_store, 'is_txn_pending',
                                  lambda _t: False)
                shadow = None
                kept_committed = 0
                for version in chain:
                    if pending(version.txn_id):
                        continue
                    reclaim = (
                        shadow is not None
                        and kept_committed >= self._min_versions
                        and self._commit_ts(shadow) is not None
                        and self._commit_ts(shadow) <= min_active_ts
                        and version.created_ts < min_active_ts
                        and not (version.deleted_txn is not None
                                 and pending(version.deleted_txn))
                        and (version.deleted_ts is None
                             or version.deleted_ts < min_active_ts)
                    )
                    if reclaim and self._version_store.remove_version(
                            table, row_id, version.version_id):
                        collected += 1
                        continue
                    shadow = version
                    kept_committed += 1

                # A committed tombstone at the head that no live snapshot
                # can see: reclaim the whole chain, tombstone included.
                remove_row = getattr(self._version_store,
                                     'remove_deleted_row', None)
                if remove_row is not None:
                    collected += remove_row(table, row_id, min_active_ts)

        # Update stats
        duration_ms = (time.time() - start_time) * 1000

        with self._lock:
            self._stats['total_collected'] += collected
            self._stats['collection_runs'] += 1
            self._stats['last_run_time'] = time.time()
            self._stats['last_run_duration_ms'] = duration_ms

        return collected

    @staticmethod
    def _commit_ts(version: Any) -> Optional[int]:
        """First snapshot ts that sees ``version``'s creator committed.
        Keyed on COMMIT, never created_ts (a snapshot taken while the
        creator was pending does not see it). Stores without commit
        stamps fall back to created_ts."""
        if hasattr(version, 'commit_ts'):
            return version.commit_ts
        return version.created_ts

    def schedule_collection(self, interval_seconds: int) -> None:
        """
        Schedule periodic garbage collection.

        Args:
            interval_seconds: Interval between GC runs
        """
        with self._lock:
            if self._running:
                return  # Already running

            self._interval_seconds = interval_seconds
            self._running = True

        self._gc_thread = threading.Thread(
            target=self._gc_loop,
            daemon=True,
            name="mvcc-gc"
        )
        self._gc_thread.start()

    def stop_collection(self) -> None:
        """Stop scheduled garbage collection."""
        with self._lock:
            self._running = False

        if self._gc_thread is not None:
            self._gc_thread.join(timeout=5)
            self._gc_thread = None

    def _gc_loop(self) -> None:
        """Background GC loop."""
        while True:
            with self._lock:
                if not self._running:
                    break
                interval = self._interval_seconds

            # Sleep in small increments to allow quick shutdown
            sleep_remaining = interval
            while sleep_remaining > 0 and self._running:
                time.sleep(min(1, sleep_remaining))
                sleep_remaining -= 1

            if not self._running:
                break

            # Get min active timestamp and run collection
            min_active_ts = self._snapshot_manager.get_min_active_timestamp()
            self.collect(min_active_ts)

    def get_stats(self) -> Dict[str, Any]:
        """Get garbage collection statistics."""
        with self._lock:
            stats = dict(self._stats)
            stats['running'] = self._running
            stats['interval_seconds'] = self._interval_seconds
            stats['min_versions_to_keep'] = self._min_versions
            return stats

    def force_collect(self) -> int:
        """
        Force an immediate garbage collection run.

        Returns:
            Number of versions collected
        """
        min_active_ts = self._snapshot_manager.get_min_active_timestamp()
        return self.collect(min_active_ts)

    def is_running(self) -> bool:
        """Check if GC is running."""
        with self._lock:
            return self._running


class AggressiveVersionGC(VersionGarbageCollector):
    """
    Aggressive garbage collector variant.

    Collects versions more aggressively, suitable for high-write workloads
    where version chains grow quickly.
    """

    def __init__(
        self,
        version_store: IMVCCVersionStore,
        snapshot_manager: ISnapshotManager,
        max_versions_per_row: int = 10,
        max_total_versions: int = 100000
    ):
        """
        Initialize aggressive GC.

        Args:
            version_store: The version store to clean
            snapshot_manager: Provides min active timestamp
            max_versions_per_row: Max versions to keep per row
            max_total_versions: Max total versions before forced GC
        """
        super().__init__(version_store, snapshot_manager, min_versions_to_keep=1)
        self._max_per_row = max_versions_per_row
        self._max_total = max_total_versions

    def should_force_gc(self) -> bool:
        """Check if GC should be forced based on thresholds."""
        total_versions = self._version_store.get_version_count()
        return total_versions > self._max_total

    def collect(self, min_active_ts: int) -> int:
        """
        Aggressive collection that also enforces per-row limits.

        Extends base collection to also trim long version chains
        even if versions are newer than min_active_ts.
        """
        # First, do normal collection
        collected = super().collect(min_active_ts)

        # Then, trim long chains
        stats = self._version_store.get_stats()
        tables = stats.get('tables', {}).keys()

        for table in tables:
            row_ids = self._version_store.get_row_ids(table)

            for row_id in row_ids:
                chain = self._version_store.get_version_chain(table, row_id)

                # Trim if chain exceeds max
                while len(chain) > self._max_per_row:
                    # Remove oldest version
                    oldest = chain[-1]
                    if self._version_store.remove_version(
                        table, row_id, oldest.version_id
                    ):
                        collected += 1
                        chain = chain[:-1]
                    else:
                        break

        return collected
