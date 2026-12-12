"""
MVCC Snapshot Manager Implementation

Manages transaction snapshots for consistent reads in MVCC.
"""

import threading
import time
from typing import Any, Dict, Optional, Set

from .interface import ISnapshotManager, Snapshot


class SnapshotManager(ISnapshotManager):
    """
    Thread-safe snapshot manager for MVCC.

    Maintains a logical clock and tracks active transactions to create
    consistent snapshots for transaction reads.

    The logical clock increments with each new transaction, providing
    a total ordering of transactions.
    """

    def __init__(self):
        self._lock = threading.RLock()
        self._logical_clock = 0
        self._snapshots: Dict[str, Snapshot] = {}
        self._active_txns: Dict[str, int] = {}  # txn_id -> start_timestamp
        self._stats = {
            'snapshots_created': 0,
            'snapshots_released': 0,
        }

    def create_snapshot(
        self,
        txn_id: str,
        isolation_level: Any
    ) -> Snapshot:
        """
        Create a snapshot for a transaction.

        The snapshot captures:
        - Current logical timestamp
        - Set of currently active transaction IDs

        This provides snapshot isolation where the transaction sees
        a consistent view of data as of its start time.
        """
        with self._lock:
            # Increment logical clock for each new transaction
            self._logical_clock += 1
            snapshot_ts = self._logical_clock

            # Capture active transactions (excluding self)
            active_txns = frozenset(
                tid for tid in self._active_txns.keys()
                if tid != txn_id
            )

            snapshot = Snapshot(
                txn_id=txn_id,
                snapshot_ts=snapshot_ts,
                active_txns=active_txns,
                isolation_level=isolation_level
            )

            self._snapshots[txn_id] = snapshot
            self._active_txns[txn_id] = snapshot_ts
            self._stats['snapshots_created'] += 1

            return snapshot

    def release_snapshot(self, txn_id: str) -> None:
        """
        Release a snapshot when transaction completes.

        This removes the transaction from the active set,
        potentially allowing garbage collection of old versions.
        """
        with self._lock:
            if txn_id in self._snapshots:
                del self._snapshots[txn_id]
            if txn_id in self._active_txns:
                del self._active_txns[txn_id]
            self._stats['snapshots_released'] += 1

    def get_snapshot(self, txn_id: str) -> Optional[Snapshot]:
        """Get existing snapshot for a transaction."""
        with self._lock:
            return self._snapshots.get(txn_id)

    def current_timestamp(self) -> int:
        """Current logical clock value (not advanced)."""
        with self._lock:
            return self._logical_clock

    def get_min_active_timestamp(self) -> int:
        """
        Get minimum timestamp of active transactions.

        This is the low-water mark for garbage collection.
        Versions with deleted_ts < min_active_ts that have newer
        versions can be safely garbage collected.

        Returns:
            Minimum active timestamp, or current clock if no active transactions
        """
        with self._lock:
            if not self._active_txns:
                return self._logical_clock

            return min(self._active_txns.values())

    def get_active_transaction_ids(self) -> Set[str]:
        """Get set of currently active transaction IDs."""
        with self._lock:
            return set(self._active_txns.keys())

    def get_current_timestamp(self) -> int:
        """
        Get current logical timestamp without incrementing.

        Useful for non-transactional reads.
        """
        with self._lock:
            return self._logical_clock

    def advance_clock(self) -> int:
        """
        Advance the logical clock and return new timestamp.

        Used for operations that need a timestamp but don't
        create a full snapshot (e.g., write operations).
        """
        with self._lock:
            self._logical_clock += 1
            return self._logical_clock

    def is_transaction_active(self, txn_id: str) -> bool:
        """Check if a transaction is currently active."""
        with self._lock:
            return txn_id in self._active_txns

    def get_transaction_start_time(self, txn_id: str) -> Optional[int]:
        """Get the start timestamp of a transaction."""
        with self._lock:
            return self._active_txns.get(txn_id)

    def get_stats(self) -> Dict[str, Any]:
        """Get snapshot manager statistics."""
        with self._lock:
            return {
                'logical_clock': self._logical_clock,
                'active_transactions': len(self._active_txns),
                'snapshots_created': self._stats['snapshots_created'],
                'snapshots_released': self._stats['snapshots_released'],
                'min_active_timestamp': self.get_min_active_timestamp(),
            }

    def create_read_snapshot(self, isolation_level: Any) -> Snapshot:
        """
        Create a temporary snapshot for non-transactional reads.

        This creates a snapshot that sees the current committed state
        without registering as an active transaction.

        Args:
            isolation_level: Isolation level for visibility rules

        Returns:
            A snapshot for read-only access
        """
        with self._lock:
            # Don't increment clock for read-only snapshots
            snapshot_ts = self._logical_clock

            # Include all active transactions
            active_txns = frozenset(self._active_txns.keys())

            return Snapshot(
                txn_id="__read_only__",
                snapshot_ts=snapshot_ts,
                active_txns=active_txns,
                isolation_level=isolation_level
            )


class ReadCommittedSnapshotManager(SnapshotManager):
    """
    Snapshot manager variant for READ COMMITTED isolation.

    In READ COMMITTED, each statement sees a fresh snapshot of
    committed data, rather than using the transaction-start snapshot.
    """

    def refresh_snapshot(self, txn_id: str) -> Optional[Snapshot]:
        """
        Refresh the snapshot for a transaction.

        Creates a new snapshot at the current time while keeping
        the same transaction ID active.

        Args:
            txn_id: Transaction identifier

        Returns:
            New snapshot, or None if transaction not found
        """
        with self._lock:
            if txn_id not in self._active_txns:
                return None

            # Get current isolation level from existing snapshot
            old_snapshot = self._snapshots.get(txn_id)
            if old_snapshot is None:
                return None

            isolation_level = old_snapshot.isolation_level

            # Create new snapshot at current time
            snapshot_ts = self._logical_clock

            active_txns = frozenset(
                tid for tid in self._active_txns.keys()
                if tid != txn_id
            )

            snapshot = Snapshot(
                txn_id=txn_id,
                snapshot_ts=snapshot_ts,
                active_txns=active_txns,
                isolation_level=isolation_level
            )

            self._snapshots[txn_id] = snapshot
            return snapshot
