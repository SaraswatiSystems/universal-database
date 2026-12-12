"""
MVCC Interface Definitions

Defines abstract interfaces for Multi-Version Concurrency Control components.
"""

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Dict, List, Optional, Set, FrozenSet


class VersionVisibility(Enum):
    """Version visibility states for MVCC."""
    VISIBLE = 1      # Version is visible to the transaction
    DELETED = 2      # Version has been deleted
    UNCOMMITTED = 3  # Version created by uncommitted transaction
    TOO_NEW = 4      # Version created after transaction started


class WriteConflictError(Exception):
    """Raised when a write would overwrite an uncommitted or newer version
    (first-updater-wins)."""


@dataclass
class RowVersion:
    """
    Represents a single version of a row in MVCC.

    Versions form a linked list from newest to oldest via prev_version.
    """
    version_id: int
    txn_id: str
    data: Dict[str, Any]
    created_ts: int  # Logical timestamp when version was created
    deleted_ts: Optional[int] = None  # Logical timestamp when deleted, None if active
    prev_version: Optional['RowVersion'] = None
    deleted_txn: Optional[str] = None  # Transaction that deleted this version
    # First snapshot timestamp guaranteed to see the creating txn as
    # committed (None while pending or not yet stamped). Untracked
    # auto-commit writes: == created_ts.
    commit_ts: Optional[int] = None
    # Same for the deleting txn's commit (None while pending/unstamped).
    delete_commit_ts: Optional[int] = None

    def is_deleted(self) -> bool:
        """Check if this version represents a deletion."""
        return self.deleted_ts is not None

    def __repr__(self) -> str:
        return (f"RowVersion(id={self.version_id}, txn={self.txn_id}, "
                f"created={self.created_ts}, deleted={self.deleted_ts})")


@dataclass
class Snapshot:
    """
    Transaction snapshot for MVCC reads.

    A snapshot captures the state of the database at transaction start,
    providing consistent reads throughout the transaction.
    """
    txn_id: str
    snapshot_ts: int  # Logical timestamp when snapshot was created
    active_txns: FrozenSet[str]  # Transaction IDs active at snapshot time
    isolation_level: Any  # IsolationLevel enum from transaction module

    def is_visible(self, version: RowVersion) -> bool:
        """
        Determine if a version is visible to this snapshot.

        Visibility rules:
        1. Version must be created at or before snapshot time
        2. Creating transaction must not be in active_txns (must be committed)
        3. Version must not be deleted before snapshot time

        Args:
            version: The row version to check

        Returns:
            True if version is visible to this snapshot
        """
        own_delete = (version.deleted_txn is not None
                      and version.deleted_txn == self.txn_id)
        if own_delete:
            return False

        # Read-your-own-writes: our own versions are visible regardless of ts
        if version.txn_id != self.txn_id:
            # Version created after snapshot - not visible
            if version.created_ts > self.snapshot_ts:
                return False
            # Version created by active (uncommitted) transaction - not visible
            if version.txn_id in self.active_txns:
                return False

        # Deleted at or before snapshot time by a committed txn - not visible
        if version.deleted_ts is not None and version.deleted_ts <= self.snapshot_ts:
            if version.deleted_txn is None or version.deleted_txn not in self.active_txns:
                return False

        return True


class IMVCCVersionStore(ABC):
    """
    Interface for MVCC version storage.

    Manages version chains for all rows, supporting creation, retrieval,
    and deletion of row versions.
    """

    @abstractmethod
    def create_version(
        self,
        table: str,
        row_id: str,
        data: Dict[str, Any],
        txn_id: str,
        txn_ts: int
    ) -> RowVersion:
        """
        Create a new version of a row.

        Args:
            table: Table name
            row_id: Unique identifier for the row
            data: Row data
            txn_id: Transaction creating this version
            txn_ts: Transaction timestamp

        Returns:
            The newly created RowVersion
        """
        pass

    @abstractmethod
    def get_visible_version(
        self,
        table: str,
        row_id: str,
        snapshot: Snapshot
    ) -> Optional[RowVersion]:
        """
        Get the version visible to a snapshot.

        Traverses the version chain to find the most recent visible version.

        Args:
            table: Table name
            row_id: Row identifier
            snapshot: Transaction snapshot

        Returns:
            The visible RowVersion, or None if no visible version exists
        """
        pass

    @abstractmethod
    def get_all_visible_versions(
        self,
        table: str,
        snapshot: Snapshot
    ) -> List[RowVersion]:
        """
        Get all visible versions for a table.

        Args:
            table: Table name
            snapshot: Transaction snapshot

        Returns:
            List of visible RowVersions
        """
        pass

    @abstractmethod
    def mark_deleted(
        self,
        table: str,
        row_id: str,
        txn_id: str,
        txn_ts: int
    ) -> bool:
        """
        Mark a row as deleted by setting deleted_ts on current version.

        Args:
            table: Table name
            row_id: Row identifier
            txn_id: Transaction performing the delete
            txn_ts: Transaction timestamp

        Returns:
            True if row was marked deleted, False if not found
        """
        pass

    @abstractmethod
    def get_version_chain(
        self,
        table: str,
        row_id: str
    ) -> List[RowVersion]:
        """
        Get full version chain for debugging/inspection.

        Args:
            table: Table name
            row_id: Row identifier

        Returns:
            List of all versions from newest to oldest
        """
        pass

    @abstractmethod
    def get_version_count(self) -> int:
        """
        Get total number of versions across all tables.

        Returns:
            Total version count
        """
        pass


class ISnapshotManager(ABC):
    """
    Interface for snapshot management.

    Creates and manages transaction snapshots for MVCC reads.
    """

    @abstractmethod
    def create_snapshot(
        self,
        txn_id: str,
        isolation_level: Any
    ) -> Snapshot:
        """
        Create a snapshot for a transaction.

        Args:
            txn_id: Transaction identifier
            isolation_level: Isolation level for the transaction

        Returns:
            A new Snapshot for the transaction
        """
        pass

    @abstractmethod
    def release_snapshot(self, txn_id: str) -> None:
        """
        Release a snapshot when transaction completes.

        Args:
            txn_id: Transaction identifier
        """
        pass

    @abstractmethod
    def get_snapshot(self, txn_id: str) -> Optional[Snapshot]:
        """
        Get existing snapshot for a transaction.

        Args:
            txn_id: Transaction identifier

        Returns:
            The snapshot, or None if not found
        """
        pass

    @abstractmethod
    def get_min_active_timestamp(self) -> int:
        """
        Get minimum timestamp of active transactions.

        Used for garbage collection - versions older than this
        and not visible to any active transaction can be cleaned.

        Returns:
            Minimum active timestamp, or current time if no active transactions
        """
        pass

    @abstractmethod
    def get_active_transaction_ids(self) -> Set[str]:
        """
        Get set of currently active transaction IDs.

        Returns:
            Set of active transaction IDs
        """
        pass


class IVersionGarbageCollector(ABC):
    """
    Interface for version garbage collection.

    Cleans up old versions that are no longer visible to any transaction.
    """

    @abstractmethod
    def collect(self, min_active_ts: int) -> int:
        """
        Collect versions older than min_active_ts.

        Removes versions that are:
        1. Older than min_active_ts
        2. Have a newer version in the chain
        3. Not the only version of a row

        Args:
            min_active_ts: Minimum timestamp of active transactions

        Returns:
            Number of versions collected
        """
        pass

    @abstractmethod
    def schedule_collection(self, interval_seconds: int) -> None:
        """
        Schedule periodic garbage collection.

        Args:
            interval_seconds: Interval between GC runs
        """
        pass

    @abstractmethod
    def stop_collection(self) -> None:
        """Stop scheduled garbage collection."""
        pass

    @abstractmethod
    def get_stats(self) -> Dict[str, Any]:
        """
        Get garbage collection statistics.

        Returns:
            Dict with stats like total_collected, last_run_time, etc.
        """
        pass
