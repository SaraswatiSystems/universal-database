"""
MVCC Version Store Implementation

Thread-safe in-process storage for row versions with version chain management.
"""

import threading
from typing import Any, Callable, Dict, List, Optional, Set, Tuple

from .interface import (
    IMVCCVersionStore,
    RowVersion,
    Snapshot,
    WriteConflictError,
)


class InProcessVersionStore(IMVCCVersionStore):
    """
    Thread-safe in-process MVCC version store.

    Stores version chains for all rows, where each row has a linked list
    of versions from newest to oldest.

    Thread safety is achieved using a global RLock for all operations.
    For higher concurrency, per-table locks could be used instead.
    """

    def __init__(self, clock: Optional[Callable[[], int]] = None):
        # table -> row_id -> latest RowVersion (head of version chain)
        self._versions: Dict[str, Dict[str, RowVersion]] = {}
        self._lock = threading.RLock()
        self._version_counter = 0
        self._total_versions = 0
        # Opt-in conflict tracking: txns registered via begin_txn (or that
        # pass a snapshot) stay pending until commit_txn/abort_txn. Writes
        # from untracked txns are auto-committed (legacy behaviour).
        self._tracked: Set[str] = set()
        self._pending: Set[str] = set()
        # Commit timestamps: a tracked txn's commit is stamped with
        # clock() + 1, the first snapshot ts that cannot have seen the txn
        # as active. Without a clock, commits are stamped lazily by GC
        # (conservatively, with the clock at GC time + 1).
        self._clock = clock
        self._writes: Dict[str, List[Tuple[RowVersion, str]]] = {}
        self._unstamped: List[Tuple[RowVersion, str, str]] = []
        # Rows touched by each pending txn, in first-touch order, so
        # abort_txn only walks those chains (AUD8-I-7). Txns that are not
        # pending (untracked writers) still take the full scan.
        self._touched: Dict[str, Dict[Tuple[str, str], None]] = {}

    def set_clock(self, clock: Callable[[], int]) -> None:
        """Set the logical clock used to stamp commit timestamps."""
        with self._lock:
            if self._clock is None:
                self._clock = clock

    def stamp_unknown_commits(self, ts: int) -> None:
        """Stamp commits that happened without a clock with ``ts``
        (must be >= clock + 1 at call time; conservative)."""
        with self._lock:
            for version, kind, txn in self._unstamped:
                if kind == 'c' and version.txn_id == txn and version.commit_ts is None:
                    version.commit_ts = ts
                elif (kind == 'd' and version.deleted_txn == txn
                      and version.delete_commit_ts is None):
                    version.delete_commit_ts = ts
            self._unstamped = []

    def _record(self, txn_id: str, version: RowVersion, kind: str,
                ts: int, table: str, row_id: str) -> None:
        if txn_id in self._pending:
            self._writes.setdefault(txn_id, []).append((version, kind))
            self._touched.setdefault(txn_id, {})[(table, row_id)] = None
        elif kind == 'c':
            version.commit_ts = ts
        else:
            version.delete_commit_ts = ts

    def begin_txn(self, txn_id: str) -> None:
        """Opt txn_id into commit tracking (its writes stay uncommitted
        until commit_txn/abort_txn)."""
        with self._lock:
            self._tracked.add(txn_id)

    def _note_write(self, txn_id: str, snapshot: Optional[Snapshot]) -> None:
        if snapshot is not None:
            self._tracked.add(txn_id)
        if txn_id in self._tracked:
            self._pending.add(txn_id)

    # -- commit tracking / write-write conflicts ---------------------------

    def commit_txn(self, txn_id: str) -> None:
        """Mark a transaction's writes as committed."""
        with self._lock:
            ts = self._clock() + 1 if self._clock is not None else None
            self._touched.pop(txn_id, None)
            for version, kind in self._writes.pop(txn_id, []):
                if kind == 'c':
                    version.commit_ts = ts
                else:
                    version.delete_commit_ts = ts
                if ts is None:
                    self._unstamped.append((version, kind, txn_id))
            self._pending.discard(txn_id)
            self._tracked.discard(txn_id)

    def abort_txn(self, txn_id: str) -> int:
        """Undo a transaction's writes: unlink its versions and clear its
        delete marks. Returns the number of versions removed.

        A pending (tracked) txn walks only the chains it touched, so the
        cost is proportional to its writes. Any other txn id falls back to
        scanning every chain (untracked writes are not indexed)."""
        with self._lock:
            removed = 0
            touched = self._touched.pop(txn_id, None)
            if txn_id in self._pending and touched is not None:
                targets = [(t, r) for (t, r) in touched
                           if r in self._versions.get(t, {})]
            else:
                targets = [(t, r) for t, rows in self._versions.items()
                           for r in rows]
            for table, row_id in targets:
                removed += self._abort_chain(table, row_id, txn_id)
            self._total_versions -= removed
            self._writes.pop(txn_id, None)
            self._pending.discard(txn_id)
            self._tracked.discard(txn_id)
            return removed

    def _abort_chain(self, table: str, row_id: str, txn_id: str) -> int:
        """Unlink txn_id's versions from one chain and clear its delete
        marks; drop the row if the chain empties. Caller holds _lock."""
        rows = self._versions[table]
        removed = 0
        newest = None  # last kept version (newer side)
        cur = rows[row_id]
        while cur is not None:
            nxt = cur.prev_version
            if cur.txn_id == txn_id:
                removed += 1
                if newest is None:
                    rows[row_id] = nxt
                else:
                    newest.prev_version = nxt
            else:
                if cur.deleted_txn == txn_id:
                    cur.deleted_ts = None
                    cur.deleted_txn = None
                    cur.delete_commit_ts = None
                newest = cur
            cur = nxt
        if rows[row_id] is None:
            del rows[row_id]
        return removed

    def is_txn_pending(self, txn_id: str) -> bool:
        """True if txn_id has written and not committed/aborted."""
        with self._lock:
            return txn_id in self._pending

    def _check_conflict(self, table: str, row_id: str, txn_id: str,
                        read_ts: int, snapshot: Optional[Snapshot]) -> None:
        """First-updater-wins: raise if the row's head was written (or
        deleted) by another txn that is uncommitted or newer than read_ts."""
        head = self._versions.get(table, {}).get(row_id)
        if head is None:
            return
        active = snapshot.active_txns if snapshot is not None else frozenset()
        writers = [(head.txn_id, head.created_ts)]
        if head.deleted_txn is not None:
            writers.append((head.deleted_txn, head.deleted_ts))
        for writer, ts in writers:
            if writer == txn_id:
                continue
            strict = snapshot is not None or txn_id in self._tracked
            if (writer in self._pending or writer in active
                    or (strict and ts > read_ts)):
                raise WriteConflictError(
                    f"write-write conflict on {table}/{row_id}: txn "
                    f"'{txn_id}' vs '{writer}' (ts {ts}, read_ts {read_ts})")

    def create_version(
        self,
        table: str,
        row_id: str,
        data: Dict[str, Any],
        txn_id: str,
        txn_ts: int,
        snapshot: Optional[Snapshot] = None
    ) -> RowVersion:
        """
        Create a new version of a row.

        The new version becomes the head of the version chain,
        with prev_version pointing to the previous head. When ``snapshot``
        is given, a write-write conflict check runs first.

        Raises:
            WriteConflictError: snapshot given and the head is uncommitted
                or newer than snapshot.snapshot_ts (another txn).
        """
        with self._lock:
            if snapshot is not None:
                self._check_conflict(table, row_id, txn_id,
                                     snapshot.snapshot_ts, snapshot)
            else:
                # Always refuse to overwrite a foreign uncommitted version
                head = self._versions.get(table, {}).get(row_id)
                for w in ((head.txn_id, head.deleted_txn) if head else ()):
                    if w is not None and w != txn_id and w in self._pending:
                        raise WriteConflictError(
                            f"write-write conflict on {table}/{row_id}: txn "
                            f"'{txn_id}' vs uncommitted '{w}'")
            self._note_write(txn_id, snapshot)
            self._version_counter += 1
            if table not in self._versions:
                self._versions[table] = {}
            prev_version = self._versions[table].get(row_id)

            new_version = RowVersion(
                version_id=self._version_counter,
                txn_id=txn_id,
                data=data.copy(),  # Deep copy to prevent external modification
                created_ts=txn_ts,
                deleted_ts=None,
                prev_version=prev_version
            )

            self._versions[table][row_id] = new_version
            self._total_versions += 1
            self._record(txn_id, new_version, 'c', txn_ts, table, row_id)
            return new_version

    def get_visible_version(
        self,
        table: str,
        row_id: str,
        snapshot: Snapshot
    ) -> Optional[RowVersion]:
        """
        Get the version visible to a snapshot.

        Traverses the version chain from newest to oldest,
        returning the first version that passes visibility checks.
        """
        with self._lock:
            if table not in self._versions:
                return None

            current = self._versions[table].get(row_id)

            while current is not None:
                if snapshot.is_visible(current):
                    # Return a copy of the version to prevent modification
                    return RowVersion(
                        version_id=current.version_id,
                        txn_id=current.txn_id,
                        data=current.data.copy(),
                        created_ts=current.created_ts,
                        deleted_ts=current.deleted_ts,
                        prev_version=None,  # Don't expose internal chain
                        deleted_txn=current.deleted_txn,
                        commit_ts=current.commit_ts,
                        delete_commit_ts=current.delete_commit_ts
                    )
                # The newest version whose creator this snapshot sees is
                # deleted for it: the row is deleted. Never fall through to
                # an older version (that would resurrect pre-delete data).
                if (current.txn_id == snapshot.txn_id
                        or (current.created_ts <= snapshot.snapshot_ts
                            and current.txn_id not in snapshot.active_txns)):
                    return None
                current = current.prev_version

            return None

    def get_all_visible_versions(
        self,
        table: str,
        snapshot: Snapshot
    ) -> List[RowVersion]:
        """
        Get all visible versions for a table.

        Iterates through all rows and returns visible versions.
        """
        with self._lock:
            if table not in self._versions:
                return []

            visible = []
            for row_id in self._versions[table]:
                version = self.get_visible_version(table, row_id, snapshot)
                if version is not None:
                    visible.append(version)

            return visible

    def mark_deleted(
        self,
        table: str,
        row_id: str,
        txn_id: str,
        txn_ts: int,
        snapshot: Optional[Snapshot] = None
    ) -> bool:
        """
        Mark a row as deleted by setting deleted_ts on the current version.

        Note: This modifies the existing version rather than creating a new one.

        Raises:
            WriteConflictError: on a write-write conflict (see update_version).
        An alternative approach would create a tombstone version.
        """
        with self._lock:
            if table not in self._versions:
                return False

            current = self._versions[table].get(row_id)
            if current is None:
                return False

            read_ts = snapshot.snapshot_ts if snapshot is not None else txn_ts
            self._check_conflict(table, row_id, txn_id, read_ts, snapshot)

            # Already deleted by this same txn: idempotent no-op
            if current.deleted_ts is not None:
                return False
            current.deleted_ts = txn_ts
            current.deleted_txn = txn_id
            self._note_write(txn_id, snapshot)
            self._record(txn_id, current, 'd', txn_ts, table, row_id)
            return True

    def update_version(
        self,
        table: str,
        row_id: str,
        data: Dict[str, Any],
        txn_id: str,
        txn_ts: int,
        snapshot: Optional[Snapshot] = None
    ) -> Optional[RowVersion]:
        """
        Update a row by creating a new version.

        This is semantically equivalent to create_version but is named
        differently for clarity in the API.

        Args:
            table: Table name
            row_id: Row identifier
            data: New row data
            txn_id: Transaction performing the update
            txn_ts: Transaction timestamp

        Returns:
            The new version, or None if row doesn't exist

        Raises:
            WriteConflictError: the head was written by another txn that is
                uncommitted or newer than the snapshot (txn_ts if no
                snapshot); first-updater-wins.
        """
        with self._lock:
            # Check if row exists (has any version)
            if table not in self._versions or row_id not in self._versions[table]:
                return None

            read_ts = snapshot.snapshot_ts if snapshot is not None else txn_ts
            self._check_conflict(table, row_id, txn_id, read_ts, snapshot)
            return self.create_version(table, row_id, data, txn_id, txn_ts)

    def get_version_chain(
        self,
        table: str,
        row_id: str
    ) -> List[RowVersion]:
        """
        Get full version chain for debugging/inspection.

        Returns versions from newest to oldest.
        """
        with self._lock:
            if table not in self._versions:
                return []

            chain = []
            current = self._versions[table].get(row_id)

            while current is not None:
                # Return copies without internal chain links
                chain.append(RowVersion(
                    version_id=current.version_id,
                    txn_id=current.txn_id,
                    data=current.data.copy(),
                    created_ts=current.created_ts,
                    deleted_ts=current.deleted_ts,
                    prev_version=None,
                    deleted_txn=current.deleted_txn,
                    commit_ts=current.commit_ts,
                    delete_commit_ts=current.delete_commit_ts
                ))
                current = current.prev_version

            return chain

    def get_version_count(self) -> int:
        """Get total number of versions across all tables."""
        with self._lock:
            return self._total_versions

    def get_row_ids(self, table: str) -> List[str]:
        """
        Get all row IDs in a table.

        Args:
            table: Table name

        Returns:
            List of row IDs
        """
        with self._lock:
            if table not in self._versions:
                return []
            return list(self._versions[table].keys())

    def remove_deleted_row(self, table: str, row_id: str,
                           min_active_ts: int) -> int:
        """
        Remove a whole row chain whose head is a committed tombstone.

        The row is removed only if its head is deleted, the delete is
        committed per this store (neither the creating nor the deleting
        txn is pending) and the delete's ``delete_commit_ts <= min_active_ts``
        (keyed on the deleter's COMMIT, not ``deleted_ts``: a snapshot taken
        while the deleter was pending still sees the row).

        Returns:
            Number of versions removed (0 if the row was kept)
        """
        with self._lock:
            rows = self._versions.get(table)
            head = rows.get(row_id) if rows else None
            if head is None or head.deleted_ts is None:
                return 0
            if head.txn_id in self._pending:
                return 0
            if head.deleted_txn is not None and head.deleted_txn in self._pending:
                return 0
            if (head.delete_commit_ts is None
                    or head.delete_commit_ts > min_active_ts):
                return 0
            count = 0
            cur = head
            while cur is not None:
                count += 1
                cur = cur.prev_version
            del rows[row_id]
            self._total_versions -= count
            return count

    def remove_version(self, table: str, row_id: str, version_id: int) -> bool:
        """
        Remove a specific version from the chain.

        Used by garbage collection to remove old versions.

        Args:
            table: Table name
            row_id: Row identifier
            version_id: Version to remove

        Returns:
            True if version was removed
        """
        with self._lock:
            if table not in self._versions:
                return False

            current = self._versions[table].get(row_id)
            if current is None:
                return False

            # If head is the target, we can only remove if there's a prev
            if current.version_id == version_id:
                if current.prev_version is not None:
                    self._versions[table][row_id] = current.prev_version
                    self._total_versions -= 1
                    return True
                else:
                    # Don't remove the only version
                    return False

            # Walk the chain to find the version to remove
            prev = current
            current = current.prev_version

            while current is not None:
                if current.version_id == version_id:
                    # Unlink this version from the chain
                    prev.prev_version = current.prev_version
                    self._total_versions -= 1
                    return True
                prev = current
                current = current.prev_version

            return False

    def clear_table(self, table: str) -> int:
        """
        Clear all versions for a table.

        Args:
            table: Table name

        Returns:
            Number of versions cleared
        """
        with self._lock:
            if table not in self._versions:
                return 0

            count = 0
            for row_id in self._versions[table]:
                current = self._versions[table][row_id]
                while current is not None:
                    count += 1
                    current = current.prev_version

            del self._versions[table]
            self._total_versions -= count
            return count

    def get_stats(self) -> Dict[str, Any]:
        """
        Get version store statistics.

        Returns:
            Dict with statistics
        """
        with self._lock:
            table_stats = {}
            for table in self._versions:
                row_count = len(self._versions[table])
                version_count = 0
                for row_id in self._versions[table]:
                    current = self._versions[table][row_id]
                    while current is not None:
                        version_count += 1
                        current = current.prev_version
                table_stats[table] = {
                    'rows': row_count,
                    'versions': version_count,
                    'avg_versions_per_row': version_count / row_count if row_count > 0 else 0
                }

            return {
                'total_versions': self._total_versions,
                'total_tables': len(self._versions),
                'version_counter': self._version_counter,
                'tables': table_stats
            }
