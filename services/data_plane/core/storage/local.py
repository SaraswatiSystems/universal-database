# In-process Storage Service implementation
# Thread-safe version with per-table read-write locks

import itertools
import json
import sys
import threading
import uuid
from typing import Any, Callable, Dict, List, Optional

from services.data_plane.core.storage.interface import (
    StorageService, ScanCursor, StorageSnapshot,
)
from services.data_plane.core.concurrent.rw_lock import ReadWriteLock
from services.data_plane.core.storage import rid as rid_mod
from services.data_plane.core.storage import size_caps


class InProcessStorageService(StorageService):
    """
    Thread-safe in-process storage service.

    Uses per-table read-write locks to allow concurrent reads
    while serializing writes.
    """

    def __init__(self):
        self._tables: Dict[str, Dict] = {}
        self._table_locks: Dict[str, ReadWriteLock] = {}
        self._global_lock = threading.Lock()  # For table creation/deletion
        # Storage-side rid map (see storage/rid.py), created lazily per table:
        # table -> (id(row) -> rid, rid -> row object). Rows keep their dict
        # identity across in-place updates; an entry is valid only while the
        # reverse map still points at that very object.
        self._ridmap: Dict[str, tuple] = {}
        # Point index (POINT-INDEX): table -> {'ver', 'cols': {col -> {value
        # -> {id(row): row}}}}, valid while ver == _eq_mut[table]. insert()
        # and the eq_* writes maintain it; every other write bumps _eq_mut.
        self._eq_mut: Dict[str, int] = {}
        self._eq_idx: Dict[str, Dict[str, Any]] = {}

    def vacuum(self, table_name: str) -> Dict[str, int]:
        """Compact a table's row list; memory storage keeps no dead tuples.

        Rows carrying an MVCC ``__xmax__`` != 0 are dropped (same rule as the
        file engine); otherwise this is a cheap no-op.

        Returns:
            Dict with 'dead_removed' and 'live_remaining' counts.

        Raises:
            ValueError: If the table does not exist.
        """
        if table_name not in self._tables:
            raise ValueError(f"Table '{table_name}' does not exist")
        lock = self._get_table_lock(table_name)
        lock.acquire_write()
        try:
            self._eq_bump(table_name)
            rows = self._tables[table_name]["rows"]
            live = [r for r in rows
                    if not (isinstance(r, dict) and r.get('__xmax__', 0) != 0)]
            dead = len(rows) - len(live)
            if dead:
                self._tables[table_name]["rows"] = live
                self._rid_prune(table_name, live)
            return {'dead_removed': dead, 'live_remaining': len(live)}
        finally:
            lock.release_write()

    def _get_table_lock(self, table_name: str) -> ReadWriteLock:
        """Get or create lock for a table."""
        with self._global_lock:
            if table_name not in self._table_locks:
                self._table_locks[table_name] = ReadWriteLock()
            lock = self._table_locks[table_name]
        return lock

    def create_table(self, table_name: str, schema: Dict[str, type]) -> None:
        """Create a new table with the given schema."""
        with self._global_lock:
            if table_name in self._tables:
                raise ValueError(f"Table already exists: {table_name}")
            self._tables[table_name] = {"schema": schema, "rows": []}
            self._eq_bump(table_name)
            self._table_locks[table_name] = ReadWriteLock()

    def drop_table(self, table_name: str) -> None:
        """Drop a table."""
        with self._global_lock:
            if table_name not in self._tables:
                raise KeyError(f"Unknown table: {table_name}")
            del self._tables[table_name]
            self._ridmap.pop(table_name, None)
            self._eq_bump(table_name)
            if table_name in self._table_locks:
                del self._table_locks[table_name]

    def insert(self, table_name: str, record: Dict[str, Any]) -> None:
        """Insert a record into a table."""
        with self._global_lock:                  # == _require_table + _get_table_lock
            if table_name not in self._tables:
                raise KeyError(f"Unknown table: {table_name}")
            lock = self._table_locks.get(table_name)
            if lock is None:
                lock = self._table_locks[table_name] = ReadWriteLock()
        size_caps.check_value(record)           # AUD8-8: before anything changes
        lock.acquire_write()
        try:
            # Copy the record (dict(x) not supported by AOT compiler)
            copy = {}
            for k in record:
                copy[k] = record[k]
            eq_mut = self._eq_mut
            before = eq_mut.get(table_name, 0)
            eq_mut[table_name] = before + 1          # == _eq_bump
            self._tables[table_name]["rows"].append(copy)
            if getattr(rid_mod._local, 'q', None):   # take_pending is None otherwise
                rid = rid_mod.take_pending(table_name)
                if rid is not None:
                    self._rid_bind(table_name, copy, rid)
            if table_name in self._eq_idx:           # _eq_note is a no-op otherwise
                self._eq_note(table_name, before, [(None, copy)])
        finally:
            lock.release_write()

    def read(self, table_name: str) -> List[Dict[str, Any]]:
        """Read all records from a table."""
        self._require_table(table_name)
        lock = self._get_table_lock(table_name)
        lock.acquire_read()
        try:
            result = self._tables[table_name]["rows"]
            return result
        finally:
            lock.release_read()

    def update(self, table_name: str, predicate: Callable, updates: Dict[str, Any]) -> int:
        """Update records matching predicate."""
        self._require_table(table_name)
        lock = self._get_table_lock(table_name)
        lock.acquire_write()
        try:
            before = self._eq_mut.get(table_name, 0)
            self._eq_bump(table_name)
            # Two-pass: evaluate against the pre-statement state, then mutate.
            hits = [row for row in self._tables[table_name]["rows"] if predicate(row)]
            for row in hits:                    # AUD8-8: refuse before any change
                size_caps.check_value(row, updates)
            if table_name in self._eq_idx:      # IFR-STORAGE-RID: keep eq cache
                changes = []
                for row in hits:
                    old = self._eq_old(table_name, row)
                    row.update(updates)
                    changes.append((old, row))
                self._eq_note(table_name, before, changes)
                return len(hits)
            for row in hits:
                row.update(updates)
            return len(hits)
        finally:
            lock.release_write()

    def delete(self, table_name: str, predicate: Callable) -> int:
        """Delete records matching predicate."""
        self._require_table(table_name)
        lock = self._get_table_lock(table_name)
        lock.acquire_write()
        try:
            self._eq_bump(table_name)
            kept = []
            count = 0
            for row in self._tables[table_name]["rows"]:
                if predicate(row):
                    count += 1
                else:
                    kept.append(row)
            self._tables[table_name]["rows"] = kept
            if count:
                self._rid_prune(table_name, kept)
            return count
        finally:
            lock.release_write()

    # ------------------------------------------------------------------
    # Point index (POINT-INDEX, 2026-11-15): eq_lookup / eq_update /
    # eq_delete without scanning. Derived from the row list on first use;
    # every write method bumps the table's counter, and only insert() and
    # the eq_* writes keep the maps current. Rows handed out by read() /
    # begin_scan() are the stored dicts: code that mutates those in place
    # bypasses this (and the rid map); every hit is re-checked against the
    # row, and a mismatch drops the index and falls back to a scan.
    # ------------------------------------------------------------------

    def _eq_bump(self, table_name: str) -> None:
        self._eq_mut[table_name] = self._eq_mut.get(table_name, 0) + 1

    def note_rows_mutated(self, table_name: str) -> None:
        """Callers that change stored row dicts in place (online DDL backfill,
        strip, rename, rollback) must call this, holding the table write
        lock, so the point-index cache is dropped rather than kept stale."""
        self._eq_bump(table_name)
        self._eq_idx.pop(table_name, None)

    def _eq_note(self, table_name: str, before: int, changes: List[tuple]) -> None:
        """Apply ``[(old_values | None, row | None)]`` to an index that was
        current at ``before``; drop it otherwise."""
        ix = self._eq_idx.get(table_name)
        if ix is None:
            return
        if ix['ver'] != before:
            del self._eq_idx[table_name]
            return
        for col in list(ix['cols']):
            m = ix['cols'][col]
            try:
                for old, row in changes:
                    if old is not None:
                        b = m.get(old.get(col))
                        if b is not None:
                            b.pop(old['__eq_id__'], None)
                            if not b:
                                del m[old.get(col)]
                    if row is not None:
                        m.setdefault(row.get(col), {})[id(row)] = row
            except TypeError:
                del ix['cols'][col]
        ix['ver'] = self._eq_mut.get(table_name, 0)

    def _eq_hits(self, table_name: str, column: str, value: Any) -> Optional[List[Dict[str, Any]]]:
        """Stored row objects with ``row[column] == value`` in storage order,
        or None if the index cannot answer. Caller holds the table lock."""
        try:
            hash(value)
        except TypeError:
            return None
        ver = self._eq_mut.get(table_name, 0)
        ix = self._eq_idx.get(table_name)
        if ix is None or ix['ver'] != ver:
            ix = self._eq_idx[table_name] = {'ver': ver, 'cols': {}}
        m = ix['cols'].get(column)
        if m is None:
            m = {}
            try:
                for r in self._tables[table_name]["rows"]:
                    m.setdefault(r.get(column), {})[id(r)] = r
            except (TypeError, AttributeError):
                return None
            ix['cols'][column] = m
        rows = list(m.get(value, {}).values())
        for r in rows:
            if r.get(column) != value:
                self._eq_idx.pop(table_name, None)
                return None
        if len(rows) > 1:
            want = {id(r) for r in rows}
            rows = [r for r in self._tables[table_name]["rows"] if id(r) in want]
        return rows

    def eq_lookup(self, table_name: str, column: str,
                  value: Any) -> Optional[List[Dict[str, Any]]]:
        """Copies of the rows with ``row[column] == value`` (storage order),
        or None if the index cannot answer."""
        self._require_table(table_name)
        lock = self._get_table_lock(table_name)
        lock.acquire_write()
        try:
            rows = self._eq_hits(table_name, column, value)
            return None if rows is None else [dict(r) for r in rows]
        finally:
            lock.release_write()

    def eq_dml_equivalent(self, table_name: str) -> bool:
        """P0b-1: eq_lookup / eq_update / eq_delete are exact equivalents of
        read+filter / update / delete with a dict query on this backend."""
        return True

    def eq_update(self, table_name: str, column: str, value: Any,
                  updates: Dict[str, Any],
                  extra_pred: Optional[Callable] = None) -> Optional[int]:
        """Indexed ``update(table, lambda r: r[column] == value [and extra_pred(r)],
        updates)``; None if the index cannot answer."""
        self._require_table(table_name)
        lock = self._get_table_lock(table_name)
        lock.acquire_write()
        try:
            rows = self._eq_hits(table_name, column, value)
            if rows is None:
                return None
            if extra_pred is not None:          # P0b-1: rest of a dict query
                rows = [r for r in rows if extra_pred(r)]
            for row in rows:                    # AUD8-8: refuse before any change
                size_caps.check_value(row, updates)
            before = self._eq_mut.get(table_name, 0)
            self._eq_bump(table_name)
            changes = []
            for row in rows:
                old = {c: row.get(c) for c in self._eq_idx[table_name]['cols']}
                old['__eq_id__'] = id(row)
                row.update(updates)
                changes.append((old, row))
            self._eq_note(table_name, before, changes)
            return len(rows)
        finally:
            lock.release_write()

    def eq_delete(self, table_name: str, column: str, value: Any,
                  extra_pred: Optional[Callable] = None) -> Optional[int]:
        """Indexed ``delete(table, lambda r: r[column] == value [and extra_pred(r)])``;
        None if the index cannot answer."""
        self._require_table(table_name)
        lock = self._get_table_lock(table_name)
        lock.acquire_write()
        try:
            rows = self._eq_hits(table_name, column, value)
            if rows is None:
                return None
            if extra_pred is not None:          # P0b-1: rest of a dict query
                rows = [r for r in rows if extra_pred(r)]
            if not rows:
                return 0
            before = self._eq_mut.get(table_name, 0)
            self._eq_bump(table_name)
            gone = {id(r) for r in rows}
            changes = []
            for row in rows:
                old = {c: row.get(c) for c in self._eq_idx[table_name]['cols']}
                old['__eq_id__'] = id(row)
                changes.append((old, None))
            table_rows = self._tables[table_name]["rows"]
            if len(rows) == 1:
                # common case: find the one row by identity, delete in place
                for i in range(len(table_rows) - 1, -1, -1):
                    if table_rows[i] is rows[0]:
                        del table_rows[i]
                        break
            else:
                self._tables[table_name]["rows"] = [
                    r for r in table_rows if id(r) not in gone]
            m = self._ridmap.get(table_name)
            if m is not None:
                for row in rows:
                    rid = m[0].pop(id(row), None)
                    if rid is not None and m[1].get(rid) is row:
                        del m[1][rid]
            self._eq_note(table_name, before, changes)
            return len(rows)
        finally:
            lock.release_write()

    # ------------------------------------------------------------------
    # Row identities (storage/rid.py): kept beside the rows, never in them
    # ------------------------------------------------------------------

    def _rid_bind(self, table_name: str, row: Dict[str, Any], rid: int) -> None:
        m = self._ridmap.get(table_name)
        if m is None:
            m = self._ridmap[table_name] = ({}, {})
        m[0][id(row)] = rid
        m[1][rid] = row

    def _rid_of(self, table_name: str, row: Dict[str, Any]) -> int:
        m = self._ridmap.get(table_name)
        if m is not None:
            rid = m[0].get(id(row))
            if rid is not None and m[1].get(rid) is row:
                return rid
        rid = rid_mod.new_rid()
        self._rid_bind(table_name, row, rid)
        return rid

    def _rid_prune(self, table_name: str, rows: List[Dict[str, Any]]) -> None:
        """Keep rid entries only for ``rows`` (the table's surviving row objects)."""
        m = self._ridmap.get(table_name)
        if m is None:
            return
        by_id, by_rid = m
        new_id: Dict[int, int] = {}
        new_rid: Dict[int, Dict[str, Any]] = {}
        for r in rows:
            rid = by_id.get(id(r))
            if rid is not None and by_rid.get(rid) is r:
                new_id[id(r)] = rid
                new_rid[rid] = r
        self._ridmap[table_name] = (new_id, new_rid)

    def rid_rows(self, table_name: str) -> List[tuple]:
        """``[(rid, row), ...]`` in storage order (rows are the stored dicts)."""
        self._require_table(table_name)
        lock = self._get_table_lock(table_name)
        lock.acquire_write()
        try:
            rows = self._tables[table_name]["rows"]
            m = self._ridmap.get(table_name)
            if m is None:
                m = self._ridmap[table_name] = ({}, {})
            by_id, by_rid = m
            out = []
            append = out.append
            for r in rows:                      # inlined _rid_of (hot: O(table))
                rid = by_id.get(id(r))
                if rid is None or by_rid.get(rid) is not r:
                    rid = rid_mod.new_rid()
                    by_id[id(r)] = rid
                    by_rid[rid] = r
                append((rid, r))
            return out
        finally:
            lock.release_write()

    # IFR-STORAGE-RID: the rid map holds only rows that are in the table's
    # row list. Every path that drops a row from the list (delete, eq_delete,
    # rid_remove, vacuum, clear_table, drop_table) drops its rid entry too,
    # so ``by_rid[rid]`` being present means the row is live: no scan.

    @staticmethod
    def _row_pos(rows: List[Dict[str, Any]], row: Dict[str, Any]) -> int:
        """Index of the object ``row`` in ``rows`` (identity), or -1."""
        if rows and rows[-1] is row:            # undo of a fresh append
            return len(rows) - 1
        i = 0
        try:
            while True:
                # list.index tests identity before ==, in C; a distinct but
                # equal dict before ``row`` is skipped by the ``is`` check.
                i = rows.index(row, i)
                if rows[i] is row:
                    return i
                i += 1
        except ValueError:
            return -1

    def _eq_old(self, table_name: str, row: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        ix = self._eq_idx.get(table_name)
        if ix is None:
            return None
        old = {c: row.get(c) for c in ix['cols']}
        old['__eq_id__'] = id(row)
        return old

    def rid_candidates(self, table_name: str, column: str,
                       value: Any) -> Optional[List[tuple]]:
        """``[(rid, row copy)]`` with ``row[column] == value`` in storage
        order via the point index, or None if it cannot answer."""
        self._require_table(table_name)
        lock = self._get_table_lock(table_name)
        lock.acquire_write()
        try:
            rows = self._eq_hits(table_name, column, value)
            if rows is None:
                return None
            m = self._ridmap.get(table_name)
            if m is None:
                m = self._ridmap[table_name] = ({}, {})
            by_id, by_rid = m
            out = []
            for r in rows:
                rid = by_id.get(id(r))
                if rid is None or by_rid.get(rid) is not r:
                    rid = rid_mod.new_rid()
                    by_id[id(r)] = rid
                    by_rid[rid] = r
                out.append((rid, dict(r)))
            return out
        finally:
            lock.release_write()

    def rid_get(self, table_name: str, rid: int) -> Optional[Dict[str, Any]]:
        """Copy of the row with ``rid``, or None."""
        self._require_table(table_name)
        lock = self._get_table_lock(table_name)
        lock.acquire_read()                     # IFR-MEM-F1: rid_put races the copy
        try:
            m = self._ridmap.get(table_name)
            row = m[1].get(rid) if m else None
            if row is None:
                return None
            return dict(row)
        finally:
            lock.release_read()

    def rid_remove(self, table_name: str, rid: int) -> bool:
        """Delete exactly the one physical row with ``rid``; False if absent."""
        self._require_table(table_name)
        lock = self._get_table_lock(table_name)
        lock.acquire_write()
        try:
            m = self._ridmap.get(table_name)
            row = m[1].get(rid) if m else None
            if row is None:
                return False
            rows = self._tables[table_name]["rows"]
            i = self._row_pos(rows, row)
            before = self._eq_mut.get(table_name, 0)
            self._eq_bump(table_name)
            m[1].pop(rid, None)
            m[0].pop(id(row), None)
            if i < 0:                           # invariant broken: be safe
                self._eq_idx.pop(table_name, None)
                return False
            old = self._eq_old(table_name, row)
            del rows[i]
            if old is not None:
                self._eq_note(table_name, before, [(old, None)])
            return True
        finally:
            lock.release_write()

    def rid_put(self, table_name: str, rid: int, record: Dict[str, Any]) -> None:
        """Make the row with ``rid`` equal ``record`` (insert it if absent)."""
        self._require_table(table_name)
        lock = self._get_table_lock(table_name)
        size_caps.check_value(record)           # AUD8-8
        lock.acquire_write()
        try:
            before = self._eq_mut.get(table_name, 0)
            self._eq_bump(table_name)
            m = self._ridmap.get(table_name)
            row = m[1].get(rid) if m else None
            if row is not None:
                old = self._eq_old(table_name, row)
                row.clear()
                row.update(record)
                if old is not None:
                    self._eq_note(table_name, before, [(old, row)])
                return
            copy = dict(record)
            self._tables[table_name]["rows"].append(copy)
            self._rid_bind(table_name, copy, rid)
            if table_name in self._eq_idx:
                self._eq_note(table_name, before, [(None, copy)])
        finally:
            lock.release_write()

    def _require_table(self, table_name: str) -> None:
        """Ensure table exists."""
        with self._global_lock:
            if table_name not in self._tables:
                raise KeyError(f"Unknown table: {table_name}")

    def get_schema(self, table_name: str) -> Dict[str, type]:
        """Get schema for a table."""
        self._require_table(table_name)
        lock = self._get_table_lock(table_name)
        lock.acquire_read()
        try:
            return dict(self._tables[table_name]["schema"])
        finally:
            lock.release_read()

    def table_exists(self, table_name: str) -> bool:
        """Check if table exists."""
        with self._global_lock:
            exists = table_name in self._tables
        return exists

    def list_tables(self) -> List[str]:
        """List all table names."""
        with self._global_lock:
            names = list(self._tables.keys())
        return names

    def count(self, table_name: str) -> int:
        """Count records in a table."""
        self._require_table(table_name)
        lock = self._get_table_lock(table_name)
        lock.acquire_read()
        try:
            return len(self._tables[table_name]["rows"])
        finally:
            lock.release_read()

    def clear_table(self, table_name: str) -> int:
        """Clear all records from a table."""
        self._require_table(table_name)
        lock = self._get_table_lock(table_name)
        lock.acquire_write()
        try:
            self._eq_bump(table_name)
            count = len(self._tables[table_name]["rows"])
            self._tables[table_name]["rows"] = []
            self._ridmap.pop(table_name, None)
            return count
        finally:
            lock.release_write()

    # ------------------------------------------------------------------
    # Priority 3: Extended Storage Interface
    # ------------------------------------------------------------------

    def get_table_stats(self, table_name: str) -> Dict[str, Any]:
        """Return statistics for the query planner."""
        self._require_table(table_name)
        lock = self._get_table_lock(table_name)
        lock.acquire_read()
        try:
            rows = self._tables[table_name]["rows"]
            schema = self._tables[table_name]["schema"]
            row_count = len(rows)
            total_size = sum(
                sys.getsizeof(json.dumps(r, default=str)) for r in rows
            ) if rows else 0
            avg_row_size = total_size / row_count if row_count else 0
            return {
                'row_count': row_count,
                'avg_row_size': round(avg_row_size, 2),
                'page_count': 0,  # in-memory has no pages
                'total_size_bytes': total_size,
                'schema': dict(schema),
            }
        finally:
            lock.release_read()

    def insert_batch(self, table_name: str,
                     records: List[Dict[str, Any]]) -> int:
        """Bulk-insert multiple records efficiently."""
        self._require_table(table_name)
        lock = self._get_table_lock(table_name)
        for r in records:                       # AUD8-8: all-or-nothing
            size_caps.check_value(r)
        lock.acquire_write()
        try:
            self._eq_bump(table_name)
            rows = self._tables[table_name]["rows"]
            queued = bool(getattr(rid_mod._local, 'q', None))
            for r in records:
                copy = {}
                for k in r:
                    copy[k] = r[k]
                rows.append(copy)
                if queued:                      # IFR-MEM-F2: bind like insert()
                    rid = rid_mod.take_pending(table_name)
                    if rid is not None:
                        self._rid_bind(table_name, copy, rid)
            self._eq_idx.pop(table_name, None)
            return len(records)
        finally:
            lock.release_write()

    def begin_scan(self, table_name: str,
                   columns: Optional[List[str]] = None,
                   predicate: Optional[Callable] = None) -> ScanCursor:
        """Begin a streaming scan over a table."""
        self._require_table(table_name)
        lock = self._get_table_lock(table_name)
        lock.acquire_read()
        try:
            # AUD15-8-F1 r3: snapshot the row pointers at open (O(n) pointer
            # copy, rows are not copied). eq_delete / rid_remove delete in
            # place, so iterating the live list would shift indices: a delete
            # behind the cursor skipped a live row and an insert was yielded.
            # Rows inserted or deleted during the scan are not seen; a row
            # updated in place shows its state when yielded.
            rows = self._tables[table_name]["rows"][:]
        finally:
            lock.release_read()
        return _InMemoryScanCursor(iter(rows),
                                   columns=columns, predicate=predicate)

    def create_snapshot(self, snapshot_id: Optional[str] = None) -> StorageSnapshot:
        """Create a point-in-time snapshot of all tables."""
        sid = snapshot_id or str(uuid.uuid4())
        tables: Dict[str, List[Dict[str, Any]]] = {}
        with self._global_lock:
            for tname, tdata in self._tables.items():
                # Access _table_locks directly to avoid re-acquiring _global_lock
                lock = self._table_locks.get(tname)
                if lock is not None:
                    lock.acquire_read()
                    try:
                        tables[tname] = list(tdata["rows"])
                    finally:
                        lock.release_read()
                else:
                    tables[tname] = list(tdata["rows"])
        return StorageSnapshot(sid, tables)


class _InMemoryScanCursor(ScanCursor):
    """Cursor over a snapshot of in-memory rows."""

    def __init__(self, rows: List[Dict[str, Any]],
                 columns: Optional[List[str]] = None,
                 predicate: Optional[Callable] = None):
        self._rows = iter(rows)
        self._columns = columns
        self._predicate = predicate
        self._closed = False

    def __next__(self) -> Dict[str, Any]:
        if self._closed:
            raise StopIteration
        while True:
            row = next(self._rows)  # raises StopIteration naturally
            if self._predicate and not self._predicate(row):
                continue
            if self._columns:
                return {c: row.get(c) for c in self._columns}
            return row

    def close(self) -> None:
        self._closed = True
