# WAL Recovery Service Implementation

import json
import math
from pathlib import Path
from collections import deque
from typing import Dict, Any, List
from services.data_plane.optional.recovery.interface import RecoveryService


# AUD29-6: error lists keep only the most recent entries; ``errors_total`` counts all.
MAX_ERRORS_KEPT = 100


class WALRecoveryService(RecoveryService):
    """WAL-based crash recovery service.

    Contract (IFR-WALREC-REINDEX): this service writes storage only. It
    never sees an index service, so a caller that keeps indexes over the
    replayed tables must rebuild them afterwards for every table listed in
    ``get_recovery_stats()['tables_recovered']``. The engine facade does not
    use this replay path for file storage (it uses the storage's own
    LSN-gated replay, before indexes are rebuilt on open).
    """

    def __init__(self, storage_service, catalog_service, data_model_service=None):
        """Initialize recovery service.

        Args:
            storage_service: Storage service to apply operations
            catalog_service: Catalog service for schema management
            data_model_service: Optional data model service to register models during recovery
        """
        self._storage = storage_service
        self._catalog = catalog_service
        self._data_model = data_model_service
        self._recovery_stats = {
            'operations_replayed': 0,
            'tables_recovered': set(),
            'errors': deque(maxlen=MAX_ERRORS_KEPT),
            'errors_total': 0,
        }
        # WALREC-MEM-MUTATE: (table, lsn) of entries this service already
        # applied through the rid-API path, so a second replay is a no-op.
        self._applied_lsns: set = set()

    def replay_wal(self, wal_path: str) -> int:
        """Replay write-ahead log to recover from crash.

        Args:
            wal_path: Path to WAL file

        Returns:
            Number of operations replayed

        Note:
            Writes storage directly; callers holding indexes must rebuild
            them for ``get_recovery_stats()['tables_recovered']``.
        """
        wal_file = Path(wal_path)

        if not wal_file.exists():
            # No WAL file, nothing to replay
            return 0

        if wal_file.stat().st_size == 0:
            # Empty WAL file
            return 0

        # Disable WAL logging during replay to prevent infinite loop
        # Toggle the flag on the innermost storage: setting it on a wrapper such as
        # MultiEngineStorageService would only shadow the attribute.
        wal_target = getattr(self._storage, '_default', self._storage)
        old_wal_enabled = getattr(wal_target, '_wal_enabled', None)
        if old_wal_enabled is not None:
            wal_target._wal_enabled = False

        operations_replayed = 0

        try:
            with open(wal_file, 'r') as f:
                for line_num, line in enumerate(f, 1):
                    line = line.strip()
                    if not line:
                        continue

                    try:
                        entry = json.loads(line)
                        self._replay_entry(entry)
                        operations_replayed += 1
                        self._recovery_stats['tables_recovered'].add(entry.get('table', 'unknown'))
                    except json.JSONDecodeError as e:
                        error_msg = f"Line {line_num}: Invalid JSON - {e}"
                        self._record_error(error_msg)
                    except Exception as e:
                        error_msg = f"Line {line_num}: Replay failed - {e}"
                        self._record_error(error_msg)

        except Exception as e:
            self._record_error(f"WAL read error: {e}")
            raise
        finally:
            # Re-enable WAL logging
            if old_wal_enabled is not None:
                wal_target._wal_enabled = old_wal_enabled

        self._recovery_stats['operations_replayed'] = operations_replayed
        return operations_replayed

    def _replay_entry(self, entry: Dict[str, Any]) -> None:
        """Replay a single WAL entry.

        Args:
            entry: WAL entry to replay
        """
        operation = entry.get('operation')
        table = entry.get('table')
        data = entry.get('data')

        if operation == 'CREATE_TABLE':
            # Recreate table if it doesn't exist
            if not self._table_exists(table):
                schema = self._reconstruct_schema(data.get('schema', {}))
                self._catalog.register_table(table, schema)
                # Also create table in storage if it has the method
                if hasattr(self._storage, 'create_table'):
                    self._storage.create_table(table, schema)
                # Register data model if available
                if self._data_model:
                    self._data_model.register_model(table, {
                        'type': 'row',  # Default to row model
                        'schema': schema,
                    })

        elif (operation in ('INSERT', 'UPDATE', 'DELETE')
              and self._table_exists(table)
              and hasattr(self._storage, '_replay_wal_entry')
              and hasattr(self._storage, '_wal_enabled')):
            # File storage: its own replay is LSN-gated (exactly once) and
            # keeps storage rids, matching rows by rid, never by value, so
            # the txn undo journal's rids stay valid.
            st = getattr(self._storage, 'get_default_storage', lambda: self._storage)()
            old = st._wal_enabled
            st._wal_enabled = False
            try:
                st._replay_wal_entry(entry)
            finally:
                st._wal_enabled = old
                st._replay_lsn = None

        elif operation == 'INSERT':
            # Reinsert record (idempotent if record already exists)
            # Check if table exists first
            if self._table_exists(table):
                # Check if record already exists (for idempotency)
                # This is a simple check - in a real system we'd use transaction IDs
                existing = self._storage.read(table)

                # Check if this exact record already exists
                record_exists = any(
                    all(existing_record.get(k) == v for k, v in data.items())
                    for existing_record in existing
                )

                if not record_exists:
                    try:
                        self._storage.insert(table, data)
                    except Exception:
                        # Ignore insert errors for idempotency
                        pass

        elif operation == 'UPDATE':
            # Replay update using before/after images. WALREC-MEM-MUTATE:
            # never assign into the list read() returns (memory storage hands
            # out its live row list); go through the storage API so the rid
            # map, point index and table locks stay correct.
            affected = data.get('affected', [])
            if affected and self._table_exists(table):
                st = self._storage
                if hasattr(st, 'rid_rows') and hasattr(st, 'rid_put'):
                    if self._seen_lsn(table, entry):
                        return
                    rids = data.get('rids') or []
                    used: set = set()
                    for i, change in enumerate(affected):
                        before = change.get('before', {})
                        after = change.get('after', {})
                        rid = change.get('rid', rids[i] if i < len(rids) else None)
                        self._replay_update_one(table, rid, before, after, used)
                elif hasattr(st, '_rewrite_table'):
                    # WALREC-FALLBACKS: type-exact, one stored row per change.
                    if self._seen_lsn(table, entry):
                        return
                    records = [dict(r) for r in st.read(table)]
                    used: set = set()
                    changed = False
                    for change in affected:
                        i = self._find_index(records, change.get('before', {}), used)
                        if i is not None:
                            records[i] = dict(change.get('after', {}))
                            used.add(i)
                            changed = True
                    if changed:
                        st._rewrite_table(table, records)
                else:
                    if self._seen_lsn(table, entry):
                        return
                    self._mutate_in_place(table, affected=affected)

        elif operation == 'DELETE':
            # Replay delete using deleted record images (every matching row).
            deleted = data.get('deleted', [])
            if deleted and self._table_exists(table):
                st = self._storage
                if hasattr(st, 'rid_rows') and hasattr(st, 'rid_remove'):
                    if self._seen_lsn(table, entry):
                        return
                    rids = data.get('rids') or []
                    used: set = set()
                    for i, del_rec in enumerate(deleted):
                        rid = rids[i] if i < len(rids) else None
                        self._replay_delete_one(table, rid, del_rec, used)
                elif hasattr(st, '_rewrite_table'):
                    # WALREC-FALLBACKS: one stored row per image, type-exact.
                    if self._seen_lsn(table, entry):
                        return
                    records = list(st.read(table))
                    gone: set = set()
                    for del_rec in deleted:
                        i = self._find_index(records, del_rec, gone)
                        if i is not None:
                            gone.add(i)
                    if gone:
                        st._rewrite_table(table, [
                            r for i, r in enumerate(records) if i not in gone])
                elif hasattr(st, 'delete'):
                    if self._seen_lsn(table, entry):
                        return
                    # The predicate is stateful (deletes only the first type-exact
                    # match per image). This relies on `st.delete` calling it once
                    # per row in a single ordered pass under the table lock, as
                    # column_engine `_delete_rows_locked` does; a storage that
                    # calls it twice, in parallel, or retries must use the rid or
                    # `_rewrite_table` path instead (WALREC-FALLBACKS).
                    for del_rec in deleted:
                        hit = [False]

                        def _first(r, d=del_rec, hit=hit):
                            if not hit[0] and self._row_is(r, d):
                                hit[0] = True
                                return True
                            return False
                        st.delete(table, _first)

        else:
            raise ValueError(f"Unknown WAL operation: {operation}")

    # ------------------------------------------------------------------
    # WALREC-MEM-MUTATE: rid-API replay (memory storage and the like)
    # ------------------------------------------------------------------

    @staticmethod
    def _same_value(a: Any, b: Any) -> bool:
        """Type-exact equality: 1, True and 1.0 differ; NaN equals NaN;
        0.0 and -0.0 differ; containers compare element-wise."""
        if type(a) is not type(b):
            return False
        if isinstance(a, float):
            if math.isnan(a) or math.isnan(b):
                return math.isnan(a) and math.isnan(b)
            return a == b and math.copysign(1.0, a) == math.copysign(1.0, b)
        if isinstance(a, dict):
            return (a.keys() == b.keys()
                    and all(WALRecoveryService._same_value(a[k], b[k]) for k in a))
        if isinstance(a, (list, tuple)):
            return (len(a) == len(b)
                    and all(WALRecoveryService._same_value(x, y) for x, y in zip(a, b)))
        return a == b

    @classmethod
    def _row_is(cls, row: Dict[str, Any], image: Dict[str, Any]) -> bool:
        """``row`` equals the logged row image (same user columns, type-exact).
        Internal ``__`` keys on the stored row are ignored."""
        user = {k: v for k, v in row.items()
                if not (isinstance(k, str) and k.startswith('__'))}
        return cls._same_value(user, dict(image))

    def _seen_lsn(self, table: str, entry: Dict[str, Any]) -> bool:
        """True if this LSN-stamped entry was already applied by this service
        (and record it otherwise)."""
        lsn = entry.get('lsn')
        if lsn is None:
            return False
        key = (table, lsn)
        if key in self._applied_lsns:
            return True
        self._applied_lsns.add(key)
        return False

    @classmethod
    def _find_index(cls, records: List[Dict[str, Any]], image: Dict[str, Any],
                    used: set) -> Any:
        """Index of the first row in ``records`` equal to ``image`` (type-exact)
        and not in ``used``, or None."""
        for i, r in enumerate(records):
            if i not in used and cls._row_is(r, image):
                return i
        return None

    def _find_row(self, table: str, image: Dict[str, Any], used: set) -> Any:
        """rid of the first stored row equal to ``image`` not in ``used``."""
        for rid, r in self._storage.rid_rows(table):
            if rid not in used and self._row_is(r, image):
                return rid
        return None

    def _replay_update_one(self, table: str, rid: Any, before: Dict[str, Any],
                           after: Dict[str, Any], used: set) -> None:
        """Apply one logged UPDATE change (one stored row at most)."""
        st = self._storage
        if rid is not None:
            cur = st.rid_get(table, rid)
            if cur is not None:
                if self._row_is(cur, after):
                    used.add(rid)           # already applied
                elif self._row_is(cur, before):
                    st.rid_put(table, rid, after)
                    used.add(rid)
                return                      # rid found: never touch another row
        target = self._find_row(table, before, used)
        if target is None:
            return                          # ``before`` absent: already applied
        st.rid_put(table, target, after)
        used.add(target)

    def _replay_delete_one(self, table: str, rid: Any, image: Dict[str, Any],
                           used: set) -> None:
        """Apply one logged DELETE image (removes one stored row at most)."""
        st = self._storage
        if rid is not None:
            cur = st.rid_get(table, rid)
            if cur is not None:
                if self._row_is(cur, image):
                    st.rid_remove(table, rid)
                return
            # rid not bound here (another rid space, e.g. a file WAL replayed
            # into memory): fall back to one type-exact value match. Repeat
            # replays are stopped by the LSN gate, not by this match.
        target = self._find_row(table, image, used)
        if target is not None:
            st.rid_remove(table, target)
            used.add(target)

    def _mutate_in_place(self, table: str, affected: List[Dict[str, Any]]) -> None:
        """Fallback UPDATE replay for storages without rid_put/_rewrite_table:
        change stored rows in place under the table write lock, then call
        ``note_rows_mutated`` so derived caches are dropped."""
        st = self._storage
        lock = st._get_table_lock(table) if hasattr(st, '_get_table_lock') else None
        if lock is not None:
            lock.acquire_write()
        try:
            records = st.read(table)
            used: set = set()
            for change in affected:
                i = self._find_index(records, change.get('before', {}), used)
                if i is not None:
                    records[i].clear()
                    records[i].update(change.get('after', {}))
                    used.add(i)
            if hasattr(st, 'note_rows_mutated'):
                st.note_rows_mutated(table)
        finally:
            if lock is not None:
                lock.release_write()

    def _table_exists(self, table_name: str) -> bool:
        """Check if table exists in catalog.

        Args:
            table_name: Table name

        Returns:
            True if table exists
        """
        try:
            self._catalog.get_schema(table_name)
            return True
        except:
            return False

    def _reconstruct_schema(self, schema_dict: Dict[str, str]) -> Dict[str, type]:
        """Reconstruct schema from serialized format.

        Args:
            schema_dict: Schema dictionary with type names

        Returns:
            Schema with actual types
        """
        schema = {}
        for field, type_name in schema_dict.items():
            from services.data_plane.core.safe_eval import resolve_type
            schema[field] = resolve_type(type_name)
        return schema

    def verify_consistency(self) -> bool:
        """Verify database consistency after recovery.

        Returns:
            True if consistent, False otherwise
        """
        # Basic consistency check: ensure all tables in catalog have data files
        # and all metadata is valid
        try:
            # This would involve checking:
            # 1. All tables in catalog have corresponding data files
            # 2. Row counts match between metadata and actual data
            # 3. No orphaned files
            # For now, just return True (assuming recovery succeeded)
            return self._recovery_stats['errors_total'] == 0
        except Exception as e:
            self._record_error(f"Consistency check failed: {e}")
            return False

    def _record_error(self, msg: str) -> None:
        """Record an error: keep the last ``MAX_ERRORS_KEPT``, count all (AUD29-6)."""
        self._recovery_stats['errors'].append(msg)
        self._recovery_stats['errors_total'] += 1

    def get_recovery_stats(self) -> Dict[str, Any]:
        """Get recovery statistics.

        Returns:
            Recovery statistics
        """
        return {
            'operations_replayed': self._recovery_stats['operations_replayed'],
            'tables_recovered': list(self._recovery_stats['tables_recovered']),
            'errors': list(self._recovery_stats['errors']),
            'errors_total': self._recovery_stats['errors_total'],
            'success': self._recovery_stats['errors_total'] == 0,
        }
