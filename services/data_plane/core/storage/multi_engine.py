# Multi-Engine Storage Service
# Routes storage operations to per-table engine backends.

import os
import uuid
from typing import Any, Callable, Dict, List, Optional, Set

from services.data_plane.core.storage.interface import (
    StorageService, ScanCursor, StorageSnapshot,
)
from services.data_plane.core.storage.lsm_storage import LSMStorageService
from services.data_plane.core.storage.btree_storage import BTreeStorageService
from services.data_plane.core.storage.cow_storage import CowStorageService


class MultiEngineStorageService(StorageService):
    """Storage service that supports multiple engine types per table.

    Each table can independently choose its storage engine:
      - 'row'    — default row-oriented store (memory, file, LSM, or B+Tree
                    depending on what was passed as ``default_storage``)
      - 'column' — column-oriented store (optimized for analytics / OLAP)
      - 'lsm'    — dedicated LSM-tree per table
      - 'btree'  — dedicated B+Tree per table
      - 'cow'    — copy-on-write B+tree (one CowTree directory per table, opt-in)

    The service transparently routes all StorageService operations
    (create_table, insert, read, update, delete) to the correct backend.
    """

    def __init__(
        self,
        default_storage: StorageService,
        column_engine=None,
        data_dir: Optional[str] = None,
    ):
        self._default = default_storage
        self._column_engine = column_engine
        self._data_dir = data_dir

        # table_name -> engine type string
        self._table_engine: Dict[str, str] = {}

        # Dedicated per-table storage instances for 'lsm' and 'btree'
        self._lsm_storage: Optional[StorageService] = None
        self._btree_storage: Optional[StorageService] = None
        self._cow_storage: Optional[CowStorageService] = None

        # Persisted so per-table engines are found again after reopen.
        # Only durable default engines persist it: memory storage must not read
        # or write a map left in a shared data_dir by another instance.
        from services.data_plane.core.storage.local import InProcessStorageService
        durable = data_dir and not isinstance(default_storage, InProcessStorageService)
        self._engine_map_path = (os.path.join(data_dir, '_table_engines.json')
                                 if durable else None)
        self._durable = bool(durable)
        self._load_engine_map()

    # ------------------------------------------------------------------
    # Engine registration
    # ------------------------------------------------------------------

    def register_engine(self, table_name: str, engine_type: str) -> None:
        """Register the engine type for a table before creating it."""
        self._table_engine[table_name] = engine_type
        self._save_engine_map()

    def forget_engine(self, table_name: str) -> None:
        """Drop ``table_name``'s engine-map entry, if any (crashed DDL cleanup)."""
        if self._table_engine.pop(table_name, None) is not None:
            self._save_engine_map()

    def get_engine_type(self, table_name: str) -> str:
        """Return the engine type for a table ('row' if not explicitly set)."""
        return self._table_engine.get(table_name, 'row')

    def get_available_engines(self) -> List[str]:
        """Return list of available engine types."""
        engines = ['row']
        if self._column_engine is not None:
            engines.append('column')
        engines.extend(['lsm', 'btree', 'cow'])
        return engines

    # ------------------------------------------------------------------
    # StorageService interface
    # ------------------------------------------------------------------

    def create_table(self, table_name: str, schema: Dict[str, type]) -> None:
        etype = self.get_engine_type(table_name)

        if etype == 'column':
            if self._column_engine is None:
                raise ValueError("Column store engine not available")
            self._column_engine.create_table(table_name, schema)

        elif etype == 'lsm':
            self._ensure_lsm_storage()
            self._lsm_storage.create_table(table_name, schema)

        elif etype == 'btree':
            self._ensure_btree_storage()
            self._btree_storage.create_table(table_name, schema)

        elif etype == 'cow':
            self._ensure_cow_storage()
            self._cow_storage.create_table(table_name, schema)

        else:  # 'row'
            self._default.create_table(table_name, schema)

    def insert(self, table_name: str, record: Dict[str, Any]) -> None:
        etype = self.get_engine_type(table_name)

        if etype == 'column':
            self._column_engine.insert(table_name, record)
        elif etype == 'lsm':
            self._lsm_storage.insert(table_name, record)
        elif etype == 'btree':
            self._btree_storage.insert(table_name, record)
        elif etype == 'cow':
            self._cow_storage.insert(table_name, record)
        else:
            self._default.insert(table_name, record)

    def read(self, table_name: str):
        etype = self.get_engine_type(table_name)

        if etype == 'column':
            return self._column_engine.scan(table_name)
        elif etype == 'lsm':
            return self._lsm_storage.read(table_name)
        elif etype == 'btree':
            return self._btree_storage.read(table_name)
        elif etype == 'cow':
            return self._cow_storage.read(table_name)
        else:
            return self._default.read(table_name)

    def update(self, table_name: str, predicate, updates: Dict[str, Any]) -> int:
        etype = self.get_engine_type(table_name)

        if etype == 'column':
            return self._column_engine.update(table_name, predicate, updates)
        elif etype == 'lsm':
            return self._lsm_storage.update(table_name, predicate, updates)
        elif etype == 'btree':
            return self._btree_storage.update(table_name, predicate, updates)
        elif etype == 'cow':
            return self._cow_storage.update(table_name, predicate, updates)
        else:
            return self._default.update(table_name, predicate, updates)

    def delete(self, table_name: str, predicate) -> int:
        etype = self.get_engine_type(table_name)

        if etype == 'column':
            return self._column_engine.delete_rows(table_name, predicate)
        elif etype == 'lsm':
            return self._lsm_storage.delete(table_name, predicate)
        elif etype == 'btree':
            return self._btree_storage.delete(table_name, predicate)
        elif etype == 'cow':
            return self._cow_storage.delete(table_name, predicate)
        else:
            return self._default.delete(table_name, predicate)

    # ------------------------------------------------------------------
    # Extended methods used by the rest of the system
    # ------------------------------------------------------------------

    def list_tables(self) -> List[str]:
        """List all tables across all engines."""
        tables: Set[str] = set()

        if hasattr(self._default, 'list_tables'):
            tables.update(self._default.list_tables())
        elif hasattr(self._default, '_tables'):
            tables.update(self._default._tables.keys())

        if self._column_engine is not None:
            tables.update(self._column_engine.list_tables())

        if self._lsm_storage is not None and hasattr(self._lsm_storage, 'list_tables'):
            tables.update(self._lsm_storage.list_tables())

        if self._btree_storage is not None and hasattr(self._btree_storage, 'list_tables'):
            tables.update(self._btree_storage.list_tables())

        if self._cow_storage is not None:
            tables.update(self._cow_storage.list_tables())

        return list(tables)

    def get_schema(self, table_name: str) -> Optional[Dict[str, type]]:
        """Get schema for a table from whichever engine owns it."""
        etype = self.get_engine_type(table_name)

        if etype == 'column':
            return self._column_engine.get_schema(table_name)
        elif etype == 'lsm' and self._lsm_storage is not None:
            return self._lsm_storage.get_schema(table_name)
        elif etype == 'btree' and self._btree_storage is not None:
            return self._btree_storage.get_schema(table_name)
        elif etype == 'cow' and self._cow_storage is not None:
            return self._cow_storage.get_schema(table_name)
        else:
            if hasattr(self._default, 'get_schema'):
                return self._default.get_schema(table_name)
            return None

    def scan_with_predicates(self, table_name: str, predicates: List[Dict[str, Any]],
                             columns: Optional[List[str]] = None) -> List[Dict[str, Any]]:
        """Predicate scan routed to the table's engine (falls back to read + filter)."""
        engine = self._get_engine(table_name)
        if engine is self._default and hasattr(engine, 'scan_with_predicates'):
            return engine.scan_with_predicates(table_name, predicates, columns)
        if all(p.get('op', '=') == '=' for p in predicates):
            # PERF-SCAN: equality-only fast path (same `==` on r.get as the
            # generic path, so None / missing columns match identically).
            src = self.read(table_name)
            if len(predicates) == 1:
                c, v = predicates[0]['column'], predicates[0]['value']
                rows = [r for r in src if r.get(c) == v]
            else:
                kv = [(p['column'], p['value']) for p in predicates]
                rows = [r for r in src if all(r.get(c) == v for c, v in kv)]
            if columns:
                rows = [{c: r.get(c) for c in columns} for r in rows]
            return rows
        ops = {'=': lambda a, b: a == b, '!=': lambda a, b: a != b,
               '>': lambda a, b: a is not None and a > b, '<': lambda a, b: a is not None and a < b,
               '>=': lambda a, b: a is not None and a >= b, '<=': lambda a, b: a is not None and a <= b}
        rows = [r for r in self.read(table_name)
                if all(ops[p.get('op', '=')](r.get(p['column']), p['value']) for p in predicates)]
        if columns:
            rows = [{c: r.get(c) for c in columns} for r in rows]
        return rows

    def drop_table(self, table_name: str) -> None:
        """Drop a table from whichever engine owns it."""
        engine = self._get_engine(table_name)
        if engine is None or not hasattr(engine, 'drop_table'):
            raise NotImplementedError(f"Engine for '{table_name}' cannot drop tables")
        engine.drop_table(table_name)
        self._table_engine.pop(table_name, None)
        self._save_engine_map()

    def table_exists(self, table_name: str) -> bool:
        """Check if a table exists in any engine."""
        return table_name in self.list_tables()

    # ------------------------------------------------------------------
    # Priority 3: Extended Storage Interface
    # ------------------------------------------------------------------

    def get_table_stats(self, table_name: str) -> Dict[str, Any]:
        """Return statistics for the query planner."""
        engine = self._get_engine(table_name)
        if hasattr(engine, 'get_table_stats'):
            return engine.get_table_stats(table_name)
        # Fallback for engines without get_table_stats
        rows = self.read(table_name)
        import json, sys
        total = sum(sys.getsizeof(json.dumps(r, default=str)) for r in rows) if rows else 0
        return {
            'row_count': len(rows),
            'avg_row_size': round(total / len(rows), 2) if rows else 0,
            'page_count': 0,
            'total_size_bytes': total,
            'schema': self.get_schema(table_name) or {},
        }

    def insert_batch(self, table_name: str,
                     records: List[Dict[str, Any]]) -> int:
        """Bulk-insert multiple records efficiently."""
        engine = self._get_engine(table_name)
        if hasattr(engine, 'insert_batch'):
            return engine.insert_batch(table_name, records)
        for r in records:
            self.insert(table_name, r)
        return len(records)

    def begin_scan(self, table_name: str,
                   columns: Optional[List[str]] = None,
                   predicate: Optional[Callable] = None) -> ScanCursor:
        """Begin a streaming scan over a table."""
        engine = self._get_engine(table_name)
        if hasattr(engine, 'begin_scan'):
            return engine.begin_scan(table_name, columns, predicate)
        # Fallback
        rows = self.read(table_name)
        return _FallbackScanCursor(rows, columns, predicate)

    def create_snapshot(self, snapshot_id: Optional[str] = None) -> StorageSnapshot:
        """Create a point-in-time snapshot of all tables."""
        sid = snapshot_id or str(uuid.uuid4())
        tables: Dict[str, List[Dict[str, Any]]] = {}
        for tname in self.list_tables():
            # Deep-copy each row so the snapshot is isolated from future writes
            tables[tname] = [dict(r) for r in self.read(tname)]
        return StorageSnapshot(sid, tables)

    # ------------------------------------------------------------------
    # Proxy attributes for backward compatibility
    # ------------------------------------------------------------------

    def get_default_storage(self):
        """Return underlying default storage for backward compat."""
        return self._default

    def __getattr__(self, name: str):
        """Delegate unknown attribute lookups to the default storage backend.

        This allows callers that access storage-specific attributes such as
        ``_wal_dir``, ``checkpoint_wal``, or ``_tables`` to transparently
        reach the underlying default engine without being aware of the
        multi-engine wrapper.
        """
        # Avoid infinite recursion during __init__ before _default is set
        if name == '_default':
            raise AttributeError(name)
        try:
            return getattr(self._default, name)
        except AttributeError:
            raise AttributeError(
                f"'{type(self).__name__}' object has no attribute '{name}'"
            )

    def close(self) -> None:
        """Close the default engine and any lazily created per-table engines."""
        for engine in (self._default, self._lsm_storage, self._btree_storage,
                       self._cow_storage):
            if engine is not None and hasattr(engine, 'close'):
                engine.close()

    # ------------------------------------------------------------------
    # Private helpers
    # ------------------------------------------------------------------

    def _load_engine_map(self) -> None:
        """Restore the table→engine map and reopen engines that hold data."""
        if not self._engine_map_path or not os.path.exists(self._engine_map_path):
            return
        import json
        with open(self._engine_map_path) as f:
            self._table_engine = {k: v for k, v in json.load(f).items() if v != 'row'}
        if 'btree' in self._table_engine.values():
            self._ensure_btree_storage()
        if 'lsm' in self._table_engine.values():
            self._ensure_lsm_storage()
        if 'cow' in self._table_engine.values():
            self._ensure_cow_storage()

    def _save_engine_map(self) -> None:
        """Atomically persist non-default table→engine assignments."""
        if not self._engine_map_path:
            return
        import json
        os.makedirs(os.path.dirname(self._engine_map_path), exist_ok=True)
        tmp = self._engine_map_path + '.tmp'
        with open(tmp, 'w') as f:
            json.dump({k: v for k, v in self._table_engine.items() if v != 'row'}, f)
            if getattr(self._default, '_sync_mode', 'fsync') != 'none':
                f.flush()
                os.fsync(f.fileno())
        os.replace(tmp, self._engine_map_path)

    def _ensure_lsm_storage(self) -> None:
        """Lazily create the shared LSM storage service."""
        if self._lsm_storage is None:
            lsm_dir = None
            if self._data_dir and self._durable:  # memory DBs must not share on-disk LSM state
                lsm_dir = os.path.join(self._data_dir, '_lsm_tables')
            self._lsm_storage = LSMStorageService(
                data_dir=lsm_dir,
                sync_mode=getattr(self._default, '_sync_mode', 'fsync'))

    def _ensure_btree_storage(self) -> None:
        """Lazily create the shared B+Tree storage service."""
        if self._btree_storage is None:
            btree_dir = None
            if self._data_dir and self._durable:  # memory DBs stay in-memory
                btree_dir = os.path.join(self._data_dir, '_btree_tables')
            self._btree_storage = BTreeStorageService(
                data_dir=btree_dir,
                sync_mode=getattr(self._default, '_sync_mode', 'fsync'))

    def _ensure_cow_storage(self) -> None:
        """Lazily create the shared COW B+tree storage service."""
        if self._cow_storage is None:
            cow_dir = None
            if self._data_dir and self._durable:  # memory DBs use a private temp dir
                cow_dir = os.path.join(self._data_dir, '_cow_tables')
            self._cow_storage = CowStorageService(
                data_dir=cow_dir,
                sync_mode=getattr(self._default, '_sync_mode', 'fsync'))

    def set_table_key(self, table_name: str, column: Optional[str]) -> None:
        """Key column (primary key) a 'cow' table is keyed by; call between
        register_engine and create_table. Ignored for other engines."""
        if self.get_engine_type(table_name) == 'cow':
            self._ensure_cow_storage()
            self._cow_storage.set_table_key(table_name, column)

    def rid_engine(self, table_name: str):
        """The engine holding ``table_name`` if it keeps storage rids, else None
        (column tables keep none)."""
        eng = self._get_engine(table_name)
        return eng if eng is not None and hasattr(type(eng), 'rid_rows') else None

    # Equality-index point ops (KV-INDEX). Routed to the table's own engine;
    # None means "not supported / cannot answer" and the caller scans.
    def _eq_target(self, table_name: str):
        eng = self._get_engine(table_name)
        return eng if callable(getattr(type(eng), 'eq_lookup', None)) else None

    def eq_lookup(self, table_name: str, column: str, value: Any):
        eng = self._eq_target(table_name)
        return None if eng is None else eng.eq_lookup(table_name, column, value)

    def eq_dml_equivalent(self, table_name: str) -> bool:
        """P0b-1: True when the table's own engine says its eq_* ops equal the
        scan paths for dict queries (False/absent → callers scan as before)."""
        eng = self._eq_target(table_name)
        fn = getattr(eng, 'eq_dml_equivalent', None) if eng is not None else None
        return bool(fn(table_name)) if callable(fn) else False

    def eq_update(self, table_name: str, column: str, value: Any,
                  updates: Dict[str, Any], extra_pred=None):
        eng = self._eq_target(table_name)
        if eng is None:
            return None
        if extra_pred is None:
            return eng.eq_update(table_name, column, value, updates)
        return eng.eq_update(table_name, column, value, updates, extra_pred=extra_pred)

    def eq_delete(self, table_name: str, column: str, value: Any, extra_pred=None):
        eng = self._eq_target(table_name)
        if eng is None:
            return None
        if extra_pred is None:
            return eng.eq_delete(table_name, column, value)
        return eng.eq_delete(table_name, column, value, extra_pred=extra_pred)

    # Group commit (BATCH-FSYNC): fan out to every row engine that has it.
    def _batch_targets(self):
        out = []
        for eng in (self._default, getattr(self, '_lsm_storage', None),
                    getattr(self, '_btree_storage', None),
                    getattr(self, '_cow_storage', None)):
            if eng is not None and callable(getattr(eng, 'begin_batch', None)) \
                    and all(e is not eng for e in out):
                out.append(eng)
        return out

    def begin_batch(self) -> None:
        """Defer per-op fsyncs of the row engines until :meth:`end_batch`."""
        done = []
        try:
            for eng in self._batch_targets():
                eng.begin_batch()
                done.append(eng)
        except BaseException:
            for eng in done:
                eng.end_batch()
            raise

    def end_batch(self) -> None:
        """Close :meth:`begin_batch`; the outermost call fsyncs."""
        first_err = None
        for eng in self._batch_targets():
            try:
                eng.end_batch()
            except Exception as e:  # noqa: BLE001 - every engine must close
                first_err = first_err or e
        if first_err is not None:
            raise first_err

    def sync_batch_pending(self) -> None:
        """TOOLSTORE-G1-ATOM: make this thread's deferred batch writes durable
        in every row engine without ending the batch. No-op outside a batch."""
        for eng in self._batch_targets():
            fn = getattr(eng, 'sync_batch_pending', None)
            if callable(fn):
                fn()

    def _get_engine(self, table_name: str):
        """Return the underlying engine object for a table."""
        etype = self.get_engine_type(table_name)
        if etype == 'column':
            return self._column_engine
        elif etype == 'lsm':
            return self._lsm_storage
        elif etype == 'btree':
            return self._btree_storage
        elif etype == 'cow':
            return self._cow_storage
        return self._default


class _FallbackScanCursor(ScanCursor):
    """Simple cursor wrapping a materialized list of rows."""

    def __init__(self, rows, columns=None, predicate=None):
        self._iter = iter(rows)
        self._columns = columns
        self._predicate = predicate

    def __next__(self):
        while True:
            row = next(self._iter)
            if self._predicate and not self._predicate(row):
                continue
            if self._columns:
                return {c: row.get(c) for c in self._columns}
            return row
