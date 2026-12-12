# Database Engine Entry Point

import contextlib
import copy
import functools
import json
import os
import math
import re
import threading
from typing import Any, Callable, Dict, Iterable, Iterator, List, Optional, Tuple, Union
from engine.registry import FeatureRegistry, create_registry
from services.data_plane.core.transaction.interface import IsolationLevel
from services.data_plane.core.transaction.local import DeadlockError, LockTimeoutError
from services.data_plane.core.storage import rid as rid_mod
from services.data_plane.core.mvcc.shadow_store import MISSING as _MV_MISSING
from services.data_plane.optional.security.context import _CURRENT as _SEC_CURRENT
from contextvars import ContextVar as _ContextVar
# AUD30-UNSET-F3 (c): set while SQL/JSON (already ref-checked) runs a callable SET.
_SEC_ANALYSED_SET: '_ContextVar[Any]' = _ContextVar('_SEC_ANALYSED_SET', default=None)
# AUD30-UNSET-F3a: the one callable WHERE predicate an internal caller built itself
# (SQL/JSON DML, FK actions, undo, TTL purge, sql_upsert); exempt by identity only.
_SEC_ANALYSED_PRED: '_ContextVar[Any]' = _ContextVar('_SEC_ANALYSED_PRED', default=None)


@contextlib.contextmanager
def _sec_pred_exempt(pred: Any):
    """Exempt exactly ``pred`` (by identity) from the masked-callable refusal."""
    tok = _SEC_ANALYSED_PRED.set(pred if callable(pred) else None)
    try:
        yield
    finally:
        _SEC_ANALYSED_PRED.reset(tok)
from engine import sql_txn
import logging as _logging

_LOG = _logging.getLogger(__name__)

#: Storage types whose data_dir holds durable sidecar files (AUD12-6).
_DURABLE_STORAGE = ('file', 'lsm')


class IndexNotFoundError(KeyError):
    """find_by_index named an index that does not exist (KeyError subclass)."""

    def __str__(self) -> str:
        return str(self.args[0]) if self.args else ''


def _is_durable(cfg: Dict[str, Any]) -> bool:
    """True when ``cfg``'s storage_type persists sidecar metadata under data_dir."""
    return cfg.get('storage_type', 'memory') in _DURABLE_STORAGE

#: Test-only fault points (AUD5-1 crash injection): ``{point: callable}``.
_FAULTS: Dict[str, Any] = {}


def _fault(point: str) -> None:
    """Run the test hook registered for ``point``, if any (it may raise or exit)."""
    fn = _FAULTS.get(point)
    if fn is not None:
        fn(point)


class _AnnUnset:
    """Sentinel: annotation field not given (None means 'clear')."""
    __slots__ = ()

    def __repr__(self) -> str:
        return 'UNSET'

    def __bool__(self) -> bool:
        return False


ANN_UNSET = _AnnUnset()


_SAFE_TYPE_MAP = {
    'int': 'int', 'float': 'float', 'str': 'str', 'bool': 'bool',
    'bytes': 'bytes', 'list': 'list', 'dict': 'dict', 'tuple': 'tuple',
    'set': 'set', 'complex': 'complex', 'type': 'type', 'object': 'object',
}


class _PhantomNoWrites:
    """Execution wrapper for the NETC-6-F1 column-name probe: every write
    refuses (the probe must have no side effects); reads pass through."""

    _WRITES = frozenset(('insert', 'insert_batch', 'update', 'delete', 'upsert',
                         'delete_where', 'update_where', 'truncate'))

    def __init__(self, inner: Any) -> None:
        self._inner = inner

    def __getattr__(self, name: str) -> Any:
        if name in self._WRITES or name.startswith(('insert', 'update', 'delete')):
            def _refuse(*_a: Any, **_k: Any) -> Any:
                raise PermissionError("column-name probe never writes")
            return _refuse
        return getattr(self._inner, name)


class _FacadeWriteExecution:
    """Execution-service proxy: writes go through DatabaseEngine, reads pass through."""

    def __init__(self, engine: "DatabaseEngine", execution: Any):
        self._engine = engine
        self._execution = execution

    def _txn(self) -> Optional[str]:
        return getattr(self._engine._sql_ctx, 'txn_id', None)

    def declare_statement_events(self, table: str, events: List[str]) -> None:
        self._engine._declare_stmt_events(table, events)

    def stmt_rows_hint(self, table: str, n: int) -> None:
        """TS-2-AUTOCOMMIT-JOURNAL: the statement is about to insert ``n`` rows."""
        self._engine._stmt_rows_hint(table, n)

    def _sec(self, table: str) -> Tuple[Any, Any]:
        """(principal, hidden columns | None if unreadable); (None, None) when trusted."""
        if _SEC_CURRENT.get() is None:
            return None, None
        p = self._engine._sec_principal()
        if p is None:
            return None, None
        return p, self._engine._sql_vis(table, p)

    def select(self, table: str, query: Any) -> List[Dict[str, Any]]:
        """SQL table source: RLS + masking for a bound principal (before projection);
        hidden columns are dropped, an unreadable table is a missing one."""
        p, hidden = self._sec(table)
        if p is not None:
            if hidden is None:
                self._engine._sec_unknown_table(table, p)
            return self._engine._sec_fetch(
                table, query, lambda q: self._execution.select(table, q), p, hidden)
        return self._execution.select(table, query)

    def insert(self, table: str, data: Dict[str, Any]) -> None:
        """Hidden columns are shaped by DatabaseEngine.insert (SEC-WRITE-VIS);
        an unreadable table answers as a missing one (a write-only grant may
        still insert)."""
        p, hidden = self._sec(table)
        if p is None or hidden is not None:
            self._engine.insert(table, data, txn_id=self._txn())
            return
        g = self._engine._sec_gate
        try:
            g.table_writable(table, 'INSERT', p)
            from services.data_plane.optional.security.row_level_security import (
                RLSOperation)
            if g.is_secure(table) and not g._has_policy(table, RLSOperation.INSERT):
                g.check_write(table, 'INSERT', None, dict(data), p)  # audits, raises
            self._engine.insert(table, data, txn_id=self._txn())
        except PermissionError:
            raise KeyError(f"Unknown table: {table}") from None

    def update(self, table: str, query: Any, data: Dict[str, Any]) -> int:
        p, hidden = self._sec(table)
        if p is not None and hidden is None:
            self._engine._sec_unknown_table(table, p)
        # SET refs were checked by the SQL/JSON layer: exempt exactly this callable
        # (a nested facade update with another callable is still refused).
        tok = _SEC_ANALYSED_SET.set(data if callable(data) else None)
        try:
            with _sec_pred_exempt(query):  # WHERE refs checked by SQL/JSON too
                return self._engine.update(table, query, data, txn_id=self._txn())
        finally:
            _SEC_ANALYSED_SET.reset(tok)

    def delete(self, table: str, query: Any) -> int:
        p, hidden = self._sec(table)
        if p is not None and hidden is None:
            self._engine._sec_unknown_table(table, p)
        with _sec_pred_exempt(query):  # WHERE refs checked by SQL/JSON (AUD30-UNSET-F3a)
            return self._engine.delete(table, query, txn_id=self._txn())

    def __getattr__(self, name: str) -> Any:
        return getattr(self._execution, name)


class _SecCatalogView:
    """Catalog proxy for the SQL service (SEC-META-B): for a bound, gated
    principal an unreadable table raises the missing-table KeyError and hidden
    columns are absent from the schema. Pass-through otherwise."""

    def __init__(self, engine: "DatabaseEngine", catalog: Any):
        self._engine = engine
        self._catalog = catalog

    def _hidden(self, table: str) -> Tuple[Any, Any]:
        if _SEC_CURRENT.get() is None:
            return None, None
        p = self._engine._sec_principal()
        if p is None:
            return None, None
        return p, self._engine._sql_vis(table, p)

    def get_schema(self, table: str) -> Dict[str, Any]:
        """Schema as the bound principal may see it."""
        schema = self._catalog.get_schema(table)
        p, hidden = self._hidden(table)
        if p is None:
            return schema
        if hidden is None:
            raise KeyError(f"Unknown table: {table}")
        if not hidden:
            return schema
        return {c: t for c, t in schema.items() if c not in hidden}

    def relation_columns(self, name: str) -> Any:
        """AUD30-UNSET-F3 round 3: lower-cased output columns of view ``name``
        (None when it is not a view or its shape is unknown)."""
        if self._engine._sec_view_name(name) is None:
            return None
        return self._engine._sec_view_columns(name)

    def check_write_refs(self, table: str, cols: Any) -> None:
        """AUD30-UNSET-F3: refuse masked columns referenced by a write predicate
        or SET expression (PermissionError); no-op when nothing is bound."""
        self._engine._sec_refuse_masked_refs(table, cols)

    def positional_columns(self, table: str) -> List[str]:
        """Columns of a positional INSERT; refused when the caller has hidden
        columns (D3: no silent mis-assignment)."""
        cols = list(self.get_schema(table).keys())
        p, hidden = self._hidden(table)
        if p is not None and hidden:
            raise ValueError("INSERT requires an explicit column list")
        return cols

    def __getattr__(self, name: str) -> Any:
        return getattr(self._catalog, name)


#: Sentinel: ``ddl_add_column(default=...)`` not passed (vs. explicit DEFAULT NULL).
_NO_DEFAULT = object()
# realpath(audit.log) -> AuditLogger opened by an engine; takeover closes the stale one.
import weakref as _weakref
_AUDIT_HELD: 'Any' = _weakref.WeakValueDictionary()


class _CDCFloor:
    """``(table, seq, row) in floor``: at or below the newest logged (seq, row) of
    that table (CDC replay dedupe that survives log retention/compaction)."""

    def __init__(self) -> None:
        self._max: Dict[str, Tuple[int, int]] = {}

    def note(self, table: str, seq: int, row: int) -> None:
        if (seq, row) > self._max.get(table, (-1, -1)):
            self._max[table] = (seq, row)

    def __contains__(self, key: tuple) -> bool:
        table, seq, row = key
        return (seq, row) <= self._max.get(table, (-1, -1))

    def __bool__(self) -> bool:
        return True


class TriggerAbortError(RuntimeError):
    """Raised when a BEFORE trigger aborts an insert/update/delete."""


class AssetVersionConflict(Exception):
    """asset_put/asset_delete with a stale ``expected_version``."""

    def __init__(self, current_version: int):
        super().__init__(f"asset version conflict (current version {current_version})")
        self.current_version = current_version


class TransactionAlreadyCommitted(RuntimeError):
    """Raised by rollback_transaction for a txn past its durable commit point."""


class TransactionTimedOutError(RuntimeError):
    """AUD8-I-5: the txn was rolled back by the idle timeout (``txn_idle_timeout_s``)."""


class EnginePoisonedError(RuntimeError):
    """Raised on writes after a journal fsync failed; reopen the engine to recover."""


class EngineReadOnlyError(RuntimeError):
    """Raised on any write while the engine runs in read-only mode (AUD16-1:
    ``--read-only`` / ``DATABASE_READ_ONLY`` / ``engine._read_only = True``)."""

    def __init__(self, msg: str = "database is in read-only mode") -> None:
        super().__init__(msg)


class DDLIntentPendingError(RuntimeError):
    """DDL-CRASH-F1: an earlier DROP TABLE left an incomplete ``ddl_intent``
    whose forget steps still fail; new DDL is refused until a retry (the next
    DDL call) or a reopen completes it."""


class RollbackIncompleteError(EnginePoisonedError):
    """An undo step failed (ROLLBACK-POISON): the engine is poisoned, the txn keeps
    its locks and MVCC writer; retry ``rollback_transaction`` or reopen."""


class _EngineFKResolver:
    """Foreign-key resolver that reads/writes through a DatabaseEngine."""

    def __init__(self, engine: "DatabaseEngine"):
        self._engine = engine

    @staticmethod
    def _match(values: Dict[str, Any]):
        if len(values) == 1:
            (k, v), = values.items()
            return lambda r: r.get(k) == v
        items = tuple(values.items())
        return lambda r: all(r.get(k) == v for k, v in items)

    def _index_rows(self, table: str, values: Dict[str, Any]) -> Optional[List[Dict[str, Any]]]:
        """Rows matching ``values`` via a hash index on exactly those columns, or None
        if there is no such index. Caller holds the table lock."""
        index = self._engine._registry.index
        if not index:
            return None
        try:
            defs = index.list_indexes(table)
        except Exception:
            return None
        cols = set(values)
        rank = {'hash': 0, 'bitmap': 1, 'btree': 2, 'composite': 2}
        defs = sorted((d for d in defs if d.get('type') in rank),
                      key=lambda d: rank[d.get('type')])  # point lookup first
        for d in defs:
            keys = d.get('keys') or []
            if len(keys) == len(cols) and set(keys) == cols:
                key = values[keys[0]] if len(keys) == 1 else tuple(values[k] for k in keys)
                try:
                    return index.find(table, d['name'], key)
                except KeyError:
                    return None
        return None

    def _scan(self, table: str, values: Dict[str, Any], first_only: bool) -> List[Dict[str, Any]]:
        """Predicate scan of storage (stops at the first hit when ``first_only``).
        Caller holds the table lock."""
        reg = self._engine._registry
        reg.catalog.get_schema(table)  # unknown table -> raises, as select() did
        pred = self._match(values)
        out = []
        for r in reg.storage.read(table):
            if pred(r):
                out.append(r)
                if first_only:
                    break
        return out

    # Reads go straight to storage under the table lock, never through select():
    # FK checks run inside a writer (possibly holding the parent table lock and a
    # transaction), so they must not wait for other transactions' commits.
    def lookup_referenced_row(self, table_name: str,
                              column_values: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        """Return a parent row (or a key stub) matching ``column_values``, else None.

        Order: hash index point lookup, UNIQUE/PK key set, early-exit scan.
        """
        engine = self._engine
        with engine._table_lock(table_name):
            rows = self._index_rows(table_name, column_values)
            if rows is not None:
                return dict(rows[0]) if rows else None
            uniques = getattr(engine._registry.constraints, 'uniques', None)
            if uniques is not None and hasattr(uniques, 'key_exists'):
                hit = uniques.key_exists(table_name, column_values)
                if hit is not None:
                    return dict(column_values) if hit else None
            rows = self._scan(table_name, column_values, first_only=True)
            return dict(rows[0]) if rows else None

    def find_referencing_rows(self, referencing_table: str, referencing_columns: List[str],
                              referenced_values: Dict[str, Any]) -> List[Dict[str, Any]]:
        """Child rows whose ``referencing_columns`` equal ``referenced_values``."""
        vals = dict(zip(referencing_columns, referenced_values.values()))
        with self._engine._table_lock(referencing_table):
            rows = self._index_rows(referencing_table, vals)
            if rows is None:
                rows = self._scan(referencing_table, vals, first_only=False)
            return [dict(r) for r in rows]

    def update_referencing_rows(self, referencing_table: str, referencing_columns: List[str],
                                old_values: Dict[str, Any], new_values: Dict[str, Any]) -> int:
        old = dict(zip(referencing_columns, old_values.values()))
        new = dict(zip(referencing_columns, new_values.values()))
        pred = self._match(old)
        with _sec_pred_exempt(pred):  # AUD30-UNSET-F3a: engine-built FK match
            return self._engine.update(referencing_table, pred, new)

    def delete_referencing_rows(self, referencing_table: str, referencing_columns: List[str],
                                referenced_values: Dict[str, Any]) -> int:
        vals = dict(zip(referencing_columns, referenced_values.values()))
        pred = self._match(vals)
        with _sec_pred_exempt(pred):  # AUD30-UNSET-F3a
            return self._engine.delete(referencing_table, pred)

    def set_null_referencing_rows(self, referencing_table: str, referencing_columns: List[str],
                                  referenced_values: Dict[str, Any]) -> int:
        vals = dict(zip(referencing_columns, referenced_values.values()))
        pred = self._match(vals)
        with _sec_pred_exempt(pred):  # AUD30-UNSET-F3a
            return self._engine.update(referencing_table, pred,
                                       {c: None for c in referencing_columns})


#: Single source of truth for engine-internal table names.  User DDL
#: (``create_table`` / SQL CREATE TABLE) refuses them, and SQL treats them as
#: unknown tables.  Only engine code (``create_table(..., _internal=True)``)
#: may create them.
INTERNAL_TABLE_PREFIXES = ('__fts_', '__vec_', '__ui_')


def _invalidates_schema(fn: Any) -> Any:
    """Decorator for DDL methods: drop the per-table "simple schema" cache used by
    :meth:`DatabaseEngine._copy_rows` once the DDL finishes (or fails)."""
    @functools.wraps(fn)
    def wrapper(self: Any, *args: Any, **kwargs: Any) -> Any:
        try:
            return fn(self, *args, **kwargs)
        finally:
            self.__dict__.pop('_simple_schemas', None)
    return wrapper


def is_internal_table(name: Any) -> bool:
    """Return True if ``name`` is reserved for engine-internal tables."""
    return isinstance(name, str) and name.startswith(INTERNAL_TABLE_PREFIXES)


class _ReadGate:
    """Context manager returned by :meth:`DatabaseEngine._read_gate` (PERF-READ-GATE:
    a plain class, no generator frame)."""
    __slots__ = ('_db', '_tables', '_st')

    def __init__(self, db: Any, tables: Any) -> None:
        self._db = db
        self._tables = tables
        self._st = None

    def __enter__(self) -> None:
        self._st = self._db._read_gate_enter(self._tables)

    def __exit__(self, et: Any, ev: Any, tb: Any) -> bool:
        st, self._st = self._st, None
        DatabaseEngine._read_gate_exit(st, ev)
        return False


class _WriteGate:
    """Context manager returned by :meth:`DatabaseEngine._write_gate`
    (PERF-LOOKUP-GAP (1): a plain class, no generator frame)."""
    __slots__ = ('_db', '_tables', '_st')

    def __init__(self, db: Any, tables: Any) -> None:
        self._db = db
        self._tables = tables
        self._st = None

    def __enter__(self) -> None:
        self._st = self._db._write_gate_enter(self._tables)

    def __exit__(self, et: Any, ev: Any, tb: Any) -> bool:
        st, self._st = self._st, None
        DatabaseEngine._write_gate_exit(st)
        return False


#: Reusable no-op context manager (contextlib.nullcontext is re-entrant).
_NULL_CM = contextlib.nullcontext()


class _StmtScope:
    """Context manager returned by :meth:`DatabaseEngine._stmt_scope`
    (PERF-LOOKUP-GAP (2): a plain class, no generator frame)."""
    __slots__ = ('_db', 'table', 'txn_id', 'ctx', 'st')

    def __init__(self, db: Any, table: Any, txn_id: Any, ctx: Any) -> None:
        self._db = db
        self.table = table
        self.txn_id = txn_id
        self.ctx = ctx
        self.st = None

    def __enter__(self) -> Any:
        return self._db._stmt_scope_enter(self)

    def __exit__(self, et: Any, ev: Any, tb: Any) -> bool:
        self._db._stmt_scope_exit(self, ev)
        return False


class _StmtFrame:
    """Context manager returned by :meth:`DatabaseEngine._stmt_frame` (push=True)."""
    __slots__ = ('_db', '_ctx', '_prev', '_frame')

    def __init__(self, db: Any, ctx: Any) -> None:
        self._db = db
        self._ctx = ctx

    def __enter__(self) -> None:
        ctx = self._ctx
        self._prev = ctx.stmt_frame
        self._frame = ctx.stmt_frame = {}

    def __exit__(self, et: Any, ev: Any, tb: Any) -> bool:
        ctx, prev = self._ctx, self._prev
        if ev is not None:
            ctx.stmt_frame = prev
            return False
        try:
            ctx.stmt_frame = prev
            fire = self._db._fire_statement
            for (table, event), rows in self._frame.items():
                fire(table, event, 'AFTER', rows)
        finally:
            ctx.stmt_frame = prev
        return False


class _GateThenPublish:
    """Context manager of :meth:`DatabaseEngine._gate_then_publish`."""
    __slots__ = ('_db', '_ctx', '_table', '_held', '_st')

    def __init__(self, db: Any, ctx: Any, table: str) -> None:
        self._db = db
        self._ctx = ctx
        self._table = table

    def __enter__(self) -> None:
        ctx = self._ctx
        if ctx.defer_pub is not None:
            self._held = None
            self._st = self._db._write_gate_enter((self._table,))
            return
        ctx.defer_pub = self._held = []
        try:
            self._st = self._db._write_gate_enter((self._table,))
        except BaseException:
            ctx.defer_pub = None
            raise

    def __exit__(self, et: Any, ev: Any, tb: Any) -> bool:
        held = self._held
        try:
            DatabaseEngine._write_gate_exit(self._st)
        finally:
            if held is not None:
                self._ctx.defer_pub = None
        if held and ev is None:
            self._db._publish(held)
        return False


class DatabaseEngine:
    # DML feeds (replication / FTS / vector). Class defaults keep the hot-path
    # guard ``self._feeds_on`` a single attribute read; never mutated in place.
    _feeds_on = False
    _repl_live = False
    _feed_tables: Dict[str, Dict[str, Any]] = {}
    _feeds_path = None
    #: Hidden table backing fts_add_document (fed to FTS like any fts feed).
    _FTS_DOCS = '__fts_docs'
    #: Hidden table backing standalone vector_add (fed to the vector index).
    _VEC_DOCS = '__vec_docs'
    _views_path = None
    #: BKP2-E2E-F1: extras whose sidecar persist failed in the last restore
    #: (reassigned per restore, never mutated in place).
    backup_restore_errors: List[Dict[str, str]] = []
    #: MVCC phase 1 shadow version store (``enable_mvcc=True``), else None.
    #: See docs/design/MVCC_WIRING.md section 4 step 1 and :meth:`_mv_snapshot`.
    _mv = None
    #: SecurityGate (RLS + masking + DENIED audit); None until _init_security.
    _sec_gate = None
    _sec_path = None

    def __init__(self, config=None, registry=None, **kwargs):
        """Initialize database engine from a config dict, a registry, or keyword arguments.

        Args:
            config: Configuration dict. Pass None for defaults.
            registry: Pre-built FeatureRegistry instance (takes precedence).
            **kwargs: Convenience keyword overrides (e.g. storage_type='memory',
                      data_dir='/tmp/db'). Merged into config; config takes
                      precedence for any key present in both.
        """
        self._read_only = False
        self._registry = None
        if registry is not None:
            self._registry = registry
            return
        if config is None:
            config = {}
        # Allow legacy-style: DatabaseEngine(storage_type='memory', data_dir=...)
        merged = dict(kwargs)
        merged.update(config)
        takeover = merged.pop('takeover', False)
        self._takeover = bool(takeover)
        self._dir_lock = None
        if merged.get('storage_type', 'memory') in ('file', 'lsm'):
            from engine.dir_lock import acquire_dir_lock
            # Same default as create_registry.
            self._dir_lock = acquire_dir_lock(merged.get('data_dir', './data'),
                                              takeover=takeover)
        # AUD8-I-5: opt-in txn idle timeout (None = never, the default).
        idle = merged.get('txn_idle_timeout_s')
        if idle is not None:
            if isinstance(idle, bool) or not isinstance(idle, (int, float)) \
                    or not idle > 0 or idle == float('inf'):
                self._release_dir_lock()
                raise ValueError("txn_idle_timeout_s must be a positive finite number or None")
            idle = float(idle)
            merged['txn_timeout_handler'] = self._txn_idle_reap
        # AR-3 r2: engine-wide cap on concurrent mpp_query calls (default 4).
        mpc = merged.get('mpp_max_concurrent', self._MPP_MAX_CONCURRENT)
        if not isinstance(mpc, int) or isinstance(mpc, bool) or mpc < 1:
            self._release_dir_lock()
            raise ValueError("mpp_max_concurrent must be a positive int")
        self.__dict__['mpp_max_concurrent'] = mpc
        self._txn_idle_gates: Dict[str, Any] = {}
        self._txn_idle_last: Dict[str, float] = {}
        self._txn_idle_reaped: Dict[str, bool] = {}
        self._txn_idle_guard = threading.Lock()
        self._txn_idle_closed = False
        # UPG-LSM-INDEX round 3: open-time read-only flag, known before any init
        # step writes (``_read_only`` itself is only set once open completes).
        self._open_read_only = bool(merged.get('read_only'))
        try:
            self._registry = create_registry(merged)
            self._txn_idle_s = idle
            self._init_table_locks()
            self._ddl_intent_init(merged)  # DDL-CRASH-1/2/3: storage/catalog part
            self._init_index_persistence(merged)
            self._wire_constraints()
            self._wire_fk_parent_cache()
            self._init_constraint_persistence(merged)
            self._wire_sql_writes()
            self._wire_procedural_sql()
            self._init_auto_increment_hwm(merged)
            self._restore_auto_increment_models()
            self._init_procedure_persistence(merged)
            # Undo crashed txns BEFORE feeds register: recovery publishes nothing,
            # and the feed backfill then indexes exactly the recovered table data
            # (including commits whose publish a crash cut off).
            self._init_txn_undo_journal(merged)
            self._sweep_dropped_column_defaults()
            if merged.get('enable_mvcc'):
                # Empty after recovery: the journal undid every pending txn.
                from services.data_plane.core.mvcc.shadow_store import ShadowVersionStore
                self._mv = ShadowVersionStore()
            # Legacy .toast cleanup / TOAST GC only after WAL replay + journal undo.
            getattr(self._registry.storage, "finalize_toast_after_recovery", lambda: None)()
            self._init_feed_persistence(merged)
            self._init_row_ttl(merged)
            self._init_annotations(merged)
            self._init_assets()
            self._init_security(merged)
            self._install_internal_read_guard()
            # DDL-CRASH-F1 round 4: finish the pending intent BEFORE restore
            # cleanup (which may run DDL); a still-pending intent makes that
            # DDL raise DDLIntentPendingError (fail closed, retried next open).
            self._ddl_intent_finish()  # DDL-CRASH: forget sequence, clear intent
            self._ddl_open_done = True  # later DDL retries a still-pending intent
            self._backup_resolve_restores()
            # AUD25-MEDIA-1: ``read_only=True`` in config / kwargs (main.py
            # passes it for --read-only) makes the engine read-only once open.
            if merged.get('read_only'):
                self._read_only = True
        except BaseException:
            # Release the audit flock too, so an in-process retry can reopen.
            try:
                getattr(self.__dict__.get('_sec_audit'), 'close', lambda: None)()
            except Exception:
                pass
            self._release_dir_lock()
            raise

    def _release_dir_lock(self) -> None:
        lock = getattr(self, '_dir_lock', None)
        self._dir_lock = None
        if lock is not None:
            lock.release()

    # ------------------------------------------------------------------
    # Per-table locks: a row write and its index refresh are one step for
    # concurrent readers (select / find_by_index never see one without the other).
    # ------------------------------------------------------------------

    def _init_table_locks(self) -> None:
        import threading
        self._table_locks: Dict[str, Any] = {}
        self._table_locks_guard = threading.Lock()

    def _owns_table_lock(self, table: str) -> bool:
        """True if this thread holds ``table``'s :meth:`_table_lock`."""
        lock = self._table_locks.get(table)
        return lock is not None and lock._is_owned()

    def _table_lock(self, table: str):
        lock = self._table_locks.get(table)
        if lock is None:
            import threading
            with self._table_locks_guard:
                lock = self._table_locks.setdefault(table, threading.RLock())
        return lock

    # ------------------------------------------------------------------
    # Procedure / UDF / trigger persistence (file storage): procedures.json
    # ------------------------------------------------------------------

    def _init_procedure_persistence(self, cfg: Dict[str, Any]) -> None:
        """Load persisted PL/SQL definitions; a corrupt file raises RuntimeError."""
        import os
        from services.data_plane.core.procedures.store import ProceduresStore
        path = None
        if _is_durable(cfg):
            path = os.path.join(cfg.get('data_dir', './data'), 'procedures.json')
        self._proc_store = ProceduresStore(path, sync_mode=self._index_sync)
        # AUD6-6-CALL-INIT: gate every call path (direct manager calls, SQL
        # CALL, nested CALL) from construction, not from the first facade call.
        self._proc_install_guard()
        self.procedure_load_errors: List[Dict[str, Any]] = []
        if path is None:
            return
        self._proc_store.load()           # fail fast even with procedures disabled
        reg = self._registry
        if reg.procedures and reg.functions and reg.triggers:
            self.procedure_load_errors = self._proc_store.apply_all(
                reg.procedures, reg.functions, reg.triggers,
                lambda t: t in self.list_tables())

    # ------------------------------------------------------------------
    # Auto-increment columns (F12): models carry catalog column options and
    # counters never fall behind values already stored or explicitly inserted.
    # ------------------------------------------------------------------

    def _refresh_auto_fields(self, table: str) -> None:
        """Cache the auto-increment fields of ``table``'s data model."""
        cache = self.__dict__.setdefault('_auto_fields', {})
        dm = self._registry.data_model if self._registry else None
        fields: List[str] = []
        if dm:
            try:
                resolved = dm.get_model(table).get('resolved_schema', {})
                fields = [f for f, c in resolved.items() if c and c.get('auto_increment')]
            except Exception:
                fields = []
        # Swap atomically w.r.t. _ensure_auto_increment_hwm (no transient absence).
        with self.__dict__.get('_ai_hwm_lock') or threading.RLock():
            if fields:
                cache[table] = fields
            else:
                cache.pop(table, None)

    def _check_not_null(self, table: str, rows: List[Dict[str, Any]]) -> None:
        """Reject a NULL in any SQL ``NOT NULL`` column of ``rows`` (final images).

        Checked on UPDATE/UPSERT and after BEFORE triggers rewrite NEW, not only on
        the plain INSERT path. Old strict columns (neither nullable nor NOT NULL)
        keep accepting an explicit NULL.
        """
        nn = [c for c, o in self._column_options(table).items() if o.get('not_null')]
        if not nn:
            return
        from services.data_plane.core.constraints.interface import (
            ConstraintViolation, ConstraintViolationError, ConstraintType)
        bad = [ConstraintViolation(f"{table}_{c}_not_null", ConstraintType.NOT_NULL, table, c,
                                   f"NULL value in NOT NULL column: {c}")
               for r in rows for c in nn if r.get(c) is None]
        if bad:
            raise ConstraintViolationError(bad)

    def _column_options(self, table: str) -> Dict[str, Dict[str, Any]]:
        getter = getattr(self._registry.catalog, 'get_column_options', None)
        if getter is None:
            return {}
        try:
            return getter(table) or {}
        except Exception:
            return {}

    def _model_schema_with_options(self, table: str, plain: Dict[str, Any]) -> Dict[str, Any]:
        """Merge catalog column options (auto_increment, ...) into a plain schema."""
        opts = self._column_options(table)
        out: Dict[str, Any] = {}
        for col, typ in plain.items():
            o = opts.get(col)
            out[col] = dict(o, type=typ) if o else typ
        return out

    # Auto-increment high-water mark: ids handed out are never reused after a
    # close/reopen or crash. Like a sequence cache, the mark is persisted
    # (fsync) AHEAD of the counter in blocks of _AI_HWM_BLOCK; reopen seeds from
    # max(stored + 1, mark). A crash leaves a gap, never a reuse.
    _AI_HWM_BLOCK = 1000

    def _init_auto_increment_hwm(self, cfg: Dict[str, Any]) -> None:
        """Load ``<data_dir>/auto_increment_hwm.json`` (file/lsm only)."""
        import json
        self._ai_hwm: Dict[str, Dict[str, int]] = {}
        self._ai_hwm_path = None
        # Guards every mutation + save of _ai_hwm (lock order: dm._auto_lock -> this).
        self._ai_hwm_lock = threading.RLock()
        self._ai_hwm_sync = cfg.get('wal_sync_mode',
                                    os.environ.get('DB_WAL_SYNC_MODE', 'fsync')) != 'none'
        if not _is_durable(cfg):
            return
        self._ai_hwm_path = os.path.join(cfg.get('data_dir', './data'),
                                         'auto_increment_hwm.json')
        if os.path.exists(self._ai_hwm_path):
            try:
                with open(self._ai_hwm_path) as f:
                    self._ai_hwm = json.load(f)
            except ValueError as exc:
                raise RuntimeError(
                    f"{self._ai_hwm_path} is corrupt ({exc}); restore it from backup or "
                    "delete it (auto-increment ids may then be reused)") from exc

    def _save_auto_increment_hwm(self) -> None:
        """Persist the high-water marks atomically (tmp, fsync, rename)."""
        import json
        path = self.__dict__.get('_ai_hwm_path')
        if not path:
            return
        import tempfile
        lock = self.__dict__.get('_ai_hwm_lock') or threading.RLock()
        with lock:
            d = os.path.dirname(path) or '.'
            fd, tmp = tempfile.mkstemp(prefix='.auto_increment_hwm.', suffix='.tmp', dir=d)
            try:
                with os.fdopen(fd, 'w') as f:
                    json.dump(self._ai_hwm, f)
                    if self._ai_hwm_sync:
                        f.flush()
                        os.fsync(f.fileno())
                os.replace(tmp, path)
            except BaseException:
                try:
                    os.unlink(tmp)
                except OSError:
                    pass
                raise
            if self._ai_hwm_sync:
                # Make the rename itself durable (else power loss can revert to an old mark).
                try:
                    dfd = os.open(d, os.O_RDONLY | getattr(os, 'O_DIRECTORY', 0))
                    try:
                        os.fsync(dfd)
                    finally:
                        os.close(dfd)
                except OSError:
                    pass

    def _ensure_auto_increment_hwm(self, table: str, field: str, counter: int) -> None:
        """Make the durable mark cover ``counter`` (next id to hand out). Caller holds dm._auto_lock."""
        if not self.__dict__.get('_ai_hwm_path'):
            return
        with self._ai_hwm_lock:
            if table not in self.__dict__.get('_auto_fields', {}):
                return  # dropped concurrently: never resurrect its mark
            marks = self._ai_hwm.setdefault(table, {})
            if marks.get(field, 0) < counter:
                marks[field] = counter + self._AI_HWM_BLOCK
                self._save_auto_increment_hwm()

    def _tighten_auto_increment_hwm(self) -> None:
        """On clean close, lower each mark to the live counter (no block gap on reopen)."""
        if not self.__dict__.get('_ai_hwm_path'):
            return
        dm = self._registry.data_model
        if dm is not None and hasattr(dm, '_auto_counters'):
            with dm._auto_lock, self._ai_hwm_lock:
                for (t, f), c in dm._auto_counters.items():
                    if f in self._ai_hwm.get(t, {}):
                        self._ai_hwm[t][f] = c
                self._save_auto_increment_hwm()
        self._ai_hwm_path = None  # closed: later calls must not write

    def _drop_auto_increment_hwm(self, table: str) -> None:
        """Forget a dropped table's marks (a recreated table starts afresh)."""
        if not self.__dict__.get('_ai_hwm_path'):
            return
        with self._ai_hwm_lock:
            if self._ai_hwm.pop(table, None) is not None:
                self._save_auto_increment_hwm()

    def _seed_auto_increment(self, table: str,
                             floors: Optional[Dict[str, int]] = None) -> None:
        """Set each auto-increment counter to max(stored values + 1, floor).

        On open the floor is the durable mark; mid-session (``floors`` given,
        e.g. ALTER re-registering the model) it is the live counter.
        """
        fields = self.__dict__.get('_auto_fields', {}).get(table)
        if not fields:
            return
        rows = self._registry.storage.read(table)
        marks = floors if floors is not None else self.__dict__.get('_ai_hwm', {}).get(table, {})
        for f in fields:
            vals = [r.get(f) for r in rows if isinstance(r.get(f), int)
                    and not isinstance(r.get(f), bool)]
            self._registry.data_model.reset_auto_increment(
                table, f, max(max(vals, default=0) + 1, int(marks.get(f, 1))))

    @staticmethod
    def _dm_validate(dm: Any, table: str, data: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        """Validate + normalize via a data-model service without ``validate_and_normalize``."""
        try:
            dm.get_model(table)
        except KeyError:
            return None
        data = dict(data)  # validation converts values; don't mutate the caller's dict
        dm.validate_record(table, data)
        return dm.normalize_record(table, data)

    def _bump_auto_increment(self, table: str, record: Dict[str, Any]) -> None:
        """An explicit value at or past the counter moves the counter past it."""
        fields = self.__dict__.get('_auto_fields', {}).get(table)
        if not fields:
            return
        dm = self._registry.data_model
        with dm._auto_lock:
            for f in fields:
                v = record.get(f)
                key = (table, f)
                if isinstance(v, int) and not isinstance(v, bool):
                    if dm._auto_counters.get(key, 1) <= v:
                        dm._auto_counters[key] = v + 1
                # Persist the mark before the row can become durable.
                self._ensure_auto_increment_hwm(table, f, dm._auto_counters.get(key, 1))

    def _nullable_columns(self, table: str) -> frozenset:
        """Columns of ``table`` declared nullable (catalog column option)."""
        return frozenset(c for c, o in self._column_options(table).items()
                         if o.get('nullable'))

    def _restore_auto_increment_models(self) -> None:
        """On open, re-register models of tables with column options (lost on reopen)."""
        dm = self._registry.data_model
        if not dm:
            return
        try:
            tables = self._registry.catalog.list_tables()
        except Exception:
            return
        getter = getattr(self._registry.catalog, 'get_table_model', None)
        for t in tables:
            saved = getter(t) if getter else None
            # Tables with column options (auto_increment, nullable) need their
            # model rebuilt from the catalog; legacy tables (no options) stay strict.
            has_auto = any(o.get('auto_increment') or o.get('nullable') or o.get('not_null')
                           for o in self._column_options(t).values())
            if saved is None and not has_auto:
                continue
            plain = self._registry.catalog.get_schema(t)
            model_type = (saved or {}).get('type', 'row')
            constraints = (saved or {}).get('constraints') or {}
            try:
                existing = dm.get_model(t)
                if saved is None:
                    model_type = existing.get('type', 'row')
                    constraints = existing.get('constraints') or {}
                dm.unregister_model(t)
            except KeyError:
                pass
            config = {'type': model_type,
                      'schema': self._model_schema_with_options(t, plain)}
            if constraints:
                config['constraints'] = constraints
            dm.register_model(t, config)
            self._refresh_auto_fields(t)
            self._seed_auto_increment(t)

    # ------------------------------------------------------------------
    # Index definition persistence (file storage)
    # ------------------------------------------------------------------

    def _init_index_persistence(self, cfg: Dict[str, Any]) -> None:
        """Rebuild secondary indexes recorded in <data_dir>/indexes.json.

        Index *data* stays in memory; only definitions are persisted, and each
        index is rebuilt from its table on open (like a catalog of index DDL).
        """
        import os
        self._index_defs_path = None
        self._index_sync = cfg.get('wal_sync_mode', os.environ.get('DB_WAL_SYNC_MODE', 'fsync'))
        if not _is_durable(cfg) or not self._registry.index:
            return
        self._index_defs_path = os.path.join(cfg.get('data_dir', './data'), 'indexes.json')
        self._lsm_index_defs_missing = False
        if cfg.get('storage_type') == 'lsm' and not os.path.exists(self._index_defs_path):
            # UPG-LSM-INDEX: 064ab8b and earlier never saved lsm index
            # definitions; nothing records them, so no rebuild is attempted.
            try:
                tables = list(self._registry.catalog.list_tables())
            except Exception:
                tables = []
            if tables:
                self._lsm_index_defs_missing = True
                _LOG.warning(
                    "lsm data dir %s has tables but no saved index definitions "
                    "(indexes.json); secondary indexes from older releases were not "
                    "carried over - recreate them with create_index",
                    cfg.get('data_dir', './data'))
        pending = self._ddl_pending_table()
        if pending is not None:
            self._forget_index_defs(pending)  # journalled DROP/CREATE: prune only it
        for d in self._load_index_defs():
            name, table = d['name'], d['table']
            try:
                self._build_index(table, name, d['keys'], d.get('type', 'hash'))
            except Exception as e:
                # AUD8-I-2: fail closed rather than run without a recorded index.
                raise RuntimeError(
                    f"Corrupt metadata file {self._index_defs_path}: rebuild of index "
                    f"{name!r} on {table!r} failed: {e}. To recover, remove that "
                    f"entry from the file (or the whole file to drop all saved index "
                    f"definitions), reopen, and recreate the index") from e
        if (cfg.get('storage_type') == 'lsm' and not os.path.exists(self._index_defs_path)
                and not getattr(self, '_read_only', False)
                and not self.__dict__.get('_open_read_only', False)):
            # UPG-LSM-INDEX round 2: this release always keeps indexes.json on lsm
            # (an empty list is fine), so only a dir from an older release lacks
            # it. An old dir warns on its first open only; the legacy hint in
            # find_by_index stays for that session (_lsm_index_defs_missing).
            try:
                self._save_index_defs([])
            except OSError as e:
                _LOG.warning("could not write %s: %s", self._index_defs_path, e)

    def _load_index_defs(self) -> List[Dict[str, Any]]:
        import json, os
        if not self._index_defs_path or not os.path.exists(self._index_defs_path):
            return []
        try:
            with open(self._index_defs_path) as f:
                defs = json.load(f)
        except (OSError, ValueError) as e:
            raise RuntimeError(
                f"Corrupt metadata file {self._index_defs_path}: {e}. To recover, "
                f"restore it from a backup or remove it and recreate the indexes") from e
        if not isinstance(defs, list):
            raise RuntimeError(
                f"Corrupt metadata file {self._index_defs_path}: expected a list")
        return [d for d in defs if isinstance(d, dict)
                and isinstance(d.get('table'), str) and isinstance(d.get('name'), str)
                and isinstance(d.get('keys'), list)]

    def _save_index_defs(self, defs: List[Dict[str, Any]]) -> None:
        if not self._index_defs_path:
            return
        self._atomic_write_json(self._index_defs_path, defs)

    def _atomic_write_json(self, path: str, obj: Any) -> None:
        """Write JSON via tmp file + os.replace; fsync file and dir unless sync mode is 'none'."""
        import json, os
        sync = getattr(self, '_index_sync', 'fsync') != 'none'
        import uuid
        tmp = f"{path}.{uuid.uuid4().hex}.tmp"  # unique per writer
        with open(tmp, 'w') as f:
            json.dump(obj, f, indent=2)
            if sync:
                f.flush()
                os.fsync(f.fileno())
        os.replace(tmp, path)
        if sync:
            try:
                fd = os.open(os.path.dirname(os.path.abspath(path)),
                             os.O_RDONLY | getattr(os, 'O_DIRECTORY', 0))
                try:
                    os.fsync(fd)
                finally:
                    os.close(fd)
            except OSError:
                pass

    def _record_index_def(self, table: str, name: str, keys: List[str], index_type: str) -> None:
        if not self._index_defs_path:
            return
        defs = [d for d in self._load_index_defs()
                if not (d['table'] == table and d['name'] == name)]
        defs.append({'table': table, 'name': name, 'keys': list(keys), 'type': index_type})
        self._save_index_defs(defs)

    def _forget_index_def(self, table: str, name: str) -> None:
        """Forget one persisted index definition (DROP INDEX)."""
        if not self._index_defs_path:
            return
        defs = self._load_index_defs()
        kept = [d for d in defs if not (d['table'] == table and d['name'] == name)]
        if len(kept) != len(defs):
            self._save_index_defs(kept)

    def _forget_index_defs(self, table: str) -> None:
        if not self._index_defs_path:
            return
        defs = self._load_index_defs()
        kept = [d for d in defs if d['table'] != table]
        if len(kept) != len(defs):
            self._save_index_defs(kept)

    # ------------------------------------------------------------------
    # Constraint definition persistence (file storage + constraints enabled)
    #
    # Persisted kinds: unique (incl. PRIMARY KEY), check, fk, and LITERAL
    # defaults with JSON-safe values. FUNCTION and SEQUENCE defaults are NOT
    # persisted.
    # ------------------------------------------------------------------

    def _init_constraint_persistence(self, cfg: Dict[str, Any]) -> None:
        import os
        self._constraint_defs_path = None
        self._loading_constraints = False
        self.constraint_load_errors: List[Dict[str, Any]] = []
        if not _is_durable(cfg):  # AUD12-6: lsm too (feeds need their UNIQUE key)
            return
        # The path is set even when constraints are disabled so DROP TABLE /
        # DROP INDEX can still forget defs and a later same-name table does
        # not inherit stale rules.
        self._constraint_defs_path = os.path.join(cfg.get('data_dir', './data'),
                                                  'constraints.json')
        self._load_constraint_defs()      # fail fast on a corrupt file
        pending = self._ddl_pending_table()
        if pending is not None:
            self._forget_constraint_defs(pending)  # journalled DROP/CREATE only
        if self._registry.constraints:
            self._load_constraint_defs_on_open()

    def _load_constraint_defs(self) -> List[Dict[str, Any]]:
        import json, os
        path = getattr(self, '_constraint_defs_path', None)
        if not path or not os.path.exists(path):
            return []
        try:
            with open(path) as f:
                defs = json.load(f)
            if not isinstance(defs, list):
                raise ValueError("top-level value is not a list")
        except (OSError, ValueError) as e:
            # Never treat an unreadable file as empty: the next write would
            # erase every persisted constraint.
            raise RuntimeError(
                f"Cannot read constraint definitions from {path}: {e}. The file is "
                f"corrupt or truncated and has not been modified. Restore it from a "
                f"backup, fix the JSON by hand, or move it aside to start without "
                f"persisted constraints (they will then not be enforced).") from e
        return [d for d in defs if isinstance(d, dict)
                and isinstance(d.get('kind'), str) and isinstance(d.get('table'), str)]

    def _load_constraint_defs_on_open(self) -> None:
        """Re-register persisted constraints; existing rows are not re-validated."""
        defs = self._load_constraint_defs()
        order = {'unique': 0, 'check': 0, 'default': 0, 'fk': 1}
        self._loading_constraints = True
        try:
            for d in sorted(defs, key=lambda d: order.get(d['kind'], 2)):
                try:
                    k, t = d['kind'], d['table']
                    if k == 'unique':
                        self.constraint_add_unique(t, d['columns'], d['name'])
                    elif k == 'check':
                        self.constraint_add_check(t, d['expression'], d['name'])
                    elif k == 'default':
                        self.constraint_set_default(t, d['column'], d['value'])
                    elif k == 'fk':
                        self.constraint_add_fk(t, d['column'], d['ref_table'],
                                               d['ref_column'], d['name'],
                                               on_delete=d.get('on_delete', 'NO_ACTION'))
                except Exception as e:
                    # Keep the def on disk; surface the failure instead of hiding it.
                    import warnings
                    label = d.get('name') or d.get('column')
                    msg = (f"Persisted {d.get('kind')} constraint {label!r} on table "
                           f"{d.get('table')!r} could not be re-applied: {e}")
                    self.constraint_load_errors.append({'def': d, 'error': str(e)})
                    warnings.warn(msg, RuntimeWarning, stacklevel=2)
        finally:
            self._loading_constraints = False

    @staticmethod
    def _constraint_def_key(d: Dict[str, Any]) -> tuple:
        if d.get('kind') == 'default':
            return ('default', d['table'], d.get('column'))
        return ('named', d['table'], d.get('name'))

    def _record_constraint_def(self, d: Dict[str, Any]) -> None:
        if not getattr(self, '_constraint_defs_path', None) or self._loading_constraints:
            return
        key = self._constraint_def_key(d)
        defs = [x for x in self._load_constraint_defs() if self._constraint_def_key(x) != key]
        defs.append(d)
        self._atomic_write_json(self._constraint_defs_path, defs)

    def _forget_constraint_def(self, table: str, name: str) -> None:
        if not getattr(self, '_constraint_defs_path', None):
            return
        defs = self._load_constraint_defs()
        kept = [d for d in defs if not (d['table'] == table and d.get('name') == name)]
        if len(kept) != len(defs):
            self._atomic_write_json(self._constraint_defs_path, kept)

    def _forget_constraint_defs(self, table: str) -> None:
        if not getattr(self, '_constraint_defs_path', None):
            return
        defs = self._load_constraint_defs()
        kept = [d for d in defs if d['table'] != table]
        if len(kept) != len(defs):
            self._atomic_write_json(self._constraint_defs_path, kept)

    def close(self) -> None:
        """Graceful shutdown: flush storage and blobs, stop background tasks, release the dir lock.

        Idempotent. Every sub-close runs even if an earlier one raises; the
        first error is re-raised after all resources are released.
        """
        reg = self._registry
        steps = [
            self._txn_idle_stop,
            lambda: getattr(self.__dict__.get('_row_ttl_task'), 'stop', lambda: None)(),
            lambda: getattr(getattr(reg, 'replication', None), 'close', lambda: None)(),
            self._adv_save_snapshots,
            lambda: self.__dict__.pop('_mpp_executor', None),
            lambda: getattr(self.__dict__.get('_cdc_pub_obj'), 'close', lambda: None)(),
            self._lsm_release_all,
            lambda: getattr(getattr(reg, 'storage', None), 'close', lambda: None)(),
            lambda: getattr(getattr(reg, 'blob', None), 'close', lambda: None)(),
            self._maint_stop_scheduler,
            lambda: getattr(getattr(reg, 'query_thread_pool', None), 'shutdown', lambda: None)(),
            lambda: getattr(getattr(reg, 'txn', None), 'close', lambda: None)(),
            lambda: getattr(getattr(reg, 'cache', None), 'close', lambda: None)(),  # AUD24-CACHE-3
            self._close_txn_journal,
            self._tighten_auto_increment_hwm,
            lambda: getattr(self.__dict__.get('_sec_audit'), 'close', lambda: None)(),
            self._close_backup_manager,
            self._release_dir_lock,
        ]
        first: Optional[BaseException] = None
        for step in steps:
            try:
                step()
            except Exception as e:  # noqa: BLE001 - keep releasing, re-raise first
                if first is None:
                    first = e
        if first is not None:
            raise first

    def _close_backup_manager(self) -> None:
        """close(): release the backup manager's pinned dir fd (AUD14-5-F2-F1);
        a failure is logged, never raised."""
        bm = getattr(self._registry, 'backup_manager', None)
        fn = getattr(bm, 'close', None)
        if fn is None:
            return
        try:
            fn()
        except Exception as e:  # noqa: BLE001
            _LOG.error("backup manager close failed: %r", e)

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()

    @contextlib.contextmanager
    def _ddl_lock(self) -> Any:
        """Engine DDL lock: create_table/drop_table run check -> model -> catalog ->
        storage under it, so two creates (or a create and a drop) of one name never
        interleave (BKP-ATOMIC: a restore's model can never overwrite a user's).

        DDL-CRASH-F1: on the outermost acquire by a thread, a pending DDL intent
        (an incomplete DROP TABLE) is resolved first; if it is still pending the
        lock is released and :class:`DDLIntentPendingError` raised, so no later
        DDL overwrites the single-slot intent or runs past it."""
        lock = self.__dict__.get('_ddl_rlock')
        if lock is None:
            lock = self.__dict__.setdefault('_ddl_rlock', threading.RLock())
        tl = self.__dict__.get('_ddl_tls')
        if tl is None:
            tl = self.__dict__.setdefault('_ddl_tls', threading.local())
        with lock:
            depth = getattr(tl, 'depth', 0)
            try:
                tl.depth = depth + 1
                if depth == 0:
                    self._ddl_resolve_pending()
                yield lock
            finally:
                tl.depth = depth

    def _ddl_resolve_pending(self) -> None:
        """Caller holds the DDL lock (outermost). Retry a pending intent's forget
        sequence; raise :class:`DDLIntentPendingError` if it is still pending."""
        if self.__dict__.get('_ddl_pending') is None \
                or not self.__dict__.get('_ddl_open_done') \
                or self.__dict__.get('_ddl_resolving'):
            return
        self._ddl_resolving = True
        try:
            self._ddl_intent_finish()
        finally:
            self._ddl_resolving = False
        p = self.__dict__.get('_ddl_pending')
        if p is not None:
            op = 'DROP TABLE' if p.get('op') == 'drop' else 'CREATE TABLE'
            raise DDLIntentPendingError(
                f"previous {op} {p.get('table')!r} is incomplete; retry or reopen")

    @_invalidates_schema
    def create_table(self, table_name: str, schema: Dict[str, type],
                     model_type: str = 'row', engine: str = 'row',
                     _internal: bool = False, _restore_nonce: Optional[str] = None) -> None:
        """Create a new table (under the engine DDL lock).

        Args:
            table_name: Table name
            schema: Schema dict (field_name -> type)
            model_type: Data model type ('row', 'document', 'kv')
            engine: Storage engine ('row', 'column', 'lsm', 'btree')

        Raises:
            ValueError: invalid or reserved (``INTERNAL_TABLE_PREFIXES``) name, or
                the table already exists.
        """
        if _restore_nonce is None and not _internal and isinstance(table_name, str) \
                and not self._registry.catalog.table_exists(table_name):
            # AUD14-6-ENG: forget a stale drop intent BEFORE the new table exists
            # (lock order restore_lock -> ddl_lock, as in restore).
            self._backup_forget_drop(table_name)
        with self._ddl_lock():
            self._create_table_locked(table_name, schema, model_type, engine,
                                      _internal, _restore_nonce)

    def _create_table_locked(self, table_name: str, schema: Dict[str, type],
                             model_type: str = 'row', engine: str = 'row',
                             _internal: bool = False,
                             _restore_nonce: Optional[str] = None) -> None:
        """Body of :meth:`create_table`; caller holds the DDL lock.

        Args:
            table_name: Table name
            schema: Schema dict (field_name -> type)
            model_type: Data model type ('row', 'document', 'kv')
            engine: Storage engine ('row', 'column', 'lsm', 'btree')

        Raises:
            ValueError: invalid or reserved (``INTERNAL_TABLE_PREFIXES``) name.
        """
        self._check_writable()
        import re
        if not isinstance(table_name, str) or not re.fullmatch(r'[A-Za-z_][A-Za-z0-9_]*', table_name):
            # Names reach file paths (LSM/B+Tree/column dirs): no '..', '/', or empty names.
            raise ValueError(f"Invalid table name {table_name!r}: use letters, digits and '_' "
                             "(not starting with a digit)")
        if not _internal and is_internal_table(table_name):
            raise ValueError(f"Table name {table_name!r} is reserved for internal use "
                             f"(prefixes {INTERNAL_TABLE_PREFIXES})")
        valid_engines = ('row', 'column', 'lsm', 'btree', 'cow')
        if engine not in valid_engines:
            raise ValueError(f"Unknown engine '{engine}'; expected one of {valid_engines}")
        from services.data_plane.core.catalog.local import split_column_specs
        plain_schema, _opts = split_column_specs(schema)
        cat = self._registry.catalog
        # Refuse an existing table BEFORE touching the engine map: registering
        # first would switch an existing table's engine on a refused create.
        if cat.table_exists(table_name):
            raise ValueError(f"Table already exists: {table_name}")
        self._ddl_check_name_free(table_name, 'table')  # BKP-L1 r2
        if _restore_nonce is not None:
            # A restore never writes a model over an existing one (or over a
            # storage table without a catalog entry): refuse as "already exists".
            getter = getattr(cat, 'get_table_model', None)
            if (getter is not None and getter(table_name) is not None) \
                    or self._registry.storage.table_exists(table_name):
                raise ValueError(f"Table already exists: {table_name}")
        # DDL-CRASH-2: journal the create before the first durable write; a
        # crash before the intent is cleared rolls the create back on open.
        had_storage = bool(self._registry.storage.table_exists(table_name))
        self._ddl_intent_write('create', table_name, engine,
                               keep_storage=had_storage)
        done: Dict[str, bool] = {}
        try:
            self._create_table_journalled(table_name, schema, model_type, engine,
                                          _restore_nonce, plain_schema, _opts, done)
        except BaseException:
            try:
                self._ddl_undo_create_inproc(table_name, had_storage, done)
                self._ddl_intent_clear()
            except Exception as e:  # noqa: BLE001  (intent kept: open rolls back)
                _LOG.error("create_table %s: rollback failed (%s); the next open "
                           "rolls it back", table_name, type(e).__name__)
            raise
        self._ddl_intent_clear()  # commit point

        # Register record codec (non-fatal if it fails in compiled mode)
        try:
            if self._registry.record_codec:
                codec_type = 'row' if model_type == 'row' else 'json'
                self._registry.record_codec.register_codec(table_name, codec_type, plain_schema)
        except Exception:
            pass

    def _create_table_journalled(self, table_name: str, schema: Dict[str, type],
                                 model_type: str, engine: str,
                                 _restore_nonce: Optional[str],
                                 plain_schema: Dict[str, type],
                                 _opts: Dict[str, Any],
                                 done: Dict[str, bool]) -> None:
        """Durable steps of :meth:`_create_table_locked` (under its DDL intent)."""
        cat = self._registry.catalog
        # Register the engine type before creating the table
        if hasattr(self._registry.storage, 'register_engine'):
            self._registry.storage.register_engine(table_name, engine)
        if engine == 'cow' and hasattr(self._registry.storage, 'set_table_key'):
            # P0b-3: a cow table is keyed by its primary-key column (one if declared).
            pks = [c for c, o in _opts.items() if o.get('primary_key')]
            self._registry.storage.set_table_key(table_name, pks[0] if len(pks) == 1 else None)
        # Register the data model, then persist it BEFORE the catalog entry and
        # storage: a crash in between leaves an orphan model (dropped on load),
        # never a table without its model type/constraints.
        try:
            if self._registry.data_model:
                self._registry.data_model.register_model(table_name, {
                    'type': model_type,
                    'schema': schema,
                })
        except Exception:
            pass
        setter = getattr(cat, 'set_table_model', None)
        if setter:
            constraints = {}
            try:
                constraints = self._registry.data_model.get_model(table_name).get('constraints') or {}
            except Exception:
                pass
            model = {'type': model_type, 'constraints': constraints}
            if _restore_nonce is not None:
                model['restore_nonce'] = _restore_nonce  # BKP-ATOMIC creation identity
            setter(table_name, model)
        elif _restore_nonce is not None:
            self.__dict__.setdefault('_restore_nonces', {})[table_name] = _restore_nonce
        self._ann_forget(table_name)  # defence in depth: no stale annotations on a new table
        cat.register_table(table_name, schema)
        done['catalog'] = True
        self._registry.storage.create_table(table_name, plain_schema)
        done['storage'] = True
        self._refresh_auto_fields(table_name)

    def get_table_engine(self, table_name: str) -> str:
        """Get the storage engine type for a table.

        Args:
            table_name: Table name

        Returns:
            Engine type string ('row', 'column', 'lsm', 'btree')

        Raises:
            KeyError: unknown table, or one hidden from the bound principal.
        """
        if not self._registry.catalog.table_exists(table_name) \
                and not self._registry.storage.table_exists(table_name):
            raise KeyError(f"Unknown table: {table_name}")
        self._sec_meta_visible(table_name)
        if hasattr(self._registry.storage, 'get_engine_type'):
            return self._registry.storage.get_engine_type(table_name)
        return 'row'

    def get_available_engines(self) -> List[str]:
        """Get list of available storage engine types.

        Returns:
            List of engine type strings
        """
        if hasattr(self._registry.storage, 'get_available_engines'):
            return self._registry.storage.get_available_engines()
        return ['row']

    @_invalidates_schema
    def drop_table(self, table_name: str) -> None:
        """Drop a table and remove it from the catalog (under the engine DDL lock).

        Args:
            table_name: Table name to drop

        Raises:
            KeyError: If the table does not exist.
        """
        # BKP-L2: the table's X lock first (waits for open txns/readers, like other
        # DDL); lock order X -> ddl_lock, as in backup_restore.
        with self._write_gate((table_name,)), self._ddl_lock():
            self._drop_table_locked(table_name, _keep_intent=True)
            # DDL-CRASH-F1 round 4: _ddl_intent_write set _ddl_pending when the
            # intent became durable; it stays until _ddl_intent_clear succeeds,
            # so a failure below is retried by the next DDL (or open).
            try:
                self._schema_version_forget(table_name)  # AUD5-11
            except Exception as e:  # noqa: BLE001  (table is already dropped)
                _LOG.error("drop_table %s: schema version not cleared: %s",
                           table_name, e)
            self._backup_forget_drop(table_name)  # AUD14-6-ENG: intent is moot now
            # COL-SEC c3: after the drop's commit point, so a crash in between
            # leaves the policies dormant (fail closed), never a live table
            # without them. DDL-CRASH-F1: and before the intent is cleared, so a
            # crash here is rolled forward on open (_ddl_intent_finish forgets
            # the policies); a recreated same-name table never inherits them.
            self._sec_forget_table(table_name)
            self._ddl_intent_clear()

    def _sec_forget_table(self, table: str) -> None:
        """Remove every column and RLS policy of ``table`` and persist once (DROP TABLE)."""
        cs = self._registry.col_security
        cols = [c for (t, c) in (cs._snapshot() if cs else {}) if t == table]
        rls = getattr(self, '_sec_rls', None)
        names = [p.name for p in list((rls._policies.get(table) or []) if rls else [])]
        defs = any(d.get('table') == table for d in getattr(self, '_sec_rls_defs', None) or [])
        if not (cols or names or defs):
            return
        _fault('secdrop.before_forget')
        with self._sec_lock:
            for c in cols:
                cs.remove_policy(table, c)
            for n in names:
                rls.remove_policy(table, n)
            self._sec_rls_defs = [d for d in self._sec_rls_defs if d.get('table') != table]
        self._sec_save()

    def _drop_table_locked(self, table_name: str, _internal: bool = False,
                           _keep_intent: bool = False) -> None:
        """Body of :meth:`drop_table`; caller holds the DDL lock. ``_internal``
        lets restore cleanup drop an internal table it created itself."""
        self._check_writable()
        if is_internal_table(table_name) and not _internal:
            raise ValueError(f"Cannot drop internal table: {table_name}")
        if not self._registry.storage.table_exists(table_name):
            raise KeyError(f"Unknown table: {table_name}")
        fks = getattr(self._registry.constraints, 'foreign_keys', None) \
            if self._registry.constraints else None
        if fks is not None:
            refs = [fk for fk in fks.get_referencing_constraints(table_name)
                    if fk.table_name != table_name]
            if refs:
                names = ', '.join(f"{fk.table_name}.{fk.name}" for fk in refs)
                raise ValueError(f"Cannot drop '{table_name}': referenced by foreign key(s) "
                                 f"{names}; drop those tables or constraints first")
        # DDL-CRASH-1/3: the durable intent is the drop's commit point. Every
        # later step is idempotent; a crash after it rolls the drop forward on
        # open (_ddl_intent_init / _ddl_intent_finish).
        self._ddl_intent_write('drop', table_name,
                               getattr(self._registry.storage, 'get_engine_type',
                                       lambda t: 'row')(table_name))
        try:
            self._row_ttl_forget(table_name)  # waits for an in-flight purge txn
            self._check_no_pending_txn_writes(table_name, 'DROP TABLE')
        except BaseException:
            self._ddl_intent_clear()  # refused: nothing was dropped
            raise
        self.__dict__.get('_restore_nonces', {}).pop(table_name, None)
        self._drop_table_journalled(table_name)
        if not _keep_intent:  # drop_table clears it after its own forget steps
            self._ddl_intent_clear()

    def _drop_table_journalled(self, table_name: str) -> None:
        """Steps of :meth:`_drop_table_locked` after its DDL intent is durable."""
        if self._mv is not None:
            with self._table_lock(table_name):  # no snapshot scan is mid-table
                self._registry.storage.drop_table(table_name)
                self._mv.clear_table(table_name)
        else:
            self._registry.storage.drop_table(table_name)
        self._after_write(table_name)  # cached results / views over the table are stale
        try:
            self._registry.catalog.unregister_table(table_name)
        except Exception:
            pass
        dm = self._registry.data_model
        if dm and hasattr(dm, 'unregister_model'):
            dm.unregister_model(table_name)
        with self.__dict__.get('_ai_hwm_lock') or threading.RLock():
            self.__dict__.get('_auto_fields', {}).pop(table_name, None)
            self._drop_auto_increment_hwm(table_name)
        if self._registry.constraints and hasattr(self._registry.constraints, 'drop_table_constraints'):
            try:
                self._registry.constraints.drop_table_constraints(table_name)
            except Exception:
                pass
        try:
            if self._registry.index:
                for idx in self._registry.index.list_indexes(table_name):
                    self._registry.index.drop_index(table_name, idx['name'])
        except Exception:
            pass
        self._forget_index_defs(table_name)
        self._forget_constraint_defs(table_name)
        trigs = self._registry.triggers
        if trigs is not None:
            for t in list(trigs.get_triggers(table_name)):
                trigs.drop_trigger(t.name)
        self._proc_store.forget_table(table_name)
        self._drop_views_on_table(table_name)
        if table_name in self._feed_tables or table_name in getattr(self, '_feed_defs', {}):
            self._feed_unregister(table_name)
        self._ann_forget(table_name, if_missing=True)
        _fault('kvttl.before_companion_drop')
        self._drop_kv_ttl_companion(table_name)  # AUD30F-4

    def _drop_kv_ttl_companion(self, t: str) -> None:
        """AUD30F-4: drop the KV expiry side table ``<t>__ttl`` of a dropped
        KV table, so stale expiry rows cannot delete rows of a re-created
        table. Only names in ``KV_TTL_TABLES``; idempotent. Lock order: the
        DDL lock (held by the caller), then the KV service lock."""
        comp = f"{t}__ttl"
        if comp not in KV_TTL_TABLES:
            return
        kv = getattr(self._registry, 'query_kv', None)
        lock = getattr(kv, '_lock', None) or threading.RLock()
        with lock:
            st = self._registry.storage
            cat = self._registry.catalog
            try:
                in_cat = bool(cat.table_exists(comp))
            except Exception:  # noqa: BLE001
                in_cat = False
            if st.table_exists(comp):
                st.drop_table(comp)
                self._after_write(comp)
            if in_cat:
                try:
                    cat.unregister_table(comp)
                except Exception:  # noqa: BLE001
                    pass
            if self._registry.index:
                try:
                    for idx in self._registry.index.list_indexes(comp):
                        self._registry.index.drop_index(comp, idx['name'])
                except Exception:  # noqa: BLE001
                    pass
            self._forget_index_defs(comp)
            self._forget_constraint_defs(comp)

    # ------------------------------------------------------------------
    # DDL-CRASH-1/2/3: crash-atomic CREATE / DROP TABLE via ddl_intent.json
    #
    # ``<data_dir>/ddl_intent.json`` = ``{op, table, engine}``, written
    # atomically (tmp + fsync + replace + dir fsync). DROP writes it before
    # its first durable change (commit point: roll forward on open). CREATE
    # writes it before the engine map / model / catalog / storage writes and
    # clears it once storage exists (commit point: an intent found on open
    # rolls the create back). Only the journalled table is reconciled on
    # open; any other inconsistency still fails loudly.
    # ------------------------------------------------------------------

    _DDL_INTENT_FILE = 'ddl_intent.json'

    def _ddl_intent_init(self, cfg: Dict[str, Any]) -> None:
        """Read a pending intent and apply its storage / catalog / engine-map part."""
        import os
        self._ddl_intent_path = None
        self._ddl_pending = None
        if not _is_durable(cfg):
            return
        data_dir = cfg.get('data_dir', './data')
        self._ddl_intent_path = os.path.join(data_dir, self._DDL_INTENT_FILE)
        # _atomic_write_json reads this sync knob (same default as indexes.json).
        self._index_sync = cfg.get('wal_sync_mode',
                                   os.environ.get('DB_WAL_SYNC_MODE', 'fsync'))
        try:
            for n in os.listdir(data_dir):  # tmp files of a cut-off intent write
                if n.startswith(self._DDL_INTENT_FILE + '.') and n.endswith('.tmp'):
                    os.remove(os.path.join(data_dir, n))
        except OSError:
            pass
        intent = self._ddl_intent_read()
        if intent is None:
            return
        self._ddl_pending = intent
        _LOG.warning("ddl_intent.json: completing interrupted %s of table %r",
                     'DROP TABLE' if intent['op'] == 'drop' else
                     'CREATE TABLE (rolled back)', intent['table'])
        # A pending drop rolls forward and a pending create rolls back: the
        # storage-level outcome is the same, the table is gone.
        self._ddl_remove_table_storage(intent['table'],
                                       keep_storage=bool(intent.get('keep_storage')))

    def _ddl_intent_read(self) -> Optional[Dict[str, Any]]:
        import json, os
        path = self._ddl_intent_path
        if not path or not os.path.exists(path):
            return None
        try:
            with open(path) as f:
                d = json.load(f)
        except (OSError, ValueError) as e:
            raise RuntimeError(f"Corrupt metadata file {path}: {e}") from e
        if not isinstance(d, dict) or d.get('op') not in ('create', 'drop') \
                or not isinstance(d.get('table'), str) or not d['table']:
            raise RuntimeError(f"Corrupt metadata file {path}: expected "
                               f"{{op: create|drop, table, engine}}")
        return d

    def _ddl_pending_table(self) -> Optional[str]:
        """Table of the intent found on open (None once finished or if none)."""
        p = self.__dict__.get('_ddl_pending')
        return p['table'] if p else None

    def _ddl_intent_write(self, op: str, table: str, engine: Any,
                          keep_storage: bool = False) -> None:
        """Write the single-slot DDL intent and mark it pending (DDL-CRASH-F1
        round 4). Refuses with :class:`DDLIntentPendingError` while another
        intent is pending (unless the pending one is being resolved), so an
        unfinished intent is never overwritten. ``_ddl_pending`` is set the
        moment the intent is durable and reset only by :meth:`_ddl_intent_clear`."""
        pend = self.__dict__.get('_ddl_pending')
        if pend is not None and not self.__dict__.get('_ddl_resolving'):
            pop = 'DROP TABLE' if pend.get('op') == 'drop' else 'CREATE TABLE'
            raise DDLIntentPendingError(
                f"previous {pop} {pend.get('table')!r} is incomplete; retry or reopen")
        d = {'op': op, 'table': table, 'engine': engine}
        if keep_storage:  # storage predates the create: a rollback keeps it
            d['keep_storage'] = True
        if not self.__dict__.get('_ddl_intent_path'):
            self._ddl_pending = d  # memory mode: in-process pending state only
            return
        try:
            self._atomic_write_json(self._ddl_intent_path, d)
        except BaseException:
            try:
                on_disk = self._ddl_intent_read()
            except Exception:  # noqa: BLE001
                on_disk = None
            if on_disk == d:  # replace landed (e.g. the dir fsync failed)
                self._ddl_pending = d
            raise
        self._ddl_pending = d

    def _ddl_intent_clear(self) -> None:
        import os
        path = self.__dict__.get('_ddl_intent_path')
        if not path:
            self._ddl_pending = None
            return
        try:
            _fault('ddl_intent.before_remove')
            os.remove(path)
        except FileNotFoundError:
            self._ddl_pending = None
            return
        if getattr(self, '_index_sync', 'fsync') != 'none':
            try:
                fd = os.open(os.path.dirname(os.path.abspath(path)),
                             os.O_RDONLY | getattr(os, 'O_DIRECTORY', 0))
                try:
                    os.fsync(fd)
                finally:
                    os.close(fd)
            except OSError:
                pass
        self._ddl_pending = None  # DDL-CRASH-F1 round 4: only once removed

    def _ddl_remove_table_storage(self, table: str, keep_storage: bool = False) -> None:
        """Idempotently remove ``table``'s storage, catalog entry, data model and
        engine-map entry (create rollback / drop roll-forward). ``keep_storage``
        (a create over storage that already existed) leaves storage alone."""
        st = self._registry.storage
        if keep_storage:
            pass
        elif st.table_exists(table):
            st.drop_table(table)
        else:
            forget = getattr(st, 'forget_engine', None)
            if forget is not None:
                forget(table)
        cat = self._registry.catalog
        if cat.table_exists(table):
            cat.unregister_table(table)
        dm = self._registry.data_model
        if dm and hasattr(dm, 'unregister_model'):
            try:
                dm.unregister_model(table)
            except Exception:  # noqa: BLE001  (not registered)
                pass
        self.__dict__.get('_auto_fields', {}).pop(table, None)

    def _ddl_undo_create_inproc(self, table: str, had_storage: bool,
                                done: Dict[str, bool]) -> None:
        """In-process rollback of a create that raised after its intent: undo
        only the steps this create completed (``done``), never a concurrent
        writer's catalog entry or pre-existing storage."""
        st = self._registry.storage
        if done.get('storage') and not had_storage and st.table_exists(table):
            st.drop_table(table)
        elif not had_storage and not st.table_exists(table):
            forget = getattr(st, 'forget_engine', None)
            if forget is not None:
                forget(table)
        if done.get('catalog') and self._registry.catalog.table_exists(table):
            self._registry.catalog.unregister_table(table)
            dm = self._registry.data_model
            if dm and hasattr(dm, 'unregister_model'):
                try:
                    dm.unregister_model(table)
                except Exception:  # noqa: BLE001
                    pass
            self.__dict__.get('_auto_fields', {}).pop(table, None)

    def _ddl_intent_finish(self) -> None:
        """End of open: finish the forget sequence of the pending intent, then clear it."""
        p = self.__dict__.get('_ddl_pending')
        if p is None:
            return
        t = p['table']
        steps = [('storage', lambda: self._ddl_remove_table_storage(
                     t, keep_storage=bool(p.get('keep_storage')))),
                 ('auto-increment mark', lambda: self._drop_auto_increment_hwm(t))]
        if p['op'] == 'drop':
            def _constraints() -> None:
                c = self._registry.constraints
                if c and hasattr(c, 'drop_table_constraints'):
                    c.drop_table_constraints(t)

            def _triggers() -> None:
                trigs = self._registry.triggers
                if trigs is not None:
                    for tr in list(trigs.get_triggers(t)):
                        trigs.drop_trigger(tr.name)
                store = self.__dict__.get('_proc_store')
                if store is not None:
                    store.forget_table(t)

            def _feeds() -> None:
                if t in self.__dict__.get('_feed_tables', ()) \
                        or t in self.__dict__.get('_feed_defs', {}):
                    self._feed_unregister(t)

            steps += [('constraints', _constraints),
                      ('index defs', lambda: self._forget_index_defs(t)),
                      ('constraint defs', lambda: self._forget_constraint_defs(t)),
                      ('triggers', _triggers),
                      ('views', lambda: self._drop_views_on_table(t)),
                      ('feeds', _feeds),
                      ('annotations', lambda: self._ann_forget(t, if_missing=True)),
                      ('row TTL', lambda: self._row_ttl_forget(t)),
                      ('schema version', lambda: self._schema_version_forget(t)),
                      ('backup drop intent', lambda: self._backup_forget_drop(t)),
                      ('security policies', lambda: self._sec_forget_table(t)),
                      ('kv ttl companion', lambda: self._drop_kv_ttl_companion(t))]
        failed = False
        for label, step in steps:
            try:
                step()
            except Exception as e:  # noqa: BLE001
                failed = True
                _LOG.error("ddl_intent: %s of %r not cleared (%s); retried on "
                           "the next DDL or open", label, t, e)
        if not failed:
            try:
                self._ddl_intent_clear()  # resets _ddl_pending only once removed
            except Exception as e:  # noqa: BLE001  (stays pending; retried)
                _LOG.error("ddl_intent: intent of %r not cleared (%s); retried on "
                           "the next DDL or open", t, e)

    def list_tables(self) -> List[str]:
        """Return a list of all table names (only those readable by the bound
        principal, AUD5-4).

        Returns:
            List of table name strings
        """
        names = self._list_tables_raw()
        if _SEC_CURRENT.get() is not None and not self._sql_ctx.internal_dml:
            names = [t for t in names if not _read_guarded(t)]  # AUD30F-1
        if self._sec_principal() is not None:
            names = [t for t in names if self.security_can_read(t)]  # AUD5-4
        return names

    def _list_tables_raw(self) -> List[str]:
        """All non-internal table names, unfiltered (internal callers only;
        private so the API explorer / gateway can never expose it)."""
        try:
            names = self._registry.storage.list_tables()
        except Exception:
            try:
                names = self._registry.catalog.list_tables()
            except Exception:
                return []
        return [t for t in names if not is_internal_table(t)]  # internal tables hidden

    def join(self, left_table: str, right_table: str,
             left_key: str, right_key: str,
             join_type: str = 'inner',
             algorithm: str = 'hash') -> List[Dict[str, Any]]:
        """Join two tables (works across different storage engines).

        Args:
            left_table: Name of the left table
            right_table: Name of the right table
            left_key: Join key column in the left table
            right_key: Join key column in the right table
            join_type: Join type ('inner', 'left', 'right', 'full')
            algorithm: Join algorithm ('hash' or 'merge')

        Returns:
            List of merged record dicts
        """
        if _SEC_CURRENT.get() is not None and self._sec_principal() is not None:
            # Gated source rows (RLS + masking), joined by the same operator.
            src = {left_table: self.select(left_table), right_table: self.select(right_table)}
            shim = copy.copy(self._registry.execution)
            shim._storage = _RowsStorage(src)
            fn = shim.merge_join if algorithm == 'merge' else shim.hash_join
            return fn(left_table, right_table, left_key, right_key, join_type)
        with self._read_gate((left_table, right_table)):
            if algorithm == 'merge':
                return self._registry.execution.merge_join(
                    left_table, right_table, left_key, right_key, join_type
                )
            return self._registry.execution.hash_join(
                left_table, right_table, left_key, right_key, join_type
            )

    def create_index(self, table: str, index_name: str, keys: List[str],
                     index_type: str = 'hash') -> None:
        """Create an index on a table.

        Args:
            table: Table name
            index_name: Index name
            keys: List of field names to index
            index_type: 'hash' or 'btree'
        """
        self._check_writable()
        if not self._registry.index:
            raise NotImplementedError("Index service not available")
        self._mv_check_no_snapshot(table, 'CREATE INDEX on')
        self._build_index(table, index_name, keys, index_type)
        self._record_index_def(table, index_name, keys, index_type)

    def _build_index(self, table: str, index_name: str, keys: List[str],
                     index_type: str = 'hash') -> None:
        """Create (or recreate) an index and fill it from the table."""
        # Drop existing index if present (idempotent create / rebuild)
        try:
            self._registry.index.drop_index(table, index_name)
        except Exception:
            pass

        self._registry.index.create_index(table, index_name, keys, index_type)

        # Build index from existing data (using targeted rebuild to avoid duplicating other indexes)
        # Copies, never the storage engine's live dicts: update() mutates those in
        # place, which would silently re-key (and break delete of) index entries.
        records = [self._copy_row(r) for r in self._registry.execution.select(table, None)]
        if hasattr(self._registry.index, 'rebuild_index'):
            self._registry.index.rebuild_index(table, index_name, records)
        else:
            for record in records:
                self._registry.index.insert(table, record)

    def insert(self, table: str, data: Dict[str, Any], txn_id: str = None) -> None:
        """Insert a record.

        Args:
            table: Table name
            data: Record data
            txn_id: Transaction ID (optional)
        """
        if _SEC_CURRENT.get() is not None and not self._sql_ctx.internal_dml:
            hidden = self._sec_write_hidden(table)
            if hidden:
                self._sec_insert(table, data, txn_id, hidden)
                return
        self._insert_plain(table, data, txn_id)

    def _sec_write_hidden(self, table: str) -> frozenset:
        """Columns of ``table`` hidden from the bound principal (SEC-WRITE-VIS);
        empty when trusted, unbound, privileged, unreadable or internal."""
        p = self._sec_principal()
        if p is None or not isinstance(table, str) or is_internal_table(table):
            return frozenset()
        try:
            if not self._registry.storage.table_exists(table):
                return frozenset()  # the write path reports the missing table
            schema = self._registry.catalog.get_schema(table)
        except Exception:  # noqa: BLE001 - unknown table: the write path reports it
            return frozenset()
        try:
            # Same predicate as the read path (_sql_vis): only a superuser sees all.
            vis = self.security_visible_columns_for(table, p)
        except Exception as e:  # noqa: BLE001 - fail closed: never write unshaped
            raise PermissionError(f"column visibility check failed for {table}") from e
        if vis is None:
            return frozenset()  # unreadable: the gate decides the write
        try:
            pol = self._sec_policy_hidden(table, p)  # SEC-HIDDEN-DOCKEY
        except Exception as e:  # noqa: BLE001 - fail closed
            raise PermissionError(f"column visibility check failed for {table}") from e
        return (frozenset(schema) - set(vis)) | pol

    def _sec_shape(self, table: str, data: Dict[str, Any],
                   hidden: frozenset) -> Tuple[Dict[str, Any], Dict[str, str]]:
        """``data`` with hidden keys made to behave like nonexistent ones.

        Strict model: each hidden key is renamed to a name no column can have,
        so validation runs in the same order and raises the same error (the
        returned alias maps the sentinel back). Lax model (extra fields
        allowed): the hidden value is dropped, never written.
        """
        if not any(k in hidden for k in data):
            return data, {}
        if self._strict_fields(table) is not None:
            alias = {'\x00' + k: k for k in data if k in hidden}
            return {('\x00' + k if k in hidden else k): v for k, v in data.items()}, alias
        return {k: v for k, v in data.items() if k not in hidden}, {}

    def _strict_fields(self, table: str) -> Optional[frozenset]:
        """Columns of ``table`` if its data model refuses extra fields, else None (lax)."""
        dm = self._registry.data_model
        if dm is None:
            return None
        try:
            if dm.accepts_extra_fields(table):  # same rule as insert validation
                return None
        except Exception:  # noqa: BLE001 - no model: lax
            return None
        try:
            return frozenset(self._registry.catalog.get_schema(table))
        except Exception:  # noqa: BLE001
            return None

    def _check_set_fields(self, table: str, data: Any) -> Any:
        """Refuse unknown SET columns on a strict-model table with insert's error
        (\"Unexpected field: X\"), before anything is written; lax tables unchanged.
        A callable SET is wrapped so each produced dict is checked."""
        fields = self._strict_fields(table)
        if fields is None or data is None:
            return data

        def check(d: Any) -> Any:
            if isinstance(d, dict):
                for k in d:
                    if k not in fields:
                        raise ValueError(f"Unexpected field: {k}")
            return d
        if callable(data):
            fn = data
            return lambda old, _f=fn: check(_f(old))
        return check(data)

    @staticmethod
    def _sec_remap_error(e: BaseException, alias: Dict[str, str],
                         hidden: frozenset) -> Optional[BaseException]:
        """Error to raise instead of ``e`` so no hidden column is named (None: keep ``e``)."""
        import re
        msg = str(e)
        if alias and any(s in msg for s in alias):
            for s_, k in alias.items():
                msg = msg.replace(s_, k)
        elif any(re.search(r'\b%s\b' % re.escape(h), msg) for h in hidden):
            msg = "NULL value in NOT NULL column"
        else:
            return None
        try:
            return type(e)(msg)
        except Exception:  # noqa: BLE001
            return ValueError(msg)

    def _sec_insert(self, table: str, data: Dict[str, Any], txn_id: Optional[str],
                    hidden: frozenset) -> None:
        """insert() for a bound principal with hidden columns: hidden == missing."""
        self._check_writable()
        data, alias = self._sec_shape(table, data, hidden)
        try:
            self._insert_plain(table, data, txn_id)
        except Exception as e:  # noqa: BLE001 - never name a hidden column
            new = self._sec_remap_error(e, alias, hidden)
            if new is None:
                raise
            raise new from None

    def _insert_plain(self, table: str, data: Dict[str, Any], txn_id: Optional[str]) -> None:
        """Body of :meth:`insert` once the record is shaped for the caller."""
        self._check_writable()
        ctx = self._sql_ctx
        if not ctx.internal_dml and is_internal_table(table):
            self._refuse_internal_dml(table)
        if (not txn_id and not ctx.stmt_depth and not ctx.stmt_arm
                and not self._has_triggers(table)
                and not (self._feeds_on and (table in self._feed_tables or self._repl_live))):
            # Hot path: no txn, no triggers, no enclosing statement -> nothing to undo.
            # MVCC too: the write (new rid, no before-image) is applied and becomes
            # committed under the table latch snapshot readers take, so there is no
            # pending window a snapshot (live or taken later) could observe.
            self._insert_row(table, data, None, ctx)
            return
        top = not ctx.stmt_depth
        with self._autocommit_gate(table, txn_id, ctx), \
                self._stmt_scope(table, txn_id, ctx) as txn_id, self._stmt_frame(top, ctx):
            self._insert_row(table, data, txn_id, ctx)

    def _insert_row(self, table: str, data: Dict[str, Any], txn_id: Optional[str],
                    ctx: Any) -> None:
        """Body of :meth:`insert`, run inside (or, on the hot path, without) a statement scope.

        FK parent tables are share-locked first (parent before child): held to commit
        with a txn, for the statement without one, so an uncommitted parent row of
        another transaction is waited out instead of satisfying the FK check.
        """
        if not txn_id and ctx.stmt_j is not None:
            self._stmt_jmark_eager(table, None)
        if not txn_id and self._registry.txn:
            st = self._write_gate_enter((table,))
            try:
                self._insert_row_gated(table, data, None, ctx)
            finally:
                self._write_gate_exit(st)
            return
        self._insert_row_gated(table, data, txn_id, ctx)

    def _insert_row_gated(self, table: str, data: Dict[str, Any], txn_id: Optional[str],
                          ctx: Any) -> None:
        """:meth:`_insert_row` once an autocommit write holds its statement X lock."""
        replaying = ctx.undo_depth > 0  # PERF-INSERT: _replaying_undo() once
        parents = self._fk_parents(table, self._registry.constraints, replaying)
        if not parents:
            self._insert_row_locked(table, data, txn_id, ctx, parents, replaying)
            return
        with self._fk_share_parents(parents, txn_id):
            self._insert_row_locked(table, data, txn_id, ctx, parents, replaying)

    def _insert_row_locked(self, table: str, data: Dict[str, Any], txn_id: Optional[str],
                           ctx: Any, parents: List[str],
                           replaying: Optional[bool] = None) -> None:
        """:meth:`_insert_row` once FK parents are share-locked."""
        # Validate with data model. Only "no model registered for this table" is
        # tolerated; invalid records (missing/unexpected fields) raise ValueError.
        # Column DEFAULTs fill missing fields before the schema check, which
        # otherwise rejects the row as "missing required field".
        if replaying is None:
            replaying = self._replaying_undo()
        triggers_on = not replaying and self._has_triggers(table)
        defaults_mgr = getattr(self._registry.constraints, 'defaults', None) \
            if self._registry.constraints and not replaying else None
        # PERF-INSERT: keep_null only matters to apply_defaults /
        # validate_and_apply_defaults when the table has a DEFAULT; read the
        # manager's live map (no cache to invalidate on DDL).
        dmap = getattr(defaults_mgr, '_defaults', None)
        if defaults_mgr is not None and (dmap is None or dmap.get(table)):
            # Explicit NULL in a nullable column stays NULL (only omitted columns get
            # the DEFAULT); registered so validate_and_apply_defaults agrees.
            # (SQL-declared NOT NULL columns too: their explicit NULL is then rejected.)
            keep_null = frozenset(c for c, o in self._column_options(table).items()
                                  if o.get('nullable') or o.get('not_null'))
            defaults_mgr.set_keep_null(table, keep_null)
            data = defaults_mgr.apply_defaults(table, dict(data), keep_null=keep_null)
        dm = self._registry.data_model
        if dm:
            checked = dm.validate_and_normalize(table, data) \
                if hasattr(dm, 'validate_and_normalize') else self._dm_validate(dm, table, data)
            if checked is not None:  # None: no model registered for this table
                data = checked
                self._bump_auto_increment(table, data)

        # Acquire lock if using transactions
        if txn_id and self._registry.txn:
            self._txn_lock(txn_id, table, 'exclusive')

        if triggers_on:
            self._stmt_event(table, 'INSERT', ())
            data = self._fire(table, 'INSERT', 'BEFORE', None, data)
            self._check_not_null(table, [data])

        constraints = self._registry.constraints
        # FK parents are locked (parent -> child order, same as delete/cascade) across
        # the check and the write, so a concurrent parent delete can't orphan this row.
        with (self._fk_parent_locks(table, constraints, replaying, parents) if parents
              else contextlib.nullcontext()):
            if constraints and not replaying:
                self._refresh_stale_uniques(table)
                from services.data_plane.core.constraints.interface import ConstraintViolationError
                result = constraints.validate_and_apply_defaults(table, dict(data))
                if not result.is_valid:
                    raise ConstraintViolationError(result.violations)
                if result.applied_defaults:
                    data = {**data, **result.applied_defaults}

            if not replaying and _SEC_CURRENT.get() is not None:
                self._sec_txn_owner(txn_id, 'insert')
                self._sec_check_write(table, 'INSERT', None, data)
            with self._table_lock(table):
                if table in self._feed_tables and not replaying:
                    self._feed_validate(table, (data,))
                index = self._registry.index
                if index and hasattr(index, 'validate_insert') and (
                        getattr(index, '_indexes', None) is None or index._indexes.get(table)):
                    # AUD8-I-1: a bad index key fails before storage is written
                    # (PERF-INSERT: skipped for a table with no index).
                    index.validate_insert(table, data)
                rid = None
                cs = cs_id = None
                if txn_id or ctx.stmt_undo is not None:
                    cs = self._cs_engine(table)
                    if cs is not None:
                        # Column store: journal the reserved id, insert at exactly it.
                        cs_id = cs.reserve_row_ids(table, 1)[0]
                        self._journal_undo(txn_id, lambda: ['cs_ins', table, [cs_id]])
                    else:
                        rid = self._undo_prepare(txn_id, table, new_rows=1)
                    if rid is not None:
                        pre = self._stmt_jpre_take(txn_id, table)
                        if pre is not None:
                            rid = pre  # journaled up front by insert_batch
                        else:
                            rid = rid[0]
                            self._journal_undo(txn_id, lambda: ['ins', table, rid])
                        rid_mod.push(table, [rid])
                        if self._mv is not None:
                            self._mv_record(table, txn_id, ((rid, _MV_MISSING),))
                try:
                    if cs_id is not None:
                        self._registry.catalog.get_schema(table)
                        try:
                            cs.insert(table, data, row_id=cs_id, sync=not txn_id)
                            if txn_id:  # deferred: commit/rollback sync_log first
                                self.__dict__.setdefault('_txn_cs_dirty', {}) \
                                    .setdefault(txn_id, set()).add(table)
                        finally:
                            self._fk_cache_invalidate(table)
                    else:
                        self._registry.execution.insert(table, data)
                finally:
                    if rid is not None:
                        rid_mod.clear(table)
                # The index keeps its own copy (long-lived, must match storage). The
                # undo entry and the feed image share one snapshot: neither mutates it,
                # and the feed is published only after the undo log is settled.
                index = self._registry.index
                # PERF-LOOKUP-GAP (5): no index on the table -> index.insert is a
                # no-op; skip its copy. create_index takes no X lock; this is safe
                # because _build_index registers the index before it reads the
                # table, so a concurrent build sees this row or we see the index.
                if index and getattr(index, '_indexes', None) is not None \
                        and not index._indexes.get(table):
                    index = None
                if index or constraints:
                    def side() -> None:
                        if index:
                            index.insert(table, self._copy_row(data))
                        if constraints:
                            constraints.on_insert(table, data)
                    self._side_or_compensate(
                        table, lambda: [('cs_rm', [cs_id])] if cs_id is not None
                        else ([('rm', rid)] if rid is not None
                              else self._value_steps(table, [('vrm', data)])), side,
                        txn_id=txn_id, entry=lambda: (
                            'insert', table, self._copy_row(data),
                            rid if cs_id is None else ('cs', None, [cs_id])))
                snap = None
                if txn_id or ctx.stmt_undo is not None:
                    snap = self._copy_row(data)
                    self._log_write(txn_id, lambda: ('insert', table, snap,
                                                     rid if cs_id is None else ('cs', None, [cs_id])))
                if self._feeds_on and (table in self._feed_tables or self._repl_live):
                    self._feed_capture('insert', table, None,
                                       [snap if snap is not None else self._copy_row(data)])
        self._after_write(table, 1, txn_id)
        if triggers_on:
            # Own copy: statement triggers see (and may mutate) these rows.
            self._stmt_event(table, 'INSERT', (self._copy_row(data),))
            self._fire(table, 'INSERT', 'AFTER', None, data)

    def select(self, table: str, query: Any = None, txn_id: str = None) -> List[Dict[str, Any]]:
        """Select records.

        Args:
            table: Table name
            query: Query predicate (dict or callable)
            txn_id: Transaction ID (optional)

        Returns:
            List of matching records
        """
        if table in (self._FTS_DOCS, self._VEC_DOCS):
            raise KeyError(f"Unknown table: {table}")
        if _SEC_CURRENT.get() is not None:
            self._sec_txn_owner(txn_id, 'select')
            p = self._sec_principal()
            if p is not None:
                return self._sec_select(table, query, txn_id, p)
        # Acquire lock if using transactions
        if txn_id and self._registry.txn:
            self._txn_lock(txn_id, table, 'shared')
            return self._select_nowait(table, query)
        if self._mv is not None and self._mv_tables_ok((table,)):
            return self._mv_select(table, query)
        # Read committed: hold a statement shared lock for the whole read + copy.
        st = self._read_gate_enter((table,))
        try:
            rows = self._select_nowait(table, query)
        except BaseException as e:
            self._read_gate_exit(st, e)
            raise
        self._read_gate_exit(st)
        return rows

    # ------------------------------------------------------------------
    # MVCC phase 1 (enable_mvcc=True; docs/design/MVCC_WIRING.md section 4
    # step 1): autocommit SELECT / find_by_index / SQL SELECT on rid tables read
    # a statement snapshot instead of waiting in _read_gate for open writers.
    # Writers keep table 2PL; each rid write records its before-image in the
    # shadow store under the table's _table_lock (the latch) before storage is
    # touched, and readers scan under the same latch, so a scan never sees a
    # half-applied write. Txn reads and tables without rids keep table locks.
    # ------------------------------------------------------------------

    def _mv_record(self, table: str, txn_id: Optional[str], pairs: Any) -> None:
        """Record before-images ``(rid, row)`` of a write (caller holds the latch).
        Writes outside a txn and outside a top-level statement (raw/maintenance
        paths) are applied atomically under the latch and need no entry."""
        writer = txn_id or self._sql_ctx.mv_tok
        if writer is None or self._replaying_undo():
            return
        self._mv.record(table, writer, [(r, b if b is _MV_MISSING else self._copy_row(b))
                                        for r, b in pairs])

    def _mv_tables_ok(self, tables: Any) -> bool:
        """True if every table keeps storage rids (snapshot-readable)."""
        try:
            return all(self._registry.storage.table_exists(t)
                       and self._rid_engine(t) is not None for t in tables)
        except Exception:  # noqa: BLE001 - unknown table: legacy path reports it
            return False

    @contextlib.contextmanager
    def _mv_snapshot(self, tables: Any):
        """Hold every table's latch (all-or-nothing, so no lock-order deadlock with
        writers that nest latches) and a registered snapshot; yields its ts."""
        import time
        locks = [self._table_lock(t) for t in sorted(set(tables))]
        deadline = time.monotonic() + self._lock_wait()
        while True:
            got = []
            for i, lk in enumerate(locks):
                if i == 0:
                    ok = lk.acquire(timeout=max(0.0, deadline - time.monotonic()))
                else:
                    ok = lk.acquire(blocking=False)
                if not ok:
                    break
                got.append(lk)
            if len(got) == len(locks):
                break
            for lk in reversed(got):
                lk.release()
            if time.monotonic() >= deadline:
                raise LockTimeoutError(f"snapshot read: latches on {sorted(set(tables))} busy")
            time.sleep(0.0005)
        live = self._mv_live()
        names = sorted(set(tables))
        try:
            with self._mv_live_lock:
                for t in names:
                    live[t] = live.get(t, 0) + 1
            sid, ts = self._mv.snapshot()
            try:
                yield ts
            finally:
                self._mv.release(sid)
        finally:
            with self._mv_live_lock:
                for t in names:
                    n = live.get(t, 0) - 1
                    if n > 0:
                        live[t] = n
                    else:
                        live.pop(t, None)
            for lk in reversed(locks):
                lk.release()

    def _mv_live(self) -> Dict[str, int]:
        """table -> number of live snapshots reading it (MVCC only)."""
        live = self.__dict__.get('_mv_live_tables')
        if live is None:
            live = self.__dict__.setdefault('_mv_live_tables', {})
        return live

    _mv_live_lock = threading.Lock()

    def _mv_check_no_snapshot(self, table_name: str, what: str) -> None:
        """Refuse DDL on ``table_name`` while a snapshot reads it (MVCC phase 1).

        Fail-closed, no waiting: DDL rewrites rows without recording versions, so
        a snapshot reader would see the post-DDL image. Retry once the read ends.

        Raises:
            RuntimeError: a snapshot on the table is live.
        """
        if self._mv is None:
            return
        with self._mv_live_lock:
            n = self._mv_live().get(table_name, 0)
        if n:
            raise RuntimeError(f"Cannot {what} '{table_name}': {n} snapshot read(s) are "
                               f"live on it (MVCC); retry after they finish")

    def _mv_rows(self, table: str, ts: int) -> List[Dict[str, Any]]:
        """Rows of ``table`` visible at ``ts`` (latch held; not copied)."""
        return self._mv.resolve(table, ts, self._rid_engine(table).rid_rows(table))

    def _mv_select(self, table: str, query: Any) -> List[Dict[str, Any]]:
        """Autocommit select on a statement snapshot (never waits for open txns)."""
        with self._mv_snapshot((table,)) as ts:
            if not self._mv.has_versions(table):
                rows = self._registry.execution.select(table, query)
            else:
                self._registry.catalog.get_schema(table)
                pred = self._registry.execution._build_predicate(query)
                rows = [r for r in self._mv_rows(table, ts) if pred(r)]
            return self._copy_rows(table, rows)

    def _mv_find_by_index(self, table: str, index_name: str, key_value: Any) -> List[Dict[str, Any]]:
        """find_by_index on a statement snapshot: the index reflects the latest
        physical image, so with live versions the visible rows are re-checked
        against the index key instead."""
        index = self._registry.index
        with self._mv_snapshot((table,)) as ts:
            rows = index.find(table, index_name, key_value)  # KeyError: unknown index
            if self._mv.has_versions(table):
                keys = next((d.get('keys') or [] for d in index.list_indexes(table)
                             if d.get('name') == index_name), [])
                if len(keys) == 1:
                    rows = [r for r in self._mv_rows(table, ts) if r.get(keys[0]) == key_value]
                else:
                    rows = [r for r in self._mv_rows(table, ts)
                            if tuple(r.get(k) for k in keys) == key_value]
            return self._copy_rows(table, rows)

    def mvcc_shadow_stats(self) -> Dict[str, Any]:
        """Shadow version store gauge (entries, pending writers, live snapshots).

        Raises:
            RuntimeError: MVCC not enabled (pass ``enable_mvcc=True``).
        """
        if self._mv is None:
            raise RuntimeError("MVCC not enabled. Pass enable_mvcc=True.")
        return self._mv.stats()  # includes entries/writers/oldest_snapshot_age_s

    def _select_nowait(self, table: str, query: Any) -> List[Dict[str, Any]]:
        """select() without the read-committed wait (internal readers, undo replay)."""
        with self._table_lock(table):
            rows = self._registry.execution.select(table, query)
        # Copies: the memory engine returns its stored dicts, so a caller mutating a
        # result row would silently change the table.
        return self._copy_rows(table, rows)

    # ------------------------------------------------------------------
    # Read committed (phase 1, strict 2PL per table): a reader outside a
    # transaction waits until no other transaction holds the table exclusively.
    # ------------------------------------------------------------------

    #: Seconds an in-transaction lock request / a non-txn reader waits for a writer.
    LOCK_TIMEOUT = 5.0

    def _lock_wait(self) -> float:
        """Table-lock wait for this thread: ``LOCK_TIMEOUT``, or less while a
        :meth:`_lock_wait_cap` scope is active (AUD16-4: the HTTP gateway waits
        in short slices so it never blocks its own global lock on a lock wait)."""
        cap = getattr(self._sql_ctx, 'lock_wait_cap', None)
        return self.LOCK_TIMEOUT if cap is None else min(cap, self.LOCK_TIMEOUT)

    @contextlib.contextmanager
    def _lock_wait_cap(self, seconds: float):
        """Cap this thread's table-lock waits at ``seconds`` inside the block."""
        ctx = self._sql_ctx
        prev = getattr(ctx, 'lock_wait_cap', None)
        ctx.lock_wait_cap = float(seconds)
        try:
            yield
        finally:
            ctx.lock_wait_cap = prev

    def _txn_lock_wait(self) -> float:
        """Lock wait for in-txn DML: blocking at top level; no wait inside an
        ON DELETE CASCADE, which runs while holding the parent's table lock."""
        return 0 if getattr(self._sql_ctx, 'cascade_depth', 0) else self._lock_wait()

    def _read_gate(self, tables: Any) -> "_ReadGate":
        """Hold statement shared locks on ``tables`` (sorted) for the whole read.

        Read committed for readers outside a transaction: the shared locks go through
        the transaction service's grant/wait path, so an uncommitted writer is waited
        out and cannot start writing until the read (storage read + copy) is done.
        Re-entrant per thread (nested reads reuse the outer statement's locks).
        No-op without a transaction service or while this thread replays an undo log.

        Raises:
            RuntimeError: if a writer is a transaction opened by this thread
                (waiting would self-deadlock; pass txn_id instead).
            LockTimeoutError / DeadlockError: the writer didn't finish in time.
        """
        return _ReadGate(self, tables)

    def _read_gate_txn(self, txn: Any) -> tuple:
        """PERF-READ-GATE: cached ``(txn, stmt_try_fast, stmt_release_fast)`` of the
        current transaction service (re-derived if the service object changes)."""
        c = self.__dict__.get('_rg_txn_cache')
        if c is None or c[0] is not txn:
            c = (txn, getattr(txn, 'stmt_try_fast', None), getattr(txn, 'stmt_release_fast', None))
            self.__dict__['_rg_txn_cache'] = c
        return c

    def _read_gate_enter(self, tables: Any) -> Any:
        """Acquire :meth:`_read_gate`'s locks; returns the release state (or None)."""
        txn = self._registry.txn
        if not txn:
            return None
        ctx = self._sql_ctx
        if ctx.undo_depth > 0:  # _replaying_undo()
            return None
        gated = ctx.gated
        if gated is None:
            gated = ctx.gated = {}
        wgated = ctx.wgated or ()
        _, try_fast, release_fast = self._read_gate_txn(txn)
        if tables.__class__ is not tuple and tables.__class__ is not list:
            tables = tuple(tables)
        if len(tables) == 1:
            # Single-table fast path: no set/sort; an uncontended shared grant
            # needs no writer scan (try_fast refuses while any exclusive holder,
            # incl. this thread's own txn, or any waiter exists: phase-fair).
            t = tables[0]
            if t in gated or t in wgated or self._owns_table_lock(t):
                return None
            if try_fast is not None:
                res = "table:" + t
                tok = try_fast(res, 'shared')
                if tok is not None:
                    gated[t] = 1
                    return (1, gated, t, release_fast, res, tok)
            need = [t]
        else:
            # Lock order is gate -> _table_lock everywhere. A thread that already
            # holds a table's _table_lock (a caller pairing reads atomically) must not
            # wait for the gate behind it: a gated writer waits on that _table_lock.
            # Holding it already excludes every storage write to the table.
            need = sorted({t for t in tables if t not in gated and t not in wgated
                           and not self._owns_table_lock(t)})
            if not need:
                return None
        threads = self._txn_threads()
        if threads:
            me = threading.get_ident()
            for table in need:
                writer = txn.writer_of(f"table:{table}")
                if writer is not None and threads.get(writer) == me:
                    raise RuntimeError(
                        f"select without txn_id while this thread holds an open write "
                        f"transaction on '{table}'; pass txn_id")
        if len(need) == 1 and try_fast is not None:
            res = f"table:{need[0]}"
            tok = try_fast(res, 'shared')
            if tok is not None:
                gated[need[0]] = 1
                return (1, gated, need[0], release_fast, res, tok)
        cm = txn.read_lock([f"table:{t}" for t in need], timeout=self._lock_wait())
        cm.__enter__()
        for t in need:
            gated[t] = 1
        return (2, gated, need, cm)

    @staticmethod
    def _read_gate_exit(st: Any, exc: Any = None) -> None:
        """Release what :meth:`_read_gate_enter` acquired."""
        if st is None:
            return
        if st[0] == 1:
            st[1].pop(st[2], None)
            st[3](st[4], st[5])
            return
        gated, need, cm = st[1], st[2], st[3]
        for t in need:
            gated.pop(t, None)
        if exc is None:
            cm.__exit__(None, None, None)
        else:
            cm.__exit__(type(exc), exc, exc.__traceback__)

    def _write_gate(self, tables: Any) -> "_WriteGate":
        """Hold statement exclusive locks on ``tables`` (sorted) for one autocommit write.

        Autocommit writes go through the transaction lock manager like txn writes,
        so they wait for another transaction's uncommitted writes (no dirty write)
        and the txn undo journal can undo by delta. Re-entrant per thread (nested
        writes and reads reuse the outer statement's locks); write locks are tracked
        separately from :meth:`_read_gate`'s. No-op without a transaction service or
        while this thread replays an undo log.

        Raises:
            RuntimeError: a transaction opened by this thread holds one of the
                tables (waiting would self-deadlock; pass txn_id instead), or this
                thread holds a statement read lock on it (no upgrade).
            LockTimeoutError / DeadlockError: the other writer didn't finish in time.
        """
        return _WriteGate(self, tables)

    def _write_gate_enter(self, tables: Any) -> Any:
        """Acquire :meth:`_write_gate`'s locks; returns the release state (or None).
        PERF-LOOKUP-GAP (1): plain method + slotted class, no generator frame."""
        txn = self._registry.txn
        if not txn:
            return None
        ctx = self._sql_ctx
        if ctx.undo_depth > 0:  # _replaying_undo()
            return None
        wgated = ctx.wgated
        if wgated is None:
            wgated = ctx.wgated = {}
        if (tables.__class__ is tuple or tables.__class__ is list) and len(tables) == 1:
            # One table: same as the set/sort below without building them.
            t = tables[0]
            if t in wgated:
                return None
            need = (t,)
        else:
            need = sorted({t for t in tables if t not in wgated})
            if not need:
                return None
        gated = ctx.gated or {}
        threads = self._txn_threads()
        me = threading.get_ident()
        for table in need:
            if table in gated:
                raise RuntimeError(
                    f"write to '{table}' while this thread's statement holds a read "
                    f"lock on it (lock upgrade is not supported)")
            if threads and hasattr(txn, 'holders_of'):
                for holder in txn.holders_of(f"table:{table}"):
                    if threads.get(holder) == me:
                        raise RuntimeError(
                            f"write without txn_id while this thread holds an open "
                            f"transaction on '{table}'; pass txn_id")
        if len(need) == 1:
            _, try_fast, release_fast = self._read_gate_txn(txn)
            if try_fast is not None:
                res = "table:" + need[0]
                tok = try_fast(res, 'exclusive')
                if tok is not None:  # uncontended: no bookkeeping beyond wgated
                    wgated[need[0]] = 1
                    st = (1, ctx, wgated, need[0], release_fast, res, tok)
                    try:
                        # AUD5-1 r3: re-check under the lock (a poison set while we waited).
                        self._check_writable()
                    except BaseException:
                        self._write_gate_exit(st)
                        raise
                    return st
        cm = txn.write_lock([f"table:{t}" for t in need], timeout=self._lock_wait())
        cm.__enter__()
        st = (2, ctx, wgated, need, cm)
        try:
            for t in need:
                wgated[t] = 1
            self._check_writable()  # AUD5-1 r3: poisoned while waiting for the lock
        except BaseException:
            self._write_gate_exit(st)
            raise
        return st

    @staticmethod
    def _write_gate_exit(st: Any) -> None:
        """Release what :meth:`_write_gate_enter` acquired (kept while a failed
        statement undo is stuck, see :meth:`_undo_stuck_keep`)."""
        if st is None:
            return
        if st[0] == 1:
            _, ctx, wgated, t, release_fast, res, tok = st
            wgated.pop(t, None)
            if not DatabaseEngine._undo_stuck_keep(ctx, wgated):
                release_fast(res, tok)
            return
        _, ctx, wgated, need, cm = st
        for t in need:
            wgated.pop(t, None)
        if not DatabaseEngine._undo_stuck_keep(ctx, wgated):
            cm.__exit__(None, None, None)

    @staticmethod
    def _undo_stuck_keep(ctx: Any, wgated: Dict[str, int]) -> bool:
        """True when a failed statement undo left an uncommitted image: the
        autocommit X lock is kept (never released before reopen)."""
        stuck = getattr(ctx, 'undo_stuck', False)
        if stuck and not wgated:
            ctx.undo_stuck = False
        return bool(stuck)

    def _autocommit_gate(self, table: str, txn_id: Optional[str], ctx: Any = None) -> Any:
        """:meth:`_write_gate` on ``table`` unless the write joins a transaction
        (its own ``txn_id`` or an enclosing statement's). Taken OUTSIDE the
        statement scope, so a failed statement's undo still runs under the lock."""
        self._check_writable()
        if ctx is None:
            ctx = self._sql_ctx
        if txn_id or (ctx.stmt_depth and ctx.stmt_txn) \
                or not self._registry.txn:
            return _NULL_CM
        return _GateThenPublish(self, ctx, table)

    def _gate_then_publish(self, table: str) -> "_GateThenPublish":
        """Top-level autocommit gate: feed events the statement publishes are held
        back until the X lock is released (publish never runs under it).
        PERF-LOOKUP-GAP (2): a slotted class, no generator."""
        return _GateThenPublish(self, self._sql_ctx, table)

    def write_gate(self, tables: Any):
        """Public context manager: exclusive statement locks on ``tables`` for an
        autocommit write (see :meth:`_write_gate`). For callers such as the SQL
        service that write without a transaction id."""
        return self._write_gate(tuple(tables) if not isinstance(tables, str) else (tables,))

    def _txn_lock(self, txn_id: str, table: str, mode: str) -> None:
        """Take ``txn_id``'s table lock; a deadlock victim is rolled back, then raises.

        Rolling the victim back right away releases its locks, so the surviving
        transaction proceeds at once instead of waiting out its lock timeout.

        Raises:
            RuntimeError: lock timeout or deadlock (the txn is then already rolled back).
        """
        try:
            ok = self._registry.txn.acquire_lock(txn_id, f"table:{table}", mode,
                                                 timeout=self._txn_lock_wait())
        except LockTimeoutError as e:
            raise RuntimeError(f"Could not acquire lock for table {table}: {e}")
        except DeadlockError as e:
            self._abort_deadlocked(txn_id)
            raise RuntimeError(f"Could not acquire lock for table {table}: {e} "
                               f"(transaction {txn_id} rolled back)") from e
        if not ok:
            raise RuntimeError(f"Could not acquire lock for table {table}")

    # ------------------------------------------------------------------
    # AUD8-I-5: transaction idle timeout (opt-in, ``txn_idle_timeout_s``).
    # Every public call naming a txn holds that txn's idle gate for the whole
    # call (including a lock wait) and re-stamps the idle timer when the call
    # COMPLETES. The reaper (txn timeout monitor thread) only try-acquires the
    # gate, so it never acts on a txn with a statement in flight, and a commit
    # holding the gate is never interleaved with a rollback.
    # ------------------------------------------------------------------

    def _txn_idle_gate(self, txn_id: str) -> Any:
        with self._txn_idle_guard:
            g = self._txn_idle_gates.get(txn_id)
            if g is None:
                g = self._txn_idle_gates[txn_id] = threading.RLock()
            return g

    def _txn_idle_forget(self, txn_id: str) -> None:
        """Drop idle bookkeeping of an ended txn (keeps the reaped marker)."""
        if txn_id in self._txn_threads():
            return
        with self._txn_idle_guard:
            self._txn_idle_gates.pop(txn_id, None)
            self._txn_idle_last.pop(txn_id, None)

    def _txn_idle_raise(self, txn_id: str) -> None:
        raise TransactionTimedOutError(
            f"transaction '{txn_id}' was rolled back by the idle timeout "
            f"({self._txn_idle_s:g} s); begin a new transaction")

    def _txn_idle_call(self, fn: Any, pos: Optional[int], is_sql: bool,
                       a: tuple, k: dict) -> Any:
        """Run public method ``fn`` with its txn marked in flight (see above)."""
        ctx = self._sql_ctx
        tx = k.get('txn_id') if 'txn_id' in k else (
            a[pos] if pos is not None and len(a) > pos else None)
        depth_inc = 1
        if is_sql:
            q = a[0] if a else k.get('query')
            if isinstance(q, str) and sql_txn.is_txn_statement(q) \
                    and sql_txn._BEGIN.fullmatch(q.strip().rstrip(';').strip()):
                depth_inc = 0  # SQL BEGIN is a top-level BEGIN
            if tx is None and self.__dict__.get('_sql_txn_key') is not None:
                m = sql_txn._SQL_TXN.get()
                st = m.get(self._sql_txn_key) if m else None
                if st and st.get('txn_id'):
                    if st['txn_id'] in self._txn_idle_reaped:
                        rt = st['txn_id']
                        st['txn_id'], st['savepoints'][:] = None, []
                        self._txn_idle_raise(rt)
                    tx = st['txn_id']
        ctx.idle_depth = getattr(ctx, 'idle_depth', 0) + depth_inc
        try:
            if not tx or not isinstance(tx, str):
                return fn(self, *a, **k)
            if tx in self._txn_idle_reaped:
                self._txn_idle_raise(tx)
            with self._txn_idle_gate(tx):
                if tx in self._txn_idle_reaped:
                    self._txn_idle_raise(tx)
                try:
                    return fn(self, *a, **k)
                finally:
                    # NET-5 lesson: stamp when the step completes, not when it starts.
                    if tx in self._txn_threads():
                        import time as _time
                        if tx in self._txn_idle_last:
                            self._txn_idle_last[tx] = _time.monotonic()
                        try:
                            self._registry.txn.touch(tx)
                        except Exception:  # noqa: BLE001
                            pass
                    else:
                        self._txn_idle_forget(tx)
        finally:
            ctx.idle_depth -= depth_inc

    def _txn_idle_reap(self, txn_id: str) -> None:
        """Txn timeout handler (monitor thread): full facade rollback of an idle txn.

        Never acts on a txn with a statement in flight or waiting for a lock
        (its gate is held), past its durable commit line, of unknown outcome,
        pending a poisoned undo retry, or begun inside another facade call.
        """
        if self.__dict__.get('_txn_idle_closed', True) or self.__dict__.get('_txn_idle_s') is None:
            return
        if txn_id not in self._txn_idle_last:
            return
        gate = self._txn_idle_gate(txn_id)
        if not gate.acquire(blocking=False):
            return  # a statement of this txn is executing (or waiting for a lock)
        try:
            import time as _time
            d = self.__dict__
            last = self._txn_idle_last.get(txn_id)
            if txn_id not in self._txn_threads() or last is None:
                return
            if txn_id in d.get('_txn_durable', ()) or txn_id in d.get('_txn_committed', ()) \
                    or txn_id in d.get('_txn_unknown', ()) \
                    or txn_id in d.get('_txn_undo_pending', {}):
                return
            if _time.monotonic() - last < self._txn_idle_s:
                return
            _LOG.warning("rolling back transaction %s: idle for more than %g s",
                         txn_id, self._txn_idle_s)
            self.rollback_transaction(txn_id)
            with self._txn_idle_guard:
                self._txn_idle_reaped[txn_id] = True
                while len(self._txn_idle_reaped) > 10000:
                    self._txn_idle_reaped.pop(next(iter(self._txn_idle_reaped)))
            self._txn_idle_forget(txn_id)
        finally:
            gate.release()

    def _txn_idle_stop(self) -> None:
        """close(): stop the idle reaper before anything else shuts down."""
        self._txn_idle_closed = True
        if self.__dict__.get('_txn_idle_s') is not None:
            getattr(getattr(self._registry, 'txn', None), 'close', lambda: None)()

    def _abort_deadlocked(self, txn_id: str) -> None:
        """Roll back a deadlock victim now (a later rollback_transaction is a no-op)."""
        ctx = self._sql_ctx
        saved = (getattr(ctx, 'stmt_undo', None), getattr(ctx, 'stmt_txn', None))
        if saved[0]:
            saved[0].clear()  # these entries are in the txn log; rolled back below
        ctx.stmt_undo, ctx.stmt_txn = None, None
        try:
            self.rollback_transaction(txn_id)
        except Exception:  # noqa: BLE001 - the DeadlockError is what the caller sees
            pass
        finally:
            ctx.stmt_undo, ctx.stmt_txn = saved
        if txn_id not in self.__dict__.get('_txn_undo_pending', {}):
            self.__dict__.setdefault('_deadlock_aborted', set()).add(txn_id)

    def _refresh_stale_uniques(self, table: str) -> None:
        """Rebuild UNIQUE key sets that missed writes while their constraint was
        disabled (no-op unless one is stale). Called with no service lock held."""
        uniques = getattr(self._registry.constraints, 'uniques', None)
        if uniques is not None and hasattr(uniques, 'refresh_stale'):
            uniques.refresh_stale(table)

    def _fk_parents(self, table: str, constraints: Any, replaying: bool) -> List[str]:
        """Sorted FK parent tables of ``table`` (excluding itself)."""
        fks = getattr(constraints, 'foreign_keys', None) if constraints and not replaying else None
        if fks is None:
            return []
        try:
            return sorted({fk.referenced_table for fk in fks.get_foreign_keys(table)
                           if fk.referenced_table != table})
        except Exception:
            return []

    def _fk_share_parents(self, parents: List[str], txn_id: Optional[str]):
        """Share-lock FK parent tables: to commit with a txn, for the statement without."""
        if not parents or not self._registry.txn:
            return contextlib.nullcontext()
        if txn_id:
            for parent in parents:
                self._txn_lock(txn_id, parent, 'shared')
            return contextlib.nullcontext()
        return self._read_gate(parents)

    def _txn_threads(self) -> Dict[str, int]:
        """txn id -> ident of the thread that began it (open transactions only)."""
        return self.__dict__.setdefault('_txn_thread_map', {})

    def update(self, table: str, query: Any, data: Dict[str, Any],
               txn_id: str = None) -> int:
        """Update records.

        Args:
            table: Table name
            query: Query predicate
            data: Update data
            txn_id: Transaction ID (optional)

        Returns:
            Number of updated records
        """
        self._check_writable()
        self._refuse_internal_dml(table)
        if _SEC_CURRENT.get() is not None:
            self._sec_txn_owner(txn_id, 'update')
            self._sec_gate.table_writable(table, 'UPDATE', self._sec_principal())
            hidden: set = set()
            query, data = self._sec_dml_view(table, query, data, hidden)
            try:
                n = self._update_rows(table, query, self._check_set_fields(table, data),
                                      txn_id)
            except Exception as e:  # noqa: BLE001 - map a SET sentinel back (SEC-WRITE-VIS)
                if '\x00' not in str(e):
                    raise
                msg = str(e).replace('\x00', '')
                try:
                    new = type(e)(msg)
                except Exception:  # noqa: BLE001
                    new = ValueError(msg)
                raise new from None
            # Rows the principal's RLS view hid from the WHERE: audit (RLS_FILTERED).
            self._sec_gate.log_rls_filtered(table, 'UPDATE', self._sec_principal(), len(hidden))
            return n
        return self._update_rows(table, query, self._check_set_fields(table, data), txn_id)

    def _dm_check_update(self, table: str, data: Dict[str, Any],
                         old_records: List[Dict[str, Any]], query: Any) -> Dict[str, Any]:
        """Validate SET values exactly like insert does, before anything is written.

        FACADE-UPDATE-INF r2: each matched row merged with the SET columns goes
        through insert's ``validate_and_normalize`` (same function, same error
        types, nothing stricter). Returns the SET dict with the normalized SET
        values. No data model for the table: ``data`` unchanged.
        """
        dm = self._registry.data_model
        if dm is None or not isinstance(data, dict) \
                or not hasattr(dm, 'validate_and_normalize'):
            return data
        rows = old_records
        if not rows:
            rows = [self._copy_row(r) for r in self._registry.execution.select(table, query)]
        out = data
        try:
            return self._dm_check_update_rows(dm, table, data, rows, out)
        except Exception as e:
            # Update's NOT NULL contract is ConstraintViolationError (the
            # constraint service's error, as before FACADE-UPDATE-INF).
            from services.data_plane.core.data_model.interface import NotNullViolationError
            if isinstance(e, NotNullViolationError):
                from services.data_plane.core.constraints.interface import (
                    ConstraintType, ConstraintViolation, ConstraintViolationError)
                col = str(e).rsplit(':', 1)[-1].strip() or None
                raise ConstraintViolationError([ConstraintViolation(
                    constraint_name=f"nn_{table}_{col}", constraint_type=ConstraintType.NOT_NULL,
                    table_name=table, column_name=col, message=str(e))]) from e
            raise

    def _dm_check_update_rows(self, dm: Any, table: str, data: Dict[str, Any],
                              rows: List[Dict[str, Any]], out: Dict[str, Any]) -> Dict[str, Any]:
        for old in rows:
            try:
                checked = dm.validate_and_normalize(table, {**old, **data})
            except (ValueError, TypeError):
                # FACADE-UPDATE-LEGACY: if the stored row alone already violates
                # the model it is legacy data; then only the SET columns must pass.
                try:  # validate only: no normalize side effects (auto-increment)
                    dm.validate_record(table, dict(old))
                except (ValueError, TypeError):
                    if not hasattr(dm, 'validate_fields'):
                        raise
                    checked = dm.validate_fields(table, data, {**old, **data})
                else:
                    raise  # old row valid: the SET values caused it (insert's error)
            if checked is None:
                return data  # no model registered for this table
            if out is data:
                out = {k: checked.get(k, v) for k, v in data.items()}
        return out

    def _dm_check_replace(self, table: str, old_records: List[Dict[str, Any]],
                          new_images: List[Dict[str, Any]]) -> None:
        """Whole-image rewrite (AUD30-UNSET-F1): each new image must pass the
        table's data model like an insert (a required column cannot be
        removed). A stored row that already violates the model is legacy data
        and is not re-checked. Missing required fields raise insert's error,
        mapped to ``ConstraintViolationError`` like update's NOT NULL.
        """
        dm = self._registry.data_model
        if dm is None or not hasattr(dm, 'validate_record'):
            return
        from services.data_plane.core.data_model.interface import NotNullViolationError
        for old, new in zip(old_records, new_images):
            try:
                dm.validate_record(table, dict(old))
            except (ValueError, TypeError):
                continue  # legacy row
            try:
                dm.validate_record(table, dict(new))
            except NotNullViolationError as e:
                from services.data_plane.core.constraints.interface import (
                    ConstraintType, ConstraintViolation, ConstraintViolationError)
                col = str(e).rsplit(':', 1)[-1].strip() or None
                raise ConstraintViolationError([ConstraintViolation(
                    constraint_name=f"nn_{table}_{col}", constraint_type=ConstraintType.NOT_NULL,
                    table_name=table, column_name=col, message=str(e))]) from e

    def _feed_key_check_replace(self, table: str, old_records: List[Dict[str, Any]],
                                new_images: List[Dict[str, Any]]) -> None:
        """A whole-image rewrite may not remove a fed key column (AUD30-UNSET-F1)."""
        reg = self._feed_tables.get(table) if self._feeds_on else None
        if not reg:
            return
        keys = {r['key_column'] for k in ('fts', 'vector') for r in [reg.get(k)]
                if r and r.get('key_column')}
        keys |= {sp['key_column'] for sp in (reg.get('adv') or {}).values()
                 if sp.get('key_column')}
        for old, new in zip(old_records, new_images):
            gone = [k for k in keys if k in old and k not in new]
            if gone:
                raise ValueError(f"Cannot remove feed key column {gone[0]!r} of {table!r}")

    def _update_rows(self, table: str, query: Any, data: Any, txn_id: Optional[str],
                     *, _replace: bool = False) -> int:
        """Body of update() once the security row view is applied.

        ``_replace=True`` (AUD30-UNSET-F1): ``data`` is a callable returning the
        row's whole new image (keys it omits are removed), not a merge patch.
        """
        top = not self._sql_ctx.stmt_depth
        with self._autocommit_gate(table, txn_id), \
                self._stmt_scope(table, txn_id) as txn_id, self._stmt_frame(top), \
                self._fk_share_parents(self._fk_parents(
                    table, self._registry.constraints, self._replaying_undo()), txn_id):
            # Acquire lock if using transactions
            if txn_id and self._registry.txn:
                self._txn_lock(txn_id, table, 'exclusive')

            with self._fk_parent_locks(table, self._registry.constraints, self._replaying_undo()), \
                    self._table_lock(table):
                # Get old records for index updates
                # Copy: the memory engine returns live dicts that update() mutates in place,
                # which would make index.delete() remove the *new* key instead of the old one.
                constraints = self._registry.constraints
                ctx = self._sql_ctx
                triggers_on = self._has_triggers(table)
                feed = self._feeds_on and (table in self._feed_tables or self._repl_live)
                # ``data`` may be a function old_row -> changes (SQL ``SET v = v + 1``).
                row_fn = data if callable(data) else (lambda _old, d=data: d)
                rids = None
                cs = None
                if not txn_id and ctx.stmt_j is not None:
                    self._stmt_jmark_eager(table, txn_id)
                    if callable(data):
                        # SQL-UPDATE-CRASH-WINDOW: an expression SET rewrites as
                        # delete + insert; journal the old image before the
                        # delete so a crash in between cannot lose the row.
                        ctx.stmt_j['eager'] = True
                    self._stmt_jarm(table, query)
                jrn = bool(txn_id) or ctx.stmt_undo is not None
                if jrn:
                    cs = self._cs_engine(table)
                    if cs is not None:
                        rids, old_records = self._cs_match(cs, table, query)
                    else:
                        pairs = self._rid_match(txn_id, table, query)
                        if pairs is not None:
                            rids = [p[0] for p in pairs]
                            old_records = [self._copy_row(p[1]) for p in pairs]
                sec = (self._sec_principal() if _SEC_CURRENT.get() is not None
                       and not self._replaying_undo() else None)
                if rids is None:
                    old_records = ([self._copy_row(r) for r in self._registry.execution.select(table, query)]
                                   if (self._registry.index or txn_id or constraints or triggers_on
                                       or callable(data) or ctx.stmt_undo is not None or feed
                                       or sec is not None) else [])
                if _replace:
                    base_images = [dict(row_fn(old)) for old in old_records]
                    if not self._replaying_undo():
                        self._dm_check_replace(table, old_records, base_images)
                        self._feed_key_check_replace(table, old_records, base_images)
                else:
                    base_images = [{**old, **row_fn(old)} for old in old_records]
                if not callable(data) and data and not self._replaying_undo():
                    # FACADE-UPDATE-INF: insert's data_model validation, SET columns only.
                    data = self._dm_check_update(table, data, old_records, query)
                    row_fn = (lambda _old, d=data: d)
                    base_images = [{**old, **data} for old in old_records]
                if sec is not None:
                    for old, new in zip(old_records, base_images):
                        self._sec_gate.check_write(table, 'UPDATE', old, new, sec)
                # BEFORE triggers may rewrite NEW per row; keep each row's final image.
                if triggers_on:
                    self._stmt_event(table, 'UPDATE', ())
                    new_records = [self._fire(table, 'UPDATE', 'BEFORE', old, base)
                                   for old, base in zip(old_records, base_images)]
                    per_row = callable(data) or any(
                        new != base for base, new in zip(base_images, new_records))
                else:
                    new_records, per_row = base_images, callable(data)
                if sec is not None and triggers_on:
                    for old, new in zip(old_records, new_records):  # BEFORE-trigger images
                        self._sec_gate.check_write(table, 'UPDATE', old, new, sec)
                if not self._replaying_undo():
                    self._check_not_null(table, new_records)
                if constraints and not self._replaying_undo():
                    from services.data_plane.core.constraints.interface import ConstraintViolationError
                    self._refresh_stale_uniques(table)
                    violations = []
                    violations.extend(constraints.validate_update_batch(
                        table, list(zip(old_records, new_records))))
                    if violations:
                        raise ConstraintViolationError(violations)
                if feed and table in self._feed_tables and not self._replaying_undo():
                    self._feed_validate(table, new_records)
                if self._registry.index and hasattr(self._registry.index, 'validate_insert'):
                    for new in new_records:  # AUD8-I-1: before any storage write
                        self._registry.index.validate_insert(table, new)

                if old_records and rids is not None and jrn:
                    self._journal_undo(txn_id, lambda: ['cs_put' if cs is not None else 'upd',
                                                        table,
                                                        [[r, o] for r, o in zip(rids, old_records)]])
                    if self._mv is not None and cs is None:
                        self._mv_record(table, txn_id, zip(rids, old_records))
                cs_new = None
                if per_row and cs is not None:
                    # Column store: the re-inserted rows get journaled fresh ids.
                    self._registry.execution.delete(table, query)
                    cs_new = cs.reserve_row_ids(table, len(new_records)) if new_records else []
                    if cs_new and jrn:
                        self._journal_undo(txn_id, lambda: ['cs_ins', table, list(cs_new)])
                    try:
                        for nid, new in zip(cs_new, new_records):
                            cs.insert(table, self._copy_row(new), row_id=nid)
                    finally:
                        self._fk_cache_invalidate(table)
                    count = len(new_records)
                elif per_row:
                    # Triggers gave rows different images: replace the matched set
                    # (same query, same lock) rather than matching rows by value, which
                    # would also hit rows already rewritten earlier in this statement.
                    # Each new image keeps its row's rid (update by identity).
                    def replace_set() -> None:
                        self._registry.execution.delete(table, query)
                        if rids is not None:
                            rid_mod.push(table, rids)
                        try:
                            for new in new_records:
                                self._registry.execution.insert(table, self._copy_row(new))
                        finally:
                            if rids is not None:
                                rid_mod.clear(table)
                    if rids is not None:
                        # AUD30-UNSET-F1: a failure between the delete and the last
                        # reinsert puts every matched row back by rid (never by value).
                        self._side_or_compensate(
                            table, lambda: [('put', r, o) for r, o in zip(rids, old_records)],
                            replace_set, txn_id=txn_id, entry=lambda: (
                                'update', table, old_records,
                                [self._copy_row(n) for n in new_records], rids))
                    else:
                        replace_set()
                    count = len(new_records)
                else:
                    count = self._registry.execution.update(table, query, data)
                index = self._registry.index
                if count > 0 and (constraints or index):
                    def side() -> None:
                        if constraints:
                            constraints.on_update_batch(table, list(zip(old_records, new_records)))
                        if index:
                            # All deletes before inserts: a row's new key may equal
                            # another updated row's old key.
                            for old_record in old_records:
                                index.delete(table, old_record)
                            for updated_record in new_records:
                                index.insert(table, self._copy_row(updated_record))
                    def steps() -> Optional[List[tuple]]:
                        # Built only on failure. Unjournaled writes have no rids:
                        # compensate by value (one stored row per new image).
                        if rids is None:
                            return self._value_steps(table, [
                                ('vput', o, n) for o, n in zip(old_records, new_records)])
                        if cs is not None:
                            out = [('cs_put', list(zip(rids, old_records)))]
                            if cs_new:
                                out.append(('cs_rm', list(cs_new)))
                            return out
                        return [('put', r, o) for r, o in zip(rids, old_records)]
                    self._side_or_compensate(
                        table, steps, side, txn_id=txn_id, entry=lambda: (
                            'update', table, old_records,
                            [self._copy_row(n) for n in new_records],
                            rids if cs is None else ('cs', rids, cs_new)))
                if count > 0:
                    self._log_write(txn_id, lambda: ('update', table, old_records,
                                                     [self._copy_row(n) for n in new_records],
                                                     rids if cs is None else ('cs', rids, cs_new)))
                    if feed:
                        self._feed_capture('update', table, old_records,
                                           [self._copy_row(n) for n in new_records])
            if triggers_on:
                self._stmt_event(table, 'UPDATE',
                                 [self._copy_row(n) for n in new_records] if count > 0 else ())
            if count > 0:
                self._after_write(table, count, txn_id)
                for old, new in zip(old_records, new_records):
                    self._fire(table, 'UPDATE', 'AFTER', old, new)

            return count

    def delete(self, table: str, query: Any, txn_id: str = None) -> int:
        """Delete records.

        Args:
            table: Table name
            query: Query predicate
            txn_id: Transaction ID (optional)

        Returns:
            Number of deleted records
        """
        self._check_writable()
        self._refuse_internal_dml(table)
        if _SEC_CURRENT.get() is not None:
            self._sec_txn_owner(txn_id, 'delete')
            self._sec_gate.table_writable(table, 'DELETE', self._sec_principal())
            hidden: set = set()
            query, _ = self._sec_dml_view(table, query, None, hidden)
            n = self._delete_rows(table, query, txn_id)
            # Rows the principal's RLS view hid from the WHERE: audit (RLS_FILTERED).
            self._sec_gate.log_rls_filtered(table, 'DELETE', self._sec_principal(), len(hidden))
            return n
        return self._delete_rows(table, query, txn_id)

    def _delete_rows(self, table: str, query: Any, txn_id: Optional[str]) -> int:
        """Body of delete() once the security row view is applied."""
        top = not self._sql_ctx.stmt_depth
        with self._autocommit_gate(table, txn_id), \
                self._stmt_scope(table, txn_id) as txn_id, self._stmt_frame(top):
            # Acquire lock if using transactions
            if txn_id and self._registry.txn:
                self._txn_lock(txn_id, table, 'exclusive')

            # Get records to delete for index updates
            with self._table_lock(table):
                constraints = self._registry.constraints
                ctx = self._sql_ctx
                triggers_on = self._has_triggers(table)
                feed = self._feeds_on and (table in self._feed_tables or self._repl_live)
                rids = None
                cs = None
                if not txn_id and ctx.stmt_j is not None:
                    self._stmt_jmark_eager(table, txn_id)
                    self._stmt_jarm(table, query)
                jrn = bool(txn_id) or ctx.stmt_undo is not None
                if jrn:
                    cs = self._cs_engine(table)
                    if cs is not None:
                        rids, records_to_delete = self._cs_match(cs, table, query)
                    else:
                        pairs = self._rid_match(txn_id, table, query)
                        if pairs is not None:
                            rids = [p[0] for p in pairs]
                            records_to_delete = [self._copy_row(p[1]) for p in pairs]
                sec = (self._sec_principal() if _SEC_CURRENT.get() is not None
                       and not self._replaying_undo() else None)
                if rids is None:
                    records_to_delete = ([self._copy_row(r) for r in self._registry.execution.select(table, query)]
                                         if (self._registry.index or txn_id or constraints or triggers_on
                                             or ctx.stmt_undo is not None or feed
                                             or sec is not None) else [])
                if sec is not None:
                    for row in records_to_delete:
                        self._sec_gate.check_write(table, 'DELETE', row, None, sec)
                if triggers_on:
                    self._stmt_event(table, 'DELETE', ())
                for row in records_to_delete:
                    self._fire(table, 'DELETE', 'BEFORE', row, None)
                if constraints and not self._replaying_undo():
                    from services.data_plane.core.constraints.interface import ConstraintViolationError
                    violations = []
                    for row in records_to_delete:
                        violations.extend(constraints.validate_delete(table, row))
                    if violations:
                        raise ConstraintViolationError(violations)
                    # ON DELETE CASCADE: nested engine.delete per child runs in this
                    # _stmt_scope (triggers, indexes, undo); any failure unwinds all.
                    depth = getattr(ctx, 'cascade_depth', 0)
                    if depth >= 64:
                        raise RuntimeError("ON DELETE CASCADE nesting exceeds 64 levels")
                    ctx.cascade_depth = depth + 1
                    try:
                        for row in records_to_delete:
                            constraints.execute_delete_cascade(table, row)
                    finally:
                        ctx.cascade_depth = depth
                if records_to_delete and rids is not None and jrn:
                    self._journal_undo(txn_id, lambda: ['cs_put' if cs is not None else 'del',
                                                        table,
                                                        [[r, o] for r, o in zip(rids, records_to_delete)]])
                    if self._mv is not None and cs is None:
                        self._mv_record(table, txn_id, zip(rids, records_to_delete))
                count = self._registry.execution.delete(table, query)
                index = self._registry.index
                if count > 0 and (index or constraints):
                    def side() -> None:
                        if index:
                            for record in records_to_delete:
                                index.delete(table, record)
                        if constraints:
                            for record in records_to_delete:
                                constraints.on_delete(table, record)
                    def steps() -> Optional[List[tuple]]:
                        # Built only on failure (unjournaled: re-add by value).
                        if rids is None:
                            return self._value_steps(table, [('vadd', o)
                                                             for o in records_to_delete])
                        if cs is not None:
                            return [('cs_put', list(zip(rids, records_to_delete)))]
                        return [('put', r, o) for r, o in zip(rids, records_to_delete)]
                    self._side_or_compensate(
                        table, steps, side, txn_id=txn_id, entry=lambda: (
                            'delete', table, records_to_delete,
                            rids if cs is None else ('cs', rids, None)))
                if count > 0:
                    self._log_write(txn_id, lambda: ('delete', table, records_to_delete,
                                                     rids if cs is None else ('cs', rids, None)))
                    if feed:
                        self._feed_capture('delete', table, records_to_delete, None)
            if triggers_on:
                self._stmt_event(table, 'DELETE', records_to_delete if count > 0 else ())
            if count > 0:
                self._after_write(table, count, txn_id)
                for row in records_to_delete:
                    self._fire(table, 'DELETE', 'AFTER', row, None)

            return count

    def find_by_index(self, table: str, index_name: str, key_value: Any) -> List[Dict[str, Any]]:
        """Find records using an index.

        Args:
            table: Table name
            index_name: Index name
            key_value: Key value to search

        Returns:
            List of matching records
        """
        reg = self._registry
        index = reg.index
        if not index:
            raise NotImplementedError("Index service not available")
        bound = _SEC_CURRENT.get() is not None
        if bound or self._mv is not None:
            reg.catalog.get_schema(table)  # hidden/missing: Unknown table
        try:
            rows = self._find_by_index_rows(reg, index, bound, table, index_name, key_value)
        except KeyError as e:
            if isinstance(e, IndexNotFoundError) or not str(e).strip("'\"").startswith(
                    'Index not found'):
                raise
            hint = ("; this lsm data dir has no saved index definitions "
                    "(indexes.json), so indexes from an older release were not "
                    "carried over" if getattr(self, '_lsm_index_defs_missing', False) else '')
            raise IndexNotFoundError(
                f"Index not found: {index_name} on {table}{hint}; recreate the "
                f"index with create_index") from None
        if bound:
            p = self._sec_principal()
            if p is not None:
                keys = next((d.get('keys') or [] for d in self._registry.index.list_indexes(table)
                             if d.get('name') == index_name), [])
                if any(self._sec_masks_for(table, c, p) for c in keys):
                    return []  # lookup key is a hidden value: existence must not leak
                rows = self._sec_strip(self._read_table(table, rows, p),
                                       self._sec_hidden_cols(table, p))
        return rows

    def _find_by_index_rows(self, reg: Any, index: Any, bound: bool, table: str,
                            index_name: str, key_value: Any) -> List[Dict[str, Any]]:
        """Unfiltered index lookup behind find_by_index (read gate, copies)."""
        if self._mv is not None and self._mv_tables_ok((table,)):
            rows = self._mv_find_by_index(table, index_name, key_value)
        else:
            # PERF-READ-GATE: one gate (no generator); the table latch only when
            # the gate took no statement lock (no txn service, nested, replay).
            st = self._read_gate_enter((table,))
            try:
                if st is None:
                    with self._table_lock(table):
                        rows = index.find(table, index_name, key_value)
                        rows = self._copy_rows(table, rows)
                else:
                    # PERF-LOOKUP-GAP (6): unbound -> the internal-read guard
                    # wrapper would pass straight through; call what it wraps.
                    find = index.find
                    if not bound:
                        find = getattr(find, '_ird_raw', find)
                    rows = find(table, index_name, key_value)
                    # Copies: the index keeps its own row dicts; mutating them would corrupt lookups.
                    rows = self._copy_rows(table, rows)
            except BaseException as e:
                self._read_gate_exit(st, e)
                if not bound and isinstance(e, Exception):
                    reg.catalog.get_schema(table)  # missing table: Unknown table first
                raise
            self._read_gate_exit(st)
            if not rows and not bound:
                reg.catalog.get_schema(table)  # missing table: Unknown table
        return rows

    def begin_transaction(self, isolation_level: IsolationLevel = IsolationLevel.READ_COMMITTED) -> str:
        """Begin a transaction.

        Args:
            isolation_level: Isolation level

        Returns:
            Transaction ID
        """
        self._check_writable()
        if not self._registry.txn:
            raise NotImplementedError("Transaction service not available")

        txn_id = self._registry.txn.begin(isolation_level)
        self._txn_threads()[txn_id] = threading.get_ident()
        if self.__dict__.get('_txn_idle_s') is not None \
                and getattr(self._sql_ctx, 'idle_depth', 0) <= 1:
            # Top-level BEGIN only: a txn begun inside another facade call
            # (CDC auto-txn, restore, procedures) ends within that call.
            import time as _time
            self._txn_idle_last[txn_id] = _time.monotonic()
        self._record_isolation(txn_id, isolation_level)
        self._txn_owner_record(txn_id)
        return txn_id

    def _txn_owner_record(self, txn_id: str) -> None:
        """Remember the principal bound at BEGIN as ``txn_id``'s owner (None = embedded)."""
        p = _SEC_CURRENT.get()
        owners = self.__dict__.setdefault('_txn_owners', {})
        # AUD8-I-3: entries are removed when the txn ends (_sql_txn_forget), so
        # this map holds only open transactions. Never evict: dropping an open
        # txn's owner would let any principal commit or roll it back.
        owners[txn_id] = p.user if p is not None else None

    def _sec_txn_owner(self, txn_id: Optional[str], what: str = 'TXN') -> None:
        """Refuse a bound principal acting on another principal's transaction.

        No principal bound (embedded caller) = trusted; an RLS-bypass (admin)
        principal may act on any transaction; otherwise the bound user must be
        the user that began ``txn_id``. Transactions begun with no principal
        bound, and ids this engine never began, are not owned (left to the
        transaction service).
        """
        if not txn_id:
            return
        p = _SEC_CURRENT.get()
        if p is None:
            return
        owners = self.__dict__.get('_txn_owners', {})
        if txn_id not in owners:
            return
        owner = owners[txn_id]
        if owner is None or owner == p.user:
            return  # begun with no principal bound (embedded / server-side): trusted
        g = self._sec_gate
        if g is not None and g.bypasses(p):
            return
        if g is None:
            raise PermissionError(f"{what} on a transaction owned by another user")
        g._deny('*', what.upper(), p, f"{what} on a transaction owned by another user")

    def _record_isolation(self, txn_id: str, requested: Any) -> None:
        """Remember requested vs effective isolation for transaction_info().

        Every level is accepted; the engine's lock-based execution makes the
        effective level SERIALIZABLE regardless of what was requested.
        """
        info = self.__dict__.setdefault('_txn_isolation', {})
        while len(info) >= 10000:  # bounded: oldest finished entries go first
            info.pop(next(iter(info)))
        info[txn_id] = (getattr(requested, 'name', str(requested)),
                        IsolationLevel.SERIALIZABLE.name)

    def transaction_info(self, txn_id: str) -> Dict[str, Any]:
        """Return ``{'txn_id', 'active', 'requested_isolation', 'effective_isolation'}``.

        Raises:
            KeyError: If ``txn_id`` was never begun on this engine.
        """
        info = self.__dict__.get('_txn_isolation', {}).get(txn_id)
        if info is None:
            raise KeyError(f"Unknown transaction '{txn_id}'")
        return {'txn_id': txn_id, 'active': txn_id in self._txn_threads(),
                'requested_isolation': info[0], 'effective_isolation': info[1],
                'undo_pending': txn_id in self.__dict__.get('_txn_undo_pending', {})}

    def commit_transaction(self, txn_id: str,
                           outcome: Optional[Dict[str, Any]] = None) -> None:
        """Commit a transaction.

        Args:
            txn_id: Transaction ID
            outcome: optional dict; ``outcome['line']`` is set to 'not_written'
                (no durable commit line), 'unknown' (engine poisoned, reopen
                decides) or 'durable' (committed, even if this call raises).
        """
        if outcome is not None:
            outcome['line'] = 'not_written'
        self._check_writable()
        if not self._registry.txn:
            raise NotImplementedError("Transaction service not available")
        # TXN-RELEASE-NAME: refuse ids that are not live txns before any side
        # effect (the journal would otherwise mark an unknown id committed).
        st = self._registry.txn.get_status(txn_id)
        if st is None:
            raise KeyError(f"Unknown transaction '{txn_id}'")
        if st == 'committed':
            raise TransactionAlreadyCommitted(
                f"transaction '{txn_id}' is already committed")
        if st != 'active':
            raise ValueError(f"transaction '{txn_id}' is not active ({st})")

        # Deferred (sync=False) column writes must be durable BEFORE the commit line.
        for t in sorted(self.__dict__.get('_txn_cs_dirty', {}).pop(txn_id, ())):
            cs = self._cs_engine(t)
            if cs is not None:
                cs.sync_log(t)
        # TOOLSTORE-G1-ATOM: inside db.batch() this thread's row-storage WAL /
        # data fsyncs are deferred; make them durable before the commit line
        # (a failure poisons the storage and no commit line is written).
        if self._storage_batch_sync is not None:
            self._sync_batch_before_commit_line(txn_id)
        self._commit_durable(txn_id, outcome)

    def _sync_batch_before_commit_line(self, txn_id: str) -> None:
        """Run storage ``sync_batch_pending``; on failure roll back and raise."""
        try:
            self._storage_batch_sync()
        except BaseException as exc:
            try:
                self.rollback_transaction(txn_id)
            except Exception as e:  # noqa: BLE001 - report the sync failure
                if hasattr(exc, 'add_note'):
                    exc.add_note(f"rollback after failed batch sync: {e}")
            raise

    @property
    def _storage_batch_sync(self) -> Any:
        """Storage ``sync_batch_pending`` bound method, or None (memory etc.)."""
        fn = getattr(getattr(self._registry, 'storage', None), 'sync_batch_pending', None)
        return fn if callable(fn) else None

    def _commit_durable(self, txn_id: str, outcome: Optional[Dict[str, Any]] = None) -> None:
        """Durable commit line FIRST (the commit point; the txn's CDC row changes
        ride on it), then -- each step run regardless of the others -- the MVCC
        stamp, lock release, bookkeeping and feed publish, SQL session cleanup and
        the CDC confirmation. The stamp runs while the txn still holds its table X
        locks (rid chains stay in commit order). A failed commit line rolls the txn
        back and raises. A failure after the commit point is logged, never reported
        as a commit failure, except a ReplicationError (committed, not replicated),
        re-raised after all cleanup."""
        cdc = self._cdc_commit_payload(self.__dict__.get('_txn_feed', {}).get(txn_id))
        if outcome is not None:
            outcome['line'] = 'not_written'
        try:
            ob = self._journal_end(txn_id, 'commit', cdc)  # durable commit point
        except BaseException as exc:
            if getattr(exc, 'outcome_unknown', False):
                if outcome is not None:
                    outcome['line'] = 'unknown'
                self._txn_outcome_unknown(txn_id)  # no storage rollback
                raise
            try:
                self.rollback_transaction(txn_id)
            except Exception as e:  # noqa: BLE001 - report the commit failure
                if hasattr(exc, 'add_note'):
                    exc.add_note(f"rollback after failed commit line: {e}")
            raise
        if outcome is not None:
            outcome['line'] = 'durable'
        repl: List[BaseException] = []
        # PERF-LOOKUP-GAP (2): bound methods instead of per-commit closures.
        step = self._commit_step
        try:
            if self._mv is not None:
                step(txn_id, repl, 'mvcc stamp', self._commit_stamp)
        finally:
            try:
                step(txn_id, repl, 'lock release', self._commit_release)
            finally:
                try:
                    step(txn_id, repl, 'commit finish', self._commit_finish_durable)
                finally:
                    try:
                        step(txn_id, repl, 'sql session cleanup', self._sql_txn_forget)
                    finally:
                        if ob:
                            step(txn_id, repl, 'cdc confirm', self._journal_cdc_published)
        if repl:
            raise repl[0]

    @staticmethod
    def _commit_step(txn_id: str, repl: List[BaseException], name: str, fn: Any) -> None:
        """Run one post-commit-point step ``fn(txn_id)``: a ReplicationError is
        collected in ``repl``, any other error logged (never a commit failure)."""
        try:
            fn(txn_id)
        except Exception as e:  # noqa: BLE001 - past the commit point
            from services.data_plane.optional.replication.service import ReplicationError
            if isinstance(e, ReplicationError):
                repl.append(e)
            else:
                _LOG.error("commit of %s: %s failed after the commit point: %r",
                           txn_id, name, e)

    def _commit_release(self, txn_id: str) -> None:
        """Commit step: release the txn's locks in the transaction service."""
        self._registry.txn.commit(txn_id)

    def _commit_finish_durable(self, txn_id: str) -> None:
        """Commit step: bookkeeping + feed publish, then forget the durable mark."""
        self._commit_finish(txn_id)
        self.__dict__.get('_txn_durable', set()).discard(txn_id)

    def _commit_stamp(self, txn_id: str) -> None:
        """Commit step: MVCC stamp (on failure abort the writer, then raise)."""
        try:
            self._mv.commit(txn_id)
        except BaseException:
            try:  # fail closed: never leave the writer pending forever
                self._mv.abort(txn_id)
            except Exception:  # noqa: BLE001
                pass
            raise

    def _txn_outcome_unknown(self, txn_id: str) -> None:
        """The commit line of ``txn_id`` may or may not be durable: leave storage as
        it is (reopen recovery decides all-or-nothing), release locks, forget it."""
        self.__dict__.setdefault('_txn_unknown', set()).add(txn_id)
        for fn in (lambda: self._txn_undo_log().pop(txn_id, None),
                   lambda: self.__dict__.get('_txn_cs_dirty', {}).pop(txn_id, None),
                   lambda: self.__dict__.get('_txn_opt_mods', {}).pop(txn_id, None),
                   lambda: self._view_mods_stale(txn_id),
                   lambda: self._feed_settle(self.__dict__.get('_txn_feed', {}).pop(txn_id, None)),
                   lambda: self._txn_threads().pop(txn_id, None),
                   lambda: self._mv is not None and self._mv.abort(txn_id),
                   lambda: self._registry.txn.rollback(txn_id),
                   lambda: self._sql_txn_forget(txn_id)):
            try:
                fn()
            except Exception as e:  # noqa: BLE001 - release everything we can
                _LOG.error("releasing outcome-unknown txn %s: %r", txn_id, e)

    def _view_mods_stale(self, txn_id: str) -> None:
        """Outcome unknown: mark views over ``txn_id``'s tables stale, no refresh."""
        vmods = self.__dict__.get('_txn_view_mods', {}).pop(txn_id, None)
        if vmods and self._registry.views is not None:
            for t in vmods:
                self._registry.views.invalidate_for_table(t, refresh=False)

    def _commit_finish(self, txn_id: str) -> None:
        """Post-commit bookkeeping and feed publish of ``txn_id``."""
        mods = self.__dict__.get('_txn_opt_mods', {}).pop(txn_id, None)
        if mods and self._registry.optimizer is not None:
            for t, n in mods.items():
                self._registry.optimizer.note_table_modified(t, n)
        vmods = self.__dict__.get('_txn_view_mods', {}).pop(txn_id, None)
        if vmods and self._registry.views is not None:
            for t in sorted(vmods):  # AUD4-P3: ON_COMMIT refresh after the commit
                try:
                    self._registry.views.invalidate_for_table(t)
                except Exception as e:  # noqa: BLE001 - never fail a durable commit
                    _LOG.error("view invalidation after commit of %s: %r", txn_id, e)
        self._txn_threads().pop(txn_id, None)
        self._txn_undo_log().pop(txn_id, None)
        events = self.__dict__.get('_txn_feed', {}).pop(txn_id, None)
        if events:
            self._publish(events)  # after the commit; may raise ReplicationError

    def rollback_transaction(self, txn_id: str) -> None:
        """Rollback a transaction.

        Args:
            txn_id: Transaction ID
        """
        if not self._registry.txn:
            raise NotImplementedError("Transaction service not available")
        if txn_id in self.__dict__.get('_txn_unknown', ()):
            self._check_writable()
        if txn_id in self.__dict__.get('_txn_durable', ()) \
                or txn_id in self.__dict__.get('_txn_committed', ()):
            raise TransactionAlreadyCommitted(
                f"transaction '{txn_id}' is past its durable commit point")
        # ROLLBACK-POISON race: one rollback of a txn at a time. A concurrent
        # rollback of the same txn waits; if the first one completed it returns,
        # if it failed the waiter retries the still-pending undo itself. The
        # pending entry stays registered until the undo has fully succeeded.
        import threading as _th
        with self.__dict__.setdefault('_txn_rb_guard', _th.Lock()):
            gate = self.__dict__.setdefault('_txn_rb_gates', {}).get(txn_id)
            if gate is None:
                gate = [_th.RLock(), False, 0]  # [mutex, done, waiters]
                self._txn_rb_gates[txn_id] = gate
            gate[2] += 1
        try:
            with gate[0]:
                if gate[1]:
                    return  # a concurrent rollback of this txn completed it
                self._rollback_transaction_locked(txn_id, gate)
        finally:
            with self._txn_rb_guard:
                gate[2] -= 1
                if gate[2] == 0 and self._txn_rb_gates.get(txn_id) is gate:
                    del self._txn_rb_gates[txn_id]

    def _rollback_transaction_locked(self, txn_id: str, gate: list) -> None:
        """Body of :meth:`rollback_transaction`; caller holds the txn's rollback gate."""
        pending_map = self.__dict__.setdefault('_txn_undo_pending', {})
        prev = pending_map.get(txn_id)
        aborted = self.__dict__.get('_deadlock_aborted')
        if prev is None and aborted and txn_id in aborted:
            aborted.discard(txn_id)  # already rolled back as a deadlock victim
            return
        if prev is not None:
            # ROLLBACK-POISON retry: only the steps that failed last time.
            undo, cs_dirty, held = prev
            undo = undo + self._txn_undo_log().pop(txn_id, [])
        else:
            undo = self._txn_undo_log().pop(txn_id, [])
            cs_dirty = set(self.__dict__.get('_txn_cs_dirty', {}).pop(txn_id, set()))
            held = []
            self.__dict__.get('_txn_opt_mods', {}).pop(txn_id, None)  # nothing committed
            self.__dict__.get('_txn_view_mods', {}).pop(txn_id, None)  # AUD4-P3
            self._feed_settle(self.__dict__.get('_txn_feed', {}).pop(txn_id, None))  # discard unpublished events
        errors: List[str] = []
        failed: List[tuple] = []
        # Restoring a prior state must not be blocked by constraints (the prior
        # state was valid), and one failed step must not abandon the others.
        self._sql_ctx.undo_depth = getattr(self._sql_ctx, 'undo_depth', 0) + 1
        prev_rb = getattr(self._sql_ctx, 'txn_rollback', False)
        self._sql_ctx.txn_rollback = True  # AUD4-P3: views go stale, no refresh
        try:
            self._undo_entries(undo, cs_dirty, errors, failed)
        except BaseException as e:  # noqa: BLE001 - treat as an incomplete undo
            errors.append(f"undo: {e}")
            failed = list(undo)
        finally:
            self._sql_ctx.undo_depth -= 1
            self._sql_ctx.txn_rollback = prev_rb
        if errors:
            # ROLLBACK-POISON: storage may still hold the uncommitted image. Keep
            # the txn's locks, thread entry, MVCC writer and journal entries; the
            # engine refuses writes until a retry completes the undo or reopen
            # recovery replays the journal (idempotent by rid).
            err = RollbackIncompleteError("Rollback incomplete: " + "; ".join(errors))
            self._poison(err)
            if not held:
                held = self._lsm_hold(e[1] for e in undo)
            pending_map[txn_id] = (failed or list(undo), cs_dirty, held)
            raise err
        pending_map.pop(txn_id, None)  # undo fully succeeded
        gate[1] = True
        # AUD5-1 round 3: the abort line (or the poison on its failure) comes
        # BEFORE the txn's locks/thread entry/MVCC writer are released, so a
        # writer waiting on the lock re-checks _check_writable under the lock
        # and is refused instead of acknowledged-then-replayed-over on reopen.
        if self.__dict__.get('_poisoned') is None:
            try:
                self._journal_end(txn_id, 'abort')
            except Exception as e:  # noqa: BLE001
                # Live undo is complete, but the txn stays open in the journal and
                # reopen recovery would replay its before-images over later
                # commits: poison so nothing else commits (AUD5-1 round 2).
                _LOG.error("rollback abort line failed for %s: %r", txn_id, e)
                self._poison(EnginePoisonedError(
                    f"rollback of {txn_id}: abort line failed ({e}); the engine is "
                    f"read-only until reopen recovery"))
        # A retried (previously pending) txn writes no abort line: the facade
        # stays poisoned; reopen replay redoes its steps idempotently.
        self._lsm_release(held)
        self._txn_threads().pop(txn_id, None)
        self._registry.txn.rollback(txn_id)
        self._sql_txn_forget(txn_id)
        if self._mv is not None:
            self._mv.abort(txn_id)  # storage is back at the before-images

    def _lsm_hold(self, tables: Any) -> List[Any]:
        """``hold_poison()`` every LSM engine behind ``tables``; return the held engines."""
        st = self._registry.storage
        out: List[Any] = []
        for t in set(tables):
            eng = None
            try:
                if hasattr(st, '_get_engine'):
                    eng = st._get_engine(t)
            except Exception:  # noqa: BLE001
                eng = None
            for _ in range(3):  # descend router -> storage service -> LSMEngine
                if eng is not None and hasattr(eng, 'hold_poison'):
                    break
                holder = eng if eng is not None else st
                tabs = getattr(holder, '_tables', None)
                ent = tabs.get(t) if isinstance(tabs, dict) else None
                nxt = ent.get('engine') if isinstance(ent, dict) else None
                if nxt is None or nxt is eng:
                    break
                eng = nxt
            if eng is not None and hasattr(eng, 'hold_poison') and all(eng is not o for o in out):
                try:
                    eng.hold_poison()
                    out.append(eng)
                except Exception as e:  # noqa: BLE001
                    _LOG.error("lsm hold_poison failed: %r", e)
        self.__dict__.setdefault('_lsm_held', []).extend(out)
        return out

    def _lsm_release(self, engines: List[Any]) -> None:
        """Release holds taken by :meth:`_lsm_hold`."""
        held = self.__dict__.get('_lsm_held', [])
        for eng in engines:
            for i, o in enumerate(held):
                if o is eng:
                    del held[i]
                    break
            try:
                eng.release_poison_hold()
            except Exception as e:  # noqa: BLE001
                _LOG.error("lsm release_poison_hold failed: %r", e)

    def _lsm_release_all(self) -> None:
        """close(): drop every outstanding LSM poison hold."""
        self._lsm_release(list(self.__dict__.get('_lsm_held', [])))

    def _undo_entries(self, undo: List[tuple], cs_pending: set, errors: List[str],
                      failed: Optional[List[tuple]] = None) -> None:
        """Apply ``undo`` in reverse (undo depth already raised); a table with a
        'snap' before-image in ``undo`` is restored by it alone. Column tables
        written or undone with sync=False get ``sync_log`` at the end."""
        snapped = {e[1] for e in undo if e[0] == 'snap'}
        for entry in reversed(undo):
            if entry[0] != 'snap' and entry[1] in snapped:
                continue  # restored by the table's before-image
            try:
                self._apply_undo(entry, cs_pending)
            except Exception as e:  # noqa: BLE001 - keep undoing, report below
                errors.append(f"{entry[0]} on {entry[1]}: {e}")
                if failed is not None:
                    failed.insert(0, entry)  # keep forward order
        # The undo records must be durable BEFORE the journal says "abort".
        for t in sorted(cs_pending):
            try:
                cs = self._cs_engine(t)
                if cs is not None:
                    cs.sync_log(t)
            except Exception as e:  # noqa: BLE001
                errors.append(f"sync_log on {t}: {e}")

    def _sql_txn_forget(self, txn_id: str) -> None:
        """Drop SQL session/savepoint state of an ended transaction."""
        from engine import sql_txn
        sql_txn.clear(self, txn_id)
        self.__dict__.get('_txn_owners', {}).pop(txn_id, None)  # AUD8-I-3
        sps = self.__dict__.get('_sql_txn_explicit_sps')
        if sps:
            sps.pop(txn_id, None)

    def savepoint_mark(self, txn_id: str) -> Tuple[int, int]:
        """Return a savepoint mark ``(undo_len, feed_len)`` for ``txn_id``.

        The next write to a whole-table-image ("snap") table takes a fresh
        before-image, so a later :meth:`rollback_to_savepoint` can restore it.

        Raises:
            ValueError: If ``txn_id`` is not an active transaction.
        """
        if txn_id not in self._txn_threads():
            raise ValueError(f"Transaction '{txn_id}' is not active")
        self.__dict__.get('_journal_snapped', {}).pop(txn_id, None)
        return (len(self._txn_undo_log().get(txn_id, ())),
                len(self.__dict__.get('_txn_feed', {}).get(txn_id, ())))

    def rollback_to_savepoint(self, txn_id: str, mark: Any) -> None:
        """Undo ``txn_id``'s writes made after ``mark`` (from :meth:`savepoint_mark`;
        an int means an undo-log length). The transaction stays open and keeps
        its locks. The durable journal keeps the undone entries: crash recovery
        replays them idempotently and still lands at the BEGIN state.

        Raises:
            ValueError: If ``txn_id`` is not active or ``mark`` is out of range.
            RuntimeError: If some undo step failed.
        """
        if txn_id not in self._txn_threads():
            raise ValueError(f"Transaction '{txn_id}' is not active")
        undo_len, feed_len = (mark, None) if isinstance(mark, int) else mark
        log = self._txn_undo_log().get(txn_id, [])
        if undo_len < 0 or undo_len > len(log):
            raise ValueError(f"Savepoint mark {undo_len} out of range for '{txn_id}'")
        tail = log[undo_len:]
        del log[undo_len:]
        feed = self.__dict__.get('_txn_feed', {}).get(txn_id)
        if feed is not None and feed_len is not None and len(feed) > feed_len:
            dropped = feed[feed_len:]
            del feed[feed_len:]
            self._feed_settle(dropped)  # never published
        # Tables written after the mark re-snap on their next write.
        self.__dict__.get('_journal_snapped', {}).pop(txn_id, None)
        errors: List[str] = []
        cs_pending: set = set()
        self._sql_ctx.undo_depth = getattr(self._sql_ctx, 'undo_depth', 0) + 1
        try:
            self._undo_entries(tail, cs_pending, errors)
        finally:
            self._sql_ctx.undo_depth -= 1
        if errors:
            err = RollbackIncompleteError("Rollback to savepoint incomplete: " + "; ".join(errors))
            self._poison(err)
            # Keep the whole tail in the txn log: a later full rollback retries it.
            log.extend(tail)
            raise err

    def _refuse_internal_dml(self, table: Any) -> None:
        """Raise ValueError for user DML on a reserved internal table (fail closed).

        Engine feed code (fts_*/vector_* methods) and undo replay bypass this via
        :meth:`_internal_dml` / the undo depth.
        """
        if (is_internal_table(table) and not self._sql_ctx.internal_dml
                and not self._replaying_undo()):
            raise ValueError(f"Table '{table}' is reserved for engine-internal use "
                             f"(prefixes {INTERNAL_TABLE_PREFIXES}); DML is not allowed")

    def _hidden(self, t: Any) -> bool:
        """Read-guarded internal table seen by a bound principal outside engine code."""
        return (_SEC_CURRENT.get() is not None and _read_guarded(t)
                and not self._sql_ctx.internal_dml and not self._replaying_undo())

    @contextlib.contextmanager
    def _trusted(self):
        """Engine-internal scope: no principal, internal tables readable/writable."""
        from services.data_plane.optional.security.context import bind_principal
        with bind_principal(None), self._internal_dml():
            yield

    def _install_internal_read_guard(self) -> None:
        """Choke point: catalog / storage / index service reads keyed on the table
        name (first positional arg) answer a hidden table as a missing one.
        Instance-level wrappers; list_tables is not filtered here."""
        reg = self._registry
        hidden = self._hidden

        def guard(obj: Any, names: Tuple[str, ...], empty: Tuple[str, ...] = (),
                  as_missing: Tuple[str, ...] = ()) -> None:
            if obj is None or obj.__dict__.get('_ui21b_guarded'):
                return
            for n in names:
                f = getattr(obj, n, None)
                if f is None or not callable(f):
                    continue

                def w(*a, _f=f, _n=n, **k):
                    if _SEC_CURRENT.get() is None:  # PERF-READ-GATE: unbound -> never hidden
                        return _f(*a, **k)
                    t = a[0] if a else (k.get('table_name') if 'table_name' in k else k.get('table'))
                    if hidden(t):
                        if _n == 'table_exists':
                            return False
                        if _n in empty:
                            return []
                        if _n in as_missing:  # the service's own missing-table answer
                            ghost = '__ui_missing_' + 'x' * 12
                            try:
                                _f(ghost, *a[1:], **k)
                            except Exception as e:  # noqa: BLE001
                                raise type(e)(str(e).replace(ghost, t)) from None
                        raise KeyError(f"Unknown table: {t}")
                    return _f(*a, **k)
                w._ird_raw = f  # PERF-LOOKUP-GAP (6): unbound callers may skip w
                setattr(obj, n, functools.wraps(f)(w))
            try:
                obj._ui21b_guarded = True
            except Exception:  # noqa: BLE001
                pass
        guard(reg.catalog, ('get_schema', 'table_exists', 'get_column_options',
                            'get_column_type', 'get_columns', 'get_computed_columns',
                            'add_computed_column', 'remove_computed_column'))
        st = reg.storage
        stores = [st]
        base = getattr(st, 'get_default_storage', None)
        if callable(base):
            b = base()
            if b is not None and b is not st:
                stores.append(b)
        for o in stores:
            guard(o, ('read', 'scan_with_predicates', 'get_schema', 'table_exists',
                      'get_table_stats', 'begin_scan', 'read_table', 'vacuum'),
                  as_missing=('vacuum',))
        guard(reg.index, ('find', 'find_range', 'list_indexes', 'bitmap_and', 'bitmap_or',
                          'bitmap_count', 'get_stats', 'get_index_memory_estimate'),
              empty=('list_indexes',))

    @contextlib.contextmanager
    def _internal_dml(self):
        """Allow this thread's DML on internal tables (engine feed code only)."""
        ctx = self._sql_ctx
        ctx.internal_dml += 1
        try:
            yield
        finally:
            ctx.internal_dml -= 1

    def _replaying_undo(self) -> bool:
        """True while this thread is replaying an undo log (rollback / failed statement).

        Thread-local: another thread's rollback must not switch off this thread's
        read gate or constraint checks.
        """
        return self._sql_ctx.undo_depth > 0

    # -- derived-state maintenance ---------------------------------------------

    def _execute_meta_sql(self, query: str,
                          txn_id: Optional[str] = None) -> Optional[List[Dict[str, Any]]]:
        """Handle DDL / EXPLAIN / SHOW TABLES / DESCRIBE / SHOW INDEXES; None if not a meta command."""
        import re
        q = query.strip().rstrip(';').strip()
        from engine.sql_ddl import execute_ddl
        ddl = execute_ddl(self, q, txn_id)
        if ddl is not None:
            return ddl
        if self._registry.query_sql and self._registry.query_sql.is_vacuum(q):
            return self._registry.query_sql.execute_vacuum(q, self.vacuum, self.list_tables,
                                                           txn_id)
        p = self._sec_principal() if _SEC_CURRENT.get() is not None else None
        m = re.match(r'EXPLAIN\s+(.+)$', q, re.IGNORECASE | re.DOTALL)
        if m:
            inner = m.group(1)
            if p is not None and self._registry.query_sql:
                self._sec_explain_check(inner, p)
            # AUD15-4 (+F1/F2): the cost-based plan is admin-only. Its numbers AND
            # its shape (join algorithm/order, index vs seq scan) derive from raw
            # table stats that ignore RLS, so a bound non-admin gets the same
            # stats-free parsed plan as with the optimizer off (no count oracle).
            if (self._registry.optimizer and self._registry.query_sql
                    and (p is None or self._ann_is_admin(p))):
                self._registry.query_sql.parse(inner)  # bind: unknown column raises
                plan = self.optimize_query(inner)
                return [{'plan': line} for line in plan['explain'].splitlines()]
            if not self._registry.query_sql:
                raise NotImplementedError("SQL query service not available")
            return [{'plan': repr(self._registry.query_sql.parse(inner))}]
        if re.fullmatch(r'SHOW\s+TABLES', q, re.IGNORECASE):
            tables = sorted(self.list_tables())
            if p is not None:
                tables = [t for t in tables if self.security_can_read(t, p)]
            return [{'table': t} for t in tables]
        m = (re.fullmatch(r'(?:DESCRIBE|DESC)\s+(\w+)', q, re.IGNORECASE)
             or re.fullmatch(r'SHOW\s+COLUMNS\s+FROM\s+(\w+)', q, re.IGNORECASE))
        if m:
            if is_internal_table(m.group(1)):
                raise KeyError(f"Unknown table: {m.group(1)}")
            schema = self._registry.catalog.get_schema(m.group(1))
            if p is not None:
                hidden = self._sql_vis(m.group(1), p)
                if hidden is None:
                    self._sec_unknown_table(m.group(1), p)
                schema = {c: t for c, t in schema.items() if c not in hidden}
            return [{'column': c, 'type': getattr(t, '__name__', str(t))} for c, t in schema.items()]
        m = re.fullmatch(r'SHOW\s+INDEX(?:ES)?\s+FROM\s+(\w+)', q, re.IGNORECASE)
        if m:
            if not self._registry.index or is_internal_table(m.group(1)):
                return []  # same answer as for a missing table
            hidden: Any = frozenset()
            if p is not None:
                hidden = self._sql_vis(m.group(1), p)
                if hidden is None:
                    return []  # unreadable: same answer as for a missing table
            return [{'name': i['name'], 'keys': i['keys'], 'type': i.get('type')}
                    for i in self._registry.index.list_indexes(m.group(1))
                    if not hidden or not set(i.get('keys') or ()) & hidden]
        return None

    def _sec_explain_check(self, inner: str, p: Any) -> None:
        """EXPLAIN as a bound principal (D5): a missing or unreadable table in
        the statement raises the same 'Unknown table' KeyError."""
        plan = self._registry.query_sql.parse(inner)
        names: List[str] = []
        ctes: set = set()
        stack: List[Any] = [plan]
        seen: set = set()
        while stack:
            node = stack.pop()
            if id(node) in seen:
                continue
            seen.add(id(node))
            if isinstance(node, dict):
                for c in node.get('ctes') or ():
                    if isinstance(c, dict) and c.get('name'):
                        ctes.add(str(c['name']).upper())
                t = node.get('table')
                if isinstance(t, str) and not node.get('derived'):
                    names.append(t)
                stack.extend(v for k, v in node.items() if k not in ('data', 'values'))
            elif isinstance(node, (list, tuple)):
                stack.extend(node)
            elif hasattr(node, '__dict__') and not isinstance(node, type):
                stack.extend(vars(node).values())
        views = {v.lower() for v in self.view_list()} if self._registry.views else set()
        for t in names:
            if t.upper() in ctes:
                continue
            if t.lower() in views and self.security_view_visible(
                    next(v for v in self.view_list() if v.lower() == t.lower()), p):
                continue
            if not self._registry.storage.table_exists(t) or is_internal_table(t):
                raise KeyError(f"Unknown table: {t}")
            if self._sql_vis(t, p) is None:
                self._sec_unknown_table(t, p)

    def security_view_visible(self, name: str, principal: Any = None) -> bool:
        """Whether view ``name`` is visible to ``principal`` (SEC-CAT-VIEWS).

        Visible only if every base table (through views it reads) is readable
        and no hidden column of those tables is referenced by name in any
        definition in the chain. No principal bound / gate inactive -> exists.
        """
        import re
        views = self._registry.views
        if views is None or views.get_view(name) is None:
            return False
        principal = self._sec_effective_principal(principal)
        if principal is None:
            return True
        g = self.__dict__.get('_sec_gate')
        if g is None or not g.active:
            return True
        texts: List[str] = []
        seen: set = set()
        stack = [name]
        while stack:
            n = stack.pop()
            if n in seen:
                continue
            seen.add(n)
            v = views.get_view(n)
            if v is None:
                continue
            texts.append(v.definition.query)
            stack.extend(views.view_dependencies(n))
        tokens = {t.lower() for txt in texts for t in re.findall(r'[A-Za-z_]\w*', txt)}
        for t in self._view_tables(name):
            cols = self.security_visible_columns_for(t, principal)
            if cols is None:
                return False
            hidden = set(self._registry.catalog.get_schema(t)) - set(cols)
            if any(h.lower() in tokens for h in hidden):
                return False
        return True

    def _wire_procedural_sql(self) -> None:
        """Give trigger / procedure / UDF bodies an executor with ``execute_sql``.

        The managers were built with the bare execution service, so any SQL inside a
        PL/SQL body raised AttributeError. Routing through this facade also applies
        constraints, triggers, indexes and cache invalidation to those writes.
        """
        for mgr in (self._registry.triggers, self._registry.procedures,
                    getattr(self._registry, 'functions', None)):
            if mgr is None:
                continue
            for obj in (mgr, getattr(mgr, '_executor', None)):
                if obj is not None and hasattr(obj, '_db_executor'):
                    obj._db_executor = self

    def _json_rewrite_rows(self, table: str, predicate: Optional[Callable[[Dict[str, Any]], bool]],
                           fn: Callable[[Dict[str, Any]], Dict[str, Any]]) -> int:
        """Replace the whole image of each row matching ``predicate`` with ``fn(row)``.

        AUD30-UNSET-F1: backs JSON ``$unset``. One journalled autocommit
        statement through :meth:`_update_rows` (feeds, CDC, constraints,
        indexes); rows keep their rids and undo is by rid (``stmt_arm``), and
        the statement journal is eager so a crash between the storage delete and
        reinsert is rolled back on reopen.

        Raises:
            ValueError: column tables and tables without row ids.
        """
        self._check_writable()
        self._refuse_internal_dml(table)
        if self._cs_engine(table) is not None or self._rid_engine(table) is None:
            raise ValueError("$unset needs a row table with row ids")
        ctx = self._sql_ctx
        prev = getattr(ctx, 'stmt_arm', False)
        ctx.stmt_arm = True
        try:
            with self._autocommit_gate(table, None), self._stmt_scope(table, None):
                if ctx.stmt_j is not None:
                    ctx.stmt_j['eager'] = True
                return self._update_rows(table, predicate or (lambda r: True), fn, None,
                                         _replace=True)
        finally:
            ctx.stmt_arm = prev

    def _wire_sql_writes(self) -> None:
        """Route SQL INSERT/UPDATE/DELETE through this facade.

        Without this, SQL DML went straight to the execution service and skipped
        index maintenance, constraints, triggers, undo logging and cache/view
        invalidation.
        """
        qj = getattr(self._registry, 'query_json', None)
        if qj is not None:
            qj._rewrite_rows = self._json_rewrite_rows  # AUD30-UNSET-F1
        sql = getattr(self._registry, 'query_sql', None)
        if sql is not None and hasattr(sql, '_execution'):
            sql._execution = _FacadeWriteExecution(self, sql._execution)
            if not isinstance(sql._catalog, _SecCatalogView):
                sql._catalog = _SecCatalogView(self, sql._catalog)
            funcs = getattr(self._registry, 'functions', None)
            if funcs is not None:
                def udf_caller(name: str, args: List[Any], _f=funcs) -> Any:
                    if not any(fi.name.lower() == name.lower() for fi in _f.get_functions()):
                        raise LookupError(name)
                    return _f.call_function(name, list(args))
                sql.udf_caller = udf_caller

                def udf_is_registered(name: str, _f=funcs) -> bool:
                    return any(fi.name.lower() == str(name).lower()
                               for fi in _f.get_functions())
                sql.udf_is_registered = udf_is_registered

    #: Storage mutators wrapped to invalidate the FK parent-key cache.
    _FK_CACHE_MUTATORS = ('insert', 'insert_batch', 'update', 'delete',
                          'drop_table', 'create_table')

    def _wire_fk_parent_cache(self) -> None:
        """Enable the FK ``ParentKeyCache``, invalidated after every storage write.

        Every storage mutator is wrapped so the table's cached parent keys are
        dropped (under the writer's table lock) once the write returns or fails.
        Writes that bypass ``registry.storage`` (rid undo steps, column-store
        undo, direct column inserts) call :meth:`_fk_cache_invalidate` themselves.
        """
        constraints = self._registry.constraints
        fkm = getattr(constraints, 'foreign_keys', None) if constraints else None
        cache = getattr(fkm, 'parent_keys', None)
        if cache is None or not hasattr(fkm, 'invalidate_parent_keys'):
            return
        st = self._registry.storage
        for name in self._FK_CACHE_MUTATORS:
            fn = getattr(st, name, None)
            if fn is None:
                continue

            def wrapped(table, *a, _fn=fn, **k):
                try:
                    return _fn(table, *a, **k)
                finally:
                    fkm.invalidate_parent_keys(table)
            setattr(st, name, wrapped)

        def loader(t: str) -> List[Dict[str, Any]]:
            with self._table_lock(t):
                return list(self._registry.storage.read(t))
        self._fk_cache = fkm
        cache.enable(loader)

    def _fk_cache_invalidate(self, table: str) -> None:
        """Drop cached FK parent keys of ``table`` (writes that bypass storage)."""
        fkm = self.__dict__.get('_fk_cache')
        if fkm is not None:
            fkm.invalidate_parent_keys(table)

    def _wire_constraints(self) -> None:
        """Give the constraint validator a resolver so FKs can see table data."""
        constraints = self._registry.constraints
        if constraints and hasattr(constraints, 'set_fk_resolver'):
            constraints.set_fk_resolver(_EngineFKResolver(self))
        uniques = getattr(constraints, 'uniques', None) if constraints else None
        if uniques is not None and hasattr(uniques, 'set_row_source'):
            def rows_of(table: str) -> List[Dict[str, Any]]:
                with self._table_lock(table):
                    return list(self._registry.execution.select(table, None))
            uniques.set_row_source(rows_of)

    @staticmethod
    def _tables_in_sql(sql: str) -> set:
        """Best-effort set of table names referenced after FROM/JOIN."""
        import re
        # AUD15-7 F1: bare, "double-quoted" and `backtick` identifiers; names are
        # lower-cased by the cache, so case does not matter here.
        out = set()
        for m in re.finditer(r'\b(?:FROM|JOIN)\s+(?:"([^"]+)"|`([^`]+)`|([A-Za-z_]\w*))',
                             sql, flags=re.IGNORECASE):
            out.add(next(g for g in m.groups() if g))
        return out

    _MUTABLE = (list, dict, set, bytearray)

    def _fk_parent_locks(self, table: str, constraints: Any, replaying: bool,
                         parents: Optional[List[str]] = None):
        """Context manager holding the table locks of ``table``'s FK parents (sorted).

        Lock order is always parent before child: delete() holds the parent's lock while
        cascading into children, and inserts/updates of a child take the parents' locks
        before their own — so there is no ABBA cycle, and no check-then-write race.
        """
        import contextlib
        stack = contextlib.ExitStack()
        if parents is None:
            parents = self._fk_parents(table, constraints, replaying)
        for parent in parents:
            stack.enter_context(self._table_lock(parent))
        return stack

    def _copy_rows(self, table: str, rows: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """Copy result rows: shallow ``dict()`` unless the schema declares mutable column
        types (list/dict/set/bytearray/object), in which case values are deep-copied."""
        # Cached per table; DDL methods (@_invalidates_schema) drop the cache.
        cache = self.__dict__.get('_simple_schemas')
        if cache is None:
            cache = self.__dict__['_simple_schemas'] = {}
        simple = cache.get(table)
        if simple is None:
            try:
                schema = self._registry.catalog.get_schema(table)
                simple = all(isinstance(t, type)
                             and t not in (list, dict, set, bytearray, object)
                             for t in schema.values())
            except Exception:
                simple = False
            else:
                cache[table] = simple
        if simple:
            return list(map(dict.copy, rows))  # PERF-G2: ~5 ns/row cheaper than dict(r)
        copy_row = self._copy_row
        return [copy_row(r) for r in rows]

    @classmethod
    def _copy_row(cls, row: Dict[str, Any]) -> Dict[str, Any]:
        """Snapshot a row: shallow unless a value is itself mutable (much cheaper than deepcopy)."""
        for v in row.values():
            if isinstance(v, cls._MUTABLE):
                return copy.deepcopy(row)
        return dict(row)

    def _has_triggers(self, table: str) -> bool:
        """True if any trigger is registered on ``table``."""
        mgr = self._registry.triggers
        return bool(mgr and mgr._table_triggers.get(table))

    def _fire(self, table: str, event: str, timing: str,
              old_row: Optional[Dict[str, Any]], new_row: Optional[Dict[str, Any]]):
        """Fire row triggers; returns the (possibly modified) new row.

        Raises:
            TriggerAbortError: if a BEFORE trigger aborts the operation.
        """
        if self._replaying_undo() or not self._has_triggers(table):
            return new_row
        from services.data_plane.core.procedures.interface import TriggerEvent, TriggerTiming
        from services.data_plane.core.procedures.interface import TriggerLevel
        # AUD33-2: snapshot NEW so a BEFORE trigger's changes (even in place)
        # can be type-checked like the insert's own fields.
        before = dict(new_row) if (timing == 'BEFORE' and new_row is not None) else None
        # Writes made by trigger bodies are their own statements.
        with self._stmt_frame(True):
            result, proceed = self._registry.triggers.fire_triggers(
                table, TriggerEvent[event], TriggerTiming[timing], old_row, new_row,
                level=TriggerLevel.ROW)
        if not proceed:
            detail = f": {result}" if isinstance(result, str) and result else ""
            raise TriggerAbortError(
                f"{timing} {event} trigger on '{table}' aborted the operation{detail}")
        out = result if (result is not None and new_row is not None) else new_row
        if before is not None and isinstance(out, dict):
            changed = {k: v for k, v in out.items()
                       if k not in before or type(before[k]) is not type(v) or before[k] != v}
            dm = self._registry.data_model
            if changed and dm is not None and hasattr(dm, 'validate_fields'):
                checked = dm.validate_fields(table, changed, out)
                if checked is not None:
                    out = {**out, **checked}
        return out

    def _stmt_frame(self, push: bool, ctx: Any = None) -> Any:
        """Open a statement frame collecting rows for STATEMENT-level triggers.

        ``ctx.stmt_frame`` maps ``(table, event)`` to the rows the statement
        touched. On successful exit AFTER STATEMENT triggers fire once per key;
        an abort raises :class:`TriggerAbortError` (inside the enclosing
        statement scope, so the whole statement is undone).

        Args:
            push: False joins the current frame (no-op).
            ctx: This thread's ``_sql_ctx`` if the caller has it already.

        PERF-LOOKUP-GAP (2): a slotted :class:`_StmtFrame`, no generator.
        """
        if not push:
            return _NULL_CM
        return _StmtFrame(self, ctx if ctx is not None else self._sql_ctx)

    def _fire_statement(self, table: str, event: str, timing: str,
                        rows: List[Dict[str, Any]]) -> None:
        """Fire STATEMENT triggers once, in a fresh frame; raise on abort."""
        from services.data_plane.core.procedures.interface import TriggerEvent, TriggerTiming
        with self._stmt_frame(True):
            ok = self._registry.triggers.fire_statement_triggers(
                table, TriggerEvent[event], TriggerTiming[timing], rows)
        if not ok:
            msg = getattr(self._registry.triggers, 'last_statement_abort_message', '') or ''
            detail = f": {msg}" if msg else ""
            raise TriggerAbortError(
                f"{timing} {event} statement trigger on '{table}' aborted the operation{detail}")

    def _declare_stmt_events(self, table: str, events: List[str]) -> None:
        """Declare a statement's events up front (e.g. INSERT ... ON CONFLICT DO UPDATE
        is an INSERT and an UPDATE statement whether or not any row takes each path).

        Fires BEFORE STATEMENT for each event in order, and registers the event so
        AFTER STATEMENT fires at frame close even with zero affected rows.
        """
        if self._replaying_undo() or not self._has_triggers(table):
            return
        for event in events:
            self._stmt_event(table, event, [])

    def _stmt_event(self, table: str, event: str, rows: Any) -> None:
        """Record rows for the current statement; fire BEFORE STATEMENT on first touch."""
        if self._replaying_undo():
            return
        frame = self._sql_ctx.stmt_frame
        if frame is None:
            # No enclosing frame (should not happen via the facade): run as its own.
            with self._stmt_frame(True):
                self._stmt_event(table, event, rows)
            return
        key = (table, event)
        acc = frame.get(key)
        if acc is None:
            self._fire_statement(table, event, 'BEFORE', [])
            acc = frame[key] = []
        acc.extend(rows)

    def _batch_unique_violations(self, table: str,
                                 new_rows: List[Dict[str, Any]]) -> List[Any]:
        """UNIQUE violations among the rows of one multi-row update.

        ``validate_update`` checks each row against the table as it was before the
        statement, so two updated rows colliding with each other are only caught here.
        """
        constraints = self._registry.constraints
        if len(new_rows) < 2 or not hasattr(constraints, 'uniques'):
            return []
        from services.data_plane.core.constraints.interface import (
            ConstraintType, ConstraintViolation)
        out = []
        for uq in constraints.uniques.get_uniques(table):
            seen = set()
            for row in new_rows:
                key = uq.get_key_values(row)
                if key is None:
                    continue
                if key in seen:
                    out.append(ConstraintViolation(
                        constraint_name=uq.name, constraint_type=ConstraintType.UNIQUE,
                        table_name=table, column_name=','.join(uq.unique_columns),
                        message=f"UNIQUE constraint '{uq.name}' violated: duplicate {key} "
                                f"within one UPDATE", violating_value=key))
                    break
                seen.add(key)
        return out

    def _after_write(self, table: str, n: int = 1, txn_id: Optional[str] = None) -> None:
        """Invalidate materialized views and cached query results that read ``table``.

        Also tells the optimizer that ``n`` rows of ``table`` changed, so its
        statistics are recomputed lazily (even after a same-row-count UPDATE).
        Inside a txn the count is held until commit (dropped on rollback).
        """
        reg = self._registry  # FeatureRegistry declares views/query_cache (None when off)
        if '_fk_cache' in self.__dict__:
            # Undo steps / online DDL write below the storage wrappers.
            self._fk_cache.invalidate_parent_keys(table)
        opt = reg.optimizer
        if opt is not None and hasattr(opt, 'note_table_modified') \
                and not self._replaying_undo():  # undo restores committed state
            if txn_id:
                mods = self.__dict__.setdefault('_txn_opt_mods', {}).setdefault(txn_id, {})
                mods[table] = mods.get(table, 0) + max(int(n), 1)
            else:
                opt.note_table_modified(table, max(int(n), 1))
        views = reg.views
        if views is not None and hasattr(views, 'invalidate_for_table'):
            # AUD4-P3: a txn's writes invalidate (and ON_COMMIT-refresh) at
            # commit; a rollback's undo only marks views stale, never refreshes.
            if txn_id and not self._replaying_undo():
                self.__dict__.setdefault('_txn_view_mods', {}).setdefault(txn_id, set()).add(table)
            elif getattr(self._sql_ctx, 'txn_rollback', False):
                views.invalidate_for_table(table, refresh=False)
            else:
                views.invalidate_for_table(table)
        cache = reg.query_cache
        if cache is not None and hasattr(cache, 'invalidate_table'):
            cache.invalidate_table(table)
            # AUD15-7 F4: entries cached as `FROM v` depend on every base table
            # the view reads (directly or via other views).
            if views is not None and hasattr(views, 'views_reading_table'):
                for v in views.views_reading_table(table):
                    cache.invalidate_table(v)
        # User cache entries tagged with this table via cache_put(tables=...).
        # Tags are lower-cased; a tag on a view is invalidated by a write to any
        # base table the view reads (directly or via other views).
        tags = self.__dict__.get('_cache_tags')
        if tags:
            names = [table]
            if views is not None and hasattr(views, 'views_reading_table'):
                names.extend(views.views_reading_table(table))
            with self._cache_tag_lock():
                keys: set = set()
                for n in names:
                    keys |= tags.pop(str(n).lower(), set())
                for k in keys:
                    self._cache_tags_forget(k)
            user_cache = getattr(self._registry, 'cache', None)
            if keys and user_cache is not None:
                for k in keys:
                    user_cache.invalidate(k)

    def _cache_tag_lock(self) -> threading.Lock:
        """Lock guarding ``_cache_tags`` (created lazily)."""
        lock = self.__dict__.get('_cache_tags_lock')
        if lock is None:
            lock = self.__dict__.setdefault('_cache_tags_lock', threading.Lock())
        return lock

    # -- transaction undo log -------------------------------------------------

    def _txn_undo_log(self) -> Dict[str, List[tuple]]:
        """Per-transaction list of inverse operations (created lazily)."""
        log = self.__dict__.get('_txn_undo')
        if log is None:
            log = self.__dict__['_txn_undo'] = {}
        return log

    def _record_undo(self, txn_id: str, entry: tuple) -> None:
        """Append an inverse operation to a transaction's undo list."""
        self._txn_undo_log().setdefault(txn_id, []).append(entry)

    def _log_write(self, txn_id: Optional[str], make_entry: Any) -> None:
        """Record one write's inverse in the txn undo log and the statement undo list.

        ``make_entry`` builds the entry lazily so the no-txn, no-trigger path
        pays nothing. The same object goes to both lists so a failed statement
        can remove its own entries from the txn log by identity.
        """
        stmt_undo = getattr(self._sql_ctx, 'stmt_undo', None)
        if not txn_id and stmt_undo is None:
            return
        entry = make_entry()
        if txn_id:
            self._record_undo(txn_id, entry)
        if stmt_undo is not None:
            stmt_undo.append(entry)

    # -- durable txn undo journal (<data_dir>/txn_undo.jsonl) --------------------
    #
    # Each in-txn write appends its inverse, fsynced, BEFORE the storage write.
    # ``{"txn", "end": "commit"}`` is the commit point; ``"abort"`` marks a rollback.
    # On open, every txn without an end line is undone (idempotently), then the
    # journal is truncated. Writes outside a txn never touch it.

    _JOURNAL_NAME = 'txn_undo.jsonl'

    def _init_txn_undo_journal(self, cfg: Dict[str, Any]) -> None:
        """Set up the journal and undo transactions a crash left open."""
        import os
        self._journal_path = None
        self._journal_f = None
        self._journal_open: set = set()
        self._journal_n: Dict[str, int] = {}  # txn -> undo lines journaled
        self._journal_guard = threading.Lock()
        # Txn ids restart at txn_1 on every open; every journal record is keyed by
        # "<run>/<txn>" so a commit line kept by lazy truncation can never mark a later
        # run's same-named txn as ended.
        import uuid
        self._journal_run = uuid.uuid4().hex[:16]
        self._journal_cdc_on = False
        if cfg.get('storage_type', 'memory') not in ('file', 'lsm') or not self._registry.txn:
            return
        self._journal_path = os.path.join(cfg.get('data_dir', './data'), self._JOURNAL_NAME)
        if cfg.get('storage_type', 'memory') == 'file':
            # CDC payloads ride on commit lines. Only file storage has a durable CDC
            # log (<data_dir>/cdc/, feeds.json); on lsm CDC is in-memory and its
            # registration does not survive reopen, so there is nothing to replay.
            self._journal_cdc_on = True
            self._cdc_legacy_outbox_load(os.path.join(cfg.get('data_dir', './data'),
                                                      self._CDC_OUTBOX))
        self._recover_txn_journal()  # refuses an unfinished pre-v4 journal first
        self._init_rid_backfill(cfg)

    @staticmethod
    def _journal_enc(v: Any) -> Any:
        import base64, datetime, decimal
        if isinstance(v, dict):
            return {k: DatabaseEngine._journal_enc(x) for k, x in v.items()}
        if isinstance(v, (list, tuple)):
            return [DatabaseEngine._journal_enc(x) for x in v]
        if isinstance(v, (bytes, bytearray)):
            return {'__j__': 'b', 'v': base64.b64encode(bytes(v)).decode()}
        if isinstance(v, datetime.datetime):
            return {'__j__': 'dt', 'v': v.isoformat()}
        if isinstance(v, datetime.date):
            return {'__j__': 'd', 'v': v.isoformat()}
        if isinstance(v, decimal.Decimal):
            return {'__j__': 'dec', 'v': str(v)}
        return v

    @staticmethod
    def _journal_dec(v: Any) -> Any:
        import base64, datetime, decimal
        if isinstance(v, list):
            return [DatabaseEngine._journal_dec(x) for x in v]
        if isinstance(v, dict):
            tag = v.get('__j__')
            if tag is not None and len(v) == 2 and 'v' in v:
                return {'b': lambda s: base64.b64decode(s),
                        'dt': datetime.datetime.fromisoformat,
                        'd': datetime.date.fromisoformat,
                        'dec': decimal.Decimal}[tag](v['v'])
            return {k: DatabaseEngine._journal_dec(x) for k, x in v.items()}
        return v

    #: Rewrite the journal without resolved txns once it grows past this size
    #: while other txns stay open (tests lower it).
    _JOURNAL_COMPACT_BYTES = 4 * 1024 * 1024

    def _journal_sync(self) -> bool:
        return getattr(self, '_index_sync', 'fsync') != 'none'

    def _journal_fsync_dir(self) -> None:
        import os
        if not self._journal_sync():
            return
        fd = os.open(os.path.dirname(os.path.abspath(self._journal_path)), os.O_RDONLY)
        try:
            os.fsync(fd)
        except OSError as exc:
            self._poison(exc)
            raise
        finally:
            os.close(fd)

    def _jk(self, txn_id: str) -> str:
        """Journal key of ``txn_id``: unique across opens (``<run>/<txn>``)."""
        return f"{self._journal_run}/{txn_id}"

    def _journal_write_locked(self, rec: Any) -> None:
        """Append one JSON line (or, for a list, several lines in one write) and
        fsync once. Caller holds ``_journal_guard``."""
        import json, os
        parts = []
        for r in (rec if isinstance(rec, list) else (rec,)):
            if r.get('txn') != self._JOURNAL_RECOVERY:
                r = dict(r, txn=self._jk(r['txn']))
            parts.append(json.dumps(self._journal_enc(r), default=repr) + '\n')
        line = ''.join(parts).encode()
        if self._journal_f is None:
            created = not os.path.exists(self._journal_path)
            self._journal_f = open(self._journal_path, 'ab', buffering=0)
            if created:
                self._journal_fsync_dir()
        f = self._journal_f
        fd = f.fileno()
        off = os.lseek(fd, 0, os.SEEK_END)
        try:
            view = memoryview(line)
            while view:
                n = f.write(view)
                if not n:
                    raise OSError("short write to the txn journal")
                view = view[n:]
            f.flush()
        except BaseException:
            try:  # drop the partial line so the journal stays parseable
                os.ftruncate(fd, off)
                os.fsync(fd)
            except OSError as exc:
                self._poison(exc)
            raise
        try:
            self._journal_fsync_file(f)
        except OSError as exc:
            # fsync failure is fatal (engine poisoned). Try to take the line back
            # out; if that fails too the line's durability is unknown.
            try:
                os.ftruncate(fd, off)
                os.fsync(fd)
            except OSError as e2:
                err = EnginePoisonedError(
                    f"txn-journal fsync failed and the line could not be truncated "
                    f"({e2}); outcome unknown until reopen recovery")
                err.outcome_unknown = True
                raise err from exc
            raise

    def _poison(self, exc: BaseException) -> None:
        """Mark the engine unwritable after a journal fsync/repair failure (the
        on-disk journal state is unknown); reopen runs recovery and clears it."""
        if self.__dict__.get('_poisoned') is None:
            self._poisoned = exc
            self._poison_stop_background()

    def _poison_stop_background(self) -> None:
        """Stop background writers (row TTL purge, compaction, task scheduler) on a
        side thread: the poisoning thread may be one of them (no self-join)."""
        reg = self._registry

        def stop() -> None:
            for fn in (lambda: getattr(self.__dict__.get('_row_ttl_task'), 'stop', lambda: None)(),
                       lambda: getattr(getattr(reg, 'compaction', None), 'stop', lambda: None)(),
                       lambda: self._maint_stop_scheduler(wait=False)):
                try:
                    fn()
                except Exception as e:  # noqa: BLE001
                    _LOG.error("stopping background writer on poison: %r", e)
        threading.Thread(target=stop, name='poison-stop', daemon=True).start()

    def _check_writable(self) -> None:
        """Raise EnginePoisonedError when a journal fsync failed earlier."""
        exc = self.__dict__.get('_poisoned')
        if exc is not None:
            raise EnginePoisonedError(
                f"engine is read-only after a txn-journal fsync failure ({exc}); "
                f"close and reopen the data_dir to recover") from exc

    def _journal_fsync_file(self, f: Any) -> None:
        """fsync the journal file (if syncing); a failure poisons the engine."""
        import os
        if not self._journal_sync():
            return
        try:
            os.fsync(f.fileno())
        except OSError as exc:
            self._poison(exc)
            raise

    def _journal_append(self, rec: Dict[str, Any]) -> None:
        """Append one JSON line and fsync it (unless wal_sync_mode is 'none')."""
        with self._journal_guard:
            self._journal_write_locked(rec)

    def _journal_undo(self, txn_id: Optional[str], make_entry: Any) -> None:
        """Durably record a txn write's undo (by storage rid) BEFORE the storage write.

        Entries (v4): ``['ins', table, rid]``, ``['upd', table, [[rid, before], ..]]``,
        ``['del', table, [[rid, before], ..]]``. O(1) per insert; update/delete
        already scan the table. Recovery acts on exactly these rids, so a
        committed row with equal values is never touched. Caller holds the
        table's X lock.
        """
        self._check_writable()
        if getattr(self, '_journal_path', None) is None:
            return
        if not txn_id:
            jst = self._sql_ctx.stmt_j  # TS-2-AUTOCOMMIT-JOURNAL
            if jst is not None:
                self._stmt_journal(jst, list(make_entry()))
            return
        rec = {'txn': txn_id, 'u4': list(make_entry())}
        with self._journal_guard:  # append + open-set update are one step vs truncation
            self._journal_write_locked(rec)
            self._journal_open.add(txn_id)
            self._journal_n[txn_id] = self._journal_n.get(txn_id, 0) + 1

    # -- TS-2-AUTOCOMMIT-JOURNAL: autocommit multi-row statements ---------------
    #
    # An autocommit statement that writes more than one row runs as one journalled
    # internal ``stmt-<uuid>`` txn (never registered with the txn service). The id
    # is opened lazily: a lone single-row write is only remembered (``pend``) and
    # costs no journal fsync; the statement's 2nd row write (or a first entry that
    # already covers >= 2 rows, or an "eager" statement on a table with triggers
    # or referencing FKs) writes the remembered entry and the new one in one fsync.
    # The commit line is the commit point (after ``_storage_batch_sync`` inside
    # db.batch()); a failed statement writes an abort line after its in-memory
    # undo. Reopen recovery undoes a ``stmt-`` id with no end line like any txn.
    # Residual: a statement whose FIRST write is single-row and whose 2nd write
    # is not foreseen (e.g. a multi-row SQL INSERT ... VALUES/SELECT) has a
    # window between the first write and the open line where a power cut keeps
    # just the first row.

    @staticmethod
    def _entry_rows(entry: list) -> int:
        """Rows a v4 undo entry covers."""
        if entry[0] == 'ins':
            return 1
        return len(entry[2]) if isinstance(entry[2], (list, tuple)) else 1

    def _stmt_jopen(self, jst: Dict[str, Any], entries: List[list]) -> str:
        """Open (or extend) the statement's journal txn with ``entries`` (one fsync)."""
        import uuid
        jid = jst['id']
        recs = []
        if jid is None:
            jid = f"stmt-{uuid.uuid4().hex}"
            if jst['pend'] is not None:
                recs.append({'txn': jid, 'u4': jst['pend']})
        recs.extend({'txn': jid, 'u4': e} for e in entries)
        with self._journal_guard:
            self._journal_write_locked(recs)
            self._journal_open.add(jid)
            self._journal_n[jid] = self._journal_n.get(jid, 0) + len(recs)
        jst['id'], jst['pend'] = jid, None
        return jid

    def _stmt_journal(self, jst: Dict[str, Any], entry: list) -> None:
        """Journal one autocommit write's undo entry (lazily, see above)."""
        if (jst['id'] is None and jst['pend'] is None and not jst['eager']
                and self._entry_rows(entry) < 2 and not self._stmt_jeager_table(entry[1])):
            jst['pend'] = entry  # maybe a single-row statement: no fsync yet
            return
        self._stmt_jopen(jst, [entry])

    def _stmt_jend(self, jid: str, end: str) -> None:
        """Write a statement txn's commit/abort line; forget it as a txn id."""
        try:
            self._journal_end(jid, end)
        finally:
            self.__dict__.get('_txn_durable', set()).discard(jid)
            self.__dict__.get('_txn_committed', {}).pop(jid, None)

    def _stmt_jcommit(self) -> None:
        """Commit point of this thread's open statement txn (if any)."""
        jst = self._sql_ctx.stmt_j
        if jst is None or jst['id'] is None:
            return
        if self._storage_batch_sync is not None:
            self._storage_batch_sync()  # deferred storage writes durable first
        jst['committing'] = True
        self._stmt_jend(jst['id'], 'commit')
        jst['id'] = None

    def _stmt_jeager_table(self, table: str) -> bool:
        """A write to ``table`` may be followed by more writes (triggers, FK cascades)."""
        return self._has_triggers(table) or self._fk_referenced(table)

    def _stmt_jmark_eager(self, table: str, txn_id: Optional[str]) -> None:
        """Before a write body that may write other rows FIRST (BEFORE triggers,
        ON DELETE/UPDATE cascades run before the row's own undo entry): make the
        statement journal open at its first entry. Works for SQL scopes too (they
        are opened with no table)."""
        jst = self._sql_ctx.stmt_j
        if txn_id or jst is None or jst['eager']:
            return
        if self._stmt_jeager_table(table):
            jst['eager'] = True

    def _stmt_rows_hint(self, table: str, n: int) -> None:
        """SQL INSERT of ``n`` rows into ``table`` (autocommit): with n >= 2, journal
        n rids up front in one fsync (rid engines) or open eagerly (others), so
        no row is ever written before the statement journal is open."""
        ctx = self._sql_ctx
        jst = ctx.stmt_j
        if n < 2 or jst is None or getattr(ctx, 'txn_id', None) or self._replaying_undo():
            return
        if self._rid_engine(table) is not None:
            pre = [rid_mod.new_rid() for _ in range(n)]
            self._stmt_jopen(jst, [['ins', table, r] for r in pre])
            jst['pre'].setdefault(table, [])[:0] = reversed(pre)
        else:
            jst['eager'] = True

    def _stmt_jarm(self, table: str, query: Any) -> None:
        """Autocommit UPDATE/DELETE: arm statement undo (rids + journal) when the
        statement will hit more than one row. Single-row statements stay unarmed."""
        ctx = self._sql_ctx
        jst = ctx.stmt_j
        if jst is None or ctx.stmt_undo is not None or self._replaying_undo():
            return
        if self._rid_engine(table) is None and self._cs_engine(table) is None:
            return
        if jst['eager'] or len(self._registry.execution.select(table, query)) > 1:
            ctx.stmt_undo = jst['undo'] = []

    def _stmt_jpre_take(self, txn_id: Optional[str], table: str) -> Optional[int]:
        """A rid already journaled by the statement for ``table``, or None."""
        if txn_id:  # TOOLSTORE-G1-ENG: rids pre-journaled by a txn insert_batch
            tp = getattr(self._sql_ctx, 'txn_pre', None)
            q = tp.get((txn_id, table)) if tp else None
            return q.pop() if q else None
        jst = self._sql_ctx.stmt_j
        if jst is None:
            return None
        q = jst['pre'].get(table)
        return q.pop() if q else None

    def _txn_prejournal(self, txn_id: str, table: str, n: int) -> None:
        """TOOLSTORE-G1-ENG: journal ``n`` fresh insert rids for ``txn_id`` in ONE
        fsynced write and queue them for :meth:`_stmt_jpre_take`. Called before
        the rows reach storage; a rid journaled but never written is a no-op on
        undo (``_apply_rid_step`` 'rm' of an absent rid)."""
        pre = [rid_mod.new_rid() for _ in range(n)]
        recs = [{'txn': txn_id, 'u4': ['ins', table, r]} for r in pre]
        with self._journal_guard:  # append + open-set update are one step vs truncation
            self._journal_write_locked(recs)
            self._journal_open.add(txn_id)
            self._journal_n[txn_id] = self._journal_n.get(txn_id, 0) + len(recs)
        tp = getattr(self._sql_ctx, 'txn_pre', None)
        if tp is None:
            tp = self._sql_ctx.txn_pre = {}
        tp.setdefault((txn_id, table), [])[:0] = reversed(pre)

    def _fk_referenced(self, table: str) -> bool:
        """True if some foreign key references ``table`` (deletes may cascade)."""
        c = self._registry.constraints
        fk = getattr(c, 'foreign_keys', None) if c else None
        try:
            return bool(fk and fk.get_referencing_constraints(table))
        except Exception:  # noqa: BLE001 - unknown: be eager
            return True

    def _rid_engine(self, table: str) -> Any:
        """Storage engine of ``table`` if it keeps row rids, else None."""
        st = self._registry.storage
        if hasattr(st, 'rid_engine'):
            return st.rid_engine(table)
        return st if hasattr(type(st), 'rid_rows') else None

    def _is_snapshot_table(self, table: str) -> bool:
        st = self._registry.storage
        return (hasattr(st, 'get_engine_type')
                and st.get_engine_type(table) in ('column', 'timeseries', 'time_series'))

    def _cs_engine(self, table: str) -> Any:
        """Column-store engine of ``table`` if it supports per-row undo, else None."""
        st = self._registry.storage
        if not hasattr(st, '_get_engine') or not hasattr(st, 'get_engine_type') \
                or st.get_engine_type(table) != 'column':
            return None
        eng = st._get_engine(table)
        if eng is None or not hasattr(eng, 'restore_rows') or not hasattr(eng, 'undo_insert'):
            return None
        return eng

    def _cs_match(self, cs: Any, table: str, query: Any) -> tuple:
        """``(ids, rows)`` of the column-store rows ``query`` matches (before-images)."""
        pred = self._registry.execution._build_predicate(query)
        ids = cs.row_ids_for(table, pred)
        got = cs.read_rows(table, ids) if ids else {}
        ids = [i for i in ids if i in got]
        return ids, [got[i] for i in ids]

    def _cs_undo(self, table: str, op: str, payload: Any, sync: bool = True) -> None:
        """Undo a column-store write by row id (idempotent), keeping indexes and
        constraint key sets in step.

        ``cs_rm`` removes the given ids; ``cs_put`` makes each id hold its
        before-image. The store call never fsyncs; with ``sync`` the table's
        log is synced before returning, else the caller must ``sync_log`` it
        before journaling the undo as done.
        """
        cs = self._cs_engine(table)
        if cs is None:
            raise RuntimeError(f"table '{table}' has no column-store row ids to undo by")
        index, constraints = self._registry.index, self._registry.constraints
        track = bool(index or constraints)
        self._fk_cache_invalidate(table)
        if op == 'cs_rm':
            ids = [int(i) for i in payload]
            cur = cs.read_rows(table, ids) if track else {}
            cs.undo_insert(table, ids, sync=False)
            for row in cur.values():
                if index:
                    index.delete(table, row)
                if constraints:
                    constraints.on_delete(table, row)
        else:
            pairs = [(int(r), row) for r, row in payload]
            cur = cs.read_rows(table, [r for r, _ in pairs]) if track else {}
            cs.restore_rows(table, [(r, self._copy_row(row)) for r, row in pairs], sync=False)
            for r, row in pairs:
                old = cur.get(r)
                if old is not None:
                    if index:
                        index.delete(table, old)
                        index.insert(table, self._copy_row(row))
                    if constraints:
                        constraints.on_update(table, old, row)
                else:
                    if index:
                        index.insert(table, self._copy_row(row))
                    if constraints:
                        constraints.on_insert(table, row)
        self._fk_cache_invalidate(table)
        if sync:
            cs.sync_log(table)

    def _undo_prepare(self, txn_id: Optional[str], table: str,
                      new_rows: int = 0) -> Optional[List[int]]:
        """Get ready to journal a write to ``table``.

        Row stores: returns ``new_rows`` fresh rids. Column / time-series
        tables: journal a whole-table before-image at the txn's first write
        to the table, return None. Any other engine fails closed for txn
        writes while the journal is on.
        """
        if self._rid_engine(table) is not None:
            return [rid_mod.new_rid() for _ in range(new_rows)]
        if txn_id and getattr(self, '_journal_path', None) is not None:
            if not self._is_snapshot_table(table):
                raise RuntimeError(
                    f"Transactional writes to '{table}' are not supported: its storage "
                    f"engine keeps neither row ids nor a table before-image")
            self._journal_snapshot(txn_id, table)
        return None

    def _rid_match(self, txn_id: Optional[str], table: str, query: Any) -> Optional[List[tuple]]:
        """``[(rid, row), ..]`` the write will hit, or None (no rid engine)."""
        eng = self._rid_engine(table)
        if eng is None:
            self._undo_prepare(txn_id, table)
            return None
        # P0b-1: a dict query is answered by the rid engine's equality index
        # (same storage order and ``==``); None from it → the original scan.
        if isinstance(query, dict) and query:
            ok = getattr(eng, 'eq_dml_equivalent', None)
            cand = getattr(eng, 'rid_candidates', None)
            if callable(ok) and callable(cand) and ok(table):
                col = next(iter(query))
                hits = cand(table, col, query[col])
                if hits is not None:
                    rest = [(c, v) for c, v in query.items() if c != col]
                    return [(rid, row) for rid, row in hits
                            if all(row.get(c) == v for c, v in rest)]
        pred = self._registry.execution._build_predicate(query)
        return [(rid, row) for rid, row in eng.rid_rows(table) if pred(row)]

    def _journal_snapshot(self, txn_id: str, table: str) -> None:
        """Whole-table before-image, once per (txn, table)."""
        snapped = self.__dict__.setdefault('_journal_snapped', {}).setdefault(txn_id, set())
        if table in snapped:
            return
        rows = [self._copy_row(r) for r in self._registry.execution.select(table, None)]
        with self._journal_guard:
            self._journal_write_locked({'txn': txn_id, 'snap': [table, rows]})
            self._journal_open.add(txn_id)
        snapped.add(table)
        self._record_undo(txn_id, ('snap', table, rows))

    def _journal_mark(self, txn_id: Optional[str]) -> Optional[int]:
        """Number of undo lines ``txn_id`` has journaled (statement start marker)."""
        if not txn_id or getattr(self, '_journal_path', None) is None:
            return None
        with self._journal_guard:
            return self._journal_n.get(txn_id, 0)

    def _journal_stmt_abort(self, txn_id: str, mark: int) -> None:
        """Record that a failed statement undid ``txn_id``'s entries from ``mark`` on."""
        with self._journal_guard:
            if self._journal_n.get(txn_id, 0) > mark:
                self._journal_write_locked({'txn': txn_id, 'stmt_abort': mark})

    #: Lazy truncation: an emptied journal is truncated only past this size (the
    #: commit lines of finished txns stay; recovery resolves per txn). Tests lower it.
    _JOURNAL_TRUNCATE_BYTES = 256 * 1024

    def _journal_end(self, txn_id: str, end: str, cdc: Optional[list] = None) -> bool:
        """Write a txn's commit/abort line (with its CDC payload, if any); truncate the
        journal lazily, compact it once it is large while other txns are still open.

        Returns True when the commit line carries a CDC payload that is now awaiting
        confirmation in the CDC log (see :meth:`_journal_cdc_published`).
        """
        if getattr(self, '_journal_path', None) is None:
            if end == 'commit':
                self._txn_durable_add(txn_id)
            return False
        with self._journal_guard:
            if txn_id not in self._journal_open:
                if end == 'commit':
                    self._txn_durable_add(txn_id)
                return False
            rec = {'txn': txn_id, 'end': end}
            self._journal_write_locked(rec if not cdc else dict(rec, cdc=cdc))
            if end == 'commit':
                self._txn_durable_add(txn_id)
            if cdc:
                self.__dict__.setdefault('_journal_cdc_unconfirmed', set()).add(txn_id)
            self._journal_open.discard(txn_id)
            self._journal_n.pop(txn_id, None)
            self.__dict__.get('_journal_snapped', {}).pop(txn_id, None)
            try:
                self._journal_maybe_truncate_locked()
            except Exception as exc:  # noqa: BLE001 - past the end line (fsync poisons)
                _LOG.error("txn journal truncate/compact failed after %s line: %s", end, exc)
            return bool(cdc)

    def _txn_durable_add(self, txn_id: str) -> None:
        """``txn_id`` passed its durable commit point: rollback is refused from now on."""
        self.__dict__.setdefault('_txn_durable', set()).add(txn_id)
        done = self.__dict__.setdefault('_txn_committed', {})
        while len(done) >= 10000:  # bounded memory of committed ids
            done.pop(next(iter(done)))
        done[txn_id] = 1

    def _journal_cdc_clear(self) -> bool:
        """True when no commit line's CDC payload is still unconfirmed in the CDC log."""
        return (not self.__dict__.get('_journal_cdc_unconfirmed')
                and not self.__dict__.get('_journal_cdc_replay')
                and not self.__dict__.get('_cdc_retry'))

    def _journal_maybe_truncate_locked(self) -> None:
        """Truncate (no txn open, past the threshold, every CDC payload confirmed)
        or compact (txns open, past the compaction size). Caller holds the guard."""
        import os
        f = self._journal_f
        if f is None:
            return
        size = f.tell()
        if not self._journal_open and not self.__dict__.get('_journal_pinned'):
            if size > self._JOURNAL_TRUNCATE_BYTES and self._journal_cdc_clear():
                f.truncate(0)  # every txn resolved: nothing to undo
                self.__dict__.pop('_journal_cdc_unconfirmed_keys', None)
                self._journal_fsync_file(f)
                self._journal_fsync_dir()
            elif size > self._JOURNAL_COMPACT_BYTES:
                self._journal_compact_locked()
        elif size > self._JOURNAL_COMPACT_BYTES:
            self._journal_compact_locked()

    def _journal_cdc_published(self, txn_id: str) -> None:
        """After ``txn_id``'s feed publish: if no CDC row awaits retry, its payload (and
        those of earlier failed publishes) is in the fsynced CDC log; record ``cdc_ok``
        (no fsync: the next journal fsync covers it; a lost mark only means an
        idempotent replay) and let the journal truncate."""
        with self._feed_pub_lock():
            ok = not self.__dict__.get('_cdc_retry')
        with self._journal_guard:
            unconf = self.__dict__.setdefault('_journal_cdc_unconfirmed', set())
            failed = self.__dict__.setdefault('_journal_cdc_failed', set())
            if not ok:
                failed.add(txn_id)
                return
            done = {txn_id} | failed
            failed.clear()
            if self._journal_f is not None:
                for t in sorted(done & unconf):
                    self._journal_f.write(
                        (json.dumps({'txn': self._jk(t), 'cdc_ok': 1}) + '\n').encode())
                self._journal_f.flush()
            unconf.difference_update(done)
            self._journal_maybe_truncate_locked()

    def _journal_compact_locked(self) -> None:
        """Rewrite the journal keeping only open txns' lines (verbatim, in order)."""
        import json, os
        with open(self._journal_path, 'rb') as f:
            data = f.read()
        keep = []
        unconf = ({self._jk(t) for t in self.__dict__.get('_journal_cdc_unconfirmed') or ()}
                  | set(self.__dict__.get('_journal_cdc_replay') or ())  # already keys
                  | set(self.__dict__.get('_journal_cdc_unconfirmed_keys') or ()))
        open_keys = {self._jk(t) for t in self._journal_open} \
            | set(self.__dict__.get('_journal_pinned') or ())
        for raw in data.split(b'\n')[:-1]:
            try:
                rec = json.loads(raw)
                if rec['txn'] in open_keys or (
                        'cdc' in rec and rec['txn'] in unconf):
                    keep.append(raw + b'\n')
            except (ValueError, KeyError, TypeError):
                return  # unexpected: leave the journal as it is
        tmp = self._journal_path + '.tmp'
        with open(tmp, 'wb') as f:
            f.write(b''.join(keep))
            f.flush()
            self._journal_fsync_file(f)
        self._journal_f.close()
        self._journal_f = None
        os.replace(tmp, self._journal_path)
        self._journal_fsync_dir()
        self._journal_f = open(self._journal_path, 'ab', buffering=0)

    def _close_txn_journal(self) -> None:
        f = self.__dict__.get('_journal_f')
        if f is not None:
            self._journal_f = None
            f.close()

    #: Pseudo txn id of recovery progress records (``{"txn": .., "undone": n}``).
    _JOURNAL_RECOVERY = '__recovery__'

    def _recover_txn_journal(self) -> None:
        """Undo, in reverse, every journaled txn that has no commit/abort line.

        Every step is idempotent by storage rid (insert -> remove that rid if
        present; update -> rid's row := before-image; delete -> re-add the
        before-image if the rid is absent; column tables -> restore the
        table before-image). After each step an fsynced ``undone`` record
        stores progress; re-running a step is harmless anyway.

        Raises:
            RuntimeError: the journal holds unfinished entries in the pre-v4
                (value-matched) format; it cannot be undone safely by rid.
        """
        import json, os
        path = self._journal_path
        if not os.path.exists(path):
            return
        with open(path, 'rb') as f:
            data = f.read()
        entries: Dict[str, List[list]] = {}
        snaps: Dict[str, Dict[str, list]] = {}
        ddl_meta: Dict[str, list] = {}  # AUD5-1 rewrite ALTER: metadata before-image
        cs_alters: Dict[str, list] = {}  # column-store ALTER: roll forward from manifest
        legacy: set = set()
        ended: set = set()
        cdc_lines: Dict[str, bytes] = {}  # committed txn -> commit line, CDC unconfirmed
        done = 0
        lines = data.split(b'\n')
        # Torn-tail rule: only the LAST line may be torn/corrupt (a crash mid-append);
        # it is cut off durably. A corrupt line with complete lines after it means
        # the journal itself is damaged: refuse to guess.
        recs: List[Tuple[bytes, Dict[str, Any]]] = []
        cut = None
        if lines[-1]:
            cut = len(data) - len(lines[-1])  # piece after the last newline: torn
        pos = 0
        for i, raw in enumerate(lines[:-1]):
            try:
                rec = json.loads(raw)
                rec['txn']
                recs.append((raw, rec))
            except (ValueError, KeyError, TypeError):
                if i == len(lines) - 2 and not lines[-1]:
                    cut = pos
                    break
                raise RuntimeError(
                    f"{path}: corrupt txn-journal line at byte offset {pos} "
                    f"(not the last line); refusing to recover from a damaged journal")
            pos += len(raw) + 1
        if cut is not None:
            with open(path, 'r+b') as f:
                f.truncate(cut)
                f.flush()
                os.fsync(f.fileno())
        seen_keys: set = set()
        commit_keys: set = set()
        self._journal_recovered = (seen_keys, commit_keys)
        for raw, rec in recs:
            txn = rec['txn']
            seen_keys.add(txn)
            if rec.get('end') == 'commit':
                commit_keys.add(txn)
            if txn == self._JOURNAL_RECOVERY:
                done = max(done, int(rec.get('undone', 0)))
            elif 'cdc_ok' in rec:
                cdc_lines.pop(txn, None)
            elif 'end' in rec:
                ended.add(txn)
                if rec.get('cdc') and rec['end'] == 'commit':
                    cdc_lines[txn] = raw
            elif 'stmt_abort' in rec:
                # A failed statement already undid these live; never undo twice.
                del entries.setdefault(txn, [])[int(rec['stmt_abort']):]
            elif 'u4' in rec:
                entries.setdefault(txn, []).append(self._journal_dec(rec['u4']))
            elif 'snap' in rec:
                t, rows = self._journal_dec(rec['snap'])
                snaps.setdefault(txn, {}).setdefault(t, rows)
            elif 'ddl' in rec:
                ddl_meta.setdefault(txn, self._journal_dec(rec['ddl']))
                if 'cs_alter' in rec:
                    cs_alters.setdefault(txn, rec['cs_alter'])
            elif 'undo' in rec:
                legacy.add(txn)
        if legacy - ended:
            raise RuntimeError(
                f"{path} holds unfinished transactions in the old (pre-v4) undo-journal "
                f"format, which cannot be undone safely by row identity. Open this "
                f"data_dir once with the previous engine version to finish recovery, "
                f"or move the file aside to accept the uncommitted writes as they are.")
        steps: List[tuple] = []
        for txn in reversed(list(dict.fromkeys(list(entries) + list(snaps)))):
            if txn in ended:
                continue
            for e in reversed(entries.get(txn, [])):
                steps.extend(self._rid_steps(e))
            for t, rows in snaps.get(txn, {}).items():
                steps.append(('snap', t, None, rows))
        if len(steps) > done:
            errors = []
            self._sql_ctx.undo_depth = getattr(self._sql_ctx, 'undo_depth', 0) + 1
            try:
                with self._journal_guard:
                    for n, step in enumerate(steps[done:], start=done + 1):
                        try:
                            self._apply_rid_step(step)  # cs steps sync_log before 'undone'
                        except Exception as e:  # noqa: BLE001 - keep undoing, report below
                            errors.append(f"{step[0]} on {step[1]}: {e}")
                        self._fk_cache_invalidate(step[1])
                        self._journal_write_locked({'txn': self._JOURNAL_RECOVERY,
                                                    'undone': n})
            finally:
                self._sql_ctx.undo_depth -= 1
                self._close_txn_journal()
            if errors:
                raise RuntimeError("Crash recovery of open transactions incomplete: "
                                   + "; ".join(errors))
        # AUD5-1: an uncommitted rewrite ALTER also restores its table metadata
        # (catalog, computed columns, index defs, live indexes). Idempotent, and done
        # before the journal is truncated, so a crash here repeats it on reopen.
        for txn in reversed(list(ddl_meta)):
            if txn not in ended:
                _fault('recovery.ddl_meta')
                image = ddl_meta[txn]
                ca = cs_alters.get(txn)
                if ca and ca[1] == 'rename':
                    _t, _op, old_c, new_c = ca
                    try:
                        sch = self._cs_engine_for(_t).get_schema(_t) or {}
                    except KeyError:
                        sch = {}
                    if new_c in sch and old_c not in sch:  # manifest swapped: forward
                        image = self._cs_rename_image(image, old_c, new_c)
                elif ca and ca[1] == 'drop':
                    _t, _op, col_c = ca[:3]
                    try:
                        sch = self._cs_engine_for(_t).get_schema(_t) or {}
                    except KeyError:
                        sch = {}
                    if sch and col_c not in sch:  # manifest swapped: forward
                        image = self._cs_drop_image(image, col_c)
                        # c4 (fix-verifier): the post-commit forgets never ran;
                        # a stale default would attach to a re-used name.
                        for step in (lambda: self._drop_column_defaults(_t, col_c),
                                     lambda: self._ann_forget(_t, col_c)):
                            try:
                                step()
                            except Exception as e:  # noqa: BLE001
                                _LOG.error("cs DROP recovery forget %s.%s: %r", _t, col_c, e)
                self._restore_table_meta(image)
        # BKP-ATOMIC: lines of txns named by a restore side file are kept (pinned) so
        # the reopen predicate can decide; an undone one gets an abort line.
        pinned_keys = set()
        for rp in self._restore_files():
            try:
                with open(rp) as rf:
                    pinned_keys.add(json.load(rf)['txn'])
            except (OSError, ValueError, KeyError, TypeError):
                continue
        cdc_raws = set(cdc_lines.values()) if self._journal_cdc_on else set()
        pinned_raws = [raw for raw, rec in recs
                       if rec['txn'] in pinned_keys and raw not in cdc_raws]
        pinned_raws += [json.dumps({'txn': k, 'end': 'abort'}).encode()
                        for k in sorted(pinned_keys) if k in seen_keys and k not in ended]
        if pinned_raws and not (cdc_lines and self._journal_cdc_on):
            tmp = path + '.tmp'
            with open(tmp, 'wb') as f:
                f.write(b''.join(raw + b'\n' for raw in pinned_raws))
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp, path)
            self._journal_fsync_dir()
            return
        if cdc_lines and self._journal_cdc_on:
            # Keep only the unconfirmed commit lines (tmp + replace + dir fsync); their
            # payloads are replayed into the CDC log by _cdc_pub, which then marks them.
            tmp = path + '.tmp'
            with open(tmp, 'wb') as f:
                f.write(b''.join(raw + b'\n' for raw in list(cdc_lines.values()) + pinned_raws))
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp, path)
            self._journal_fsync_dir()
            recs = self.__dict__.setdefault('_cdc_outbox_recs', [])
            for raw in cdc_lines.values():
                recs.append(self._journal_dec(json.loads(raw)['cdc']))
            self._journal_cdc_replay = list(cdc_lines)
            return
        with open(path, 'r+b') as f:
            f.truncate(0)
            f.flush()
            os.fsync(f.fileno())
        self._journal_fsync_dir()

    @staticmethod
    def _rid_steps(entry: list) -> List[tuple]:
        """Idempotent ``(op, table, rid, row)`` steps reversing one v4 entry."""
        kind, table = entry[0], entry[1]
        if kind == 'ins':
            return [('rm', table, int(entry[2]), None)]
        if kind == 'upd':
            return [('put', table, int(r), row) for r, row in entry[2]]
        if kind == 'del':
            return [('add', table, int(r), row) for r, row in entry[2]]
        if kind == 'cs_ins':  # column store: one batched step per entry
            return [('cs_rm', table, [int(i) for i in entry[2]], None)]
        if kind == 'cs_put':
            return [('cs_put', table, [(int(r), row) for r, row in entry[2]], None)]
        return []

    def _side_or_compensate(self, table: str, steps: Optional[List[tuple]], side_fn: Any,
                            txn_id: Optional[str] = None, entry: Any = None) -> Any:
        """Run a write's index / constraint side calls; undo the write if they raise.

        INDEX-FAIL-ROLLBACK: the side calls run after the storage write and before
        ``_log_write``, so a raise would leave a write no undo log knows about. On
        an exception the storage is put back by ``steps`` (``('rm', rid)``,
        ``('put', rid, before)``, ``('cs_rm', ids)``, ``('cs_put', [(id, before)])``),
        the table's indexes are rebuilt from storage and its UNIQUE key sets
        refreshed, then the original exception is re-raised; the write is never
        logged. If the compensation itself fails the engine is poisoned
        (``RollbackIncompleteError``), the write's undo ``entry`` goes to the txn /
        statement undo log (so rollback retries it and keeps the locks while it
        fails) and an unarmed autocommit write keeps its X lock.

        Args:
            table: Table written.
            steps: Zero-arg builder (called only on failure) of the storage undo
                steps; it may return None (nothing to compensate by: the
                exception propagates as before). Unjournaled writes use value
                steps (``('vrm', row)``, ``('vput', old, new)``, ``('vadd', row)``),
                so the hot path allocates no rid and gathers no rids.
            side_fn: The side calls.
            txn_id: The write's transaction, if any.
            entry: Zero-arg builder of the write's undo-log entry.
        """
        try:
            return side_fn()
        except BaseException as exc:
            try:
                built = steps() if callable(steps) else steps
            except Exception as e:  # noqa: BLE001 - treated as a failed compensation
                built, berr = (), e
            else:
                berr = None
            if built is None:
                raise
            try:
                if berr is not None:
                    raise berr
                self._compensate_write(table, built)
            except Exception as e:  # noqa: BLE001 - report with the original
                msg = (f"compensation of a failed index/constraint update on "
                       f"'{table}' incomplete: {type(e).__name__}: {e}")
                self._poison(RollbackIncompleteError(msg))
                self._lsm_hold((table,))
                if entry is not None:
                    self._log_write(txn_id, entry)
                if not txn_id:
                    self._sql_ctx.undo_stuck = True
                if hasattr(exc, 'add_note'):
                    exc.add_note(msg)
            raise

    def _value_steps(self, table: str, steps: List[tuple]) -> Optional[List[tuple]]:
        """``steps`` if ``table``'s engine can be compensated by value, else None."""
        if self._rid_engine(table) is None and self._cs_engine(table) is None:
            return None
        return steps

    def _compensate_by_value(self, table: str, steps: List[tuple]) -> Dict[Any, list]:
        """Apply value steps: remove / rewrite one stored row equal to the written
        image (rows equal in every visible field are interchangeable), or re-add a
        deleted row. Scans the table once, only on failure.

        Returns repair groups (:meth:`_repair_groups`): for every image the
        steps touch, each stored variant ``==``-equal to it (exact by type) with
        how many stored rows hold it after the undo (counted in the same scan,
        then adjusted by each applied step), for the index repair."""
        eng = self._rid_engine(table)
        cs = None if eng is not None else self._cs_engine(table)
        if eng is None and cs is None:
            raise RuntimeError(f"table '{table}' cannot be compensated by value")
        cands = self._value_candidates(eng, table, steps) if eng is not None else None
        if cands is not None:
            seen: Dict[Any, Dict[str, Any]] = {}
            for lst in cands.values():
                for key, row in lst:
                    seen.setdefault(key, row)
            stored = list(seen.items())
        elif eng is not None:
            stored = list(eng.rid_rows(table))
        else:
            ids = cs.row_ids_for(table)
            got = cs.read_rows(table, ids) if ids else {}
            stored = [(i, got[i]) for i in reversed(ids) if i in got]  # newest first
        groups = self._repair_groups()
        for step in steps:
            for img in step[1:]:
                self._repair_group(groups, img, create=True)
        for _key, row in stored:
            self._repair_tally(groups, row, 1)
        used = set()

        def find(img: Dict[str, Any]) -> Any:
            # IFR-STORAGE-RID: only rows sharing the image's chosen column
            # value can equal it; the candidate list is in storage order.
            pool = cands.get(id(img), stored) if cands is not None else stored
            # IFR-TYPE-VARIANT: prefer the type-exact variant (_repair_key: type
            # plus value, repr for floats so -0.0/0.0 and NaN match exactly);
            # {v: True} must not take an existing {v: 1}. Fall back to == only
            # if storage changed the type on the way (e.g. tuple -> list).
            want = self._repair_key(img)
            loose = None
            for key, row in pool:
                if key in used:
                    continue
                if self._repair_key(row) == want:
                    used.add(key)
                    # a copy: memory rid_put rewrites the stored dict in place
                    return key, self._visible(row)
                if loose is None and self._same_row(row, img):
                    loose = (key, row)
            if loose is not None:
                used.add(loose[0])
                return loose[0], self._visible(loose[1])
            raise RuntimeError(f"written row not found in '{table}' to compensate")
        for step in steps:
            op = step[0]
            if op == 'vrm':
                key, row = find(step[1])
                if eng is not None:
                    eng.rid_remove(table, key)
                else:
                    cs.undo_insert(table, [key], sync=False)
                self._repair_tally(groups, row, -1)
            elif op == 'vput':
                key, row = find(step[2])
                if eng is not None:
                    eng.rid_put(table, key, self._copy_row(step[1]))
                else:
                    cs.restore_rows(table, [(key, self._copy_row(step[1]))], sync=False)
                self._repair_tally(groups, row, -1)
                self._repair_tally(groups, step[1], 1)
            else:  # vadd
                if eng is not None:
                    eng.rid_put(table, rid_mod.new_rid(), self._copy_row(step[1]))
                else:
                    cs.insert(table, self._copy_row(step[1]), sync=False)
                self._repair_tally(groups, step[1], 1)
        if cs is not None:
            cs.sync_log(table)
        return groups

    def _value_candidates(self, eng: Any, table: str,
                          steps: List[tuple]) -> Optional[Dict[int, list]]:
        """IFR-STORAGE-RID: ``{id(image): [(rid, row copy), ...]}`` for every
        step image, from ``eng.rid_candidates`` on one hashable, NaN-free
        column of the image; None (full walk) if any image cannot be served.
        Every row ``==``-equal to an image shares that column value, so the
        union holds every row a full walk would tally or find.

        IFR-TESTS-F1 decision: a None value is NOT a fallback trigger; None
        is hashable and every row ``==``-equal to the image holds None in
        that column (a row lacking the key is not ``==`` to the image), so
        the engine's None bucket is queried like any other value."""
        rc = getattr(eng, 'rid_candidates', None)
        if rc is None:
            return None
        out: Dict[int, list] = {}
        memo: Dict[tuple, list] = {}
        for step in steps:
            for img in step[1:]:
                if id(img) in out:
                    continue
                if self._has_nan(img):
                    return None
                col = None
                for k, v in img.items():
                    if k.startswith('__') and k.endswith('__'):
                        continue
                    try:
                        hash(v)
                    except TypeError:
                        continue
                    col = k
                    break
                if col is None:
                    return None
                v = img[col]
                mk = (col, type(v), v)
                lst = memo.get(mk)
                if lst is None:
                    lst = rc(table, col, v)
                    if lst is None:
                        return None
                    memo[mk] = lst
                out[id(img)] = lst
        return out

    @staticmethod
    def _visible(row: Dict[str, Any]) -> Dict[str, Any]:
        return {k: v for k, v in row.items() if not (k.startswith('__') and k.endswith('__'))}

    def _repair_key(self, row: Dict[str, Any]) -> Any:
        """Type-exact hashable key of a row's visible fields: ``{v: 1}``,
        ``{v: True}`` and ``{v: 1.0}`` get different keys (they are ``==``-equal,
        so they share one :meth:`_repair_loose` group)."""
        def tk(v: Any) -> Any:
            if isinstance(v, dict):
                return ('dict', tuple(sorted(((repr(k), tk(x)) for k, x in v.items()),
                                             key=lambda p: p[0])))
            if isinstance(v, (list, tuple)):
                return (type(v).__name__, tuple(tk(x) for x in v))
            if isinstance(v, float):  # repr tells -0.0 from 0.0 (they are ==)
                return (type(v).__module__, type(v).__qualname__, 'f', repr(v))
            try:
                hash(v)
                return (type(v).__module__, type(v).__qualname__, v)
            except TypeError:
                return (type(v).__module__, type(v).__qualname__, repr(v))
        return tuple(sorted((k, tk(v)) for k, v in self._visible(row).items()))

    @classmethod
    def _has_nan(cls, v: Any) -> bool:
        """True if ``v`` holds a float NaN anywhere (dict values, lists, tuples)."""
        if isinstance(v, float):
            return v != v
        if isinstance(v, dict):
            return any(cls._has_nan(x) for x in v.values())
        if isinstance(v, (list, tuple)):
            return any(cls._has_nan(x) for x in v)
        return False

    def _repair_loose(self, row: Dict[str, Any]) -> Any:
        """``==``-equal hashable key of a row's visible fields (the grouping an
        index delete uses), or None if a value is unhashable."""
        k = tuple(sorted(self._visible(row).items()))
        try:
            hash(k)
            return k
        except TypeError:
            return None

    @staticmethod
    def _repair_groups() -> Dict[str, Any]:
        """Empty repair groups: one per ``==``-class of written images, each
        ``[representative, {exact_key: [stored_row, n]}]``."""
        return {'by': {}, 'unh': [], 'all': []}

    def _repair_group(self, groups: Dict[str, Any], row: Dict[str, Any],
                      create: bool = False) -> Optional[list]:
        """The group ``row`` is ``==``-equal to (made if ``create``), or None."""
        lk = self._repair_loose(row)
        g = groups['by'].get(lk) if lk is not None else None
        if g is None:
            for cand in groups['unh']:
                if self._same_row(cand[0], row):
                    g = cand
                    break
        if g is None and lk is None:  # an unhashable row may equal a hashable rep
            for cand in groups['all']:
                if self._same_row(cand[0], row):
                    g = cand
                    break
        if g is None and create:
            g = [self._visible(row), {}]
            groups['all'].append(g)
            if lk is None:
                groups['unh'].append(g)
            else:
                groups['by'][lk] = g
        return g

    def _repair_tally(self, groups: Dict[str, Any], row: Dict[str, Any], d: int) -> None:
        """Add ``d`` stored copies of ``row`` (as stored) to its group, if any."""
        g = self._repair_group(groups, row)
        if g is not None:
            v = g[1].setdefault(self._repair_key(row), [self._visible(row), 0])
            v[1] += d

    def _repair_count(self, table: str, img: Dict[str, Any], groups: Dict[str, Any]) -> None:
        """Tally into ``img``'s group every stored row ``==``-equal to it (each
        as stored), found by a point lookup on one of its columns (indexed key
        columns first); scans only if none can answer."""
        storage, index = self._registry.storage, self._registry.index
        cols: List[str] = []
        if index:
            for meta in index.list_indexes(table):
                for c in meta.get('keys') or ():
                    if c in img and c not in cols:
                        cols.append(c)
        cols += [c for c in img if c not in cols
                 and not (c.startswith('__') and c.endswith('__'))]
        hits = None
        eq = getattr(storage, 'eq_lookup', None)
        if callable(eq):
            for c in cols:
                try:
                    hits = eq(table, c, img[c])
                except TypeError:  # unhashable value: try another column
                    hits = None
                if hits is not None:
                    break
        if hits is None:
            hits = self._registry.execution.select(
                table, {cols[0]: img[cols[0]]} if cols else None)
        self._repair_group(groups, img, create=True)
        for r in hits:
            if self._same_row(r, img):
                self._repair_tally(groups, r, 1)

    def _repair_indexes(self, table: str, groups: Dict[str, Any]) -> None:
        """Per-image index repair: drop every index entry ``==``-equal to the
        image, then add back each stored variant (exact by type, as stored) once
        per stored row holding it. Idempotent whatever side call failed part-way
        (hash / btree deletes remove every equal entry, so the counts must come
        from storage)."""
        index = self._registry.index
        for rep, variants in groups['all']:
            index.delete(table, rep)
            for row, n in variants.values():
                for _ in range(n):
                    index.insert(table, self._copy_row(row))

    def _compensate_write(self, table: str, steps: List[tuple]) -> None:
        """Undo one write's storage effect raw, then repair the table's indexes
        per written image (:meth:`_repair_indexes`; full rebuild only for column
        tables and bitmap indexes) and refresh its UNIQUE key sets (see
        :meth:`_side_or_compensate`)."""
        cs = eng = None
        index = self._registry.index
        metas = index.list_indexes(table) if index else []
        # Column-store tables and bitmap indexes (whose delete drops one equal
        # entry, not all) keep the full-rebuild fallback.
        full = any(st[0] in ('cs_rm', 'cs_put') for st in steps) \
            or self._cs_engine(table) is not None \
            or any(m.get('type') == 'bitmap' for m in metas)
        groups = self._repair_groups()
        vsteps = [st for st in steps if st[0] in ('vrm', 'vput', 'vadd')]
        if vsteps:
            groups = self._compensate_by_value(table, vsteps)
        rid_imgs: Dict[Any, Dict[str, Any]] = {}
        if not full and metas and any(st[0] in ('rm', 'put') for st in steps):
            eng = self._rid_engine(table)
            if eng is not None:
                for st in steps:  # images before the undo: what was written
                    if st[0] not in ('rm', 'put'):
                        continue
                    cur = eng.rid_get(table, st[1])
                    for img in ((cur,) if st[0] == 'rm' else (cur, st[2])):
                        if img is not None:
                            img = self._visible(img)
                            rid_imgs.setdefault(self._repair_key(img), img)
        for step in reversed(steps):
            op = step[0]
            if op in ('vrm', 'vput', 'vadd'):
                continue
            if op in ('cs_rm', 'cs_put'):
                cs = cs or self._cs_engine(table)
                if cs is None:
                    raise RuntimeError(f"table '{table}' has no column-store row ids")
                if op == 'cs_rm':
                    cs.undo_insert(table, [int(i) for i in step[1]], sync=False)
                else:
                    cs.restore_rows(table, [(int(r), self._copy_row(row))
                                            for r, row in step[1]], sync=False)
                continue
            eng = eng or self._rid_engine(table)
            if eng is None:
                raise RuntimeError(f"table '{table}' has no row ids to undo by")
            if op == 'rm':
                eng.rid_remove(table, step[1])
            else:
                eng.rid_put(table, step[1], self._copy_row(step[2]))
        if cs is not None:
            cs.sync_log(table)
        self._fk_cache_invalidate(table)
        if full:
            rows = [self._copy_row(r) for r in self._registry.execution.select(table, None)]
            for meta in metas:
                index.rebuild_index(table, meta['name'], [self._copy_row(r) for r in rows])
        elif metas:
            for img in rid_imgs.values():
                if self._repair_group(groups, img) is None:  # not counted yet
                    self._repair_count(table, img, groups)
            # NaN != NaN: index.delete (``r != record``) never removes a NaN
            # row's entries and the ==-grouping cannot match them, so a targeted
            # repair would add duplicates. Any NaN in an affected image or a
            # matched stored row (anywhere, recursively) takes the full rebuild.
            nan = any(self._has_nan(img) for img in rid_imgs.values()) or any(
                self._has_nan(rep) or any(self._has_nan(r) for r, _n in var.values())
                for rep, var in groups['all'])
            try:
                if nan:
                    raise ValueError("NaN in repaired rows: full rebuild")
                self._repair_indexes(table, groups)
            except Exception:  # noqa: BLE001 - NaN, or index.insert/delete itself
                # failing: rebuild_index does not go through them (a failure
                # here poisons).
                rows = [self._copy_row(r)
                        for r in self._registry.execution.select(table, None)]
                for meta in metas:
                    index.rebuild_index(table, meta['name'],
                                        [self._copy_row(r) for r in rows])
        constraints = self._registry.constraints
        uniques = getattr(constraints, 'uniques', None) if constraints else None
        if uniques is not None and hasattr(uniques, '_indexes'):
            with uniques._lock:
                keysets = uniques._indexes.get(table) or {}
                for ks in keysets.values():
                    ks.stale = True
                if keysets:
                    uniques._stale_tables.add(table)
            self._refresh_stale_uniques(table)
            with uniques._lock:
                enabled = uniques._constraints.get(table, {})
                left = [n for n, ks in (uniques._indexes.get(table) or {}).items()
                        if ks.stale and n in enabled and enabled[n].enabled]
            if left:
                raise RuntimeError(f"UNIQUE key sets {left} on '{table}' not rebuilt")

    def _apply_rid_step(self, step: tuple, sync: bool = True) -> None:
        """Apply one undo step raw (no constraint checks, triggers, feeds or
        replication), keeping indexes and constraint key sets in step."""
        op, table, rid, row = step
        if table not in self._registry.catalog.list_tables():
            return
        index, constraints = self._registry.index, self._registry.constraints
        if op == 'snap':
            self._restore_table_image(table, row)
            return
        if op in ('cs_rm', 'cs_put'):
            self._cs_undo(table, op, rid, sync=sync)
            return
        eng = self._rid_engine(table)
        if eng is None:
            raise RuntimeError(f"table '{table}' has no row ids to undo by")
        self._fk_cache_invalidate(table)  # rid writes bypass the storage wrappers
        cur = eng.rid_get(table, rid)
        if op == 'rm':
            if cur is None:
                return
            eng.rid_remove(table, rid)
            if index:
                index.delete(table, cur)
            if constraints:
                constraints.on_delete(table, cur)
        elif op == 'add' and cur is not None:
            return
        else:  # 'put', or 'add' of an absent rid
            eng.rid_put(table, rid, self._copy_row(row))
            if cur is not None:
                if index:
                    index.delete(table, cur)
                    index.insert(table, self._copy_row(row))
                if constraints:
                    constraints.on_update(table, cur, row)
            else:
                if index:
                    index.insert(table, self._copy_row(row))
                if constraints:
                    constraints.on_insert(table, row)

    def _restore_table_image(self, table: str, rows: List[Dict[str, Any]]) -> None:
        """Make ``table`` hold exactly ``rows`` (column / time-series undo; idempotent).

        O(n): only the value groups whose counts differ from the before-image
        are deleted and re-added (one batch write). Column tables keep no row
        identity, so rows with equal values are interchangeable here.
        """
        import json
        from collections import Counter
        index, constraints = self._registry.index, self._registry.constraints

        def key(r: Dict[str, Any]) -> Any:
            k = tuple(sorted(r.items()))
            try:
                hash(k)
                return k
            except TypeError:  # unhashable values (list/dict): canonical JSON
                return json.dumps(self._journal_enc(r), sort_keys=True, default=repr)
        current = [self._copy_row(r) for r in self._registry.execution.select(table, None)]
        have = Counter(key(r) for r in current)
        want_rows: Dict[str, Dict[str, Any]] = {}
        want: Counter = Counter()
        for r in rows:
            k = key(r)
            want[k] += 1
            want_rows.setdefault(k, r)
        diff = {k for k in set(have) | set(want) if have[k] != want[k]}
        if not diff:
            return
        removed = [r for r in current if key(r) in diff]
        self._registry.execution.delete(table, lambda r: key(r) in diff)
        for r in removed:
            if index:
                index.delete(table, r)
            if constraints:
                constraints.on_delete(table, r)
        added = [self._copy_row(want_rows[k]) for k in diff for _ in range(want[k])]
        if added:
            st = self._registry.storage
            if hasattr(st, 'insert_batch'):
                st.insert_batch(table, [self._copy_row(r) for r in added])
            else:
                for r in added:
                    self._registry.execution.insert(table, self._copy_row(r))
        for r in added:
            if index:
                index.insert(table, self._copy_row(r))
            if constraints:
                constraints.on_insert(table, r)

    def _init_rid_backfill(self, cfg: Dict[str, Any]) -> None:
        """One-time migration: give every row-store row a durable rid (flag file)."""
        import os
        flag = os.path.join(cfg.get('data_dir', './data'), '_rid_v1')
        if os.path.exists(flag):
            return
        for t in self._registry.catalog.list_tables():
            eng = self._rid_engine(t)
            if eng is not None and hasattr(eng, 'rid_backfill'):
                eng.rid_backfill(t)
        with open(flag, 'w') as f:
            f.write('1\n')
            f.flush()
            if self._journal_sync():
                os.fsync(f.fileno())
        self._journal_fsync_dir()

    def _stmt_scope(self, table: Optional[str], txn_id: Optional[str],
                    ctx: Any = None) -> "_StmtScope":
        """Make one top-level statement atomic, including the writes its triggers make.

        Nested statements (trigger bodies, per-row SQL writes) join the outer
        statement and inherit its transaction. If the top-level statement raises,
        its recorded writes are undone in reverse order and dropped from the txn
        undo log (so a later rollback does not undo them twice).

        The returned :class:`_StmtScope` yields (``__enter__``) the transaction id
        nested writes should use. PERF-LOOKUP-GAP (2): a slotted class, no generator.
        """
        return _StmtScope(self, table, txn_id, ctx)

    def _stmt_scope_enter(self, sc: "_StmtScope") -> Optional[str]:
        """:meth:`_stmt_scope` entry: open the statement, or join the outer one."""
        ctx = sc.ctx
        if ctx is None:
            ctx = sc.ctx = self._sql_ctx
        table, txn_id = sc.table, sc.txn_id
        depth = ctx.stmt_depth
        if depth > 0 or ctx.undo_depth > 0:  # nested, or _replaying_undo()
            ctx.stmt_depth = depth + 1
            sc.st = depth
            return txn_id or ctx.stmt_txn
        prev_undo = getattr(ctx, 'stmt_undo', None)
        prev_txn = getattr(ctx, 'stmt_txn', None)
        armed = ((table is not None and self._has_triggers(table))
                 or getattr(ctx, 'stmt_arm', False))
        mv_tok = None
        if self._mv is not None and not txn_id:
            # MVCC: an autocommit statement is one shadow writer (its rid writes
            # record before-images, invisible to snapshots until it ends).
            armed = True
            mv_tok = ctx.mv_tok = object()
        prev_j = ctx.stmt_j
        jst = None
        if not txn_id and getattr(self, '_journal_path', None) is not None:
            # TS-2-AUTOCOMMIT-JOURNAL: a multi-row autocommit statement is one
            # journalled internal stmt-<uuid> txn (opened lazily).
            eager = table is not None and (self._has_triggers(table)
                                           or self._fk_referenced(table))
            jst = {'id': None, 'pend': None, 'eager': eager, 'pre': {}, 'undo': None}
            armed = armed or eager
        stmt_undo = [] if armed else None
        if jst is not None:
            jst['undo'] = stmt_undo
        jmark = self._journal_mark(txn_id) if armed else None
        prev_feed = ctx.stmt_feed
        stmt_feed = [] if self._feeds_on else None
        ctx.stmt_depth, ctx.stmt_undo, ctx.stmt_txn = 1, stmt_undo, txn_id
        ctx.stmt_feed = stmt_feed
        ctx.stmt_j = jst
        sc.st = (prev_undo, prev_txn, mv_tok, prev_j, jst, stmt_undo, jmark,
                 prev_feed, stmt_feed)
        return txn_id

    def _stmt_scope_exit(self, sc: "_StmtScope", exc: Any) -> None:
        """:meth:`_stmt_scope` exit: finish the statement, or undo it on ``exc``
        (the caller re-raises ``exc``)."""
        ctx, st = sc.ctx, sc.st
        if st.__class__ is int:  # joined an outer statement
            ctx.stmt_depth = st
            return
        txn_id = sc.txn_id
        (prev_undo, prev_txn, mv_tok, prev_j, jst, stmt_undo, jmark,
         prev_feed, stmt_feed) = st
        try:
            if exc is None:
                try:
                    if jst is not None and jst['id'] is not None:
                        self._stmt_jcommit()
                except BaseException as e:
                    self._stmt_scope_fail(sc, e)
                    raise
                self._stmt_scope_ok(sc)
            else:
                self._stmt_scope_fail(sc, exc)
        finally:
            ctx.stmt_depth, ctx.stmt_undo, ctx.stmt_txn = 0, prev_undo, prev_txn
            ctx.stmt_feed = prev_feed
            ctx.stmt_j = prev_j
            if mv_tok is not None:
                ctx.mv_tok = None

    def _stmt_scope_fail(self, sc: "_StmtScope", exc: BaseException) -> None:
        """Undo a failed top-level statement (the caller re-raises ``exc``)."""
        ctx, txn_id = sc.ctx, sc.txn_id
        (prev_undo, prev_txn, mv_tok, prev_j, jst, stmt_undo, jmark,
         prev_feed, stmt_feed) = sc.st
        if jst is not None and stmt_undo is None:
            stmt_undo = jst['undo']  # armed lazily (_stmt_jarm)
        if jst is not None and jst.get('committing') and jst['id'] is not None \
                and getattr(exc, 'outcome_unknown', False):
            # Commit line state unknown (engine poisoned): never undo; reopen
            # recovery decides from the journal. Known gap: the statement's
            # feed/CDC events are discarded here even though reopen may find
            # it committed.
            stmt_undo = None
            jst['id'] = None
        ctx.stmt_feed = None
        if stmt_feed:
            self._feed_settle(stmt_feed)
            stmt_feed.clear()  # failed statement: publish nothing
        if stmt_undo:
            if txn_id:
                ids = {id(e) for e in stmt_undo}
                log = self._txn_undo_log().get(txn_id)
                if log:
                    log[:] = [e for e in log if id(e) not in ids]
            # Undo writes must not be logged again (txn or statement).
            ctx.stmt_undo, ctx.stmt_txn = None, None
            errors = []
            self._sql_ctx.undo_depth = getattr(self._sql_ctx, 'undo_depth', 0) + 1
            try:
                for entry in reversed(stmt_undo):
                    try:
                        self._apply_undo(entry)
                    except Exception as e:  # noqa: BLE001 - keep undoing, report below
                        errors.append(f"{entry[0]} on {entry[1]}: {e}")
            finally:
                self._sql_ctx.undo_depth -= 1
            if errors and hasattr(exc, 'add_note'):
                exc.add_note("Statement undo incomplete: " + "; ".join(errors))
            if errors:
                # ROLLBACK-POISON: poison, keep the lock (txn lock / leaked
                # autocommit X lock) and the MVCC writer, hold LSM poison.
                self._poison(RollbackIncompleteError(
                    "Statement undo incomplete: " + "; ".join(errors)))
                self._lsm_hold(e[1] for e in stmt_undo)
                if txn_id:
                    self._txn_undo_log().setdefault(txn_id, []).extend(stmt_undo)
                else:
                    ctx.undo_stuck = True
            if txn_id and jmark is not None and not errors:
                # Mirror the prune: recovery must not undo these entries again.
                self._journal_stmt_abort(txn_id, jmark)
            if jst is not None and jst['id'] is not None and not errors:
                # Undone live: the abort line stops recovery undoing it again.
                try:
                    self._stmt_jend(jst['id'], 'abort')
                except Exception as e:  # noqa: BLE001 - report the original
                    if hasattr(exc, 'add_note'):
                        exc.add_note(f"statement abort line failed: {e}")
            if mv_tok is not None and not errors:
                # Storage is back at the before-images. On a failed undo the
                # writer stays pending: snapshots keep the before-images.
                self._mv.abort(mv_tok)
        elif mv_tok is not None:
            self._mv.abort(mv_tok)

    def _stmt_scope_ok(self, sc: "_StmtScope") -> None:
        """Settle a successful top-level statement (MVCC commit, feed publish)."""
        ctx, txn_id = sc.ctx, sc.txn_id
        (prev_undo, prev_txn, mv_tok, prev_j, jst, stmt_undo, jmark,
         prev_feed, stmt_feed) = sc.st
        if mv_tok is not None:
            self._mv.commit(mv_tok)
        ctx.stmt_feed = prev_feed
        if stmt_feed:
            if txn_id:
                self.__dict__.setdefault('_txn_feed', {}).setdefault(
                    txn_id, []).extend(stmt_feed)
            elif getattr(ctx, 'defer_pub', None) is not None:
                ctx.defer_pub.extend(stmt_feed)  # published after the write gate
            else:
                self._publish(stmt_feed)  # no engine lock held here

    @staticmethod
    def _same_row(stored: Dict[str, Any], row: Dict[str, Any]) -> bool:
        """Compare user-visible fields, ignoring internal ``__x__`` columns."""
        def visible(r: Dict[str, Any]) -> Dict[str, Any]:
            return {k: v for k, v in r.items() if not (k.startswith('__') and k.endswith('__'))}
        return visible(stored) == visible(row)

    def _remove_one_row(self, table: str, row: Dict[str, Any]) -> None:
        """Delete exactly one stored row equal to ``row`` (legacy entries without
        a rid: engines that keep no row ids, e.g. column tables)."""
        matches = [r for r in self._select_nowait(table, None) if self._same_row(r, row)]
        if not matches:
            return
        pred = lambda r, row=row: self._same_row(r, row)  # noqa: E731
        # AUD30-UNSET-F3a: a refusal here would poison the engine, and a bound
        # principal's masked/RLS row view would make ``pred`` silently miss the
        # stored row; the undo restores a prior state, so it runs unbound.
        from services.data_plane.optional.security.context import bind_principal
        with _sec_pred_exempt(pred), bind_principal(None):
            self.delete(table, pred)
        for dup in matches[1:]:
            self.insert(table, self._copy_row(dup))

    def _apply_undo(self, entry: tuple, cs_pending: Optional[set] = None) -> None:
        """Apply one inverse operation: by storage rid when the entry has rids
        (same idempotent steps as crash recovery), else via the public API."""
        kind, table = entry[0], entry[1]
        if kind == 'snap':
            self._restore_table_image(table, entry[2])
            self._after_write(table)
            return
        rids = entry[3] if kind == 'insert' and len(entry) > 3 else (
            entry[4] if kind == 'update' and len(entry) > 4 else (
                entry[3] if kind == 'delete' and len(entry) > 3 else None))
        if isinstance(rids, tuple) and rids and rids[0] == 'cs':
            # Column store: ('cs', before-image ids, ids this write inserted).
            _, old_ids, new_ids = rids
            if new_ids:
                self._cs_undo(table, 'cs_rm', new_ids, sync=cs_pending is None)
            if old_ids:
                self._cs_undo(table, 'cs_put', list(zip(old_ids, entry[2])),
                              sync=cs_pending is None)
            if cs_pending is not None:
                cs_pending.add(table)
            self._after_write(table)
            return
        if rids is not None:
            if kind == 'insert':
                self._apply_rid_step(('rm', table, rids, None))
            elif kind == 'delete':
                for rid, row in zip(rids, entry[2]):
                    self._apply_rid_step(('add', table, rid, row))
            else:
                for rid, row in zip(rids, entry[2]):
                    self._apply_rid_step(('put', table, rid, row))
            self._after_write(table)
            return
        if kind == 'insert':
            self._remove_one_row(table, entry[2])
        elif kind == 'delete':
            for row in entry[2]:
                self.insert(table, self._copy_row(row))
        elif kind == 'update':
            old_rows, new_rows = entry[2], entry[3]
            for old, new in zip(old_rows, new_rows):
                self._remove_one_row(table, new)
                self.insert(table, self._copy_row(old))

    def execute(self, query: str):
        """Execute a query string (requires query service).

        Args:
            query: Query string

        Returns:
            Query results
        """
        if not self._registry.query:
            raise NotImplementedError("No query interface configured")
        return self._registry.query.execute(query)

    def get_stats(self) -> Dict[str, Any]:
        """Get database statistics.

        Returns:
            Statistics dictionary
        """
        stats = {
            'tables': self.list_tables(),  # internal tables hidden
            'active_transactions': 0,
        }

        if self._registry.txn:
            stats['active_transactions'] = self._registry.txn.active_transactions()
        # AUD5-1 round 3: counts only (details via admin-only engine_warnings()).
        stats['post_commit_errors'] = len(self.__dict__.get('post_commit_errors') or ())
        stats['constraint_load_errors'] = len(self.__dict__.get('constraint_load_errors') or ())
        stats['poisoned'] = self.__dict__.get('_poisoned') is not None

        return stats

    def engine_warnings(self) -> Dict[str, Any]:
        """Return engine-level warnings that never raised (admin-only when bound).

        ``post_commit_errors``: post-commit steps of an ALTER rewrite that failed
        after the commit point (logged, contained). ``constraint_load_errors``:
        persisted constraint definitions that failed to load or re-attach.
        ``poisoned``: the poison error text, or None.

        Returns:
            Dict with copies of both lists, their counts and the poison state.
        """
        self._sec_require_admin('engine_warnings')
        import copy
        pce = copy.deepcopy(list(self.__dict__.get('post_commit_errors') or ()))
        cle = copy.deepcopy(list(self.__dict__.get('constraint_load_errors') or ()))
        p = self.__dict__.get('_poisoned')
        return {'post_commit_errors': pce, 'post_commit_error_count': len(pce),
                'constraint_load_errors': cle, 'constraint_load_error_count': len(cle),
                'poisoned': None if p is None else repr(p)}

    # Phase 2: Query Interface Methods

    @property
    def _sql_ctx(self) -> Any:
        """Thread-local SQL context (the transaction SQL writes join)."""
        ctx = self.__dict__.get('_sql_ctx_local')
        if ctx is None:
            import threading

            class _SqlCtx(threading.local):
                # Class defaults keep per-thread reads cheap on the write hot path.
                txn_id = None
                stmt_depth = 0
                stmt_undo = None
                stmt_txn = None
                stmt_arm = False
                stmt_j = None  # TS-2-AUTOCOMMIT-JOURNAL statement journal state
                mv_tok = None  # MVCC shadow writer of this thread's autocommit statement
                stmt_frame = None
                stmt_feed = None
                internal_dml = 0
                undo_depth = 0
                gated = None   # per-thread dicts are created on first use
                vis = None     # SEC-META-B per-statement visibility cache
                wgated = None
                # PERF-LOOKUP-GAP: defaults equal to every getattr(ctx, name, default)
                # fallback, so hot-path reads never raise AttributeError internally.
                undo_stuck = False
                defer_pub = None
                cascade_depth = 0
                lock_wait_cap = None
                idle_depth = 0
                txn_pre = None
                txn_rollback = False
                cdc_auto = False
                qs_override = None

            ctx = self.__dict__['_sql_ctx_local'] = _SqlCtx()
        return ctx

    def execute_sql(self, query: str, params: Optional[Any] = None,
                    txn_id: Optional[str] = None,
                    timeout_s: Optional[float] = None) -> Any:
        """Execute SQL query.

        Args:
            query: SQL query string
            params: Values for ``?`` placeholders
            txn_id: Transaction the statement's writes join (undone on rollback)
            timeout_s: Optional cooperative statement deadline in seconds
                (finite, 0 < t <= 3600; SQL-TIMEOUT-b). It covers every path
                (SELECT, DML under the write gate, views, EXPLAIN, txn-bound).
                A timed-out statement raises ``SQLTimeoutError`` and writes
                nothing; inside an explicit txn only the statement is undone,
                the txn stays open and usable (normal statement-error semantics).

        Returns:
            Query results

        Example:
            results = db.execute_sql("SELECT * FROM users WHERE age > 25")
            results = db.execute_sql("SELECT * FROM users WHERE name = ?", ["O'Brien"])

        Raises:
            ValueError: more than one statement in ``query``, or a bad ``timeout_s``.
            SQLTimeoutError: the statement ran past ``timeout_s``.
        """
        if timeout_s is not None:
            return self._execute_sql_deadline(query, params, txn_id, timeout_s)
        self._sql_ctx.vis = None
        if isinstance(query, str) and query.lstrip()[:2] in ('--', '/*'):
            # AUD16-1-F1: leading comments carry no meaning; every head-based
            # dispatch below (DDL gate, txn control, meta, parser) sees the
            # statement itself.
            query = _sql_skip_leading_comments(query)
        if isinstance(query, str) and ';' in query:
            from services.data_plane.optional.query.sql_service import SQLQueryService
            if SQLQueryService._statement_count(query) > 1:
                # Before meta/EXPLAIN/DDL/view dispatch: a trailing statement must
                # never ride along (e.g. stored into a view body).
                raise ValueError("Multiple SQL statements are not supported in one call")
        if _SEC_CURRENT.get() is not None:
            self._sec_txn_owner(txn_id, 'execute_sql')
            head = query.lstrip().lstrip('(').split(None, 1)[:1]
            if head and head[0].upper() in self._SQL_DDL_HEADS:
                self._sec_require_role('ddl', 'SQL ' + head[0].upper())
        if self.__dict__.get('_sql_txn_key') is not None or sql_txn.is_txn_statement(query):
            if sql_txn.is_txn_statement(query):
                res = sql_txn.execute(self, query, txn_id)
                if res is not sql_txn.NOT_TXN:
                    return res
            if txn_id is None:
                txn_id = sql_txn.current_txn(self)
        meta = self._execute_meta_sql(query, txn_id)
        if meta is not None:
            return meta
        analytics = self._registry.analytics
        if not analytics or getattr(self._sql_ctx, 'stmt_depth', 0) > 0:
            return self._execute_sql_timed(query, params, txn_id)
        import time as _time
        t0 = _time.monotonic()
        res: Any = None
        err: Optional[str] = None
        try:
            res = self._execute_sql_timed(query, params, txn_id)
            return res
        except BaseException as e:
            err = type(e).__name__
            raise
        finally:
            self._record_sql_metrics(query, t0, res, err, txn_id)

    def _execute_sql_deadline(self, query: str, params: Optional[Any],
                              txn_id: Optional[str], timeout_s: Any) -> Any:
        """SQL-TIMEOUT-b: validate ``timeout_s`` and hold the SQL deadline
        (``sql_service._DEADLINE``, min with any enclosing one) for the whole call."""
        from services.network.protocol.messages import validate_timeout_s
        from services.data_plane.optional.query import sql_service as _sqs
        t = validate_timeout_s(timeout_s)
        cur = _sqs._DEADLINE.get()
        dl = _sqs._mono() + t
        if cur is not None:
            dl = min(cur, dl)
        tok = _sqs._DEADLINE.set(dl)
        try:
            # class method: an instance-level wrapper must not see a second call
            return DatabaseEngine.execute_sql(self, query, params, txn_id)
        finally:
            _sqs._DEADLINE.reset(tok)

    def _execute_sql_timed(self, query: str, params: Optional[Any],
                           txn_id: Optional[str]) -> Any:
        """Body of execute_sql below the meta-statement dispatch."""
        if not self._registry.query_sql:
            raise NotImplementedError("SQL query service not available")
        ctx = self._sql_ctx
        ctx.vis = None
        nested = getattr(ctx, 'stmt_depth', 0) > 0
        views = self._sql_view_refs(query) if self._registry.views else None
        if views:
            return self._execute_sql_with_views(query, params, txn_id, ctx, nested, views)
        if txn_id is None and not nested and self._registry.txn:
            head = query.lstrip().lstrip('(').lstrip()[:6].upper()
            if head == 'SELECT' or head.startswith('WITH'):
                if self._mv is not None and _SEC_CURRENT.get() is None:
                    tables = self._sql_read_tables(query)
                    if tables and self._mv_tables_ok(tables):
                        return self._mv_execute_sql(query, params, ctx, tables)
                # Read committed: statement shared locks on every table read, held
                # for the whole execution.
                with self._read_gate(self._sql_read_tables(query)):
                    return self._execute_sql_body(query, params, txn_id, ctx, nested)
        return self._execute_sql_body(query, params, txn_id, ctx, nested)

    def _mv_execute_sql(self, query: str, params: Optional[Any], ctx: Any,
                        tables: List[str]) -> Any:
        """Autocommit SQL SELECT on one snapshot over all its tables. With no live
        versions the statement runs on storage under the latches; otherwise each
        table with versions is supplied as its visible rows (private SQL service,
        as for views). No principal is bound here (RLS/masking keep the gated path)."""
        with self._mv_snapshot(tables) as ts:
            versioned = [t for t in tables if self._mv.has_versions(t)]
            if not versioned:
                return self._execute_sql_body(query, params, None, ctx, False)
            qs = self._registry.query_sql
            local = type(qs)(qs._storage, qs._catalog, qs._execution)
            for k, val in qs.__dict__.items():  # instance-level wiring
                if k not in local.__dict__:
                    setattr(local, k, val)
            for t in versioned:
                local._cte_cache[t.upper()] = self._copy_rows(t, self._mv_rows(t, ts))
            prev = getattr(ctx, 'qs_override', None)
            ctx.qs_override = local
            try:
                return self._execute_sql_body(query, params, None, ctx, False)
            finally:
                ctx.qs_override = prev

    def _sql_view_refs(self, query: str) -> List[str]:
        """Views a SQL text may read: identifier tokens matching a view name
        case-insensitively, minus names that are also tables (tables shadow views)."""
        try:
            names = self._registry.views.list_views()
        except Exception:  # noqa: BLE001 - no views service state
            return []
        if not names:
            return []
        import re
        tokens = {t.lower() for t in re.findall(r'[A-Za-z_]\w*', query)}
        hits = [v for v in names if v.lower() in tokens]
        if hits and _SEC_CURRENT.get() is not None and self._sec_principal() is not None:
            hits = [v for v in hits if self.security_view_visible(v)]  # else: missing
        if not hits:
            return []
        tables = {t.lower() for t in self._list_tables_raw()}
        return sorted(v for v in hits if v.lower() not in tables)

    def _execute_sql_with_views(self, query: str, params: Optional[Any],
                                txn_id: Optional[str], ctx: Any, nested: bool,
                                views: List[str]) -> Any:
        """Run SQL that reads views: each view is evaluated through
        :meth:`view_query` (read gate, RLS/masking as the bound principal, txn
        visibility, MANUAL snapshots) and supplied to a private SQL service as a
        named relation. DML targeting a view is refused."""
        import re
        m = re.match(r'\s*(?:INSERT(?:\s+OR\s+\w+)?\s+INTO|UPSERT\s+INTO|REPLACE\s+INTO|'
                     r'MERGE\s+INTO|UPDATE|DELETE\s+FROM|TRUNCATE(?:\s+TABLE)?)\s+'
                     r'["`\[]?([A-Za-z_]\w*)', query, re.IGNORECASE)
        if m and m.group(1).lower() in {v.lower() for v in views}:
            raise ValueError(f"cannot modify view '{m.group(1)}'")
        head = query.lstrip().lstrip('(').lstrip()[:6].upper()
        is_read = head == 'SELECT' or head.startswith('WITH')
        gate_tables: set = set(self._sql_read_tables(query))
        for v in views:
            gate_tables.update(self._view_tables(v))
        gate = (self._read_gate(sorted(gate_tables))
                if txn_id is None and not nested and is_read and self._registry.txn
                else contextlib.nullcontext())
        with gate:
            rels = {v: self.view_query(v, txn_id=txn_id) for v in views}
            qs = self._registry.query_sql
            local = type(qs)(qs._storage, qs._catalog, qs._execution)
            for k, val in qs.__dict__.items():  # instance-level wiring (e.g. masks)
                if k not in local.__dict__:
                    setattr(local, k, val)
            for v, rows in rels.items():
                local._cte_cache[v.upper()] = [dict(r) for r in rows]
            prev = getattr(ctx, 'qs_override', None)
            ctx.qs_override = local
            try:
                return self._execute_sql_body(query, params, txn_id, ctx, nested)
            finally:
                ctx.qs_override = prev

    _SQL_DML_TARGET = None

    def _sql_dml_gate(self, query: str, txn_id: Optional[str]):
        """Autocommit SQL INSERT/UPDATE/DELETE/UPSERT/MERGE: :meth:`write_gate` on
        the target table for the whole statement, feed publish deferred until the
        X lock is released. No-op inside a transaction or for other statements."""
        if txn_id is not None or not self._registry.txn:
            return contextlib.nullcontext()
        import re
        rx = DatabaseEngine._SQL_DML_TARGET
        if rx is None:
            rx = DatabaseEngine._SQL_DML_TARGET = re.compile(
                r'\s*(?:INSERT(?:\s+OR\s+\w+)?\s+INTO|UPSERT\s+INTO|REPLACE\s+INTO|'
                r'MERGE\s+INTO|UPDATE|DELETE\s+FROM)\s+["`\[]?([A-Za-z_]\w*)', re.IGNORECASE)
        m = rx.match(query)
        if not m:
            return contextlib.nullcontext()
        table = m.group(1)
        try:
            if not self._registry.storage.table_exists(table):
                return contextlib.nullcontext()
        except Exception:  # noqa: BLE001 - unknown table: the SQL layer reports it
            return contextlib.nullcontext()
        return self._sql_gate_then_publish(table)

    @contextlib.contextmanager
    def _sql_gate_then_publish(self, table: str):
        """Like :meth:`_gate_then_publish` but through the public :meth:`write_gate`."""
        ctx = self._sql_ctx
        if getattr(ctx, 'defer_pub', None) is not None:
            with self.write_gate((table,)):
                yield
            return
        ctx.defer_pub = held = []
        try:
            with self.write_gate((table,)):
                yield
        finally:
            ctx.defer_pub = None
        if held:
            self._publish(held)

    def _sql_result_columns(self, query: str, params: Optional[Any] = None) -> List[str]:
        """Output column names of a SQL SELECT, also for an empty result
        (NETC-6-F1; ``execute_sql`` keeps returning a bare list).

        No data is read: every table the query names is supplied as one
        all-NULL row of the columns visible to the bound principal (hidden
        == missing, as in a non-empty result) to a private SQL service, which
        runs the statement without its row filters. Returns [] when the
        names cannot be derived (non-SELECT, views, schemaless tables,
        evaluation errors, or any user code: UDFs and non-built-in functions
        are refused, never run, and storage writes are refused).
        Private: used only by the network handler.
        """
        qs = self._registry.query_sql
        if not qs or not isinstance(query, str):
            return []
        if query.lstrip()[:2] in ('--', '/*'):
            query = _sql_skip_leading_comments(query)
        head = query.lstrip().lstrip('(').lstrip()[:6].upper()
        if not (head == 'SELECT' or head.startswith('WITH')):
            return []
        if self._registry.views and self._sql_view_refs(query):
            return []
        bound = self._sec_principal() is not None
        local = type(qs)(qs._storage, qs._catalog, qs._execution)
        for k, val in qs.__dict__.items():  # instance-level wiring
            if k not in local.__dict__:
                setattr(local, k, val)
        local._cte_cache = {}
        local._execution = _PhantomNoWrites(local._execution)
        for t in self._sql_read_tables(query):
            try:
                cols = (self.security_visible_columns_for(t) if bound
                        else list(self._registry.catalog.get_schema(t).keys()))
            except Exception:  # noqa: BLE001 - unknown table: leave it out
                cols = None
            if cols is None:
                continue  # unreadable: the statement itself treats it as missing
            local._cte_cache[t.upper()] = [dict.fromkeys(cols)]
        return local.result_columns(query, params)

    def _sql_read_tables(self, query: str) -> List[str]:
        """Existing tables a SQL text may read: every identifier token matched
        case-insensitively against the catalog (covers quoted names, subqueries,
        UNION and CTE bodies; over-locking a shared lock is harmless)."""
        import re
        tokens = {t.lower() for t in re.findall(r'[A-Za-z_]\w*', query)}
        try:
            tables = self._list_tables_raw()
        except Exception:
            tables = self._tables_in_sql(query)
        return sorted(t for t in tables if t.lower() in tokens)

    def _execute_sql_body(self, query: str, params: Optional[Any], txn_id: Optional[str],
                          ctx: Any, nested: bool) -> Any:
        """Run a non-meta SQL statement (see :meth:`execute_sql`)."""
        # Trigger/procedure bodies call execute_sql without a txn_id: they join
        # the enclosing statement's transaction.
        prev = getattr(ctx, 'txn_id', None)
        ctx.txn_id = txn_id if txn_id is not None else (
            getattr(ctx, 'stmt_txn', None) if nested else None)
        prev_arm = getattr(ctx, 'stmt_arm', False)
        qs = getattr(ctx, 'qs_override', None) or self._registry.query_sql
        ctx.qs_override = None  # nested statements (triggers) use the shared service
        try:
            if nested:
                with self._stmt_frame(True):
                    if params is not None:
                        return qs.execute(query, params)
                    return qs.execute(query)
            # Top level: a multi-row statement is atomic. Autocommit DML holds the
            # public write_gate on its target table for the whole statement (taken
            # outside the statement scope, so a failed statement undoes under it).
            ctx.stmt_arm = True
            with self._sql_dml_gate(query, txn_id), \
                    self._stmt_scope(None, txn_id), self._stmt_frame(True):
                if params is not None:
                    return qs.execute(query, params)
                return qs.execute(query)
        finally:
            ctx.txn_id = prev
            ctx.stmt_arm = prev_arm

    def execute_json(self, query: Union[str, Dict[str, Any]]) -> Any:
        """Execute JSON query (MongoDB-style).

        Args:
            query: JSON query string or dict. Accepts both:
              - Explicit: {"operation": "find", "collection": "users", "filter": {...}}
              - Shorthand: {"<op>": "users", ...} for op in find, insert,
                update, delete, count, aggregate (e.g. {"count": "users",
                "filter": {...}}, {"aggregate": "users", "pipeline": [...]});
                the shorthand is rewritten to the explicit form and passed
                to the JSON service unchanged.

        Returns:
            Query results (``count`` returns an int, ``aggregate`` a list)
        """
        import json as _json
        if isinstance(query, str):
            try:
                query = _json.loads(query)
            except Exception:
                pass
        if isinstance(query, dict):
            # Normalise shorthand format {"find": "tbl", ...} → {"operation": "find", "collection": "tbl", ...}
            _ops = ('find', 'insert', 'update', 'delete', 'count', 'aggregate')
            if 'operation' not in query:
                for _op in _ops:
                    if _op in query:
                        _normalised = dict(query)
                        _normalised['operation'] = _op
                        _normalised.setdefault('collection', _normalised.pop(_op))
                        query = _normalised
                        break
            query = _json.dumps(query)
        if not self._registry.query_json:
            raise NotImplementedError("JSON query service not available")
        if _SEC_CURRENT.get() is not None and self._sec_principal() is not None:
            # The JSON service reads/writes storage directly: restricted tables fail closed.
            import json as _j
            try:
                coll = _j.loads(query).get('collection') if isinstance(query, str) else None
            except Exception:  # noqa: BLE001
                coll = None
            self._sec_require_unrestricted(coll or '*', 'JSON query')
            return self._json_execute_bound(query, coll)
        return self._registry.query_json.execute(query)

    @staticmethod
    def _json_filter_fields(flt: Any) -> List[str]:
        """Field names of a JSON filter, through ``$and``/``$or``/``$nor``/``$not``."""
        out: List[str] = []
        stack = [flt]
        while stack:
            f = stack.pop()
            if isinstance(f, list):
                stack.extend(f)
            elif isinstance(f, dict):
                for k, v in f.items():
                    if isinstance(k, str) and k.startswith('$'):
                        stack.append(v)
                    else:
                        out.append(k)
        return out

    def _json_execute_bound(self, query: str, coll: Optional[str]) -> Any:
        """AUD30-UNSET-F2: run a JSON query for a bound principal under column policy.

        Hidden columns are unknown (writes naming them raise, reads drop them,
        filters cannot match them); masked columns read and filter as the mask,
        exactly like SQL. Writes go through ``_FacadeWriteExecution``.
        """
        p = self._sec_principal()
        qj = self._registry.query_json
        try:
            q = json.loads(query)
        except Exception:  # noqa: BLE001
            return qj.execute(query)
        if not isinstance(q, dict):
            return qj.execute(query)
        ctx = self._sql_ctx
        ctx.vis = None
        try:
            hidden = self._sql_vis(coll, p)
            if hidden is None:
                self._sec_unknown_table(coll, p)
            hidden = hidden or frozenset()
            keys: List[Any] = []
            if q.get('operation') == 'insert' and isinstance(q.get('document'), dict):
                keys += list(q['document'].keys())
            upd = q.get('update')
            if isinstance(upd, dict):
                for op in ('$set', '$unset', '$inc'):
                    spec = upd.get(op)
                    if isinstance(spec, dict):
                        keys += list(spec.keys())
            for k in keys:
                if k in hidden:
                    raise ValueError(f"Unknown column: {k}")
            if q.get('operation') in ('update', 'delete'):
                self._sec_refuse_masked_refs(coll, self._json_filter_fields(q.get('filter')))
            svc = copy.copy(qj)  # per call: never mutate the shared service
            svc._execution = _FacadeWriteExecution(self, qj._execution)
            rw = getattr(qj, '_rewrite_rows', None)
            if rw is not None:
                def _view(r: Dict[str, Any]) -> Optional[Dict[str, Any]]:
                    got = self._sec_fetch(coll, None, lambda _q: [dict(r)], p, hidden)
                    return got[0] if got else None

                def _rw(t: str, pred: Any, fn: Any) -> Any:
                    def _p(r: Dict[str, Any]) -> bool:
                        v = _view(r)
                        return v is not None and (pred is None or pred(v))
                    return rw(t, _p, fn)
                svc._rewrite_rows = _rw
            return svc.execute(query)
        finally:
            ctx.vis = None

    @contextlib.contextmanager
    def batch(self):
        """Group commit (BATCH-FSYNC, opt-in): ``with db.batch(): ...``.

        Row-storage WAL / data-file fsyncs (file, lsm, btree) are deferred
        and issued once when the outermost batch exits; nesting is allowed.
        Deferral is scoped to the calling thread (TS-2-F1): commits made by
        other threads (or sessions on other threads) meanwhile fsync exactly
        as by default.
        Writes are visible immediately; on a process crash (SIGKILL) nothing
        is lost (the OS still holds the pages), but on power loss / kernel
        crash any write acknowledged inside a batch that has not exited may
        be lost. Exit waits for the fsyncs and raises OSError if one fails.
        Engine side files (txn journal, catalogs, AUTOINCREMENT high-water
        mark, ...) keep their own syncing. Memory storage: no-op.
        """
        st = getattr(self._registry, 'storage', None)
        begin = getattr(st, 'begin_batch', None)
        if not callable(begin):
            yield self
            return
        begin()
        try:
            yield self
        finally:
            st.end_batch()

    def kv_get(self, key: str) -> Optional[Any]:
        """Get value from key-value store.

        Args:
            key: Key to lookup

        Returns:
            Value if found, None otherwise
        """
        if not self._registry.query_kv:
            raise NotImplementedError("KV service not available")
        if _SEC_CURRENT.get() is not None and self._sec_kv_restricted():
            rows = self.select(self._KV_TABLE, {'key': key})
            if not rows:
                return None
        with self._internal_dml():  # AUD30F-1: KV may touch kv_store__ttl
            return self._registry.query_kv.get(key)

    def kv_put(self, key: str, value: Any, ttl: Optional[float] = None) -> bool:
        """Put key-value pair.

        Args:
            key: Key
            value: Value
            ttl: Seconds until expiry (None = never; a put without ttl clears an old TTL)

        Returns:
            True if successful
        """
        if not self._registry.query_kv:
            raise NotImplementedError("KV service not available")
        if _SEC_CURRENT.get() is not None and self._sec_kv_restricted():
            old = self._sec_kv_rows(key)
            new = {'key': key, 'value': value}
            if old and not self.select(self._KV_TABLE, {'key': key}):
                # AUD30F-5: the key exists but RLS hides it. Never fall through
                # to the service (it would overwrite the hidden row); refuse
                # exactly like a policy-refused new-key insert (same type and
                # message, after the same INSERT checks). Residual leak, as
                # with a UNIQUE key: a principal whose new-key inserts are
                # allowed can still infer that the refused key exists.
                self._sec_check_write(self._KV_TABLE, 'INSERT', None, new)
                self._sec_gate._deny(self._KV_TABLE, 'INSERT', self._sec_principal(),
                                     "row-level security policy")
            if old:
                self._sec_check_write(self._KV_TABLE, 'UPDATE', old[0], {**old[0], **new})
            else:
                self._sec_check_write(self._KV_TABLE, 'INSERT', None, new)
        with self._internal_dml():  # AUD30F-1: KV may touch kv_store__ttl
            return self._registry.query_kv.put(key, value, ttl=ttl)

    def kv_expire(self, key: str, ttl: Optional[float]) -> bool:
        """Set (seconds from now) or clear (None) a key's TTL. False if the key is missing."""
        if not self._registry.query_kv:
            raise NotImplementedError("KV service not available")
        if _SEC_CURRENT.get() is not None and self._sec_kv_restricted():
            olds = self._sec_kv_rows(key)
            if olds and not self.select(self._KV_TABLE, {'key': key}):
                return False  # AUD30F-5: hidden == missing
            for old in olds:
                self._sec_check_write(self._KV_TABLE, 'UPDATE', old, old)
        with self._internal_dml():  # AUD30F-1: KV may touch kv_store__ttl
            return self._registry.query_kv.expire(key, ttl)

    def kv_ttl(self, key: str) -> Optional[float]:
        """Seconds until expiry; None if no TTL; -2.0 if the key doesn't exist.

        AUD30-1: under a bound principal on a restricted kv_store, a key the
        principal cannot see answers -2.0 (hidden == missing).
        """
        if not self._registry.query_kv:
            raise NotImplementedError("KV service not available")
        if _SEC_CURRENT.get() is not None and self._sec_kv_restricted():
            if not self.select(self._KV_TABLE, {'key': key}):
                return -2.0
        with self._internal_dml():  # AUD30F-1: KV may touch kv_store__ttl
            return self._registry.query_kv.ttl(key)

    def kv_purge_expired(self) -> int:
        """Delete all expired keys now (also done lazily on read). Returns count removed.

        AUD30-1: the purge spans the whole kv_store, so when a principal is
        bound it needs an admin (RLS-bypass) role; anyone else is denied
        (fail closed) rather than given a visibility-filtered purge.
        """
        if not self._registry.query_kv:
            raise NotImplementedError("KV service not available")
        self._sec_require_admin('kv_purge_expired')
        with self._internal_dml():  # AUD30F-1: KV may touch kv_store__ttl
            return self._registry.query_kv.purge_expired()

    def kv_delete(self, key: str) -> bool:
        """Delete key from key-value store.

        Args:
            key: Key to delete

        Returns:
            True if deleted, False if not found
        """
        if not self._registry.query_kv:
            raise NotImplementedError("KV service not available")
        if _SEC_CURRENT.get() is not None and self._sec_kv_restricted():
            olds = self._sec_kv_rows(key)
            if olds and not self.select(self._KV_TABLE, {'key': key}):
                return False  # AUD30F-5: hidden == missing
            for old in olds:
                self._sec_check_write(self._KV_TABLE, 'DELETE', old, None)
        with self._internal_dml():  # AUD30F-1: KV may touch kv_store__ttl
            return self._registry.query_kv.delete(key)

    def kv_exists(self, key: str) -> bool:
        """Check if key exists.

        Args:
            key: Key to check

        Returns:
            True if exists
        """
        if not self._registry.query_kv:
            raise NotImplementedError("KV service not available")
        if _SEC_CURRENT.get() is not None and self._sec_kv_restricted():
            if not self.select(self._KV_TABLE, {'key': key}):
                return False
        with self._internal_dml():  # AUD30F-1: KV may touch kv_store__ttl
            return self._registry.query_kv.exists(key)

    def kv_keys(self, pattern: str = '*') -> List[str]:
        """Get all keys matching pattern.

        Args:
            pattern: Pattern (* for all, prefix* for prefix match)

        Returns:
            List of matching keys
        """
        if not self._registry.query_kv:
            raise NotImplementedError("KV service not available")
        with self._internal_dml():  # AUD30F-1
            keys = self._registry.query_kv.keys(pattern)
        if _SEC_CURRENT.get() is not None and self._sec_kv_restricted():
            visible = {r.get('key') for r in self.select(self._KV_TABLE)}
            keys = [k for k in keys if k in visible]
        return keys

    def kv_scan(self, prefix: Optional[str] = None, limit: Optional[int] = None,
                after: Optional[str] = None) -> Dict[str, Any]:
        """Sorted, paged key listing (AUD30-7).

        Args:
            prefix: Only keys starting with this str (None = all keys)
            limit: Max keys per page (None = the service maximum)
            after: Cursor; only keys strictly greater than this key

        Returns:
            ``{'keys': [...sorted...], 'next': cursor-or-None}``; pass ``next``
            back as ``after`` for the following page. Expired keys are never
            returned. A bound principal on a restricted kv_store sees only the
            keys it can select; pages are filled from visible keys, and the
            cursor is always a visible key (it may lead to an empty last page).

        Raises:
            ValueError: bad prefix/after/limit.
        """
        if not self._registry.query_kv:
            raise NotImplementedError("KV service not available")
        kv = self._registry.query_kv
        if not (_SEC_CURRENT.get() is not None and self._sec_kv_restricted()):
            with self._internal_dml():  # AUD30F-1: KV may touch kv_store__ttl
                return kv.scan(prefix=prefix, limit=limit, after=after)
        with self._internal_dml():  # AUD30F-1
            first = kv.scan(prefix=prefix, limit=limit, after=after)  # validates args
        want = limit if limit is not None else kv.MAX_SCAN_LIMIT
        visible = {r.get('key') for r in self.select(self._KV_TABLE)}
        out: List[str] = []
        page = first
        while True:
            keys = page['keys']
            for i, k in enumerate(keys):
                if k in visible:
                    out.append(k)
                    if len(out) == want:
                        more = i + 1 < len(keys) or page['next'] is not None
                        return {'keys': out, 'next': k if more else None}
            if page['next'] is None:
                return {'keys': out, 'next': None}
            with self._internal_dml():  # AUD30F-1
                page = kv.scan(prefix=prefix, limit=want, after=page['next'])

    # Phase 3: Recovery and Persistence Methods

    def recover_from_wal(self) -> Dict[str, Any]:
        """Recover database from write-ahead log after crash.

        On file storage the WAL is replayed through the storage's LSN-gated
        replay under every table's write gate; the WAL is checkpointed (dropped)
        only when every entry replayed without error, otherwise it is kept so
        the replay can be retried (AUD29-5).

        Returns:
            ``{'operations_replayed': int, 'tables_recovered': [table, ...],
            'errors': ["<table>: <ExcType>", ...], 'success': bool}``
            (``success`` is True iff ``errors`` is empty).

        Raises:
            NotImplementedError: the recovery service is not enabled.
            ValueError: the storage has no WAL (memory, lsm, btree, column
                storages; lsm replays its own memtable WAL on open).
        """
        if not self._registry.recovery:
            raise NotImplementedError("Recovery service not available")

        storage = self._registry.storage
        # File storage: replay the WAL through the storage's own LSN-gated replay
        # (entries already reflected in the data files are skipped, so deleted rows
        # are not resurrected), then checkpoint. Runs under every table's write gate
        # so no writer appends to the WAL meanwhile.
        if hasattr(storage, 'checkpoint_wal'):
            fs = getattr(storage, '_default', storage)
            tables = sorted(self._list_tables_raw())
            with self._write_gate(tuple(tables)):
                replay = getattr(fs, '_auto_wal_replay', None)
                n = replay() if replay is not None else 0
                errors = list(getattr(fs, '_last_replay_errors', None) or [])
                recovered = list(getattr(fs, '_last_replay_tables', None) or [])
                if not errors:
                    storage.checkpoint_wal()
            return {'operations_replayed': int(n or 0),
                    'tables_recovered': recovered,
                    'errors': errors, 'success': not errors}

        # Get WAL path from storage
        if hasattr(self._registry.storage, '_wal_dir'):
            wal_path = self._registry.storage._wal_dir / "wal.log"
            operations = self._registry.recovery.replay_wal(str(wal_path))
            return self._registry.recovery.get_recovery_stats()
        else:
            raise ValueError("Storage does not support WAL")

    def checkpoint(self) -> None:
        """Checkpoint the write-ahead log."""
        if hasattr(self._registry.storage, 'checkpoint_wal'):
            with self._trusted():
                self._registry.storage.checkpoint_wal()
        else:
            raise NotImplementedError("Storage does not support WAL checkpointing")

    def start_compaction(self) -> None:
        """Start background compaction."""
        if not self._registry.compaction:
            raise NotImplementedError("Compaction service not available")
        self._registry.compaction.start()

    def stop_compaction(self) -> None:
        """Stop background compaction."""
        if not self._registry.compaction:
            raise NotImplementedError("Compaction service not available")
        self._registry.compaction.stop()

    def compact_table(self, table_name: str = None) -> Dict[str, Any]:
        """Force compaction of a table or all tables.

        Args:
            table_name: Table name (None for all tables)

        Returns:
            Compaction results: ``{'tables_compacted': [...], 'skipped': [...]}``
            (only tables on the file row engine are rewritten; other engines are
            ignored). ``skipped`` lists tables that stayed busy (lock timeout).

        Raises:
            KeyError: ``table_name`` does not exist.
            LockTimeoutError / DeadlockError: ``table_name`` was given and its
                exclusive lock was not granted within ``LOCK_TIMEOUT`` (an open
                transaction holding the table, or steady writers).

        Works without ``enable_compaction``: each table is rewritten by the file
        storage (row ids preserved) under the table's exclusive statement lock,
        waiting at most ``LOCK_TIMEOUT`` seconds for open writers; uncommitted
        rows are never compacted away. With ``table_name=None`` a busy table is
        skipped and reported instead of aborting the loop.
        """
        if table_name is not None and not self.table_exists(table_name):
            raise KeyError(f"Unknown table: {table_name}")
        storage = self._registry.storage
        fs = getattr(storage, '_default', storage)
        known = getattr(fs, '_tables', None)
        if not hasattr(fs, 'compact') or not isinstance(known, dict):
            return {'tables_compacted': []}
        names = [table_name] if table_name is not None else [
            t for t in list(known) if not is_internal_table(t)]
        done: List[str] = []
        skipped: List[str] = []
        for t in names:
            if t not in known:
                continue
            try:
                with self._write_gate((t,)), self._table_lock(t):
                    if self._registry.compaction:
                        self._registry.compaction.force_compact(t)
                    else:
                        fs.compact(t)
            except (LockTimeoutError, DeadlockError):
                if table_name is not None:
                    raise
                skipped.append(t)
                continue
            done.append(t)
        return {'tables_compacted': done, 'skipped': skipped}

    def get_compaction_stats(self) -> Dict[str, Any]:
        """Get compaction statistics.

        Returns:
            Compaction statistics
        """
        if not self._registry.compaction:
            raise NotImplementedError("Compaction service not available")
        return self._registry.compaction.get_stats()

    # AUD29-1/2/3: the *_with_undo family is a set of thin aliases of the normal
    # transaction path (durable journal, CDC, feeds, index-consistent undo).
    # The standalone InMemoryUndoLogService is no longer fed by the facade.

    def begin_transaction_with_undo(self, isolation_level: IsolationLevel = IsolationLevel.READ_COMMITTED) -> str:
        """Begin a transaction (alias of :meth:`begin_transaction`).

        Args:
            isolation_level: Transaction isolation level

        Returns:
            Transaction ID
        """
        return self.begin_transaction(isolation_level)

    def rollback_with_undo(self, txn_id: str) -> Dict[str, Any]:
        """Roll back a transaction (alias of :meth:`rollback_transaction`).

        Args:
            txn_id: Transaction ID

        Returns:
            ``{'txn_id': txn_id, 'operations_undone': n}`` where ``n`` is the
            number of undo entries the transaction had recorded: one per
            statement, not per row (a 3-row UPDATE counts as 1).
        """
        entries = self._txn_undo_log().get(txn_id) or ()
        n = len(entries)
        self.rollback_transaction(txn_id)
        return {'txn_id': txn_id, 'operations_undone': n}

    def commit_with_undo(self, txn_id: str) -> None:
        """Commit a transaction (alias of :meth:`commit_transaction`).

        Args:
            txn_id: Transaction ID
        """
        self.commit_transaction(txn_id)

    def insert_with_undo(self, table: str, data: Dict[str, Any], txn_id: str) -> None:
        """Insert inside a transaction (alias of ``insert(txn_id=)``).

        Args:
            table: Table name
            data: Record data
            txn_id: Transaction ID
        """
        self.insert(table, data, txn_id)

    def update_with_undo(self, table: str, query: Any, updates: Dict[str, Any], txn_id: str) -> int:
        """Update inside a transaction (alias of ``update(txn_id=)``).

        Args:
            table: Table name
            query: Query predicate
            updates: Update data
            txn_id: Transaction ID

        Returns:
            Number of rows updated
        """
        return self.update(table, query, updates, txn_id)

    def delete_with_undo(self, table: str, query: Any, txn_id: str) -> int:
        """Delete inside a transaction (alias of ``delete(txn_id=)``).

        Args:
            table: Table name
            query: Query predicate
            txn_id: Transaction ID

        Returns:
            Number of rows deleted
        """
        return self.delete(table, query, txn_id)

    # Phase 4: Cache, Observability, Replication, Sharding Methods

    # Cache methods
    def cache_get(self, key: str) -> Any:
        """Get value from cache."""
        if not self._registry.cache:
            raise NotImplementedError("Cache service not available")
        value = self._registry.cache.get(key)
        if self.__dict__.get('_cache_removed'):
            with self._cache_tag_lock():
                self._cache_tags_drain()
        return value

    def cache_put(self, key: str, value: Any, ttl: Optional[int] = None,
                  tables: Optional[List[str]] = None) -> None:
        """Put value in cache.

        Args:
            key: Cache key.
            value: Value to cache.
            ttl: Optional time-to-live in seconds. Without ``ttl`` the cache's
                default applies: 300 s unless the engine was built with
                ``cache_ttl=`` (``cache_ttl=None`` = never expires). The cache
                holds ``cache_size`` entries (default 1000), LRU evicted.
            tables: Tables the value was derived from. Any committed or in-transaction
                write (insert/update/delete/batch/SQL DML/DDL) to one of these tables
                invalidates the entry. With no ``tables`` the entry is a plain key/value
                entry: writes NEVER invalidate it, it lives until ``ttl``, eviction or
                ``cache_invalidate`` -- do not cache query results without ``tables``.

        Table tags are registered only after a successful put and are dropped
        when the entry leaves the cache (eviction, expiry, invalidate).
        """
        if not self._registry.cache:
            raise NotImplementedError("Cache service not available")
        if isinstance(tables, str):
            tables = [tables]
        cache = self._registry.cache
        self._cache_hook_install(cache)
        with self._cache_tag_lock():
            self._cache_tags_forget(key)  # re-put replaces any previous tagging
            cache.put(key, value, ttl)  # raises -> no tags registered
            self._cache_tags_drain()
            if tables:
                tags = self.__dict__.setdefault('_cache_tags', {})
                for t in tables:  # case-insensitive, like table names
                    tags.setdefault(str(t).lower(), set()).add(key)

    def _cache_hook_install(self, cache: Any) -> None:
        """AUD24-CACHE-1: record keys removed from the cache (drained under
        the tag lock; the listener itself never takes a facade lock)."""
        if self.__dict__.get('_cache_hooked') is cache:
            return
        import collections as _c
        removed = self.__dict__.setdefault('_cache_removed', _c.deque())
        tag_lock = self._cache_tag_lock()
        limit = self._CACHE_REMOVED_DRAIN_AT

        def on_remove(key: Optional[str]) -> None:
            # E1-CACHE-DEQUE: direct registry.cache.put/evictions used to queue
            # every removal until the next facade cache call. Drain here once
            # the queue is long; try-acquire only (the facade holds the tag lock
            # while calling into the cache, and this runs under the cache lock,
            # so blocking would invert the order). A failed acquire means a
            # facade call holds the lock and drains when it is done.
            if key is None:          # clear(): forgets every tag anyway
                removed.clear()
            removed.append(key)
            if len(removed) >= limit and tag_lock.acquire(blocking=False):
                try:
                    self._cache_tags_drain()
                finally:
                    tag_lock.release()
        if hasattr(cache, 'set_remove_listener'):
            cache.set_remove_listener(on_remove)
        self.__dict__['_cache_hooked'] = cache

    #: Queued cache removals that make the listener drain in place.
    _CACHE_REMOVED_DRAIN_AT = 256

    def _cache_tags_forget(self, key: Optional[str]) -> None:
        """Drop ``key`` (None = all) from every tag set (tag lock held)."""
        tags = self.__dict__.get('_cache_tags')
        if not tags:
            return
        if key is None:
            tags.clear()
            return
        for t in [t for t, keys in tags.items() if key in keys]:
            tags[t].discard(key)
            if not tags[t]:
                del tags[t]

    def _cache_tags_drain(self) -> None:
        """Apply queued cache removals to the tag map (tag lock held)."""
        removed = self.__dict__.get('_cache_removed')
        while removed:
            try:
                k = removed.popleft()
            except IndexError:
                break
            self._cache_tags_forget(k)

    def cache_invalidate(self, key: str) -> bool:
        """Invalidate cache entry (and its table tags)."""
        if not self._registry.cache:
            raise NotImplementedError("Cache service not available")
        with self._cache_tag_lock():
            ok = self._registry.cache.invalidate(key)
            self._cache_tags_forget(key)
            self._cache_tags_drain()
        return ok

    def cache_stats(self) -> Dict[str, Any]:
        """Get cache statistics."""
        self._sec_require_admin('cache_stats')  # AUD3-1/2: unfiltered results / stats
        if not self._registry.cache:
            raise NotImplementedError("Cache service not available")
        return self._registry.cache.get_stats()

    # Observability methods
    def record_metric(self, name: str, value: float, tags: Optional[Dict[str, str]] = None,
                      metric_type: str = 'counter') -> None:
        """Record a metric.

        Args:
            metric_type: ``'counter'`` (default; negative increments are
                rejected by the service, AUD26-OBS-8), ``'gauge'`` or
                ``'histogram'``. A ``MetricType`` member is also accepted.

        Raises:
            ValueError: unknown ``metric_type`` or a value the service refuses.
        """
        from services.control_plane.observability.interface import MetricType
        if isinstance(metric_type, MetricType):
            mt = metric_type
        elif isinstance(metric_type, str) and metric_type.lower() in ('counter', 'gauge', 'histogram'):
            mt = MetricType[metric_type.upper()]
        else:
            raise ValueError("metric_type must be 'counter', 'gauge' or 'histogram'")
        if not self._registry.observability:
            return  # Silently skip if not enabled
        self._registry.observability.record_metric(name, value, mt, tags)

    def get_metrics(self, name: Optional[str] = None) -> Dict[str, Any]:
        """Get metrics."""
        if not self._registry.observability:
            raise NotImplementedError("Observability service not available")
        return self._registry.observability.get_metrics(name)

    def start_trace(self, operation: str) -> Optional[str]:
        """Start a trace span."""
        if not self._registry.observability:
            return None
        return self._registry.observability.start_trace(operation)

    def end_trace(self, trace_id: Optional[str], success: bool = True, error: Optional[str] = None) -> None:
        """End a trace span."""
        if not self._registry.observability or not trace_id:
            return
        self._registry.observability.end_trace(trace_id, success, error)

    def get_traces(self, operation: Optional[str] = None, limit: int = 100) -> List[Dict[str, Any]]:
        """Get trace data (at most ``limit`` traces, AUD26-OBS-9).

        Raises:
            ValueError: ``limit`` is not an int >= 0 (service check).
        """
        if not self._registry.observability:
            raise NotImplementedError("Observability service not available")
        return self._registry.observability.get_traces(operation, limit)

    # Replication methods
    def add_replica(self, replica_id: str, endpoint: str,
                    follower: Optional[Any] = None,
                    sync_security: bool = False) -> None:
        """Add a replica follower.

        Args:
            replica_id: Follower identifier.
            endpoint: Follower endpoint (informational in-process).
            follower: Optional follower DatabaseEngine; committed writes are
                shipped to it. Without one the replica never acks.
            sync_security: Also ship this leader's security state
                (``enable_security_sync``; ENG-ADMIN-LOCKS). Default off:
                a follower stays fail-closed for bound principals (AR-SEC-1).

        Note:
            A follower does not re-ship what it receives: there is no
            A->B->C cascade. Add every replica to the leader directly.
        """
        if not self._registry.replication:
            raise NotImplementedError("Replication service not available")
        rep = self._registry.replication
        rep.add_follower(replica_id, endpoint)
        if follower is not None:
            from services.data_plane.optional.replication.service import EngineFollowerApplier
            rep.register_applier(replica_id, EngineFollowerApplier(follower))
        self._repl_live = True
        self._feeds_on = True
        if sync_security:
            from services.data_plane.optional.replication.service import enable_security_sync
            enable_security_sync(self)
            self._sec_ship()

    def remove_replica(self, replica_id: str) -> bool:
        """Remove a replica follower."""
        if not self._registry.replication:
            raise NotImplementedError("Replication service not available")
        removed = self._registry.replication.remove_follower(replica_id)
        rep = self._registry.replication
        if hasattr(rep, 'get_follower_count') and rep.get_follower_count() == 0:
            self._repl_live = False
            self._feeds_on = bool(self._feed_tables)
        return removed

    def get_replication_stats(self) -> Dict[str, Any]:
        """Get replication statistics."""
        if not self._registry.replication:
            raise NotImplementedError("Replication service not available")
        return self._registry.replication.get_stats()

    def replication_status(self) -> Dict[str, Any]:
        """Read-only replication status: ``{mode, lag, config}``."""
        rep = self._registry.replication
        if not rep:
            raise NotImplementedError("Replication service not available")
        mode = rep.get_replication_mode() if hasattr(rep, 'get_replication_mode') else None
        # REPL-SYNC-DEGRADE (facade half, round 2): built on the service's public
        # replication_health() so facade and service agree on `degraded`
        # (quarantined OR a shipping follower behind the tip). Error texts are
        # dropped (they can carry row data); non-admins see only {mode, degraded}.
        health = rep.replication_health() if hasattr(rep, 'replication_health') else {}
        out = {'mode': getattr(mode, 'value', mode), 'degraded': bool(health.get('degraded'))}
        p = self._sec_principal() if _SEC_CURRENT.get() is not None else None
        if p is not None and not self._ann_is_admin(p):
            return out
        quarantined = [{'follower_id': fid, 'since': q.get('since'), 'lsn': q.get('lsn'),
                        'reason': q.get('reason')}
                       for fid, q in sorted((health.get('quarantined') or {}).items())]
        out.update({
            'lag': dict(rep.get_replication_lag()) if hasattr(rep, 'get_replication_lag') else {},
            'config': dict(rep.get_lag_config()) if hasattr(rep, 'get_lag_config') else {},
            'quarantined': quarantined,
            'in_sync': list(health.get('in_sync') or []),
            'lsn_lag': dict(health.get('lsn_lag') or {}),
            'degraded_batches': int(health.get('degraded_batches') or 0)})
        return out

    # Sharding methods
    def add_shard(self, shard_id: str, endpoint: str, range_start: Optional[Any] = None,
                  range_end: Optional[Any] = None) -> None:
        """Add a shard."""
        if not self._registry.sharding:
            raise NotImplementedError("Sharding service not available")
        self._registry.sharding.add_shard(shard_id, endpoint, range_start, range_end)

    def remove_shard(self, shard_id: str) -> bool:
        """Remove a shard."""
        if not self._registry.sharding:
            raise NotImplementedError("Sharding service not available")
        return self._registry.sharding.remove_shard(shard_id)

    def get_shard_for_key(self, key: Any) -> Optional[str]:
        """Get shard ID for a given key."""
        if not self._registry.sharding:
            raise NotImplementedError("Sharding service not available")
        return self._registry.sharding.get_shard(key)

    def get_sharding_stats(self) -> Dict[str, Any]:
        """Get sharding statistics."""
        if not self._registry.sharding:
            raise NotImplementedError("Sharding service not available")
        return self._registry.sharding.get_stats()

    def rebalance(self) -> Dict[str, Any]:
        """Move misplaced rows to their owning shards (sharding service ``rebalance``).

        Raises:
            NotImplementedError: sharding not enabled.
        """
        if not self._registry.sharding:
            raise NotImplementedError("Sharding service not available")
        return self._registry.sharding.rebalance()

    def split_shard(self, shard_id: str, new_shard_id: str, endpoint: str,
                    split_key: Any) -> None:
        """Split a range shard at ``split_key`` (upper half -> ``new_shard_id``).

        Only the range map changes; call ``rebalance()`` to move data.

        Raises:
            NotImplementedError: sharding not enabled.
            ValueError: not range strategy, unknown shard, or bad split key.
        """
        if not self._registry.sharding:
            raise NotImplementedError("Sharding service not available")
        self._registry.sharding.split_shard(shard_id, new_shard_id, endpoint, split_key)

    # -- catalog annotations (UI2-1a): <data_dir>/catalog_annotations.json -----
    # Advisory governance metadata (description/owner/steward/tags/classification).
    # Never an access-control input. Tolerant load (D1): a corrupt sidecar is kept
    # as ``.corrupt-<ts>`` and the store starts empty; opening never fails.

    _ANN_FILE = 'catalog_annotations.json'
    _ANN_CLASSES = ('public', 'internal', 'confidential', 'pii')
    _ANN_TABLE_FIELDS = ('description', 'owner', 'steward', 'tags', 'classification')
    _ANN_COLUMN_FIELDS = ('description', 'tags', 'classification')
    _ANN_MAX_DESC = 2000
    _ANN_MAX_TAGS = 20
    _ANN_MAX_TAG_LEN = 48

    # Lock order: _ann_lock is a leaf. It is taken with no table/catalog lock held
    # (drop_table calls _ann_forget after the storage drop, outside _table_lock),
    # and nothing that waits on a table lock runs while it is held.

    def _init_annotations(self, cfg: Dict[str, Any]) -> None:
        """Load the annotation sidecar (file/lsm) tolerantly; memory is in-memory only."""
        import time
        self._ann_lock = threading.RLock()
        self._ann: Dict[str, Dict[str, Any]] = {}
        self._ann_path: Optional[str] = None
        self._ann_load_error: Optional[str] = None
        if not _is_durable(cfg):
            return
        self._ann_path = os.path.join(cfg.get('data_dir', './data'), self._ANN_FILE)
        import glob
        for tmp in glob.glob(glob.escape(self._ann_path) + '.*.tmp'):  # orphaned atomic writes
            try:
                os.remove(tmp)
            except OSError:
                pass
        if not os.path.exists(self._ann_path):
            return
        try:
            with open(self._ann_path, 'r') as f:
                data = json.load(f)
            tables = data.get('tables') if isinstance(data, dict) else None
            if not isinstance(tables, dict) or not all(
                    isinstance(v, dict) and isinstance(v.get('table', {}), dict)
                    and isinstance(v.get('columns', {}), dict) for v in tables.values()):
                raise ValueError("unexpected annotation file structure")
        except (OSError, ValueError, AttributeError) as exc:
            base = f"{self._ann_path}.corrupt-{int(time.time() * 1000)}"
            dest, n = base, 0
            while os.path.exists(dest):  # never overwrite an earlier .corrupt file
                n += 1
                dest = f"{base}.{n}"
            try:
                os.replace(self._ann_path, dest)
            except OSError:
                dest = None
            self._ann_load_error = f"{type(exc).__name__}: {exc}"
            _LOG.warning("catalog annotations unreadable (%s); kept as %s, starting empty",
                         self._ann_load_error, dest)
            return
        dropped = 0
        for t, ent in tables.items():
            if not self._registry.storage.table_exists(t):
                continue
            tab = self._ann_clean_loaded(ent.get('table') or {}, self._ANN_TABLE_FIELDS)
            dropped += tab is None
            cols: Dict[str, Any] = {}
            for c, v in (ent.get('columns') or {}).items():
                cv = self._ann_clean_loaded(v, self._ANN_COLUMN_FIELDS)
                if cv is None:
                    dropped += 1
                elif cv:
                    cols[c] = cv
            if tab or cols:
                self._ann[t] = {'table': tab or {}, 'columns': cols}
        if dropped:
            _LOG.warning("catalog annotations: dropped %d malformed entr%s at load",
                         dropped, 'y' if dropped == 1 else 'ies')

    def _ann_clean_loaded(self, d: Any, allowed: Tuple[str, ...]) -> Optional[Dict[str, Any]]:
        """Validate one loaded entry structurally (no user lookups); None = malformed."""
        import re
        if not isinstance(d, dict) or any(k not in allowed for k in d):
            return None
        out: Dict[str, Any] = {}
        for k, v in d.items():
            if v is None:
                continue
            if k == 'description':
                ok = isinstance(v, str) and len(v) <= self._ANN_MAX_DESC
            elif k == 'classification':
                ok = v in self._ANN_CLASSES
            elif k == 'tags':
                ok = isinstance(v, list) and len(v) <= self._ANN_MAX_TAGS and all(
                    isinstance(t, str) and re.fullmatch(
                        r'[a-z0-9_:-]{1,%d}' % self._ANN_MAX_TAG_LEN, t) for t in v)
            else:  # owner / steward
                ok = isinstance(v, str) and bool(v)
            if not ok:
                return None
            out[k] = v
        return out

    def annotation_load_error(self) -> Optional[str]:
        """Why ``catalog_annotations.json`` could not be loaded at open, or None.

        A corrupt sidecar is kept as ``catalog_annotations.json.corrupt-<ts>`` and
        the store starts empty (never blocks open).
        """
        return self.__dict__.get('_ann_load_error')

    def _ann_save(self) -> None:
        if self.__dict__.get('_ann_path'):
            self._atomic_write_json(self._ann_path, {'version': 1, 'tables': self._ann})

    def _ann_forget(self, table: str, column: Optional[str] = None,
                    if_missing: bool = False) -> None:
        """Drop the annotations of ``table`` (or one column of it); cascade hook.

        ``if_missing``: skip when ``table`` exists again (drop_table's late hook
        must not wipe a same-name table recreated in the gap).
        """
        if '_ann_lock' not in self.__dict__:
            return
        with self._ann_lock:
            if if_missing and self._registry.storage.table_exists(table):
                return
            ent = self._ann.get(table)
            if ent is None:
                return
            if column is None:
                del self._ann[table]
            elif ent['columns'].pop(column, None) is None:
                return
            self._ann_save()

    def _ann_rename_col(self, table: str, old: str, new: str) -> None:
        """Move a column's annotations after RENAME COLUMN (cascade hook)."""
        if '_ann_lock' not in self.__dict__:
            return
        with self._ann_lock:
            ent = self._ann.get(table)
            if ent is None or old not in ent['columns']:
                return
            ent['columns'][new] = ent['columns'].pop(old)
            self._ann_save()

    def _annotations_export(self) -> Dict[str, Any]:
        """Deep copy of the whole store (for BKP-SIDECAR)."""
        with self._ann_lock:
            return {'version': 1, 'tables': copy.deepcopy(self._ann)}

    def _annotations_import(self, data: Dict[str, Any],
                            tables: Optional[List[str]] = None) -> None:
        """Replace annotations (all, or only ``tables``) from an export (for BKP-SIDECAR).

        Raises:
            ValueError: malformed ``data`` (nothing is applied).
        """
        src = data.get('tables') if isinstance(data, dict) else None
        if not isinstance(src, dict):
            raise ValueError("annotation import: 'tables' must be a dict")
        new: Dict[str, Dict[str, Any]] = {}
        for t, ent in src.items():
            if not isinstance(ent, dict) or not isinstance(ent.get('table', {}), dict) \
                    or not isinstance(ent.get('columns', {}), dict):
                raise ValueError(f"annotation import: bad entry for {t!r}")
            new[t] = {'table': dict(ent.get('table') or {}),
                      'columns': {c: dict(v) for c, v in (ent.get('columns') or {}).items()}}
        with self._ann_lock:
            if tables is None:
                self._ann = new
            else:
                for t in tables:
                    if t in new:
                        self._ann[t] = new[t]
                    else:
                        self._ann.pop(t, None)
            self._ann_save()

    # visibility / rights helpers

    def _ann_is_admin(self, p: Any) -> bool:
        g = self.__dict__.get('_sec_gate')
        return p is None or g is None or g.bypasses(p)

    # SEC-VIS decision: annotation READS (get/list/search) follow the facade
    # (security_can_read / security_visible_columns_for) for everyone, admins
    # included -- an admin whose SELECT returns a column as None (column bypass
    # is only 'superuser') does not see that column's metadata either. WRITES
    # (annotation_set / annotation_clear) keep the admin exemption: an admin
    # may annotate any column of any table, including hidden/masked ones.

    def _ann_table_readable(self, table: str, p: Any, write: bool = False) -> bool:
        """Whether ``p`` may see ``table`` (facade rule; admin exempt on writes)."""
        if write and self._ann_is_admin(p):
            return True
        return self.security_can_read(table, p)

    def _ann_col_hidden(self, table: str, column: str, p: Any, write: bool = False) -> bool:
        """Column hidden from ``p`` (facade rule; admin exempt on writes)."""
        if write and self._ann_is_admin(p):
            return False
        cols = self.security_visible_columns_for(table, p)
        return cols is None or column not in cols

    def _ann_resolve(self, table: str, column: Optional[str], p: Any,
                     write: bool = False) -> None:
        """Raise the same ValueError for unknown and for hidden table/column."""
        ok = (isinstance(table, str) and not is_internal_table(table)
              and self._registry.storage.table_exists(table)
              and self._ann_table_readable(table, p, write))
        if ok and column is not None:
            ok = (isinstance(column, str)
                  and column in self._registry.catalog.get_schema(table)
                  and not self._ann_col_hidden(table, column, p, write))
        if not ok:
            what = table if column is None else f"{table}.{column}"
            raise ValueError(f"Unknown table or column: {what}")

    def _ann_view(self, table: str, column: Optional[str]) -> Dict[str, Any]:
        ent = self._ann.get(table) or {'table': {}, 'columns': {}}
        fields = self._ANN_TABLE_FIELDS if column is None else self._ANN_COLUMN_FIELDS
        src = ent['table'] if column is None else ent['columns'].get(column, {})
        out = {f: copy.deepcopy(src.get(f)) for f in fields}
        if out.get('tags') is None:
            out['tags'] = []
        return out

    def _ann_validate(self, field: str, value: Any) -> Any:
        if value is None:
            return None
        if field == 'description':
            if not isinstance(value, str) or len(value) > self._ANN_MAX_DESC:
                raise ValueError(f"description must be a string of <= {self._ANN_MAX_DESC} chars")
            return value
        if field == 'classification':
            if value not in self._ANN_CLASSES:
                raise ValueError(f"classification must be one of {self._ANN_CLASSES} or None")
            return value
        if field == 'tags':
            import re
            if isinstance(value, str) or not isinstance(value, (list, tuple)):
                raise ValueError("tags must be a list of strings")
            if len(value) > self._ANN_MAX_TAGS:
                raise ValueError(f"at most {self._ANN_MAX_TAGS} tags")
            out: List[str] = []
            for t in value:
                if not isinstance(t, str) or not re.fullmatch(
                        r'[a-z0-9_:-]{1,%d}' % self._ANN_MAX_TAG_LEN, t):
                    raise ValueError(f"invalid tag {t!r}: 1-{self._ANN_MAX_TAG_LEN} chars of [a-z0-9_:-]")
                if t not in out:
                    out.append(t)
            return out
        if field in ('owner', 'steward'):
            um = self._registry.user_manager
            if um is None:
                raise ValueError(f"{field} requires a user store (enable_admin=True)")
            if not isinstance(value, str) or um.get_user(value) is None:
                raise ValueError(f"{field} must be an existing user: {value!r}")
            return value
        raise ValueError(f"Unknown annotation field: {field}")

    def _ann_audit(self, op: str, table: str, column: Optional[str], actor: Optional[str],
                   p: Any, fields: Optional[Dict[str, Any]] = None) -> None:
        aud = self.__dict__.get('_sec_audit')
        if aud is None:
            return
        from services.data_plane.optional.security.audit_log import AuditAction
        who = p.user if p is not None else (actor or 'system')
        target = f"annotation:{table}" + (f".{column}" if column else '')
        try:
            aud.log_admin_action(AuditAction.CONFIG_CHANGED, who, target, op=op,
                                 table=table, column=column,
                                 fields=sorted(fields) if fields else None)
        except Exception as exc:  # noqa: BLE001 - audit must not undo a durable change
            _LOG.warning("annotation audit failed: %s", exc)

    def _ann_check_rights(self, table: str, p: Any, op: str) -> bool:
        """Admin or the table's annotation owner may edit; returns is_admin."""
        if self._ann_is_admin(p):
            return True
        owner = (self._ann.get(table) or {}).get('table', {}).get('owner')
        if owner is None or p.user != owner:
            self._sec_gate._deny(table, 'ANNOTATE', p,
                                 f"{op} requires admin or the table owner")
        return False

    # public API

    def annotation_set(self, table: str, column: Optional[str] = None,
                       description: Optional[str] = ANN_UNSET,  # type: ignore[assignment]
                       owner: Optional[str] = ANN_UNSET,  # type: ignore[assignment]
                       steward: Optional[str] = ANN_UNSET,  # type: ignore[assignment]
                       tags: Optional[List[str]] = ANN_UNSET,  # type: ignore[assignment]
                       classification: Optional[str] = ANN_UNSET,  # type: ignore[assignment]
                       actor: Optional[str] = None) -> Dict[str, Any]:
        """Set catalog annotation fields of a table or one of its columns (partial update).

        Table fields: description, owner, steward, tags, classification. Column
        fields: description, tags, classification. A field passed as None is
        cleared. classification is one of public/internal/confidential/pii.
        Limits: description <= 2000 chars; <= 20 tags of 1-48 chars ``[a-z0-9_:-]``;
        owner/steward must be existing users (requires ``enable_admin``).
        Annotations are advisory: they never change access control.

        Edit rights: admin, or the table's annotation ``owner``. Only an admin may
        change ``owner`` or lower a pii/confidential classification.

        Args:
            table: Table name.
            column: Column name, or None for the table itself.
            actor: Audit identity when no session principal is bound.
            description, owner, steward, tags, classification: fields to change;
                omitted = unchanged, None = clear. owner/steward are table-only.

        Returns:
            The annotation after the change.

        Raises:
            ValueError: unknown/hidden table or column, unknown field, bad value.
            PermissionError: caller may not edit this table's annotations.
        """
        given = {'description': description, 'owner': owner, 'steward': steward,
                 'tags': tags, 'classification': classification}
        fields = {f: v for f, v in given.items() if v is not ANN_UNSET}
        if not fields:
            raise ValueError("annotation_set: no fields given")
        p = _SEC_CURRENT.get()
        self._ann_resolve(table, column, p, write=True)
        allowed = self._ANN_TABLE_FIELDS if column is None else self._ANN_COLUMN_FIELDS
        bad = [f for f in fields if f not in allowed]
        if bad:
            raise ValueError(f"Unknown annotation field(s) for "
                             f"{'table' if column is None else 'column'}: {bad}")
        clean = {f: self._ann_validate(f, v) for f, v in fields.items()}
        rank = {None: -1, **{c: i for i, c in enumerate(self._ANN_CLASSES)}}
        with self._ann_lock:
            # Re-check under _ann_lock: drop_table forgets annotations under the
            # same lock after the storage drop, so set cannot resurrect a dropped table.
            self._ann_resolve(table, column, p, write=True)
            is_admin = self._ann_check_rights(table, p, 'annotation_set')
            ent = self._ann.get(table) or {'table': {}, 'columns': {}}
            cur = ent['table'] if column is None else ent['columns'].get(column, {})
            if not is_admin:
                if 'owner' in clean and clean['owner'] != ent['table'].get('owner'):
                    self._sec_gate._deny(table, 'ANNOTATE', p, "only an admin may change the owner")
                old_c = cur.get('classification')
                if 'classification' in clean and old_c in ('confidential', 'pii') \
                        and rank[clean['classification']] < rank[old_c]:
                    self._sec_gate._deny(table, 'ANNOTATE', p,
                                         f"only an admin may lower a {old_c} classification")
            new = dict(cur)
            for f, v in clean.items():
                if v is None or v == []:
                    new.pop(f, None)
                else:
                    new[f] = v
            ent = {'table': dict(ent['table']), 'columns': dict(ent['columns'])}
            if column is None:
                ent['table'] = new
            elif new:
                ent['columns'][column] = new
            else:
                ent['columns'].pop(column, None)
            old_all = self._ann.get(table)
            if ent['table'] or ent['columns']:
                self._ann[table] = ent
            else:
                self._ann.pop(table, None)
            try:
                self._ann_save()
            except BaseException:
                if old_all is None:
                    self._ann.pop(table, None)
                else:
                    self._ann[table] = old_all
                raise
            out = self._ann_view(table, column)
        self._ann_audit('annotation_set', table, column, actor, p, clean)
        return out

    def annotation_get(self, table: str, column: Optional[str] = None) -> Dict[str, Any]:
        """Annotation of a table (or one column); unset fields are None / [] for tags.

        Raises:
            ValueError: unknown table/column, or one hidden from the caller (same message).
        """
        p = _SEC_CURRENT.get()
        self._ann_resolve(table, column, p)
        with self._ann_lock:
            return self._ann_view(table, column)

    def _ann_entries(self, p: Any, table: Optional[str] = None) -> List[Dict[str, Any]]:
        out: List[Dict[str, Any]] = []
        with self._ann_lock:
            names = [table] if table is not None else sorted(self._ann)
            for t in names:
                ent = self._ann.get(t)
                if ent is None or not self._registry.storage.table_exists(t) \
                        or not self._ann_table_readable(t, p):
                    continue
                if ent['table']:
                    out.append({'table': t, 'column': None, **self._ann_view(t, None)})
                schema = self._registry.catalog.get_schema(t)
                for c in sorted(ent['columns']):
                    if c in schema and not self._ann_col_hidden(t, c, p):
                        out.append({'table': t, 'column': c, **self._ann_view(t, c)})
        return out

    def annotation_list(self, table: Optional[str] = None) -> List[Dict[str, Any]]:
        """Every annotation the caller may see, as ``{table, column, **fields}`` entries.

        Hidden columns and unreadable tables are omitted.

        Raises:
            ValueError: ``table`` given but unknown or hidden.
        """
        p = _SEC_CURRENT.get()
        if table is not None:
            self._ann_resolve(table, None, p)
        return self._ann_entries(p, table)

    def annotation_search(self, text: Optional[str] = None, tag: Optional[str] = None,
                          classification: Optional[str] = None,
                          owner: Optional[str] = None) -> List[Dict[str, Any]]:
        """Search visible annotations; all given filters must match.

        Args:
            text: Case-insensitive substring of table/column name or description.
            tag: Exact tag.
            classification: Exact classification.
            owner: Table owner (column entries match through their table).
        """
        p = _SEC_CURRENT.get()
        needle = text.lower() if isinstance(text, str) else None
        with self._ann_lock:
            owners = {t: (e['table'].get('owner')) for t, e in self._ann.items()}
            entries = self._ann_entries(p)
        out = []
        for e in entries:
            if needle is not None and not any(
                    needle in (s or '').lower()
                    for s in (e['table'], e['column'], e.get('description'))):
                continue
            if tag is not None and tag not in e['tags']:
                continue
            if classification is not None and e.get('classification') != classification:
                continue
            if owner is not None and owners.get(e['table']) != owner:
                continue
            out.append(e)
        return out

    def annotation_clear(self, table: str, column: Optional[str] = None,
                         actor: Optional[str] = None) -> bool:
        """Remove all annotations of a table (including its columns) or of one column.

        Clearing a table drops owner and classification, so a non-owner admin
        check applies: only an admin may clear a table annotation that carries an
        owner or a pii/confidential classification; the owner may clear columns
        not classified pii/confidential.

        Returns:
            True if something was removed.

        Raises:
            ValueError: unknown/hidden table or column.
            PermissionError: caller may not edit this table's annotations.
        """
        p = _SEC_CURRENT.get()
        self._ann_resolve(table, column, p, write=True)
        with self._ann_lock:
            self._ann_resolve(table, column, p, write=True)
            is_admin = self._ann_check_rights(table, p, 'annotation_clear')
            ent = self._ann.get(table)
            if ent is None or (column is not None and column not in ent['columns']):
                return False
            if not is_admin:
                if column is None:
                    self._sec_gate._deny(table, 'ANNOTATE', p,
                                         "only an admin may clear a table annotation (owner)")
                if ent['columns'][column].get('classification') in ('confidential', 'pii'):
                    self._sec_gate._deny(table, 'ANNOTATE', p,
                                         "only an admin may lower a pii/confidential classification")
            old = copy.deepcopy(ent)
            if column is None:
                del self._ann[table]
            else:
                ent['columns'].pop(column)
                if not ent['table'] and not ent['columns']:
                    del self._ann[table]
            try:
                self._ann_save()
            except BaseException:
                self._ann[table] = old
                raise
        self._ann_audit('annotation_clear', table, column, actor, p)
        return True

    # -- saved UI assets (UI2-1b): engine-managed internal table __ui_assets -----
    # Row-shaped, durable (txn + undo journal), backed up with the tables. Only
    # these methods write it (user DML/SQL/DDL on '__ui_' names is refused).
    # Identity comes from the bound session; storage I/O runs trusted after the
    # rights check. Invisible and missing assets raise the same KeyError.

    _ASSETS = '__ui_assets'
    _ASSET_KINDS = ('query', 'dashboard', 'report', 'pref', 'dq_rule', 'dq_result',
                    'slo', 'report_result', 'eval_set', 'eval_run', 'approval')
    _ASSET_VIS = ('private', 'roles', 'authenticated')
    _ASSET_KEYS: Dict[str, Optional[frozenset]] = {
        'query': frozenset({'sql', 'params', 'description', 'tags'}),
        'dashboard': None, 'report': None, 'pref': None,  # UI2-2 owners add theirs
        # UI2-3e data-quality rules / run history (validated by the gateway
        # with ui_quality.validate_rule; re-validated at every run).
        'dq_rule': frozenset({'rule', 'schedule_s', 'last_run', 'run_seq'}),  # UI2-SCH CAS
        'dq_result': frozenset({'rule_id', 'results'}),
        # UI2-A (design 2026-11-11): engine checks shape only; semantic
        # validation stays in the gateway helpers.
        'slo': frozenset({'sli', 'objective', 'latency_ms', 'window', 'description'}),
        'report_result': frozenset({'report_id', 'format', 'at', 'runner', 'columns',
                                    'rows', 'truncated', 'source_tables'}),
        'eval_set': frozenset({'cases', 'k', 'description'}),
        'eval_run': frozenset({'eval_set_id', 'k', 'at', 'runner', 'metrics', 'cases',
                               'unknown_ids'}),
        'approval': frozenset({'subject_kind', 'subject_id', 'requested_by', 'status',
                               'decided_by', 'decided_at', 'reason'})}
    _ASSET_RESULT_ROWS = 1000
    _ASSET_EVAL_CASES = 200
    _ASSET_APPROVAL_STATUS = ('pending', 'approved', 'rejected')
    _ASSET_MAX_BODY = 256 * 1024
    _ASSET_MAX_DEPTH = 12
    _ASSET_MAX_PER_OWNER = 500
    _ASSET_MAX_IMPORT = 100
    _ASSET_MAX_ROWS = 10000
    _ASSET_MAX_NAME = 200

    def _init_assets(self) -> None:
        """Asset lock; warn once about pre-existing non-engine ``__ui_*`` tables."""
        self._asset_lock = threading.RLock()
        try:
            names = list(self._registry.storage.list_tables())
        except Exception:  # noqa: BLE001
            names = []
        odd = sorted(t for t in names if isinstance(t, str) and t.startswith('__ui_')
                     and t != self._ASSETS)
        if odd:
            _LOG.warning("tables %s use the reserved '__ui_' prefix and are now hidden "
                         "engine-internal tables (UI2-1b); rename them via backup/restore",
                         ', '.join(odd))

    _ASSETS_SCHEMA = {'id': str, 'kind': str, 'name': str, 'owner': str,
                      'visibility': str, 'roles': str, 'body': str,
                      'version': int, 'created': str, 'updated': str}

    def _assets_ensure(self) -> None:
        """Create ``__ui_assets`` (row engine) and its UNIQUE(id) on first use."""
        t = self._ASSETS
        if self.__dict__.get('_assets_ready'):
            return
        from services.data_plane.optional.security.context import bind_principal
        with bind_principal(None):
            with self._ddl_lock():  # check + create atomic vs a concurrent first use
                if not self._registry.storage.table_exists(t):
                    self.create_table(t, self._ASSETS_SCHEMA, engine='row', _internal=True)
            self._internal_unique_id_ensure(t)
        self._assets_ready = True

    def _assets_readable(self) -> bool:
        """AUD16-1-F1: read paths never create ``__ui_assets``.

        False when the table does not exist (callers answer empty / not
        found). In read-only mode an existing table is read as is.
        """
        if self.__dict__.get('_assets_ready'):
            return True
        from services.data_plane.optional.security.context import bind_principal
        with bind_principal(None):
            if not self.table_exists(self._ASSETS):
                return False
        if not self.__dict__.get('_read_only'):
            self._assets_ensure()
        return True

    def _asset_identity(self, actor: Optional[str]) -> Tuple[Any, str]:
        """(principal, owner name). ``actor`` only for a trusted no-principal caller."""
        p = _SEC_CURRENT.get()
        if p is not None:
            if actor is not None and actor != p.user:
                self._asset_deny(p, "actor differs from the session principal")
            return p, p.user
        if actor is not None and (not isinstance(actor, str) or not actor):
            raise ValueError("actor must be a non-empty string")
        return None, actor or 'system'

    def _asset_visible(self, row: Dict[str, Any], p: Any) -> bool:
        if self._ann_is_admin(p) or row.get('owner') == p.user:
            return True
        vis = row.get('visibility')
        if vis == 'authenticated':
            return True
        if vis == 'roles':
            try:
                roles = set(json.loads(row.get('roles') or '[]'))
            except ValueError:
                return False
            held = roles & set(getattr(p, 'roles', ()) or ())
            if not held:
                return False
            rm = self._registry.role_manager  # only roles that still exist count
            return rm is not None and bool(held & {r.name for r in rm.list_roles()})
        return False

    def _asset_deny(self, p: Any, reason: str) -> None:
        """Audited denial through the gate; PermissionError when no gate is wired."""
        g = self.__dict__.get('_sec_gate')
        if g is not None and p is not None:
            g._deny(self._ASSETS, 'ASSET', p, reason)
        who = getattr(p, 'user', None)
        raise PermissionError(f"ASSET on '{self._ASSETS}' denied for user '{who}': {reason}")

    @staticmethod
    def _asset_missing(asset_id: Any) -> KeyError:
        return KeyError(f"asset not found: {asset_id!r}")

    def _asset_rows(self, query: Any, txn_id: Optional[str] = None) -> List[Dict[str, Any]]:
        from services.data_plane.optional.security.context import bind_principal
        with bind_principal(None):
            return self.select(self._ASSETS, query, txn_id=txn_id)

    def _asset_find(self, asset_id: Any, p: Any,
                    txn_id: Optional[str] = None) -> Dict[str, Any]:
        """The visible row for ``asset_id`` or the not-found KeyError (no oracle)."""
        if not isinstance(asset_id, str) or not asset_id:
            raise self._asset_missing(asset_id)
        if not self._assets_readable():
            raise self._asset_missing(asset_id)
        rows = self._asset_rows({'id': asset_id}, txn_id)
        if not rows or not self._asset_visible(rows[0], p):
            raise self._asset_missing(asset_id)
        return rows[0]

    def _asset_out(self, row: Dict[str, Any], include_body: bool = True) -> Dict[str, Any]:
        out = {'id': row['id'], 'kind': row['kind'], 'name': row['name'],
               'owner': row['owner'], 'visibility': row['visibility'],
               'roles': json.loads(row.get('roles') or '[]'), 'version': row['version'],
               'created': row.get('created'), 'updated': row.get('updated')}
        if include_body:
            out['body'] = json.loads(row.get('body') or '{}')
        return out

    @staticmethod
    def _asset_depth(v: Any) -> int:
        """Container nesting depth (a flat object is 1)."""
        if isinstance(v, dict):
            return 1 + max([DatabaseEngine._asset_depth(x) for x in v.values()] or [0])
        if isinstance(v, list):
            return 1 + max([DatabaseEngine._asset_depth(x) for x in v] or [0])
        return 0

    @classmethod
    def _asset_body_size(cls, body: Any) -> int:
        """Serialised size in bytes of an asset ``body`` (the 256 KiB cap's measure)."""
        return len(json.dumps(body, sort_keys=True, separators=(',', ':'), ensure_ascii=False,
                              allow_nan=False).encode('utf-8'))

    def _asset_validate(self, kind: Any, name: Any, body: Any, visibility: Any,
                        roles: Any) -> Tuple[str, List[str]]:
        """Validate fields; return (serialised body, normalised roles)."""
        if kind not in self._ASSET_KINDS:
            raise ValueError(f"asset kind must be one of {self._ASSET_KINDS}")
        if not isinstance(name, str) or not name.strip() or len(name) > self._ASSET_MAX_NAME:
            raise ValueError(f"asset name must be a non-empty string of <= {self._ASSET_MAX_NAME} chars")
        if visibility not in self._ASSET_VIS:
            raise ValueError(f"asset visibility must be one of {self._ASSET_VIS}")
        if not isinstance(body, dict):
            raise ValueError("asset body must be a JSON object")
        if self._asset_depth(body) > self._ASSET_MAX_DEPTH:
            raise ValueError(f"asset body nested deeper than {self._ASSET_MAX_DEPTH}")
        try:
            text = json.dumps(body, sort_keys=True, separators=(',', ':'), ensure_ascii=False,
                              allow_nan=False)
        except (TypeError, ValueError) as e:
            raise ValueError(f"asset body is not plain JSON: {e}") from None
        if len(text.encode('utf-8')) > self._ASSET_MAX_BODY:
            raise ValueError(f"asset body exceeds {self._ASSET_MAX_BODY} bytes serialised")
        allowed = self._ASSET_KEYS[kind]
        if allowed is not None:
            extra = sorted(set(body) - allowed)
            if extra:
                raise ValueError(f"asset body keys not allowed for kind {kind!r}: {extra}")
        if kind == 'query' and not isinstance(body.get('sql'), str):
            raise ValueError("query asset body needs a 'sql' string")
        if kind == 'query' and self._asset_has_returning(body['sql']):
            raise ValueError("query asset SQL must not have a RETURNING clause")
        if kind == 'query' and body.get('params') is not None \
                and not isinstance(body['params'], list):
            raise ValueError("query asset 'params' must be a list")
        if kind in ('report_result', 'eval_run') and 'rows' in body:
            if not isinstance(body['rows'], list) or len(body['rows']) > self._ASSET_RESULT_ROWS:
                raise ValueError(f"{kind} 'rows' must be a list of <= {self._ASSET_RESULT_ROWS} items")
        if kind == 'eval_set' and 'cases' in body:
            if not isinstance(body['cases'], list) or len(body['cases']) > self._ASSET_EVAL_CASES:
                raise ValueError(f"eval_set 'cases' must be a list of <= {self._ASSET_EVAL_CASES} items")
        if kind == 'approval':
            st = body.get('status', 'pending')
            if st not in self._ASSET_APPROVAL_STATUS:
                raise ValueError(f"approval status must be one of {self._ASSET_APPROVAL_STATUS}")
        if visibility == 'roles':
            if not isinstance(roles, (list, tuple)) or not roles \
                    or not all(isinstance(r, str) and r for r in roles):
                raise ValueError("visibility 'roles' needs a non-empty list of role names")
            rm = self._registry.role_manager
            if rm is None:
                raise ValueError("visibility 'roles' needs the role store (enable_admin=True)")
            known = {r.name for r in rm.list_roles()}
            missing = sorted(set(roles) - known)
            if missing:
                raise ValueError(f"unknown roles: {missing}")
            norm = sorted(set(roles))
        else:
            if roles:
                raise ValueError("roles are only allowed with visibility 'roles'")
            norm = []
        return text, norm

    @staticmethod
    def _asset_has_returning(sql: str) -> bool:
        """True if ``sql`` carries a top-level RETURNING clause (any head)."""
        from services.data_plane.optional.query.sql_parser import SQLParser
        try:
            return SQLParser._split_returning(sql.strip().rstrip(';').strip())[1] is not None
        except Exception:  # noqa: BLE001 - unparsable: asset_run refuses it anyway
            return False

    def _asset_count_owner(self, owner: str, txn_id: str) -> int:
        return len(self._asset_rows({'owner': owner}, txn_id))

    @contextlib.contextmanager
    def _asset_txn(self):
        """Trusted txn over ``__ui_assets`` (crash-atomic through the undo journal)."""
        from services.data_plane.optional.security.context import bind_principal
        with bind_principal(None), self._internal_dml():
            tx = self.begin_transaction()
            try:
                yield tx
            except BaseException:
                try:
                    self.rollback_transaction(tx)
                except Exception:  # noqa: BLE001 - keep the original error
                    _LOG.exception("asset txn rollback failed")
                raise
            self.commit_transaction(tx)

    def _asset_audit(self, op: str, asset_id: str, actor: Optional[str], p: Any) -> None:
        aud = self.__dict__.get('_sec_audit')
        if aud is None:
            return
        from services.data_plane.optional.security.audit_log import AuditAction
        who = p.user if p is not None else (actor or 'system')
        try:
            aud.log_admin_action(AuditAction.CONFIG_CHANGED, who, f"asset:{asset_id}", op=op)
        except Exception as exc:  # noqa: BLE001 - audit must not undo a durable change
            _LOG.warning("asset audit failed: %s", exc)

    @staticmethod
    def _asset_now() -> str:
        from datetime import datetime, timezone
        return datetime.now(timezone.utc).isoformat()

    def asset_put(self, kind: str, name: str, body: Dict[str, Any],
                  visibility: str = 'private', roles: Optional[List[str]] = None,
                  asset_id: Optional[str] = None, expected_version: Optional[int] = None,
                  actor: Optional[str] = None) -> Dict[str, Any]:
        """Create (``asset_id`` None) or replace a saved UI asset.

        Owner is the session principal (``actor`` only for a trusted caller);
        owner or admin may update, with ``expected_version`` equal to the stored
        version (optimistic concurrency).

        Returns:
            The asset dict (with body).

        Raises:
            ValueError: invalid fields, body > 256 KiB / depth > 12 / disallowed
                keys, unknown roles, kind change, missing expected_version, cap.
            KeyError: unknown or invisible asset (same message).
            PermissionError: visible asset, caller not owner/admin.
            AssetVersionConflict: version mismatch (``current_version``).
        """
        p, owner = self._asset_identity(actor)
        if kind == 'approval' and asset_id is None:
            body = self._approval_check(body, p, owner, None)
        text, norm = self._asset_validate(kind, name, body, visibility, roles)
        self._assets_ensure()
        now = self._asset_now()
        with self._asset_lock:
            if asset_id is None:
                import secrets
                with self._asset_txn() as tx:
                    if self._asset_count_owner(owner, tx) >= self._ASSET_MAX_PER_OWNER:
                        raise ValueError(f"asset cap reached: {self._ASSET_MAX_PER_OWNER} per owner")
                    row = {'id': 'a_' + secrets.token_urlsafe(16), 'kind': kind, 'name': name,
                           'owner': owner, 'visibility': visibility, 'roles': json.dumps(norm),
                           'body': text, 'version': 1, 'created': now, 'updated': now}
                    self.insert(self._ASSETS, row, txn_id=tx)
                self._asset_audit('asset_create', row['id'], actor, p)
                return self._asset_out(row)
            if expected_version is None or isinstance(expected_version, bool) \
                    or not isinstance(expected_version, int):
                raise ValueError("expected_version (int) is required to update an asset")
            with self._asset_txn() as tx:
                cur = self._asset_find(asset_id, p, tx)
                if not (self._ann_is_admin(p) or cur['owner'] == p.user):
                    self._asset_deny(p, "only the owner or an admin may edit an asset")
                if cur['version'] != expected_version:
                    raise AssetVersionConflict(cur['version'])
                if cur['kind'] != kind:
                    raise ValueError("asset kind cannot change")
                if kind == 'approval':
                    body = self._approval_check(body, p, cur['owner'],
                                                json.loads(cur['body']))
                    text, norm = self._asset_validate(kind, name, body, visibility, roles)
                upd = {'name': name, 'visibility': visibility, 'roles': json.dumps(norm),
                       'body': text, 'version': cur['version'] + 1, 'updated': now}
                self.update(self._ASSETS, {'id': asset_id}, upd, txn_id=tx)
                row = dict(cur, **upd)
        self._asset_audit('asset_update', asset_id, actor, p)
        return self._asset_out(row)

    def _approval_check(self, body: Any, p: Any, owner: str,
                        prev: Optional[Dict[str, Any]]) -> Dict[str, Any]:
        """UI2-A approval model (principal-engineer 2026-12-11, option 1).

        Authority comes from the session principal, never from body fields:
        requested_by is the creator; only an admin who is neither the
        requester nor the owner may decide, and decided_by/decided_at are
        server-set. A decided approval is immutable (delete only). Runs on
        create, update and import.
        """
        if not isinstance(body, dict):
            return body
        out = dict(body)
        status = out.get('status', 'pending')
        if status not in self._ASSET_APPROVAL_STATUS:
            raise ValueError(f"approval status must be one of {self._ASSET_APPROVAL_STATUS}")
        user = getattr(p, 'user', None)
        if prev is None:
            req = out.get('requested_by', owner)
            if req != owner:
                raise PermissionError("approval requested_by must be the creating principal")
            if status != 'pending' or 'decided_by' in out or 'decided_at' in out:
                raise PermissionError("a new approval must be pending and undecided")
            out['requested_by'] = owner
            out['status'] = 'pending'
            return out
        if prev.get('status', 'pending') != 'pending':
            raise PermissionError("a decided approval cannot be changed; delete it instead")
        req = prev.get('requested_by', owner)
        if out.get('requested_by', req) != req:
            raise PermissionError("approval requested_by cannot change")
        out['requested_by'] = req
        if status == 'pending':
            if 'decided_by' in out or 'decided_at' in out:
                raise PermissionError("a pending approval has no decision fields")
            return out
        if p is None or not self._ann_is_admin(p):
            raise PermissionError("only an admin may decide an approval")
        if user in (req, owner):
            raise PermissionError("an approval cannot be decided by its requester or owner")
        if out.get('decided_by', user) != user:
            raise PermissionError("decided_by is set by the server")
        if 'decided_at' in out:
            raise PermissionError("decided_at is set by the server")
        for k in ('subject_kind', 'subject_id'):
            if out.get(k) != prev.get(k):
                raise PermissionError(f"approval {k} cannot change in a decision")
        out['decided_by'] = user
        out['decided_at'] = self._asset_now()
        return out

    def asset_get(self, asset_id: str) -> Dict[str, Any]:
        """Return a visible asset (with body). KeyError for unknown or invisible."""
        p = _SEC_CURRENT.get()
        return self._asset_out(self._asset_find(asset_id, p))

    def asset_list(self, kind: Optional[str] = None,
                   include_body: bool = False) -> List[Dict[str, Any]]:
        """Assets visible to the session principal, metadata only unless ``include_body``."""
        if kind is not None and kind not in self._ASSET_KINDS:
            raise ValueError(f"asset kind must be one of {self._ASSET_KINDS}")
        p = _SEC_CURRENT.get()
        if not self._assets_readable():
            return []
        rows = self._asset_rows({'kind': kind} if kind is not None else None)
        out = [self._asset_out(r, include_body) for r in rows if self._asset_visible(r, p)]
        out.sort(key=lambda a: (a['name'], a['id']))
        return out

    def asset_delete(self, asset_id: str, expected_version: int) -> bool:
        """Delete an asset (owner or admin) when ``expected_version`` matches.

        Raises:
            KeyError: unknown or invisible. PermissionError: not owner/admin.
            AssetVersionConflict: version mismatch.
        """
        p = _SEC_CURRENT.get()
        if isinstance(expected_version, bool) or not isinstance(expected_version, int):
            raise ValueError("expected_version (int) is required")
        self._assets_ensure()
        with self._asset_lock:
            with self._asset_txn() as tx:
                cur = self._asset_find(asset_id, p, tx)
                if not (self._ann_is_admin(p) or cur['owner'] == p.user):
                    self._asset_deny(p, "only the owner or an admin may delete an asset")
                if cur['version'] != expected_version:
                    raise AssetVersionConflict(cur['version'])
                self.delete(self._ASSETS, {'id': asset_id}, txn_id=tx)
        self._asset_audit('asset_delete', asset_id, None, p)
        return True

    def asset_import(self, items: List[Dict[str, Any]],
                     actor: Optional[str] = None) -> List[Dict[str, Any]]:
        """Create up to 100 assets, all PRIVATE to the caller, all-or-nothing.

        Each item is ``{kind, name, body, visibility?}``; a requested visibility
        is ignored. Validated in full before anything is written; one txn.
        """
        p, owner = self._asset_identity(actor)
        if not isinstance(items, list) or not items:
            raise ValueError("asset_import: items must be a non-empty list")
        if len(items) > self._ASSET_MAX_IMPORT:
            raise ValueError(f"asset_import: at most {self._ASSET_MAX_IMPORT} items")
        import secrets
        now = self._asset_now()
        rows = []
        for i, it in enumerate(items):
            if not isinstance(it, dict) or set(it) - {'kind', 'name', 'body', 'visibility', 'roles'}:
                raise ValueError(f"asset_import: item {i} must be {{kind, name, body, visibility?}}")
            try:
                if it.get('kind') == 'approval':
                    it = dict(it, body=self._approval_check(it.get('body'), p, owner, None))
                text, _ = self._asset_validate(it.get('kind'), it.get('name'), it.get('body'),
                                               'private', None)
            except ValueError as e:
                raise ValueError(f"asset_import: item {i}: {e}") from None
            rows.append({'id': 'a_' + secrets.token_urlsafe(16), 'kind': it['kind'],
                         'name': it['name'], 'owner': owner, 'visibility': 'private',
                         'roles': '[]', 'body': text, 'version': 1,
                         'created': now, 'updated': now})
        self._assets_ensure()
        with self._asset_lock:
            with self._asset_txn() as tx:
                if self._asset_count_owner(owner, tx) + len(rows) > self._ASSET_MAX_PER_OWNER:
                    raise ValueError(f"asset cap reached: {self._ASSET_MAX_PER_OWNER} per owner")
                for r in rows:
                    self.insert(self._ASSETS, r, txn_id=tx)
        for r in rows:
            self._asset_audit('asset_import', r['id'], actor, p)
        return [self._asset_out(r) for r in rows]

    def asset_run(self, asset_id: str, params: Optional[List[Any]] = None,
                  max_rows: int = 10000) -> Dict[str, Any]:
        """Run a saved ``query`` asset AS THE VIEWER (RLS, masking, ACL apply).

        Only one read-only SELECT (parser-checked, no RETURNING). ``max_rows`` is
        clamped to 10000 (lower allowed). No statement timeout (SQL-TIMEOUT).

        Returns:
            ``{columns, rows (lists), truncated, elapsed_ms}``.
        """
        import time
        from services.data_plane.optional.query.sql_service import SQLQueryService
        from services.data_plane.optional.query.sql_parser import SQLParser
        if isinstance(max_rows, bool) or not isinstance(max_rows, int) or max_rows < 1:
            raise ValueError("max_rows must be a positive int")
        cap = min(max_rows, self._ASSET_MAX_ROWS)
        p = _SEC_CURRENT.get()
        a = self._asset_out(self._asset_find(asset_id, p))
        if a['kind'] != 'query':
            raise ValueError("only a 'query' asset can run")
        sql = a['body'].get('sql')
        refuse = ValueError("asset_run: only a single read-only SELECT may run")
        if not isinstance(sql, str) or SQLQueryService._statement_count(sql) != 1:
            raise refuse
        try:
            plan = SQLParser().parse(sql)
        except Exception:  # noqa: BLE001 - unparsable = not a plain SELECT
            raise refuse from None
        if not isinstance(plan, dict) or plan.get('type') != 'SELECT' \
                or plan.get('returning') is not None or self._asset_has_returning(sql):
            raise refuse
        if params is None:
            params = a['body'].get('params')
        if params is not None and not isinstance(params, (list, tuple)):
            raise ValueError("params must be a list")
        t0 = time.monotonic()
        res = self.execute_sql(sql, list(params) if params is not None else None)
        elapsed = round((time.monotonic() - t0) * 1000.0, 3)
        rows = list(res) if isinstance(res, list) else []
        truncated = len(rows) > cap
        rows = rows[:cap]
        columns: List[str] = []
        for r in rows:
            for k in r:
                if k not in columns:
                    columns.append(k)
        return {'columns': columns, 'rows': [[r.get(c) for c in columns] for r in rows],
                'truncated': truncated, 'elapsed_ms': elapsed}

    # -- row TTL (F9b): <data_dir>/row_ttl.json + RowTTLPurgeTask --------------

    def _init_row_ttl(self, cfg: Dict[str, Any]) -> None:
        """Load TTL table registrations and start the purge task if any exist."""
        import os
        self._row_ttl: Dict[str, str] = {}
        self._row_ttl_task = None
        self._row_ttl_interval = float(cfg.get('row_ttl_interval', 60.0))
        self._row_ttl_jitter = float(cfg.get('row_ttl_jitter', 0.0))
        self._row_ttl_path = None
        self._row_ttl_lock = threading.RLock()  # one purge at a time; drop waits for it
        if _is_durable(cfg):
            self._row_ttl_path = os.path.join(cfg.get('data_dir', './data'), 'row_ttl.json')
            defs = self._load_json_strict(self._row_ttl_path, dict)
            for table, col in defs.items():
                if self._registry.storage.table_exists(table):
                    self._row_ttl_register(table, col)

    def _row_ttl_register(self, table: str, ttl_column: str) -> None:
        self._row_ttl[table] = ttl_column
        if self._row_ttl_task is None:
            from services.data_plane.optional.maintenance.row_ttl_task import RowTTLPurgeTask
            self._row_ttl_task = RowTTLPurgeTask(self.purge_expired_rows,
                                                 interval_seconds=self._row_ttl_interval,
                                                 jitter_seconds=self._row_ttl_jitter)
        self._row_ttl_task.register_table(table, ttl_column)
        self._row_ttl_task.start()

    def _row_ttl_forget(self, table: str) -> None:
        if table not in self.__dict__.get('_row_ttl', {}):
            return
        with self._row_ttl_lock:
            if self._row_ttl.pop(table, None) is None:
                return
        if self._row_ttl_task is not None:
            self._row_ttl_task.unregister_table(table)
        if self._row_ttl_path:
            self._atomic_write_json(self._row_ttl_path, dict(self._row_ttl))

    def set_row_ttl(self, table: str, ttl_column: Optional[str]) -> None:
        """Expire rows of ``table`` once ``ttl_column`` (epoch seconds or datetime) is <= now.

        A background ``RowTTLPurgeTask`` calls ``purge_expired_rows`` every
        ``row_ttl_interval`` seconds (config, default 60). Persisted in
        ``<data_dir>/row_ttl.json`` and re-registered on reopen. Pass
        ``ttl_column=None`` to stop expiring the table.

        Raises:
            KeyError: unknown table or column.
        """
        if not self._registry.storage.table_exists(table) or is_internal_table(table):
            raise KeyError(f"Unknown table: {table}")
        if ttl_column is None:
            self._row_ttl_forget(table)
            return
        if ttl_column not in self._registry.catalog.get_schema(table):
            raise KeyError(f"Unknown column in '{table}': {ttl_column!r}")
        self._row_ttl_register(table, ttl_column)
        if self._row_ttl_path:
            self._atomic_write_json(self._row_ttl_path, dict(self._row_ttl))

    def get_row_ttl(self) -> Dict[str, str]:
        """``{table: ttl_column}`` for every table with row TTL."""
        return dict(self.__dict__.get('_row_ttl', {}))

    def purge_expired_rows(self, table: str) -> int:
        """Delete rows of ``table`` whose TTL column is <= now, in one transaction.

        Goes through the facade ``delete`` so the undo journal, constraints,
        triggers, indexes and committed-only feeds all see the deletes.

        Returns:
            Number of rows deleted.

        Raises:
            KeyError: ``table`` has no row TTL.
        """
        lock = self.__dict__.get('_row_ttl_lock')
        if lock is None:
            raise KeyError(f"Table '{table}' has no row TTL")
        with lock:
            return self._purge_expired_rows_locked(table)

    def _purge_expired_rows_locked(self, table: str) -> int:
        import datetime as _dt
        col = self._row_ttl.get(table)
        if col is None:
            raise KeyError(f"Table '{table}' has no row TTL")
        import time as _time
        now = _time.time()

        def expired(row: Dict[str, Any]) -> bool:
            v = row.get(col)
            if v is None or isinstance(v, bool):
                return False
            if isinstance(v, _dt.datetime):
                v = v.timestamp() if v.tzinfo else v.replace(tzinfo=_dt.timezone.utc).timestamp()
            elif isinstance(v, str):
                try:
                    d = _dt.datetime.fromisoformat(v)
                except ValueError:
                    return False
                v = d.timestamp() if d.tzinfo else d.replace(tzinfo=_dt.timezone.utc).timestamp()
            elif not isinstance(v, (int, float)):
                return False
            return v <= now

        tx = self.begin_transaction()
        try:
            with _sec_pred_exempt(expired):  # AUD30-UNSET-F3a
                n = self.delete(table, expired, txn_id=tx)
            self.commit_transaction(tx)
        except BaseException:
            try:
                self.rollback_transaction(tx)
            except Exception:  # noqa: BLE001 - surface the original error
                pass
            raise
        return int(n or 0)

    # ============================================================================
    # Phase 5 API Methods
    # ============================================================================

    # Blob methods
    def blob_put(self, blob_id: str, data: Union[bytes, Any, str, 'os.PathLike'],
                 metadata: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        """Store a blob with automatic chunking.

        ``data`` may be bytes, a str (stored as UTF-8 content, never opened as a
        path), a binary file object, or an ``os.PathLike`` path whose file is
        read. Use :meth:`blob_put_file` to store a file given a str path.
        """
        if not self._registry.blob:
            raise NotImplementedError("Blob service not available")
        if isinstance(data, str):
            data = data.encode('utf-8')
        return self._registry.blob.put(blob_id, data, metadata)

    def blob_put_file(self, blob_id: str, path: Union[str, 'os.PathLike'],
                      metadata: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        """Store the contents of the file at ``path`` as a blob (streamed)."""
        if not self._registry.blob:
            raise NotImplementedError("Blob service not available")
        with open(path, 'rb') as f:
            return self._registry.blob.put(blob_id, f, metadata)

    def blob_get(self, blob_id: str, byte_range: Optional[Tuple[int, int]] = None) -> Optional[bytes]:
        """Retrieve a blob or byte range."""
        if not self._registry.blob:
            raise NotImplementedError("Blob service not available")
        return self._registry.blob.get(blob_id, byte_range)

    def blob_iter(self, blob_id: str,
                  byte_range: Optional[Tuple[int, int]] = None) -> Iterator[bytes]:
        """Stream a blob (or byte range) one chunk at a time (AUD25-BLOB-3).

        Same gate as :meth:`blob_get` (``blob_store`` SELECT ACL / store
        class, checked when called); memory is bounded by the chunk size.
        Errors from the service (``KeyError`` unknown blob, ``ValueError``
        bad range or a chunk reclaimed mid-stream) surface on iteration.
        """
        if not self._registry.blob:
            raise NotImplementedError("Blob service not available")
        it = getattr(self._registry.blob, 'iter_chunks', None)
        if it is None:
            raise NotImplementedError("blob service has no streaming read")
        return it(blob_id, byte_range)

    def blob_delete(self, blob_id: str) -> bool:
        """Delete a blob."""
        if not self._registry.blob:
            raise NotImplementedError("Blob service not available")
        return self._registry.blob.delete(blob_id)

    def blob_stat(self, blob_id: str) -> Optional[Dict[str, Any]]:
        """Get blob metadata."""
        if not self._registry.blob:
            raise NotImplementedError("Blob service not available")
        return self._registry.blob.stat(blob_id)

    def blob_list(self, prefix: Optional[str] = None) -> List[str]:
        """List all blob IDs."""
        if not self._registry.blob:
            raise NotImplementedError("Blob service not available")
        return self._registry.blob.list_blobs(prefix)

    def blob_stats(self) -> Dict[str, Any]:
        """Get blob service statistics (admin-only for bound principals, AUD9-12)."""
        self._sec_require_admin('blob_stats')
        if not self._registry.blob:
            raise NotImplementedError("Blob service not available")
        return self._registry.blob.get_stats()

    def blob_gc(self, dry_run: Optional[bool] = None, confirm: bool = False) -> Dict[str, Any]:
        """Reclaim unreferenced blob chunks.

        AUD9-12: report-only by default; chunks are deleted only when
        ``confirm=True`` is passed (``dry_run=False`` alone stays a dry run;
        ``dry_run=True`` always wins).
        """
        if not isinstance(confirm, bool):
            raise ValueError("confirm must be a bool")
        if not self._registry.blob:
            raise NotImplementedError("Blob service not available")
        return self._registry.blob.gc(dry_run=(not confirm) or dry_run is True)

    def blob_verify(self, blob_id: Optional[str] = None) -> Dict[str, Any]:
        """Verify chunk hashes of one blob, or of every blob when ``blob_id`` is None.

        Returns the per-blob report for a single id, else
        ``{'valid': bool, 'blobs': {blob_id: report}}``.
        """
        if not self._registry.blob:
            raise NotImplementedError("Blob service not available")
        blob = self._registry.blob
        if blob_id is not None:
            return blob.verify_integrity(blob_id)
        reports = {b: blob.verify_integrity(b) for b in blob.list_blobs()}
        return {'valid': all(r.get('valid') for r in reports.values()), 'blobs': reports}

    def blob_set_compression(self, algo: str) -> None:
        """Set compression ('none', 'zlib', 'gzip') for newly stored blob chunks."""
        if not self._registry.blob:
            raise NotImplementedError("Blob service not available")
        self._registry.blob.set_compression(algo)

    def blob_set_tier(self, blob_id: str, tier: str) -> bool:
        """Set a blob's storage tier ('hot', 'warm', 'cold', 'archive')."""
        if not self._registry.blob:
            raise NotImplementedError("Blob service not available")
        return self._registry.blob.set_tier(blob_id, tier)

    def blob_auto_tier(self, blob_id: str) -> Dict[str, Any]:
        """Assign a blob's tier from its access count."""
        if not self._registry.blob:
            raise NotImplementedError("Blob service not available")
        return self._registry.blob.auto_tier(blob_id)

    def blob_tier_stats(self) -> Dict[str, Any]:
        """Get per-tier blob counts, sizes and access statistics."""
        if not self._registry.blob:
            raise NotImplementedError("Blob service not available")
        return self._registry.blob.get_tier_stats()

    # Media API methods
    # Per-file ownership: with a principal bound, uploads record the user as
    # owner; read/delete need owner or admin; ownerless (legacy) files are
    # admin-only. No principal bound = trusted embedded use (unrestricted).
    def _media_svc(self) -> Any:
        if not self._registry.media_api:
            raise NotImplementedError("Media API service not available")
        return self._registry.media_api

    def _media_is_admin(self, p: Any) -> bool:
        g = self._sec_gate
        if g is None:
            return p.has_role('admin')
        return bool(g.bypasses(p))

    def _media_allowed(self, meta: Optional[Dict[str, Any]], p: Any) -> bool:
        if p is None or meta is None or self._media_is_admin(p):
            return True
        owner = meta.get('owner')
        return owner is not None and owner == p.user

    def _media_check(self, file_id: str, what: str) -> None:
        p = _SEC_CURRENT.get()
        if p is None:
            return
        meta = self._media_svc().get_metadata(file_id)
        if not self._media_allowed(meta, p):
            raise PermissionError(
                f"media {what} of '{file_id}' denied: not the owner or an admin")

    def media_upload(self, file_id: str, data: bytes, content_type: str,
                     metadata: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        """Upload a media file; the bound principal (if any) becomes its owner.

        Raises:
            PermissionError: replacing a file the principal does not own
        """
        svc = self._media_svc()
        self._media_check(file_id, 'overwrite')
        p = _SEC_CURRENT.get()
        with self._media_ro_map():
            return svc.upload(file_id, data, content_type, metadata,
                              owner=p.user if p is not None else None)

    @staticmethod
    @contextlib.contextmanager
    def _media_ro_map():
        """AUD25-MEDIA-1: a read-only media service refuses like the engine."""
        from services.data_plane.optional.media_api.media_service import MediaReadOnlyError
        try:
            yield
        except MediaReadOnlyError as e:
            raise EngineReadOnlyError() from e

    def media_download(self, file_id: str) -> Optional[Dict[str, Any]]:
        """Download a media file (owner or admin when a principal is bound)."""
        self._media_check(file_id, 'download')
        return self._media_svc().download(file_id)

    def media_download_range(self, file_id: str, start: int, end: int) -> Optional[Dict[str, Any]]:
        """Download a byte range of a media file (owner or admin)."""
        self._media_check(file_id, 'download')
        return self._media_svc().download_range(file_id, start, end)

    def media_delete(self, file_id: str) -> bool:
        """Delete a media file (owner or admin)."""
        self._media_check(file_id, 'delete')
        with self._media_ro_map():
            return self._media_svc().delete_file(file_id)

    def media_get_metadata(self, file_id: str) -> Optional[Dict[str, Any]]:
        """Get media file metadata (owner or admin)."""
        self._media_check(file_id, 'metadata read')
        return self._media_svc().get_metadata(file_id)

    def media_list(self, content_type_filter: Optional[str] = None) -> List[Dict[str, Any]]:
        """List media files; non-admin principals see only files they own."""
        files = self._media_svc().list_files(content_type_filter)
        p = _SEC_CURRENT.get()
        return [f for f in files if self._media_allowed(f, p)]

    def media_stats(self) -> Dict[str, Any]:
        """Get media API statistics."""
        self._sec_require_admin('media_stats')  # AUD3-1/2: unfiltered results / stats
        if not self._registry.media_api:
            raise NotImplementedError("Media API service not available")
        return self._registry.media_api.get_stats()

    # Streaming methods
    def stream_start_upload(self, session_id: str, total_size: int,
                           metadata: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        """Start a resumable upload session."""
        if not self._registry.streaming:
            raise NotImplementedError("Streaming service not available")
        return self._registry.streaming.start_upload(session_id, total_size, metadata)

    def stream_upload_chunk(self, session_id: str, chunk_data: bytes,
                            chunk_offset: int = -1) -> Dict[str, Any]:
        """Upload a chunk of data. chunk_offset is auto-tracked if omitted."""
        if not self._registry.streaming:
            raise NotImplementedError("Streaming service not available")
        if chunk_offset < 0:
            # AUD5-7: the service's session state is the single source of the
            # next offset (no facade-side dict: no leak, no drift on rejects).
            # Append at the end of the contiguous prefix; one engine-wide lock
            # makes read-offset + upload atomic for concurrent auto appends.
            svc = self._registry.streaming
            with self.__dict__.setdefault('_stream_append_lock', threading.Lock()):
                try:
                    offset = svc.contiguous_end(session_id)
                except ValueError:
                    offset = 0  # unknown session: upload_chunk raises below
                return svc.upload_chunk(session_id, chunk_data, offset)
        else:
            offset = chunk_offset
        return self._registry.streaming.upload_chunk(session_id, chunk_data, offset)

    def stream_complete_upload(self, session_id: str) -> Dict[str, Any]:
        """Complete an upload session."""
        if not self._registry.streaming:
            raise NotImplementedError("Streaming service not available")
        return self._registry.streaming.complete_upload(session_id)

    def stream_get_status(self, session_id: str) -> Optional[Dict[str, Any]]:
        """Get upload session status."""
        if not self._registry.streaming:
            raise NotImplementedError("Streaming service not available")
        return self._registry.streaming.get_upload_status(session_id)

    def stream_cancel(self, session_id: str) -> bool:
        """Cancel an upload session."""
        if not self._registry.streaming:
            raise NotImplementedError("Streaming service not available")
        return self._registry.streaming.cancel_upload(session_id)

    def stream_list_sessions(self, status_filter: Optional[str] = None) -> List[Dict[str, Any]]:
        """List upload sessions."""
        if not self._registry.streaming:
            raise NotImplementedError("Streaming service not available")
        return self._registry.streaming.list_sessions(status_filter)

    def _streaming(self) -> Any:
        if not self._registry.streaming:
            raise NotImplementedError("Streaming service not available")
        return self._registry.streaming

    def stream_create_ingestion(self, stream_name: str) -> Dict[str, Any]:
        """Create a named ingestion stream (persisted with file storage)."""
        return self._streaming().create_ingestion_stream(stream_name)

    def stream_ingest(self, stream_name: str, records: List[Dict[str, Any]]) -> Dict[str, Any]:
        """Append records to an ingestion stream (backpressure errors propagate)."""
        return self._streaming().ingest(stream_name, records)

    def stream_consume(self, stream_name: str, offset: int = 0,
                       limit: int = 100) -> Dict[str, Any]:
        """Read up to ``limit`` records of a stream from ``offset``."""
        return self._streaming().consume(stream_name, offset, limit)

    def stream_ack(self, stream_name: str, offset: int) -> Dict[str, Any]:
        """Mark every record before ``offset`` consumed (frees capacity)."""
        return self._streaming().ack(stream_name, offset)

    def stream_create_multipart(self, blob_id: str, num_parts: int) -> Dict[str, Any]:
        """Start a multipart upload (memory-only by design). Returns ``upload_id``."""
        return self._streaming().create_multipart_upload(blob_id, num_parts)

    def stream_upload_part(self, upload_id: str, part_num: int, data: bytes) -> Dict[str, Any]:
        """Upload one part of a multipart upload."""
        return self._streaming().upload_part(upload_id, part_num, data)

    def stream_complete_multipart(self, upload_id: str) -> Dict[str, Any]:
        """Assemble all parts of a multipart upload."""
        return self._streaming().complete_multipart(upload_id)

    # MPP (docs/design/DISTRIBUTED_FACADE.md): opt-in, read-only parallel aggregate.
    #: AR-3 default caps for :meth:`mpp_query` (source rows, wall-clock seconds).
    _MPP_MAX_ROWS = 1_000_000
    _MPP_DEADLINE_S = 30.0

    def enable_mpp(self, workers: int = 4, max_rows: Optional[int] = None,
                   deadline_s: Optional[float] = None) -> None:
        """Enable :meth:`mpp_query` with ``workers`` partitions/threads per query.

        Not faster than ``select`` under the GIL; it exists for API uniformity
        and the partial-aggregate merger.

        Args:
            max_rows: cap on source rows per query (default ``_MPP_MAX_ROWS``).
            deadline_s: wall-clock budget per query (default ``_MPP_DEADLINE_S``).
                Per-call overrides in :meth:`mpp_query` may only lower these.
        """
        if not isinstance(workers, int) or isinstance(workers, bool) or workers < 1:
            raise ValueError("workers must be a positive int")
        from services.data_plane.optional.distributed.mpp_executor import MPPExecutor
        mr = self._MPP_MAX_ROWS if max_rows is None else MPPExecutor._check_max_rows(max_rows)
        dl = (self._MPP_DEADLINE_S if deadline_s is None
              else MPPExecutor._check_deadline(deadline_s))
        self.__dict__['_mpp_executor'] = MPPExecutor(num_workers=workers,
                                                     data_source=self._mpp_source,
                                                     max_rows=mr, deadline_s=dl)
        self.__dict__['_mpp_caps'] = (mr, dl)
        self.__dict__['_mpp_slots'] = threading.BoundedSemaphore(
            self._mpp_max_concurrent_cfg())
        self.__dict__['_mpp_txn'] = threading.local()

    def disable_mpp(self) -> None:
        """Disable :meth:`mpp_query` (idempotent)."""
        self.__dict__.pop('_mpp_executor', None)

    def _mpp_source(self, table: str) -> List[Dict[str, Any]]:
        # AUD5-4 F1: a table the bound principal cannot read raises exactly like a
        # missing one (returning 0 rows was an existence oracle).
        if isinstance(table, str) and table and (
                not self._registry.catalog.table_exists(table)
                or (self._sec_principal() is not None and not self.security_can_read(table))):
            raise KeyError(f"Unknown table: {table}")
        if not isinstance(table, str) or not table or is_internal_table(table) \
                or table in (self._FTS_DOCS, self._VEC_DOCS):
            raise ValueError(f"mpp_query cannot read table {table!r}")
        if not self._registry.catalog.table_exists(table):
            raise KeyError(f"Unknown table: {table}")
        # select(): S lock (txn-held or statement read gate), copy, RLS + masking.
        # AR-3: the per-row predicate counts scanned rows and checks the deadline,
        # so the scan stops at max_rows + 1 and nothing is copied past the cap.
        tl = self.__dict__['_mpp_txn']
        max_rows, deadline = getattr(tl, 'limits', (None, None))
        if max_rows is None and deadline is None:
            return self.select(table, None, getattr(tl, 'txn', None))
        from services.data_plane.optional.distributed.mpp_executor import MPPLimitError
        import time
        clock = self.__dict__.get('_mpp_clock', time.monotonic)
        seen = [0]
        raw = [0]

        def tick(_row: Dict[str, Any]) -> bool:
            # AR-3 r3: deadline on every 64th RAW row, before RLS, so a table
            # with 0 visible rows cannot be scanned past the deadline.
            raw[0] += 1
            if deadline is not None and (raw[0] & 63) == 1 and clock() > deadline:
                raise MPPLimitError(MPPLimitError.MSG_DEADLINE)
            return True

        def bound(_row: Dict[str, Any]) -> bool:
            seen[0] += 1
            if max_rows is not None and seen[0] > max_rows:
                raise MPPLimitError(MPPLimitError.MSG_ROWS)
            return True
        txn = getattr(tl, 'txn', None)
        p = self._sec_principal() if _SEC_CURRENT.get() is not None else None
        if p is not None:
            # AR-3 r2: bound principal: count visible rows (after RLS, masking,
            # hiding) inside the storage scan, so a masked/hidden-column table
            # no longer fetches the whole table before the cap applies.
            if table in (self._FTS_DOCS, self._VEC_DOCS):
                raise KeyError(f"Unknown table: {table}")
            self._sec_txn_owner(txn, 'select')
            rows = self._sec_select(table, None, txn, p, vis_pred=bound, raw_pred=tick)
        else:
            rows = self.select(table, lambda r: tick(r) and bound(r), txn)
        if deadline is not None and clock() > deadline:
            raise MPPLimitError(MPPLimitError.MSG_DEADLINE)
        return rows

    def mpp_query(self, query: Dict[str, Any], txn_id: Optional[str] = None,
                  max_rows: Optional[int] = None,
                  deadline_s: Optional[float] = None) -> Dict[str, Any]:
        """Run a dict-described scan/filter/aggregate across MPP workers.

        The table is read once through :meth:`select` (locks, copy-on-read,
        RLS/masking), then partitioned in memory; nothing is written.

        Returns:
            ``rows``, ``row_count``, ``stages_executed``, ``elapsed_ms``, ``workers_used``.

        Raises:
            NotImplementedError: MPP not enabled. ValueError: bad query / internal
            table / override above the :meth:`enable_mpp` caps. MPPWorkerError: a
            worker failed. PermissionError: denied table. MPPLimitError: more than
            ``max_rows`` source rows or ``deadline_s`` exceeded (AR-3).
        """
        ex = self.__dict__.get('_mpp_executor')
        if ex is None:
            raise NotImplementedError("MPP not enabled; call enable_mpp()")
        if not isinstance(query, dict):
            raise ValueError("query must be a dict")
        from services.data_plane.optional.distributed.mpp_executor import MPPExecutor
        cap_rows, cap_dl = self.__dict__.get('_mpp_caps', (None, None))
        if max_rows is not None:
            max_rows = MPPExecutor._check_max_rows(max_rows)
            if cap_rows is not None and max_rows > cap_rows:
                raise ValueError("max_rows exceeds the enable_mpp cap")
        if deadline_s is not None:
            deadline_s = MPPExecutor._check_deadline(deadline_s)
            if cap_dl is not None and deadline_s > cap_dl:
                raise ValueError("deadline_s exceeds the enable_mpp cap")
        mr = cap_rows if max_rows is None else max_rows
        dl = cap_dl if deadline_s is None else deadline_s
        import time
        clock = self.__dict__.get('_mpp_clock', time.monotonic)
        # AR-3 r2: engine-wide concurrency cap; excess callers fail fast.
        slots = self.__dict__.get('_mpp_slots')
        if slots is not None and not slots.acquire(blocking=False):
            from services.data_plane.optional.distributed.mpp_executor import MPPLimitError
            raise MPPLimitError("too many concurrent MPP queries")
        # AR-3 r3: nothing between the acquire and the try, so any exception
        # (incl. KeyboardInterrupt) releases the slot.
        try:
            tl = self.__dict__['_mpp_txn']
            prev = (getattr(tl, 'txn', None), getattr(tl, 'limits', (None, None)))
            tl.txn = txn_id
            tl.limits = (mr, None if dl is None else clock() + dl)
            try:
                if not query.get('table'):
                    raise ValueError("query needs a 'table'")
                return ex.execute(query, max_rows=mr, deadline_s=dl)
            finally:
                tl.txn, tl.limits = prev
        finally:
            if slots is not None:
                slots.release()

    #: AR-3 r2: default engine-wide cap on concurrent mpp_query calls.
    _MPP_MAX_CONCURRENT = 4

    def _mpp_max_concurrent_cfg(self) -> int:
        """``mpp_max_concurrent`` from the engine config (default 4)."""
        v = self.__dict__.get('mpp_max_concurrent', self._MPP_MAX_CONCURRENT)
        if not isinstance(v, int) or isinstance(v, bool) or v < 1:
            raise ValueError("mpp_max_concurrent must be a positive int")
        return v

    def stream_stats(self) -> Dict[str, Any]:
        """Get streaming service statistics."""
        if not self._registry.streaming:
            raise NotImplementedError("Streaming service not available")
        return self._registry.streaming.get_stats()

    # Vector index methods
    def vector_add(self, vector_id: str, vector: List[float],
                   metadata: Optional[Dict[str, Any]] = None,
                   txn_id: Optional[str] = None) -> None:
        """Add (or replace) a vector in the index.

        Stored in the hidden ``__vec_docs`` table and fed to the vector index on
        commit, so it survives reopen (file storage), a rolled-back add is never
        indexed, and committed adds/deletes replicate (VEC_ADD / VEC_REMOVE ops).

        Raises:
            ValueError: invalid vector or dimension mismatch.
        """
        # AUD4-9: standalone corpus writes are admin-only for bound principals.
        self._sec_require_admin('vector_add')
        if not self._registry.vector_index:
            raise NotImplementedError("Vector index service not available")
        import json
        err = self._vector_error(vector, self._registry.vector_index.get_stats().get('dimension'))
        if err:
            raise ValueError(err)
        # AUD4-2: the index's own check (finite, cosine non-zero) BEFORE any
        # write, so a vector the feed would refuse never lands in __vec_docs.
        check = getattr(self._registry.vector_index, 'validate_vector', None)
        floats = check(vector) if check else [float(x) for x in vector]
        # AUD4-5: metadata cap (shared advanced_vector limit) and strict JSON
        # BEFORE any write; non-JSON / NaN metadata raises ValueError.
        from services.data_plane.optional.advanced_vector.validation import validate_metadata
        validate_metadata(metadata)
        try:
            md_json = (json.dumps(metadata, allow_nan=False)
                       if metadata is not None else None)
        except (TypeError, ValueError) as e:
            raise ValueError(f"metadata is not JSON-serialisable: {type(e).__name__}") from None
        self._vec_docs_ensure()
        vid = str(vector_id)
        vals = {'vector': floats, 'metadata': md_json}
        q = lambda r: r.get('id') == vid  # noqa: E731
        # VEC-DOCS-UNIQUE: update-then-insert runs in ONE txn (the caller's, or
        # an internal one for autocommit), so the table X lock taken by the
        # update (strict 2PL) is held through the insert: no duplicate rows.
        # With constraints enabled UNIQUE(id) also backs this; a violation
        # (a writer outside this path) is retried as an update.
        from services.data_plane.core.constraints.interface import ConstraintViolationError
        own = txn_id is None
        tx = self.begin_transaction() if own else txn_id
        try:
            with self._internal_dml():
                for _ in range(3):
                    if self.update(self._VEC_DOCS, q, vals, txn_id=tx) > 0:
                        break
                    try:
                        self.insert(self._VEC_DOCS, {'id': vid, **vals}, txn_id=tx)
                        break
                    except ConstraintViolationError:
                        continue  # a concurrent add of the same id won: update it
                else:
                    raise RuntimeError(f"vector_add({vid!r}): lost the insert race repeatedly")
            if own:
                self.commit_transaction(tx)
        except BaseException:
            if own:
                self.rollback_transaction(tx)
            raise

    def _vec_docs_ensure(self) -> None:
        """Trusted wrapper (internal reads are hidden from bound principals)."""
        with self._trusted():
            self._vec_docs_ensure_impl()

    def _vec_docs_ensure_impl(self) -> None:
        """Create and feed-register the hidden ``__vec_docs`` table on first use."""
        t = self._VEC_DOCS
        if 'vector' in self._feed_tables.get(t, {}) and self.__dict__.get('_vec_uq_ok'):
            return
        with self._ddl_lock():  # check + create atomic vs a concurrent first use
            if not self._registry.storage.table_exists(t):
                self.create_table(t, {'id': str, 'vector': list, 'metadata': str},
                                  _internal=True)
        self._vec_docs_dedupe()
        self._internal_unique_id_ensure(t)  # VEC-DOCS-UNIQUE (idempotent)
        self.__dict__['_vec_uq_ok'] = True
        self._feed_register(t, 'vector', {'vector_column': 'vector', 'key_column': 'id',
                                          'metadata_column': 'metadata', 'raw_ids': True})

    def _vec_docs_dedupe(self) -> None:
        """VEC-DOCS-UNIQUE migration: a ``__vec_docs`` written before UNIQUE(id)
        may hold duplicate ids. Keep the newest and delete the rest in one txn,
        so UNIQUE(id) can be added and the table still opens. No-op when ids
        are already unique.

        "Newest" = highest insert sequence, never iteration order or rid (rids
        are random). memory/file append rows in insert order and btree keys are
        increasing ints, so their scan order is insert order. lsm keys are the
        decimal ``next_id`` counter but scan lexicographically ("10" < "9"), so
        on lsm rows are ranked by ``int(key)``. Legacy ``vector_add`` updated
        every duplicate in place, so the highest-sequence row is the last
        insert and carries the last value written."""
        t = self._VEC_DOCS
        c = self._registry.constraints
        uniques = getattr(c, 'uniques', None) if c else None
        if uniques is not None and any(list(u.unique_columns) == ['id']
                                       for u in uniques.get_uniques(t)):
            return
        rows = self._select_nowait(t, None)
        st = self._registry.storage
        st = getattr(st, '_default', st)  # MultiEngineStorageService wrapper
        ent = getattr(st, '_tables', {}).get(t) if hasattr(st, '_locked_table') else None
        if isinstance(ent, dict) and hasattr(ent.get('engine'), 'scan'):
            with st._locked_table(t) as tab:  # lsm: rank by numeric key
                kv = [(k, v) for k, v in tab['engine'].scan()]
            if all(str(k).isdigit() for k, _v in kv):
                kv.sort(key=lambda p: int(p[0]))
                rows = [{f: x for f, x in v.items() if f != rid_mod.RID_KEY}
                        for _k, v in kv]
        last: Dict[Any, Dict[str, Any]] = {}
        count: Dict[Any, int] = {}
        for r in rows:
            last[r.get('id')] = r
            count[r.get('id')] = count.get(r.get('id'), 0) + 1
        dup = [i for i, n in count.items() if n > 1]
        if not dup:
            return
        _LOG.warning("__vec_docs: %d duplicate id(s); keeping the newest row of each",
                     len(dup))
        tx = self.begin_transaction()
        try:
            with self._internal_dml():
                for i in dup:
                    self.delete(t, lambda r, i=i: r.get('id') == i, txn_id=tx)
                    self.insert(t, dict(last[i]), txn_id=tx)
            self.commit_transaction(tx)
        except BaseException:
            self.rollback_transaction(tx)
            raise

    def vector_search(self, query_vector: List[float], k: int = 10,
                     filters: Optional[Dict[str, Any]] = None) -> List[Dict[str, Any]]:
        """Search for k nearest neighbors.

        Raises:
            ValueError: ``filters`` is not None or a dict (AUD24-VEC-7b).
        """
        if not self._registry.vector_index:
            raise NotImplementedError("Vector index service not available")
        if filters is not None and not isinstance(filters, dict):
            raise ValueError("filters must be a dict or None")
        p = self._sec_retr_principal()
        if p is not None:
            vi = self._registry.vector_index
            return self._sec_retr_page(lambda n: vi.search(query_vector, n, filters),
                                       'vector', 'vector_id', k, p)
        return self._registry.vector_index.search(query_vector, k, filters)

    def vector_delete(self, vector_id: str, txn_id: Optional[str] = None) -> bool:
        """Delete a vector from the index (and from ``__vec_docs``)."""
        # AUD4-9: standalone corpus writes are admin-only for bound principals.
        self._sec_require_admin('vector_delete')
        if not self._registry.vector_index:
            raise NotImplementedError("Vector index service not available")
        if self._registry.storage.table_exists(self._VEC_DOCS):
            vid = str(vector_id)
            with self._internal_dml():
                n = self.delete(self._VEC_DOCS, lambda r: r.get('id') == vid, txn_id=txn_id)
            if n > 0:
                return True
        if txn_id is not None:
            return False
        return self._registry.vector_index.delete_vector(vector_id)

    def vector_get(self, vector_id: str) -> Optional[Dict[str, Any]]:
        """Get a vector by ID."""
        if not self._registry.vector_index:
            raise NotImplementedError("Vector index service not available")
        got = self._registry.vector_index.get_vector(vector_id)
        if got is None:
            return None
        p = self._sec_retr_principal()
        if p is not None:
            vis = self._sec_retrieval_filter([dict(got, vector_id=vector_id)],
                                             'vector', 'vector_id', p)
            return vis[0] if vis else None  # hidden == nonexistent
        return got

    def vector_stats(self) -> Dict[str, Any]:
        """Get vector index statistics.

        Counts are corpus-wide (include rows hidden from the viewer), so a bound
        non-admin principal gets only the index configuration
        (``dimension``, ``metric``), never counts (SEC-RETR-VIS).
        """
        if not self._registry.vector_index:
            raise NotImplementedError("Vector index service not available")
        st = self._registry.vector_index.get_stats()
        p = _SEC_CURRENT.get()
        if p is not None and self._sec_gate is not None and not self._sec_gate.bypasses(p):
            return {k: st.get(k) for k in ('dimension', 'metric') if k in st}
        return st

    # Time-series methods
    def ts_write_point(self, metric: str, timestamp: float, value: float,
                       tags: Optional[Dict[str, str]] = None) -> None:
        """Write a time-series data point."""
        if not self._registry.time_series_engine:
            raise NotImplementedError("Time-series engine not available")
        self._registry.time_series_engine.write_point(metric, timestamp, value, tags)

    def ts_write_batch(self, metric: str, points: List[Tuple[float, float, Optional[Dict]]]) -> None:
        """Write multiple time-series points."""
        if not self._registry.time_series_engine:
            raise NotImplementedError("Time-series engine not available")
        self._registry.time_series_engine.write_batch(metric, points)

    def ts_read_range(self, metric: str, start_time: float, end_time: float,
                     tags_filter: Optional[Dict[str, str]] = None,
                     downsample_resolution: Optional[str] = None) -> List[Tuple[float, float, Dict]]:
        """Read time-series data within a time range."""
        if not self._registry.time_series_engine:
            raise NotImplementedError("Time-series engine not available")
        return self._registry.time_series_engine.read_range(metric, start_time, end_time,
                                                            tags_filter, downsample_resolution)

    def ts_read_latest(self, metric: str, n: int = 1,
                      tags_filter: Optional[Dict[str, str]] = None) -> List[Tuple[float, float, Dict]]:
        """Read the latest N time-series points."""
        if not self._registry.time_series_engine:
            raise NotImplementedError("Time-series engine not available")
        return self._registry.time_series_engine.read_latest(metric, n, tags_filter)

    def ts_aggregate(self, metric: str, start_time: float, end_time: float,
                    aggregation: str = 'avg',
                    tags_filter: Optional[Dict[str, str]] = None) -> Optional[float]:
        """Aggregate time-series data."""
        if not self._registry.time_series_engine:
            raise NotImplementedError("Time-series engine not available")
        return self._registry.time_series_engine.aggregate(metric, start_time, end_time,
                                                          aggregation, tags_filter)

    def ts_apply_retention(self) -> int:
        """Apply retention policy to time-series data."""
        if not self._registry.time_series_engine:
            raise NotImplementedError("Time-series engine not available")
        return self._registry.time_series_engine.apply_retention()

    def ts_downsample(self, metric: str, resolution: str, aggregation: str = 'avg') -> int:
        """Downsample time-series data."""
        if not self._registry.time_series_engine:
            raise NotImplementedError("Time-series engine not available")
        return self._registry.time_series_engine.downsample(metric, resolution, aggregation)

    def ts_list_metrics(self) -> List[str]:
        """List all time-series metrics."""
        if not self._registry.time_series_engine:
            raise NotImplementedError("Time-series engine not available")
        return self._registry.time_series_engine.list_metrics()

    def ts_stats(self) -> Dict[str, Any]:
        """Get time-series engine statistics."""
        if not self._registry.time_series_engine:
            raise NotImplementedError("Time-series engine not available")
        return self._registry.time_series_engine.get_stats()

    # Column-store methods
    def cs_create_table(self, table_name: str, schema: Dict[str, type]) -> None:
        """Create a column-store table."""
        if not self._registry.column_store_engine:
            raise NotImplementedError("Column-store engine not available")
        with self._ddl_lock():  # BKP-L1
            self._cs_check_no_collision(table_name)
            self._registry.column_store_engine.create_table(table_name, schema)

    def _cs_check_no_collision(self, table_name: str) -> None:
        """BKP-L1: refuse a column-store name used by a row table or view."""
        self._ddl_check_name_free(table_name, 'column-store table')

    def _ddl_name_kind(self, name: str) -> Optional[str]:
        """BKP-L1 r2: which relation kind already uses ``name`` (case-sensitive,
        like the catalog): 'row table', 'column-store table', 'view' or None.
        Includes view names reserved by an in-flight view_create."""
        if name in self.__dict__.get('_ddl_pending_views', ()):
            return 'view'
        cs = self._registry.column_store_engine
        cs_names = set(cs.list_tables()) if cs else set()
        if self._registry.catalog.table_exists(name):
            return 'row table'
        if name in cs_names:
            return 'column-store table'
        if self._registry.storage.table_exists(name):
            return 'row table'
        views = self._registry.views
        if views is not None and views.get_view(name) is not None:
            return 'view'
        return None

    def _ddl_check_name_free(self, name: str, creating: str) -> None:
        """BKP-L1 r2: shared namespace check for row tables, views and column
        tables. Caller holds the DDL lock. ValueError if ``name`` is taken by
        any kind; fails closed if a lookup errors."""
        try:
            kind = self._ddl_name_kind(name)
        except Exception as e:  # noqa: BLE001
            raise ValueError(f"cannot check name '{name}': {e}") from e
        if kind is not None:
            raise ValueError(f"'{name}' already exists as a {kind}; "
                             f"a {creating} cannot use the same name")

    def cs_insert(self, table_name: str, row: Dict[str, Any]) -> None:
        """Insert a row into column-store."""
        if not self._registry.column_store_engine:
            raise NotImplementedError("Column-store engine not available")
        self._cs_check_finite(table_name, [row])  # AUD31-COL-4
        if _SEC_CURRENT.get() is not None:
            self._cs_check_insert_visible(table_name)  # AUD31-COL-3 r2
            self._sec_check_write(table_name, 'INSERT', None, row)
        with self._write_gate([table_name]):  # AUD31-COL-4: like cs_insert_batch
            self._registry.column_store_engine.insert(table_name, row)

    @staticmethod
    def _cs_check_finite(table_name: str, rows: List[Dict[str, Any]]) -> None:
        """AUD31-COL-4: refuse NaN / +-inf like db.insert does on typed tables."""
        for r in rows:
            if not isinstance(r, dict):
                continue
            for k, v in r.items():
                if isinstance(v, float) and not math.isfinite(v):
                    raise TypeError(f"Field '{k}' expects a finite float, got {v!r}")

    @staticmethod
    def _cs_infer_schema(rows: List[Dict[str, Any]]) -> Dict[str, type]:
        """AUD31-COL-5: infer a column-store schema across every row. None never
        decides a type; int + float widen to float; any other mix raises."""
        seen: Dict[str, set] = {}
        for r in rows:
            if not isinstance(r, dict):
                raise TypeError("cs_insert_batch rows must be dicts")
            for k, v in r.items():
                ts = seen.setdefault(k, set())
                if v is not None:
                    ts.add(type(v))
        schema: Dict[str, type] = {}
        for k, ts in seen.items():
            if not ts:
                schema[k] = str
            elif len(ts) == 1:
                schema[k] = next(iter(ts))
            elif ts == {int, float}:
                schema[k] = float
            else:
                names = sorted(t.__name__ for t in ts)
                raise TypeError(f"Column '{k}' has mixed value types {names}; "
                                f"create the table with cs_create_table first")
        return schema

    def cs_insert_batch(self, table_name: str, rows: List[Dict[str, Any]]) -> None:
        """Insert multiple rows into column-store.

        Auto-creates the table if it does not yet exist, inferring schema from rows.
        """
        if not self._registry.column_store_engine:
            raise NotImplementedError("Column-store engine not available")
        cs = self._registry.column_store_engine
        self._cs_check_finite(table_name, rows)  # AUD31-COL-4
        created = False
        # Auto-create table if needed (BKP-L1: under the DDL lock, collision-checked)
        if table_name not in cs.list_tables():
            if self._sec_bound_nonadmin():
                # AUD31-COL-3 r2: auto-create is a cs_create_table, which is
                # admin-only for a bound principal. Answer like a missing table
                # (the same error a hidden one gives), never create it.
                raise ValueError(f"Table {table_name} does not exist")
            with self._ddl_lock():
                if table_name not in cs.list_tables():
                    self._cs_check_no_collision(table_name)
                    schema = self._cs_infer_schema(rows) if rows else {}  # AUD31-COL-5
                    cs.create_table(table_name, schema)
                    created = True
        try:
            if _SEC_CURRENT.get() is not None:
                self._cs_check_insert_visible(table_name)  # AUD31-COL-3 r2
                for r in rows:
                    self._sec_check_write(table_name, 'INSERT', None, r)
            # BKP-L5-F1: take the table's statement X lock (the restore holds the
            # txn X lock on a cs table it restores), so an insert never reserves
            # ids before a restore's snapshot and writes them after its commit.
            # Taken after the auto-create's _ddl_lock is released (order: X, ddl).
            with self._write_gate([table_name]):
                cs.insert_batch(table_name, rows)
        except BaseException:
            if created:  # AUD31-COL-5: no empty auto-created table left behind
                try:
                    with self._ddl_lock():
                        if table_name in cs.list_tables() and not cs.scan(table_name):
                            cs.drop_table(table_name)
                except Exception:  # noqa: BLE001 - keep the original error
                    pass
            raise

    def cs_scan(self, table_name: str, columns: Optional[List[str]] = None,
               filter_expr: Optional[Dict[str, Any]] = None) -> List[Dict[str, Any]]:
        """Scan column-store table."""
        if not self._registry.column_store_engine:
            raise NotImplementedError("Column-store engine not available")
        self._cs_check_visible(table_name)  # AUD31-COL-3: hidden == missing
        if _SEC_CURRENT.get() is not None:
            p = self._sec_principal()
            if p is not None:
                masked = set(self._sec_gate.masked_columns(table_name))
                vis = self._cs_visible_columns(table_name, p)
                for c in (filter_expr or {}):
                    if c in masked or (vis is not None and c not in vis):
                        # AUD31-COL-3: same error as an unknown column
                        raise ValueError(f"Unknown column: {c}")
                rows = self._registry.column_store_engine.scan(table_name, None, filter_expr)
                rows = self._read_table(table_name, rows, p)
                if columns:
                    rows = [{c: r.get(c) for c in columns} for r in rows]
                return rows
        return self._registry.column_store_engine.scan(table_name, columns, filter_expr)

    def cs_aggregate(self, table_name: str, column: str, agg_func: str,
                    filter_expr: Optional[Dict[str, Any]] = None,
                    group_by: Optional[str] = None) -> Any:
        """Perform aggregation on column-store table."""
        if not self._registry.column_store_engine:
            raise NotImplementedError("Column-store engine not available")
        self._cs_check_visible(table_name)  # AUD31-COL-3
        self._sec_require_unrestricted(table_name, 'aggregate')
        return self._registry.column_store_engine.aggregate(table_name, column, agg_func,
                                                           filter_expr, group_by)

    def cs_get_column_stats(self, table_name: str, column: str) -> Dict[str, Any]:
        """Get column statistics."""
        if not self._registry.column_store_engine:
            raise NotImplementedError("Column-store engine not available")
        self._cs_check_visible(table_name)  # AUD31-COL-3
        self._sec_require_unrestricted(table_name, 'column stats')
        return self._registry.column_store_engine.get_column_stats(table_name, column)

    def cs_list_tables(self) -> List[str]:
        """List column-store tables (only those readable by the bound
        principal, like list_tables; AUD31-COL-3)."""
        if not self._registry.column_store_engine:
            raise NotImplementedError("Column-store engine not available")
        names = self._registry.column_store_engine.list_tables()
        if _SEC_CURRENT.get() is not None and self._sec_principal() is not None:
            names = [t for t in names if self._cs_readable(t)]
        return names

    def _cs_readable(self, table_name: str) -> bool:
        """AUD31-COL-3: whether the bound principal may read a column-store
        table (also cs-only tables that the row storage does not know)."""
        if is_internal_table(table_name):
            return _SEC_CURRENT.get() is None
        if _SEC_CURRENT.get() is None:
            return True
        p = self._sec_principal()
        g = self.__dict__.get('_sec_gate')
        if p is None or g is None or not g.active:
            return True
        try:
            return bool(g.table_readable(table_name, p))
        except PermissionError:
            return False  # fail closed

    def _cs_check_visible(self, table_name: str) -> None:
        """AUD31-COL-3: a hidden column-store table raises the missing-table error."""
        if _SEC_CURRENT.get() is not None and not self._cs_readable(table_name):
            raise ValueError(f"Table {table_name} does not exist")

    def _sec_bound_nonadmin(self) -> bool:
        """A principal is bound and it has no RLS-bypass (admin) role."""
        p = _SEC_CURRENT.get()
        g = self.__dict__.get('_sec_gate')
        return p is not None and g is not None and not g.bypasses(p)

    def _cs_check_insert_visible(self, table_name: str) -> None:
        """AUD31-COL-3 r2: an insert into a column table the bound principal
        can neither read nor insert into answers like a missing table. A
        readable table without an INSERT grant keeps its PermissionError."""
        if self._cs_readable(table_name):
            return
        p = self._sec_principal()
        g = self.__dict__.get('_sec_gate')
        try:
            if p is not None and g is not None and g._is_governed(table_name) \
                    and g._acl_allows(table_name, p, 'INSERT') \
                    and not is_internal_table(table_name):
                return
        except Exception:  # noqa: BLE001 - fail closed
            pass
        raise ValueError(f"Table {table_name} does not exist")

    def _cs_visible_columns(self, table_name: str, p: Any) -> Optional[set]:
        """Columns of a column-store table not hidden from ``p`` (None = all)."""
        cs = self._registry.col_security
        if cs is None:
            return None
        try:
            schema = self._registry.column_store_engine.get_schema(table_name) or {}
        except Exception:  # noqa: BLE001 - unknown table: the scan raises
            return None
        p = self._sec_effective_principal(p)
        if p is None:
            return None
        roles = set(getattr(p, 'roles', ()) or ())
        out = set()
        for c in schema:
            try:
                if cs.column_access(cs.get_policy(table_name, c), roles) != 'hidden':
                    out.add(c)
            except Exception:  # noqa: BLE001 - fail closed
                pass
        return out

    def cs_drop_table(self, table_name: str) -> bool:
        """Drop a column-store table."""
        if not self._registry.column_store_engine:
            raise NotImplementedError("Column-store engine not available")
        with self._ddl_lock():  # BKP-L1
            if table_name not in self._registry.column_store_engine.list_tables():
                self._cs_check_no_collision(table_name)  # never a row table/view
            return self._registry.column_store_engine.drop_table(table_name)

    def cs_pushdown_aggregate(
        self, table_name: str, column: str, agg_func: str,
        predicate_column: Optional[str] = None,
        predicate_op: Optional[str] = None,
        predicate_value: Any = None,
        group_by: Optional[str] = None
    ) -> Any:
        """Perform aggregation with predicate pushdown on column-store table.

        The predicate is applied directly on the column array during the
        aggregation pass -- no intermediate row materialisation occurs.

        Args:
            table_name: Table name.
            column: Column to aggregate.
            agg_func: Aggregation function ('sum', 'avg', 'min', 'max', 'count').
            predicate_column: Column to apply the predicate on.
            predicate_op: Comparison operator ('=', '!=', '>', '<', '>=', '<=', 'in', 'not in').
            predicate_value: Value to compare against.
            group_by: Optional column to group by.

        Returns:
            Aggregated value or dict of {group_value: aggregated_value}.
        """
        if not self._registry.column_store_engine:
            raise NotImplementedError("Column-store engine not available")
        self._cs_check_visible(table_name)  # AUD31-COL-3
        self._sec_require_unrestricted(table_name, 'aggregate')
        return self._registry.column_store_engine.pushdown_aggregate(
            table_name, column, agg_func,
            predicate_column, predicate_op, predicate_value,
            group_by
        )

    def cs_stats(self) -> Dict[str, Any]:
        """Get column-store engine statistics."""
        if not self._registry.column_store_engine:
            raise NotImplementedError("Column-store engine not available")
        return self._registry.column_store_engine.get_stats()

    # ==================================================================
    # Priority 3: Extended Storage Interface
    # ==================================================================

    def get_table_stats(self, table_name: str) -> Dict[str, Any]:
        """Return statistics for the query planner.

        Returns:
            Dict with row_count, avg_row_size, page_count,
            total_size_bytes, schema.
        """
        return self._registry.storage.get_table_stats(table_name)

    def insert_batch(self, table_name: str,
                     records: List[Dict[str, Any]],
                     txn_id: Optional[str] = None) -> int:
        """Bulk-insert multiple records efficiently.

        Args:
            table_name: Target table.
            records: List of record dicts.
            txn_id: Transaction the writes join (optional).

        Returns:
            Number of records inserted.

        Note:
            With triggers on the table, a txn, or an enclosing statement, each
            record goes through the full insert path as ONE atomic statement
            (ROW triggers per record, STATEMENT triggers once; a failure undoes
            the whole batch). The same full path is used when the table has
            constraints (UNIQUE/CHECK/FK/NOT NULL), column DEFAULTs or an
            auto-increment column, so ids are assigned and constraints hold.
            Otherwise the fast path validates and normalizes every record
            against the data model first (an invalid record raises before
            anything is written), then writes straight to storage.
        """
        if _SEC_CURRENT.get() is not None and not self._sql_ctx.internal_dml:
            hidden = self._sec_write_hidden(table_name)
            if hidden:
                alias: Dict[str, str] = {}
                shaped = []
                for r in records:
                    r, a = self._sec_shape(table_name, r, hidden)
                    alias.update(a)
                    shaped.append(r)
                try:
                    return self._insert_batch_plain(table_name, shaped, txn_id)
                except Exception as e:  # noqa: BLE001 - never name a hidden column
                    new = self._sec_remap_error(e, alias, hidden)
                    if new is None:
                        raise
                    raise new from None
        return self._insert_batch_plain(table_name, records, txn_id)

    def _insert_batch_plain(self, table_name: str, records: List[Dict[str, Any]],
                            txn_id: Optional[str]) -> int:
        """Body of :meth:`insert_batch` once records are shaped for the caller."""
        self._check_writable()
        ctx = self._sql_ctx
        self._refuse_internal_dml(table_name)
        if (txn_id or ctx.stmt_depth or ctx.stmt_arm
                or self._has_triggers(table_name)
                or self._batch_needs_row_path(table_name)):
            top = not ctx.stmt_depth
            prev_arm = getattr(ctx, 'stmt_arm', False)
            ctx.stmt_arm = True  # record undo so a failure part-way undoes the batch
            try:
                with self._autocommit_gate(table_name, txn_id), \
                        self._stmt_scope(table_name, txn_id) as t, self._stmt_frame(top):
                    ctx.stmt_arm = prev_arm
                    jst = ctx.stmt_j
                    if (not t and jst is not None and len(records) > 1
                            and self._rid_engine(table_name) is not None):
                        # TS-2-AUTOCOMMIT-JOURNAL: journal every new rid in one fsync.
                        pre = [rid_mod.new_rid() for _ in records]
                        self._stmt_jopen(jst, [['ins', table_name, r] for r in pre])
                        jst['pre'].setdefault(table_name, [])[:0] = reversed(pre)
                    if (t and len(records) > 1
                            and getattr(self, '_journal_path', None) is not None
                            and not self._replaying_undo()
                            and self._rid_engine(table_name) is not None):
                        # TOOLSTORE-G1-ENG: one journal fsync per chunk of new rids,
                        # each chunk journaled before any of its rows reach storage.
                        key = (t, table_name)
                        n = self._REWRITE_CHUNK
                        try:
                            for i in range(0, len(records), n):
                                chunk = records[i:i + n]
                                self._txn_prejournal(t, table_name, len(chunk))
                                for r in chunk:
                                    self._insert_row(table_name, r, t, ctx)
                        finally:
                            tp = getattr(ctx, 'txn_pre', None)
                            if tp:
                                tp.pop(key, None)
                    else:
                        for r in records:
                            self._insert_row(table_name, r, t, ctx)
            finally:
                ctx.stmt_arm = prev_arm
            return len(records)
        dm = self._registry.data_model
        if dm and records:
            try:
                dm.get_model(table_name)
                has_model = True
            except KeyError:
                has_model = False
            if has_model:
                checked = []
                for r in records:
                    r = dict(r)
                    dm.validate_record(table_name, r)
                    checked.append(dm.normalize_record(table_name, r))
                records = checked
        if _SEC_CURRENT.get() is not None:
            for r in records:
                self._sec_check_write(table_name, 'INSERT', None, r)
        with self._write_gate((table_name,)), self._table_lock(table_name):
            index = self._registry.index
            if index and records and hasattr(index, 'validate_insert'):
                for record in records:  # AUD8-I-1: before any storage write
                    index.validate_insert(table_name, record)
            jrids = None
            if (len(records) > 1 and getattr(self, '_journal_path', None) is not None
                    and self._rid_engine(table_name) is not None):
                jrids = [rid_mod.new_rid() for _ in records]
            if jrids is None:
                count = self._insert_batch_storage(table_name, records)
            else:
                count = self._insert_batch_journaled(table_name, records, jrids)
        if records:
            self._after_write(table_name, len(records))  # views / query cache, like insert()
        return count

    def _insert_batch_storage(self, table_name: str, records: List[Dict[str, Any]],
                              rids: Optional[List[int]] = None) -> int:
        """Storage insert_batch plus secondary index maintenance.

        ``rids``: the rids the caller queued (``rid_mod.push``) for the batch. A
        failed index insert removes the batch by those rids, else by value
        (INDEX-FAIL-ROLLBACK).
        """
        count = self._registry.storage.insert_batch(table_name, records)
        index = self._registry.index
        if index and records and index.list_indexes(table_name):
            def side_fn() -> None:
                # Keep secondary indexes in step with the batch (insert() does this per row).
                for record in records:
                    index.insert(table_name, self._copy_row(record))
            self._side_or_compensate(
                table_name, lambda: [('rm', r) for r in rids] if rids is not None
                else self._value_steps(table_name, [('vrm', r) for r in records]),
                side_fn)
        return count

    def _insert_batch_journaled(self, table_name: str, records: List[Dict[str, Any]],
                                rids: List[int]) -> int:
        """TS-2-AUTOCOMMIT-JOURNAL fast path: the batch is one journalled internal
        ``stmt-<uuid>`` txn. Every new rid is journaled in ONE fsynced write before
        storage is touched; the commit line (after ``_storage_batch_sync`` inside
        db.batch()) is the commit point. A failure removes exactly those rids and
        writes an abort line; a failed undo poisons and leaves recovery to reopen.
        Caller holds the write gate and the table X lock."""
        jst = {'id': None, 'pend': None, 'eager': True, 'pre': {}, 'undo': None}
        jid = self._stmt_jopen(jst, [['ins', table_name, r] for r in rids])
        rid_mod.push(table_name, rids)
        committing = False
        try:
            count = self._insert_batch_storage(table_name, records, rids)
            if self._storage_batch_sync is not None:
                self._storage_batch_sync()
            committing = True
            self._stmt_jend(jid, 'commit')
            return count
        except BaseException as exc:
            rid_mod.clear(table_name)
            if committing and getattr(exc, 'outcome_unknown', False):
                raise  # commit line state unknown: reopen recovery decides
            errors = []
            ctx = self._sql_ctx
            ctx.undo_depth = getattr(ctx, 'undo_depth', 0) + 1
            try:
                for rid in reversed(rids):
                    try:
                        self._apply_rid_step(('rm', table_name, rid, None))
                    except Exception as e:  # noqa: BLE001 - keep undoing, report below
                        errors.append(f"rm on {table_name}: {e}")
                        break
            finally:
                ctx.undo_depth -= 1
            if errors:
                self._poison(RollbackIncompleteError(
                    "insert_batch undo incomplete: " + "; ".join(errors)))
                self._lsm_hold((table_name,))
                if hasattr(exc, 'add_note'):
                    exc.add_note("insert_batch undo incomplete: " + "; ".join(errors))
            else:
                try:
                    self._stmt_jend(jid, 'abort')
                except Exception as e:  # noqa: BLE001 - report the original
                    if hasattr(exc, 'add_note'):
                        exc.add_note(f"insert_batch abort line failed: {e}")
            raise

    def _batch_needs_row_path(self, table: str) -> bool:
        """True if insert_batch must run each record through ``_insert_row``.

        That is the case when the table has an auto-increment column, any
        constraint, or a column DEFAULT: the storage fast path handles none.
        """
        if table in self.__dict__.get('_auto_fields', {}):
            return True
        # MVCC needs no row path: the batch inserts only new rids under the write
        # gate + table latch, so snapshots see none or all of it (no before-images).
        if self._feeds_on and (table in self._feed_tables or self._repl_live):
            return True  # the row path captures DML feed events
        if any(o.get('auto_increment') for o in self._column_options(table).values()):
            return True
        c = self._registry.constraints
        if not c:
            return False
        if c.get_constraints(table):
            return True
        defaults = getattr(c, 'defaults', None)
        return bool(defaults and defaults.get_defaults(table))

    def begin_scan(self, table_name: str,
                   columns: Optional[List[str]] = None,
                   predicate=None):
        """Begin a streaming scan over a table.

        Returns a ScanCursor that yields records one at a time.
        """
        if _SEC_CURRENT.get() is not None and self._sec_principal() is not None:
            rows = self.select(table_name)  # gated: RLS + masking before projection
            if predicate is not None:
                rows = [r for r in rows if predicate(r)]
            if columns:
                rows = [{c: r.get(c) for c in columns} for r in rows]
            return _ListScanCursor(rows)
        return self._registry.storage.begin_scan(
            table_name, columns=columns, predicate=predicate,
        )

    def create_snapshot(self, snapshot_id: Optional[str] = None):
        """Create a point-in-time snapshot of all tables.

        Returns a StorageSnapshot for reading consistent state.
        """
        self._sec_require_admin('create_snapshot')
        return self._registry.storage.create_snapshot(snapshot_id)

    def vacuum(self, table_name: str) -> Dict[str, Any]:
        """Reclaim dead space from a table.

        Returns dict with dead_removed and live_remaining counts.
        """
        self._mv_check_no_snapshot(table_name, 'VACUUM')
        storage = self._registry.storage
        if self._is_column_table(table_name):
            # AUD31-COL-2: the column engine has no dead space to reclaim here
            # (compaction is its own); report it skipped like compact_table.
            return {'dead_removed': 0, 'skipped': True,
                    'reason': 'column-store table'}
        # Try the underlying default engine's vacuum
        if hasattr(storage, '_default') and hasattr(storage._default, 'vacuum'):
            return storage._default.vacuum(table_name)
        if hasattr(storage, 'vacuum'):
            return storage.vacuum(table_name)
        # ENG-VACUUM-LSM-BTREE: lsm compacts on its own and btree rewrites in
        # place, so there is nothing to reclaim; report skipped (like
        # compact_table) instead of failing every SQL VACUUM.
        self._registry.catalog.get_schema(table_name)  # unknown table still raises
        return {'dead_removed': 0, 'skipped': True,
                'reason': 'storage engine has no vacuum'}

    # -------------------------------------------------------------------------
    # Phase 9: Schema Evolution
    # -------------------------------------------------------------------------

    @_invalidates_schema
    def ddl_add_column(self, table_name: str, column_name: str,
                       column_type: str, default_value: Any = None, *,
                       default: Any = _NO_DEFAULT, nullable: bool = False,
                       not_null: bool = False) -> str:
        """Add a column to an existing table online (no lock).

        Existing rows are back-filled with the default (NULL when none).
        ``nullable=True`` lets inserts omit the column or pass NULL; a strict
        column without a DEFAULT must be supplied by every later insert, and
        ``not_null=True`` (SQL NOT NULL) also rejects an explicit NULL.

        Returns operation_id for tracking async DDL progress.
        """
        if default is None and default_value is None and not not_null:
            nullable = True  # explicit DEFAULT NULL: later inserts may omit the column
        elif default is not _NO_DEFAULT and default is not None:  # the natural keyword
            if default_value is not None and default_value != default:
                raise ValueError("Pass either default= or default_value=, not both")
            default_value = default
        self._refuse_column_table_alter(table_name, 'ADD COLUMN')  # AUD31-COL-1
        self._check_no_pending_txn_writes(table_name, 'ALTER TABLE')
        if not self._registry.schema_evolution:
            raise RuntimeError("Schema evolution not enabled. Pass enable_schema_evolution=True.")
        if nullable and not_null:
            raise ValueError("A column cannot be both nullable and NOT NULL")
        col_type = self._resolve_type(column_type)
        opt = {'nullable': True} if nullable else ({'not_null': True} if not_null else None)
        if column_name not in (self._registry.catalog.get_schema(table_name) or {}):
            self._sec_forget_column(table_name, column_name)  # S3: re-added column starts clean
        if not self._online_ddl_supported(table_name):
            if column_name in self._registry.catalog.get_schema(table_name):
                raise ValueError(f"Column '{column_name}' already exists in table '{table_name}'")
            spec = dict(opt, type=col_type) if opt else col_type
            op_id = self._rewrite_table(
                table_name, lambda r: {**r, column_name: r.get(column_name, default_value)},
                lambda sc: {**sc, column_name: spec})
        else:
            op = self._registry.schema_evolution.alter_table_add_column(
                table_name, column_name, col_type, default_value
            )
            if opt:
                catalog = self._registry.catalog
                cur = dict(catalog.get_schema(table_name))
                cur[column_name] = dict(opt, type=cur.get(column_name, col_type))
                catalog.update_schema(table_name, cur)
            self._sync_table_model(table_name)
            self._reindex_after_online_ddl(table_name)
            op_id = op.operation_id
        # The DEFAULT also applies to later inserts that omit the column (not just the
        # back-fill); otherwise they fail with "missing required field".
        if default_value is not None and self._registry.constraints:
            self._post_commit(table_name, 'set default', lambda: self.constraint_set_default(
                table_name, column_name, default_value))
        return op_id

    @_invalidates_schema
    def ddl_drop_column(self, table_name: str, column_name: str) -> str:
        """Drop a column from an existing table online.

        Returns operation_id.
        """
        if self._is_column_table(table_name):  # campaign_db_column_alter c4 (DROP)
            self._check_no_pending_txn_writes(table_name, 'ALTER TABLE')
            self._check_drop_column_constraints(table_name, column_name)
            self._check_drop_column_dependents(table_name, column_name)
            self._sec_check_column_refs(table_name, column_name, 'DROP COLUMN')
            return self._alter_column_table_drop(table_name, column_name)
        self._check_no_pending_txn_writes(table_name, 'ALTER TABLE')
        if not self._registry.schema_evolution:
            raise RuntimeError("Schema evolution not enabled.")
        self._check_drop_column_constraints(table_name, column_name)
        self._check_drop_column_dependents(table_name, column_name)
        self._sec_check_column_refs(table_name, column_name, 'DROP COLUMN')
        if not self._online_ddl_supported(table_name):
            if column_name not in self._registry.catalog.get_schema(table_name):
                raise KeyError(f"Column '{column_name}' not in table '{table_name}'")
            op_id = self._rewrite_table(
                table_name, lambda r: {k: v for k, v in r.items() if k != column_name},
                lambda sc: {k: v for k, v in sc.items() if k != column_name},
                dropped={column_name})
            _fault('dropcol.before_forgets')  # c5: reopen sweep covers this window
            self._post_commit(table_name, 'drop defaults',
                              lambda: self._drop_column_defaults(table_name, column_name))
            self._post_commit(table_name, 'feeds',
                              lambda: self._feeds_after_alter(table_name, dropped={column_name}))
            self._post_commit(table_name, 'annotations',
                              lambda: self._ann_forget(table_name, column_name))
            self._post_commit(table_name, 'security',
                              lambda: self._sec_forget_column(table_name, column_name))
            return op_id
        op = self._registry.schema_evolution.alter_table_drop_column(table_name, column_name)
        self._sync_table_model(table_name)
        self._reindex_after_online_ddl(table_name)
        _fault('dropcol.before_forgets')
        self._drop_column_defaults(table_name, column_name)
        self._feeds_after_alter(table_name, dropped={column_name})
        self._ann_forget(table_name, column_name)
        self._post_commit(table_name, 'security',
                          lambda: self._sec_forget_column(table_name, column_name))
        return op.operation_id

    @_invalidates_schema
    def ddl_rename_column(self, table_name: str, old_name: str, new_name: str) -> str:
        """Rename a column online. Returns operation_id."""
        if self._is_column_table(table_name):  # campaign_db_column_alter S2 (RENAME only)
            self._check_no_pending_txn_writes(table_name, 'ALTER TABLE')
            self._sec_check_column_refs(table_name, old_name, 'RENAME COLUMN')
            return self._with_constraint_column_rename(
                table_name, old_name, new_name,
                lambda: self._alter_column_table_rename(table_name, old_name, new_name))
        self._check_no_pending_txn_writes(table_name, 'ALTER TABLE')
        if not self._registry.schema_evolution:
            raise RuntimeError("Schema evolution not enabled.")
        self._sec_check_column_refs(table_name, old_name, 'RENAME COLUMN')
        if not self._online_ddl_supported(table_name):
            schema = self._registry.catalog.get_schema(table_name)
            if old_name not in schema:
                raise KeyError(f"Column '{old_name}' not in table '{table_name}'")
            if new_name in schema:
                raise ValueError(f"Column '{new_name}' already exists in table '{table_name}'")
            ren = lambda d: {(new_name if k == old_name else k): v for k, v in d.items()}
            self._sec_rekey_column(table_name, old_name, new_name)  # S3: before commit
            _fault('secalter.after_rekey')
            try:
                op_id = self._with_constraint_column_rename(
                    table_name, old_name, new_name,
                    lambda: self._rewrite_table(table_name, ren, ren,
                                                renamed={old_name: new_name}))
            except BaseException:
                if old_name in (self._registry.catalog.get_schema(table_name) or {}):
                    self._post_commit(table_name, 'security undo',
                                      lambda: self._sec_forget_column(table_name, new_name))
                raise
            self._post_commit(table_name, 'security', lambda: self._sec_forget_column(
                table_name, old_name))
            self._post_commit(table_name, 'feeds', lambda: self._feeds_after_alter(
                table_name, renamed={old_name: new_name}))
            self._post_commit(table_name, 'annotations', lambda: self._ann_rename_col(
                table_name, old_name, new_name))
            return op_id

        def online() -> str:
            old_opts = self._column_options(table_name).get(old_name)
            op = self._registry.schema_evolution.alter_table_rename_column(
                table_name, old_name, new_name
            )
            if old_opts:
                self._rekey_column_options(table_name, {new_name: old_opts})
            self._sync_table_model(table_name)
            self._reindex_after_online_ddl(table_name)
            return op.operation_id
        self._sec_rekey_column(table_name, old_name, new_name)  # S3: before commit
        try:
            op_id = self._with_constraint_column_rename(table_name, old_name, new_name, online)
        except BaseException:
            if old_name in (self._registry.catalog.get_schema(table_name) or {}):
                self._post_commit(table_name, 'security undo',
                                  lambda: self._sec_forget_column(table_name, new_name))
            raise
        self._post_commit(table_name, 'security', lambda: self._sec_forget_column(
            table_name, old_name))
        self._feeds_after_alter(table_name, renamed={old_name: new_name})
        self._ann_rename_col(table_name, old_name, new_name)
        return op_id

    # -- ALTER TABLE vs constraints -------------------------------------------

    def _constraints_referencing_column(self, table: str, column: str) -> List[str]:
        """Names of UNIQUE/CHECK/FK constraints (live or persisted) using table.column.

        Defaults are not included: a default on a dropped column is just dropped.
        """
        from services.data_plane.core.constraints.column_refs import expr_mentions
        names: List[str] = []

        def add(n: str) -> None:
            if n not in names:
                names.append(n)
        c = self._registry.constraints
        if c:
            for u in c.uniques.get_uniques(table):
                if column in u.unique_columns:
                    add(u.name)
            for k in c.checks.get_checks(table):
                if k.expression and expr_mentions(k.expression, column):
                    add(k.name)
            for fk in c.foreign_keys.get_foreign_keys(table):
                if column in fk.referencing_columns:
                    add(fk.name)
            for fk in c.foreign_keys.get_referencing_constraints(table):
                if column in fk.referenced_columns:
                    add(fk.name if fk.table_name == table else f"{fk.table_name}.{fk.name}")
        for d in self._load_constraint_defs():
            k, own = d['kind'], d['table'] == table
            hit = own and ((k == 'unique' and column in d.get('columns', []))
                           or (k == 'fk' and d.get('column') == column)
                           or (k == 'check' and expr_mentions(d.get('expression', ''), column)))
            if k == 'fk' and d.get('ref_table') == table and d.get('ref_column') == column:
                hit = True
            if hit:
                add(d.get('name') if own else f"{d['table']}.{d.get('name')}")
        return names

    # -- ALTER TABLE vs column security (campaign_db_column_alter S3) ----------
    def _sec_check_column_refs(self, table: str, column: str, what: str) -> None:
        """RESTRICT: refuse RENAME/DROP COLUMN while a persisted RLS policy or a view
        references the column (rewriting them is not attempted: RLS closures and view
        SQL can't be rewritten safely). Checked before anything is written."""
        refs = [f"RLS policy '{d.get('name')}'"
                for d in list(getattr(self, '_sec_rls_defs', None) or [])
                if d.get('table') == table and d.get('column') == column]
        views = list(getattr(self, '_view_defs', None) or [])
        seen = {v.get('name') for v in views}
        sql = self.__dict__.get('_view_sql') or {}
        if sql:
            try:
                live = set(self.view_list()) if self._registry.views else set()
            except Exception:  # noqa: BLE001
                live = set(sql)
            views += [{'name': n, 'query': q} for n, q in sql.items()
                      if n in live and n not in seen]
        if views:
            from services.data_plane.core.constraints.column_refs import expr_mentions
            for v in list(views):
                q = v.get('query') or ''
                try:
                    hit = table in self._tables_in_sql(q) and (
                        expr_mentions(q, column) or re.search(
                            r'(?<![\w])' + re.escape(column) + r'(?![\w])', q, re.I))
                    # c3: any identifier token equal ignoring case/quotes (conservative)
                except Exception:  # noqa: BLE001 - unparsable: conservative
                    hit = table in q
                if hit:
                    refs.append(f"view '{v.get('name')}'")
        if refs:
            raise ValueError(
                f"Cannot {what} '{column}' of table '{table}': referenced by "
                f"{', '.join(refs)}; drop or change those first")

    def _sec_rekey_column(self, table: str, old: str, new: str) -> None:
        """Copy (table, old)'s column policy to (table, new) and persist it BEFORE the
        RENAME's commit point. The old key stays until after the commit, so every
        crash window masks the column under whichever name the schema has (a policy
        on a missing column is dormant; ADD clears it)."""
        cs = self._registry.col_security
        if not cs:
            return
        pol = cs._snapshot().get((table, old))
        if pol is None:
            return
        import dataclasses
        cs.add_policy(dataclasses.replace(pol, column=new))
        self._sec_save()

    def _sec_forget_column(self, table: str, column: str) -> None:
        """Remove (table, column)'s column policy and persist (DROP, post-RENAME, ADD)."""
        cs = self._registry.col_security
        if not cs or (table, column) not in cs._snapshot():
            return
        _fault('secalter.before_forget')
        if cs.remove_policy(table, column):
            self._sec_save()

    def _check_drop_column_constraints(self, table: str, column: str) -> None:
        """RESTRICT: refuse DROP COLUMN while a constraint references the column."""
        names = self._constraints_referencing_column(table, column)
        if names:
            raise ValueError(f"Cannot drop column '{column}' of '{table}': referenced by "
                             f"constraint(s) {', '.join(names)}; remove them first "
                             f"(constraint_remove / DROP INDEX)")

    def _check_drop_column_dependents(self, table: str, column: str) -> None:
        """RESTRICT (user decision c5, PostgreSQL-style): refuse DROP COLUMN while a
        computed column's expression mentions ``column``."""
        from services.data_plane.core.constraints.column_refs import expr_mentions
        try:
            comp = dict(self._registry.catalog.get_computed_columns(table) or {})
        except Exception:  # noqa: BLE001 - no catalog entry: nothing depends
            return
        deps = []
        for name, expr in comp.items():
            if name == column:
                continue
            try:
                hit = expr_mentions(expr, column) if isinstance(expr, str) else False
            except Exception:  # noqa: BLE001 - unparsable: fail closed
                hit = True
            if hit:
                deps.append(name)
        if deps:
            detail = '; '.join(f'computed column "{n}" of table "{table}" depends on '
                               f'column "{column}"' for n in sorted(deps))
            raise ValueError(f'cannot drop column "{column}" of table "{table}" because '
                             f'other objects depend on it: {detail}. Remove the computed '
                             f'column(s) first (remove_computed_column)')

    def _sweep_dropped_column_defaults(self) -> None:
        """c5: a crash between a DROP COLUMN's commit and its post-commit forget
        (row or column table) leaves the column's persisted default behind; it would
        fill a later same-name column. On open, after journal recovery, forget every
        default whose strict table no longer has that column."""
        if not getattr(self, '_constraint_defs_path', None):
            return
        for d in self._load_constraint_defs():
            t, c = d['table'], d.get('column')
            if d['kind'] != 'default' or not isinstance(c, str) or is_internal_table(t):
                continue
            try:
                if not self.table_exists(t):
                    continue
            except Exception:  # noqa: BLE001
                continue
            cols = self._strict_fields(t)
            if cols and c not in cols:
                _LOG.warning("forgetting default of dropped column %s.%s", t, c)
                self._drop_column_defaults(t, c)

    def _feed_def_dropped_cols(self, table: str, kind: str, spec: Any) -> set:
        """c5: fed columns of a persisted feed def that its strict table lacks."""
        if is_internal_table(table) or kind == 'cdc' or not isinstance(spec, dict):
            return set()
        try:
            if not self._registry.storage.table_exists(table):
                return set()
        except Exception:  # noqa: BLE001
            return set()
        have = self._strict_fields(table)
        if not have:
            return set()
        if kind == 'adv':
            cols = [spec.get('column'), spec.get('key_column')]
        else:
            cols = (list(spec.get('columns', [])) + [spec.get('key_column')]
                    + [spec.get('vector_column')])
        return {c for c in cols if isinstance(c, str) and c not in have}

    def _drop_column_defaults(self, table: str, column: str) -> None:
        """Forget a dropped column's default, in memory and on disk."""
        c = self._registry.constraints
        if c:
            c.remove_default(table, column)
        path = getattr(self, '_constraint_defs_path', None)
        if path:
            defs = self._load_constraint_defs()
            kept = [d for d in defs if not (d['kind'] == 'default' and d['table'] == table
                                            and d.get('column') == column)]
            if len(kept) != len(defs):
                self._atomic_write_json(path, kept)

    def _with_constraint_column_rename(self, table: str, old: str, new: str,
                                       do: Any) -> Any:
        """Run ``do()`` (the actual RENAME COLUMN) with constraints following the column.

        Live constraints mentioning ``old`` are detached first (so the row rewrite
        is not validated against stale rules), then re-attached under ``new``
        (or restored unchanged if ``do`` fails). Persisted defs are rewritten too.
        """
        import dataclasses
        from services.data_plane.core.constraints.column_refs import rename_ident, rename_defs
        c = self._registry.constraints
        detached: List[Tuple[str, Any, Any]] = []
        if c:
            sub = lambda cols: [new if x == old else x for x in cols]
            for u in c.uniques.get_uniques(table):
                if old in u.unique_columns:
                    detached.append(('unique', u, dataclasses.replace(
                        u, unique_columns=sub(u.unique_columns), columns=[])))
            for k in c.checks.get_checks(table):
                if k.expression and rename_ident(k.expression, old, new) != k.expression:
                    detached.append(('check', k, dataclasses.replace(
                        k, expression=rename_ident(k.expression, old, new),
                        check_fn=None, columns=sub(k.columns))))
            fks = {(f.table_name, f.name): f for f in
                   c.foreign_keys.get_foreign_keys(table)
                   + c.foreign_keys.get_referencing_constraints(table)}
            for fk in fks.values():
                ref = sub(fk.referencing_columns) if fk.table_name == table \
                    else fk.referencing_columns
                tgt = sub(fk.referenced_columns) if fk.referenced_table == table \
                    else fk.referenced_columns
                if ref != fk.referencing_columns or tgt != fk.referenced_columns:
                    detached.append(('fk', fk, dataclasses.replace(
                        fk, referencing_columns=list(ref), referenced_columns=list(tgt),
                        columns=[])))
            dv = c.defaults.get_defaults(table).get(old)
            if dv is not None:
                detached.append(('default', dv, dataclasses.replace(dv, column_name=new)))
            for kind, obj, _ in detached:
                if kind == 'default':
                    c.remove_default(table, old)
                else:
                    c.remove_constraint(obj.table_name, obj.name)
        ok = False
        try:
            result = do()
            ok = True
        finally:
            # Re-attach every constraint even if one fails, and never mask the
            # rename's own exception; report re-attach failures afterwards.
            order = {'unique': 0, 'check': 0, 'default': 0, 'fk': 1}
            reattach_errors = []
            for kind, orig, renamed in sorted(detached, key=lambda x: order[x[0]]):
                obj = renamed if ok else orig
                try:
                    if kind == 'unique':
                        c.uniques.add_unique(obj, existing_rows=self.select(obj.table_name))
                    elif kind == 'default':
                        c.set_default(obj)
                    else:
                        c.add_constraint(obj)
                except Exception as exc:  # keep going; surfaced below
                    reattach_errors.append(f"{kind} {getattr(obj, 'name', '')}: {exc}")
            if reattach_errors:
                self.__dict__.setdefault('constraint_load_errors', []).extend(reattach_errors)
                import warnings
                warnings.warn("Constraint re-attach after RENAME COLUMN failed: "
                              + "; ".join(reattach_errors), RuntimeWarning)
                # The rename is committed (AUD5-1 round 2): report, never raise.
                _LOG.error("RENAME COLUMN %s.%s committed; constraint re-attach failed: %s",
                           table, old, "; ".join(reattach_errors))
        path = getattr(self, '_constraint_defs_path', None)
        if path:
            def persist() -> None:
                defs = self._load_constraint_defs()
                new_defs = rename_defs(defs, table, old, new)
                if new_defs != defs:
                    self._atomic_write_json(path, new_defs)
            self._post_commit(table, 'persist constraint defs', persist)
        return result

    _TYPE_NAMES = {'int': int, 'integer': int, 'bigint': int, 'smallint': int,
                   'float': float, 'real': float, 'double': float, 'numeric': float,
                   'decimal': float, 'str': str, 'text': str, 'varchar': str, 'char': str,
                   'string': str, 'bool': bool, 'boolean': bool, 'bytes': bytes,
                   'blob': bytes, 'list': list, 'dict': dict, 'json': dict}

    @classmethod
    def _resolve_type(cls, t: Any) -> type:
        """Map a SQL/Python type name (``'INT'``, ``'VARCHAR(20)'``) or type to a Python type."""
        if isinstance(t, type):
            return t
        name = str(t).strip().lower().split('(')[0].strip()
        if name not in cls._TYPE_NAMES:
            raise ValueError(f"Unknown column type: {t!r}")
        return cls._TYPE_NAMES[name]

    def _check_no_pending_txn_writes(self, table_name: str, what: str) -> None:
        """Refuse DDL on a table with uncommitted transactional writes.

        Schema changes rewrite rows outside any transaction, which would make the
        pending writes permanent and leave undo entries for the old schema.
        """
        self._mv_check_no_snapshot(table_name, what)
        for txn_id, entries in self._txn_undo_log().items():
            if any(e[1] == table_name for e in entries):
                raise RuntimeError(f"Cannot {what} '{table_name}': transaction {txn_id} has "
                                   f"uncommitted writes on it; commit or roll back first")
        stmt_undo = getattr(self._sql_ctx, 'stmt_undo', None)
        if stmt_undo and any(e[1] == table_name for e in stmt_undo):
            raise RuntimeError(f"Cannot {what} '{table_name}': the current statement has "
                               f"pending writes on it")

    def _reindex_after_online_ddl(self, table_name: str) -> None:
        """IFR-DDL-STALE: refill the table's indexes from storage after an
        online ALTER.

        Root: index entries hold row *copies* (see ``_build_index``), while
        OnlineDDLService rewrites the stored row dicts in place and only tells
        storage (``note_rows_mutated`` drops the eq cache). The index kept the
        pre-DDL images, so ``find_by_index`` returned them, and a later
        compensation (which deletes and repairs by post-DDL image) left both
        the stale and the new entries. The rewrite path already rebuilds.
        """
        index = self._registry.index
        if index is None or not hasattr(index, 'rebuild_index'):
            return
        metas = [m for m in (index.list_indexes(table_name) or [])]
        if not metas:
            return
        rows = [self._copy_row(r) for r in self._registry.execution.select(table_name, None)]
        for meta in metas:
            index.rebuild_index(table_name, meta['name'], [self._copy_row(r) for r in rows])

    def _online_ddl_supported(self, table_name: str) -> bool:
        """True if OnlineDDLService can operate on this table's storage in place.

        It reaches into the in-memory row engine's internals, so file storage and
        lsm/column/btree tables use :meth:`_rewrite_table` instead.
        """
        svc = self._registry.schema_evolution
        storage = self._registry.storage
        engine = storage._get_engine(table_name) if hasattr(storage, '_get_engine') else storage
        return (getattr(svc, '_storage', None) is engine
                and hasattr(engine, '_get_table_lock')
                and table_name in getattr(engine, '_tables', {}))

    #: Rows per journaled undo line / storage batch in a rewrite ALTER.
    _REWRITE_CHUNK = 500

    def _table_meta_image(self, table: str) -> List[Any]:
        """JSON-safe ``[table, schema_spec, computed, index_defs]`` before-image of a
        table's metadata (AUD5-1): column types by name with their options."""
        catalog = self._registry.catalog
        raw = getattr(catalog, '_schemas', {}).get(table) or {}
        opts = self._column_options(table)
        spec: Dict[str, Any] = {}
        for col, typ in catalog.get_schema(table).items():
            name = raw.get(col) if isinstance(raw.get(col), str) else getattr(typ, '__name__', str(typ))
            o = opts.get(col)
            spec[col] = dict(o, type=name) if o else name
        try:
            comp = dict(catalog.get_computed_columns(table) or {})
        except Exception:  # noqa: BLE001
            comp = {}
        idx = self._registry.index
        defs = ([{'name': i['name'], 'keys': list(i['keys']), 'type': i.get('type') or 'hash'}
                 for i in idx.list_indexes(table)] if idx else [])
        return [table, spec, comp, defs]

    def _restore_table_meta(self, image: List[Any]) -> None:
        """Make the catalog, computed columns, persisted index defs and live indexes
        of a table match a :meth:`_table_meta_image` (idempotent)."""
        table, spec, comp, defs = image
        catalog = self._registry.catalog
        if table not in catalog.list_tables():
            return
        catalog.update_schema(table, dict(spec))
        if comp:
            have = dict(catalog.get_computed_columns(table) or {})
            for c, e in comp.items():
                if c not in have:
                    catalog.add_computed_column(table, c, e)
        idx = self._registry.index
        if idx:
            want = {d['name'] for d in defs}
            for i in list(idx.list_indexes(table)):
                if i['name'] not in want:
                    idx.drop_index(table, i['name'])
            for d in defs:
                self._build_index(table, d['name'], list(d['keys']), d.get('type') or 'hash')
        if getattr(self, '_index_defs_path', None):
            kept = [d for d in self._load_index_defs() if d['table'] != table]
            kept += [{'table': table, 'name': d['name'], 'keys': list(d['keys']),
                      'type': d.get('type') or 'hash'} for d in defs]
            self._save_index_defs(kept)
        self._sync_table_model_impl(table)

    def _is_column_table(self, table_name: str) -> bool:
        """True if ``table_name`` lives in the column store (engine='column'
        or a cs_create_table table). The column store's own table list is
        checked first: a cs-only table is reported by the multi-engine storage
        as existing with engine type 'row' (AUD31-COL-2 r2)."""
        cs = self._registry.column_store_engine
        try:
            if cs and table_name in cs.list_tables():
                return True
        except Exception:  # noqa: BLE001
            pass
        st = self._registry.storage
        try:
            if st.table_exists(table_name) and hasattr(st, 'get_engine_type'):
                return st.get_engine_type(table_name) == 'column'
        except Exception:  # noqa: BLE001
            pass
        return False

    def _refuse_column_table_alter(self, table_name: str, what: str) -> None:
        """AUD31-COL-1: the column engine has no schema-change API, so ALTER
        TABLE ADD/DROP/RENAME COLUMN on a column-store table is refused before
        the catalog or the data is touched."""
        if self._is_column_table(table_name):
            raise ValueError(f"ALTER TABLE ... {what} is not supported on "
                             f"column-store table '{table_name}'; create a new "
                             f"table and copy the rows instead")

    def _cs_engine_for(self, table: str) -> Any:
        """The ColumnStoreEngine that holds ``table`` (registry's or the multi-engine's)."""
        cands = [self._registry.column_store_engine,
                 getattr(self._registry.storage, '_column_engine', None)]
        for cs in cands:
            try:
                if cs is not None and table in cs.list_tables():
                    return cs
            except Exception:  # noqa: BLE001
                pass
        raise KeyError(f"Column-store table '{table}' not found")

    @staticmethod
    def _cs_rename_image(meta: List[Any], old: str, new: str) -> List[Any]:
        """Forward image of a ``_table_meta_image`` after RENAME COLUMN old -> new."""
        table, spec, comp, defs = meta
        spec2 = {(new if k == old else k): v for k, v in spec.items()}
        defs2 = [dict(d, keys=[new if k == old else k for k in d['keys']]) for d in defs]
        return [table, spec2, comp, defs2]

    @_invalidates_schema
    def _alter_column_table_rename(self, table: str, old: str, new: str) -> str:
        """RENAME COLUMN on a column-store table, rolled FORWARD from its manifest.

        Journal ``{ddl: before-image, cs_alter: [table, 'rename', old, new]}``, then
        ``cs.alter_rename_column`` (folds delta.log; the manifest swap is the point
        of no return), then the catalog/index defs/indexes get the forward image,
        then the commit line. A failure before the manifest swap restores the
        before-image and aborts; after it the ALTER is finished forward (or the
        engine is poisoned and reopen recovery finishes it: manifest schema has
        ``new`` and not ``old`` => forward image, else before-image).
        """
        import uuid
        cs = self._cs_engine_for(table)
        catalog = self._registry.catalog
        in_cat = table in catalog.list_tables()
        journal = in_cat and getattr(self, '_journal_path', None) is not None
        txn = f"ddl-{uuid.uuid4().hex}"
        pre = cs.get_schema(table) or {}
        if old in pre and new not in pre:
            self._sec_rekey_column(table, old, new)  # S3: durable before the manifest swap
        _fault('secalter.after_rekey')
        with self._write_gate((table,)), self._table_lock(table):
            self._check_writable()
            sch = cs.get_schema(table) or {}
            if old not in sch:
                raise KeyError(f"Column '{old}' not in table '{table}'")
            if new in sch:
                raise ValueError(f"Column '{new}' already exists in table '{table}'")
            meta = self._table_meta_image(table) if in_cat else None
            began = forward = False
            try:
                if journal:
                    with self._journal_guard:
                        self._journal_write_locked({'txn': txn, 'ddl': meta,
                                                    'cs_alter': [table, 'rename', old, new]})
                        self._journal_open.add(txn)
                        began = True
                _fault('colalter.after_journal')
                cs.alter_rename_column(table, old, new)
                forward = True
                _fault('colalter.after_cs_commit')
                if in_cat:
                    self._restore_table_meta(self._cs_rename_image(meta, old, new))
                _fault('colalter.after_schema')
            except BaseException as exc:
                if not forward:
                    if began:
                        self._rewrite_undo(txn, table, meta, None, [], None, began, exc)
                    self._post_commit(table, 'security undo',
                                      lambda: self._sec_forget_column(table, new))
                    raise
                # Past the manifest: never undo. Finish forward on reopen.
                err = EnginePoisonedError(
                    f"ALTER TABLE '{table}' RENAME COLUMN: column store committed, "
                    f"metadata step failed ({exc}); reopen recovery rolls it forward")
                err.outcome_unknown = False
                self._poison(err)
                raise err from exc
            if began:
                try:
                    _fault('colalter.commit_line')
                    self._journal_end(txn, 'commit')
                except BaseException as exc:
                    err = EnginePoisonedError(
                        f"ALTER TABLE '{table}': commit line failed ({exc}); reopen "
                        f"recovery rolls the RENAME forward")
                    self._poison(err)
                    raise err from exc
        self._post_commit(table, 'feeds', lambda: self._feeds_after_alter(
            table, renamed={old: new}))
        self._post_commit(table, 'annotations', lambda: self._ann_rename_col(table, old, new))
        self._post_commit(table, 'security', lambda: self._sec_forget_column(table, old))
        if in_cat:
            self._post_commit(table, 'sync table model', lambda: self._sync_table_model(table))
            self._post_commit(table, 'schema version', lambda: self._schema_version_bump(table))
        self._post_commit(table, 'after-write hooks', lambda: self._after_write(table))
        op_id = f"sync-{uuid.uuid4()}"
        self.__dict__.setdefault('_sync_ddl_ops', {})[op_id] = table
        return op_id

    @staticmethod
    def _cs_drop_image(meta: List[Any], col: str) -> List[Any]:
        """Forward image of a ``_table_meta_image`` after DROP COLUMN col: the
        column, computed columns mentioning it and indexes keyed on it are gone."""
        from services.data_plane.core.constraints.column_refs import expr_mentions
        table, spec, comp, defs = meta
        spec2 = {k: v for k, v in spec.items() if k != col}
        comp2 = {}
        for k, v in (comp or {}).items():
            try:
                hit = expr_mentions(v, col) if isinstance(v, str) else False
            except Exception:  # noqa: BLE001
                hit = True
            if k != col and not hit:
                comp2[k] = v
        defs2 = [d for d in defs if col not in d['keys']]
        return [table, spec2, comp2, defs2]

    @_invalidates_schema
    def _alter_column_table_drop(self, table: str, col: str) -> str:
        """DROP COLUMN on a column-store table, rolled FORWARD from its manifest
        (c4; same protocol as :meth:`_alter_column_table_rename`). Journal
        ``{ddl: before-image, cs_alter: [table, 'drop', col]}``, then
        ``cs.alter_drop_column`` (folds delta.log; manifest swap = point of no
        return), then the forward image (catalog, computed, index defs/indexes),
        then the commit line. Recovery: manifest schema lacks ``col`` => forward
        image, else the before-image. Defaults, feeds, annotations and the column's
        security policy are forgotten after the commit (a dormant policy on a
        missing column fails closed)."""
        import uuid
        cs = self._cs_engine_for(table)
        catalog = self._registry.catalog
        in_cat = table in catalog.list_tables()
        journal = in_cat and getattr(self, '_journal_path', None) is not None
        txn = f"ddl-{uuid.uuid4().hex}"
        with self._write_gate((table,)), self._table_lock(table):
            self._check_writable()
            sch = cs.get_schema(table) or {}
            if col not in sch:
                raise KeyError(f"Column '{col}' not in table '{table}'")
            meta = self._table_meta_image(table) if in_cat else None
            began = forward = False
            try:
                if journal:
                    with self._journal_guard:
                        self._journal_write_locked({'txn': txn, 'ddl': meta,
                                                    'cs_alter': [table, 'drop', col]})
                        self._journal_open.add(txn)
                        began = True
                _fault('colalter.after_journal')
                cs.alter_drop_column(table, col)
                forward = True
                _fault('colalter.after_cs_commit')
                if in_cat:
                    idx = self._registry.index
                    if idx:
                        for i in list(idx.list_indexes(table)):
                            if col in i['keys']:
                                idx.drop_index(table, i['name'])
                                self._forget_index_def(table, i['name'])
                    self._restore_table_meta(self._cs_drop_image(meta, col))
                _fault('colalter.after_schema')
            except BaseException as exc:
                if not forward:
                    if began:
                        self._rewrite_undo(txn, table, meta, None, [], None, began, exc)
                    raise
                err = EnginePoisonedError(
                    f"ALTER TABLE '{table}' DROP COLUMN: column store committed, "
                    f"metadata step failed ({exc}); reopen recovery rolls it forward")
                err.outcome_unknown = False
                self._poison(err)
                raise err from exc
            if began:
                try:
                    _fault('colalter.commit_line')
                    self._journal_end(txn, 'commit')
                except BaseException as exc:
                    err = EnginePoisonedError(
                        f"ALTER TABLE '{table}': commit line failed ({exc}); reopen "
                        f"recovery rolls the DROP forward")
                    err.outcome_unknown = False
                    self._poison(err)
                    raise err from exc
        _fault('dropcol.before_forgets')  # c5: reopen sweep covers this window
        self._post_commit(table, 'drop defaults', lambda: self._drop_column_defaults(table, col))
        self._post_commit(table, 'feeds', lambda: self._feeds_after_alter(table, dropped={col}))
        self._post_commit(table, 'annotations', lambda: self._ann_forget(table, col))
        self._post_commit(table, 'security', lambda: self._sec_forget_column(table, col))
        if in_cat:
            self._post_commit(table, 'sync table model', lambda: self._sync_table_model(table))
            self._post_commit(table, 'schema version', lambda: self._schema_version_bump(table))
        self._post_commit(table, 'after-write hooks', lambda: self._after_write(table))
        op_id = f"sync-{uuid.uuid4()}"
        self.__dict__.setdefault('_sync_ddl_ops', {})[op_id] = table
        return op_id

    @_invalidates_schema
    def _rewrite_table(self, table: str, row_fn: Any, schema_fn: Any,
                       dropped: Optional[set] = None,
                       renamed: Optional[Dict[str, str]] = None) -> str:
        """ALTER by rewriting every row, as one journalled internal txn (AUD5-1).

        Under the table's write gate and X lock: the journal gets a ``ddl``
        metadata before-image, then row before-images (rid engines: ``upd``
        lines per chunk, written before each chunk's in-place ``rid_put``;
        other engines: one whole-table ``snap``), then the catalog, index defs
        and indexes are switched. The journal commit line is the commit point.
        A failure before it undoes everything live (an undo failure poisons
        the engine and leaves the journal for reopen recovery); a failure of
        the commit line itself poisons the engine and never undoes.
        Indexes on a dropped column are dropped; renamed key columns are re-keyed;
        all remaining indexes are rebuilt. Returns a synthetic, completed op id.
        """
        self._refuse_column_table_alter(table, 'ALTER')  # AUD31-COL-1 backstop
        import uuid
        dropped, renamed = dropped or set(), renamed or {}
        catalog = self._registry.catalog
        journal = getattr(self, '_journal_path', None) is not None
        txn = f"ddl-{uuid.uuid4().hex}"
        with self._write_gate((table,)), self._table_lock(table):
            self._check_writable()
            meta = self._table_meta_image(table)
            eng = self._rid_engine(table)
            done: List[tuple] = []        # (rid, before) applied to storage
            snap: Optional[List[Dict[str, Any]]] = None
            began = False
            try:
                if journal:
                    with self._journal_guard:
                        self._journal_write_locked({'txn': txn, 'ddl': meta})
                        self._journal_open.add(txn)
                        began = True
                    _fault('rewrite.after_ddl_line')
                new_schema = schema_fn(dict(catalog.get_schema(table)))
                opts = self._column_options(table)
                if renamed and opts:
                    # update_schema keeps options only for surviving column names:
                    # carry the renamed columns' options over inside the new specs.
                    for old_c, new_c in renamed.items():
                        if old_c in opts and new_c in new_schema:
                            new_schema[new_c] = dict(opts[old_c], type=new_schema[new_c])
                if eng is not None:
                    pairs = [(rid, self._copy_row(r)) for rid, r in eng.rid_rows(table)]
                    many = getattr(eng, 'rid_put_many', None)
                    n = self._REWRITE_CHUNK
                    for s in range(0, len(pairs), n):
                        chunk = pairs[s:s + n]
                        self._journal_undo(txn if journal else None,
                                           lambda c=chunk: ['upd', table,
                                                            [[rid, r] for rid, r in c]])
                        new = [(rid, row_fn(self._copy_row(r))) for rid, r in chunk]
                        if many is not None:
                            done.extend(chunk)  # a partial batch may have landed
                            many(table, new)
                        else:
                            for (rid, row), (_, before) in zip(new, chunk):
                                done.append((rid, before))
                                eng.rid_put(table, rid, row)
                        _fault('rewrite.after_chunk')
                else:
                    # Column tables hold the whole before-image in memory (and in one
                    # journal 'snap' line): ~2x the table size during the ALTER.
                    # Accepted cost (AUD5-1 round 2); rid engines stream in chunks.
                    snap = [self._copy_row(r) for r in self._registry.execution.select(table, None)]
                    if journal:
                        with self._journal_guard:
                            self._journal_write_locked({'txn': txn, 'snap': [table, snap]})
                    if snap:
                        self._registry.execution.delete(table, lambda r: True)
                        for r in snap:
                            self._registry.execution.insert(table, row_fn(self._copy_row(r)))
                    _fault('rewrite.after_chunk')
                catalog.update_schema(table, new_schema)
                _fault('rewrite.after_schema')
                index = self._registry.index
                if index:
                    for idx in list(index.list_indexes(table)):
                        keys = [renamed.get(k, k) for k in idx['keys']]
                        if set(idx['keys']) & dropped:
                            index.drop_index(table, idx['name'])
                            self._forget_index_def(table, idx['name'])
                            continue
                        itype = idx.get('type') or 'hash'
                        self._build_index(table, idx['name'], keys, itype)
                        self._record_index_def(table, idx['name'], keys, itype)
                _fault('rewrite.before_commit')
            except BaseException as exc:
                self._rewrite_undo(txn, table, meta, eng, done, snap, began, exc)
                raise
            if began:
                try:
                    _fault('rewrite.commit_line')
                    if self._storage_batch_sync is not None:
                        self._storage_batch_sync()  # TOOLSTORE-G1-ATOM
                    self._journal_end(txn, 'commit')
                except BaseException as exc:
                    # The commit line may be durable: never undo; reopen decides.
                    err = EnginePoisonedError(
                        f"ALTER TABLE '{table}': commit line failed ({exc}); outcome "
                        f"unknown until reopen recovery")
                    err.outcome_unknown = True
                    self._poison(err)
                    raise err from exc
        self._post_commit(table, 'sync table model', lambda: self._sync_table_model(table))
        self._post_commit(table, 'after-write hooks', lambda: self._after_write(table))
        self._post_commit(table, 'schema version', lambda: self._schema_version_bump(table))
        op_id = f"sync-{uuid.uuid4()}"
        self.__dict__.setdefault('_sync_ddl_ops', {})[op_id] = table
        return op_id

    def _post_commit(self, table: str, what: str, fn: Any) -> None:
        """Run a step that follows an ALTER's commit point: it must never raise to
        the caller (the ALTER is durable). Errors are logged and recorded in
        ``post_commit_errors`` (AUD5-1 round 2)."""
        try:
            fn()
        except Exception as e:  # noqa: BLE001
            _LOG.error("ALTER TABLE '%s' committed; post-commit step %s failed: %r",
                       table, what, e)
            errs = self.__dict__.setdefault('post_commit_errors', [])
            if len(errs) < 1000:
                errs.append(f"{table}: {what}: {e}")

    def _rewrite_undo(self, txn: str, table: str, meta: List[Any], eng: Any,
                      done: List[tuple], snap: Optional[List[Dict[str, Any]]],
                      began: bool, cause: BaseException) -> None:
        """Undo a failed rewrite ALTER live (before its commit line). On an undo
        failure the engine is poisoned (ROLLBACK-POISON) and the journal keeps
        the txn open so reopen recovery finishes the undo."""
        errors: List[str] = []
        self._sql_ctx.undo_depth = getattr(self._sql_ctx, 'undo_depth', 0) + 1
        try:
            if eng is not None and done:
                try:
                    _fault('rewrite.undo')
                    many = getattr(eng, 'rid_put_many', None)
                    back = [(rid, self._copy_row(r)) for rid, r in reversed(done)]
                    if many is not None:
                        many(table, back)
                    else:
                        for rid, r in back:
                            eng.rid_put(table, rid, r)
                except Exception as e:  # noqa: BLE001
                    errors.append(f"rows: {e}")
            elif snap is not None:
                try:
                    _fault('rewrite.undo')
                    self._restore_table_image(table, snap)
                except Exception as e:  # noqa: BLE001
                    errors.append(f"rows: {e}")
            try:
                _fault('rewrite.undo_meta')
                self._restore_table_meta(meta)
            except Exception as e:  # noqa: BLE001
                errors.append(f"metadata: {e}")
        finally:
            self._sql_ctx.undo_depth -= 1
        self._fk_cache_invalidate(table)
        self._after_write(table)
        if errors:
            err = RollbackIncompleteError(
                f"ALTER TABLE '{table}' failed ({cause!r}) and its undo is incomplete: "
                + "; ".join(errors))
            self._poison(err)
            self._lsm_hold((table,))
            raise err from cause
        if began and self.__dict__.get('_poisoned') is None:
            try:
                self._journal_end(txn, 'abort')
            except Exception as e:  # noqa: BLE001
                # The txn stays open in the journal: reopen recovery would replay
                # its before-images over anything committed later. Poison so
                # nothing else commits (AUD5-1 round 2); the original error is
                # still raised by the caller.
                _LOG.error("ALTER abort line failed: %r", e)
                perr = EnginePoisonedError(
                    f"ALTER TABLE '{table}': abort line failed ({e}); the engine is "
                    f"read-only until reopen recovery")
                self._poison(perr)

    @_invalidates_schema
    def _rekey_column_options(self, table: str, moved: Dict[str, Dict[str, Any]]) -> None:
        """Attach ``moved`` (column -> options) to the catalog after a RENAME COLUMN."""
        catalog = self._registry.catalog
        schema = dict(catalog.get_schema(table))
        current = self._column_options(table)
        spec: Dict[str, Any] = {}
        for col, typ in schema.items():
            o = moved.get(col) or current.get(col)
            spec[col] = dict(o, type=typ) if o else typ
        catalog.update_schema(table, spec)

    def _sync_table_model(self, table_name: str) -> None:
        self._after_write(table_name)  # schema changed: views / cached results are stale
        self._sync_table_model_impl(table_name)

    def _sync_table_model_impl(self, table_name: str) -> None:
        """Re-register data model / codec after the catalog schema changed (ALTER)."""
        schema = {c: self._resolve_type(t)
                  for c, t in self._registry.catalog.get_schema(table_name).items()}
        dm = self._registry.data_model
        if dm:
            model_type = 'row'
            try:
                model_type = dm.get_model(table_name).get('type', 'row')
            except Exception:
                pass
            live = {f: c for (t, f), c in getattr(dm, '_auto_counters', {}).items()
                    if t == table_name}
            try:
                if hasattr(dm, 'unregister_model'):
                    dm.unregister_model(table_name)
                dm.register_model(table_name, {
                    'type': model_type,
                    'schema': self._model_schema_with_options(table_name, schema)})
            except Exception:
                pass
            # Re-registering resets counters: keep them past stored values.
            self._refresh_auto_fields(table_name)
            try:
                self._seed_auto_increment(table_name, floors=live)
            except Exception:
                pass
        codec = self._registry.record_codec
        if codec:
            try:
                codec.register_codec(table_name, 'row', schema)
            except Exception:
                pass

    def ddl_get_operation_status(self, operation_id: str) -> Dict[str, Any]:
        """Get status of a background DDL operation."""
        if not self._registry.schema_evolution:
            raise RuntimeError("Schema evolution not enabled.")
        sync_ops = self.__dict__.get('_sync_ddl_ops', {})
        if operation_id in sync_ops:
            return {'operation_id': operation_id, 'status': 'COMPLETED',
                    'table_name': sync_ops[operation_id], 'operation_type': 'REWRITE'}
        op = self._registry.schema_evolution.get_operation(operation_id)
        if op is None:
            raise KeyError(f"Operation '{operation_id}' not found")
        return {'operation_id': op.operation_id, 'status': op.status.value,
                'table_name': op.table, 'operation_type': op.operation_type.value}

    def ddl_get_schema_version(self, table_name: str) -> int:
        """Return the current schema version number for a table."""
        if not self._registry.schema_evolution:
            raise RuntimeError("Schema evolution not enabled.")
        self._schema_versions_load()
        return self._registry.schema_evolution.get_schema_version(table_name)

    # -- AUD5-11: durable schema versions, <data_dir>/schema_versions.json ------

    def _schema_versions_path(self) -> Optional[str]:
        """Sidecar path on file/lsm storage (beside auto_increment_hwm.json), else None."""
        hwm = self.__dict__.get('_ai_hwm_path')
        return os.path.join(os.path.dirname(hwm), 'schema_versions.json') if hwm else None

    def _schema_versions_load(self) -> Dict[str, int]:
        """Lazily load the sidecar once and seed the OnlineDDLService versions.

        Raises:
            RuntimeError: the sidecar is unreadable or malformed (never reset to 0).
        """
        lock = self.__dict__.setdefault('_schema_ver_lock', threading.RLock())
        with lock:
            cur = self.__dict__.get('_schema_vers')
            if cur is not None:
                return cur
            path = self._schema_versions_path()
            vers = self._load_json_strict(path, dict) if path else {}
            for t, v in vers.items():
                if not isinstance(t, str) or isinstance(v, bool) \
                        or not isinstance(v, int) or v < 0:
                    raise RuntimeError(f"Corrupt metadata file {path}: bad entry {t!r}")
            svc = self._registry.schema_evolution
            if svc is not None:
                with svc._lock:
                    for t, v in vers.items():
                        svc._schema_versions[t] = v
            self._schema_vers = vers
            return vers

    def _schema_versions_save(self, vers: Dict[str, int]) -> None:
        import json
        path = self._schema_versions_path()
        if not path:
            return
        from services.data_plane.core.storage.engines.column_store import durable_io
        durable_io.atomic_write_bytes(path, json.dumps(vers, sort_keys=True).encode(),
                                      sync=bool(self.__dict__.get('_ai_hwm_sync', True)))

    def _schema_version_bump(self, table: str) -> None:
        """Post-commit step of an ALTER rewrite: bump and persist the version."""
        with self.__dict__.setdefault('_schema_ver_lock', threading.RLock()):
            vers = self._schema_versions_load()
            svc = self._registry.schema_evolution
            new = svc._bump_schema_version(table) if svc is not None \
                else vers.get(table, 0) + 1
            nxt = dict(vers)
            nxt[table] = new
            self._schema_versions_save(nxt)
            self._schema_vers = nxt

    def _schema_version_forget(self, table: str) -> None:
        """DROP TABLE: a re-created table starts again at version 0."""
        with self.__dict__.setdefault('_schema_ver_lock', threading.RLock()):
            vers = self._schema_versions_load()
            svc = self._registry.schema_evolution
            if svc is not None:
                with svc._lock:
                    svc._schema_versions.pop(table, None)
            if table in vers:
                nxt = dict(vers)
                nxt.pop(table)
                self._schema_versions_save(nxt)
                self._schema_vers = nxt

    # -------------------------------------------------------------------------
    # Phase 10/14: Stored Procedures & Triggers
    # -------------------------------------------------------------------------

    def procedure_register(self, name: str, body: str,
                           params: Optional[List[Dict[str, Any]]] = None) -> bool:
        """Register a stored procedure.

        Args:
            name: Procedure name.
            body: PL/SQL-like procedure body.
            params: List of parameter dicts with keys: name, type, mode.

        Returns True on success.
        """
        if not self._registry.procedures:
            raise RuntimeError("Procedures not enabled. Pass enable_procedures=True.")
        self._proc_install_guard()
        from services.data_plane.core.procedures.interface import ParameterMode
        normalized = []
        for p in params or []:
            if isinstance(p, str):
                p = {'name': p}
            if isinstance(p, dict):
                mode = p.get('mode', 'IN')
                mode = mode if isinstance(mode, ParameterMode) else ParameterMode[str(mode).upper()]
                normalized.append((p['name'], p.get('type', 'any'), mode))
            else:
                normalized.append(tuple(p))
        ok = self._registry.procedures.create_procedure(name, normalized, body)
        if ok and isinstance(body, str) and body:
            self._proc_store.record({
                'kind': 'proc', 'name': name, 'body': body,
                'params': [[n, str(t), m.name] for n, t, m in normalized]})
        return ok

    def procedure_call(self, name: str, args: Optional[Dict[str, Any]] = None,
                       txn_id: Optional[str] = None) -> Any:
        """Execute a stored procedure atomically (AUD6-2).

        The body runs in one transaction through ``ProcedureTxnHooks``: with
        ``txn_id`` (or an open SQL session txn on this thread) it joins that
        txn, never commits it, and on error undoes only its own writes via a
        savepoint; otherwise it opens its own txn, commits on success and rolls
        back on error. Nested CALLs and trigger SQL fired inside share the txn.
        Transaction-control SQL inside the body is refused. Procedures defined
        with a Python ``action_fn`` are atomic only for writes made through the
        engine with the procedure txn.

        Raises:
            RuntimeError: procedures not enabled.
        """
        if not self._registry.procedures:
            raise RuntimeError("Procedures not enabled.")
        from services.data_plane.core.procedures.procedure import ProcedureTxnHooks
        self._proc_install_guard()  # fallback: a procedures service enabled later
        if txn_id is None:
            txn_id = sql_txn.current_txn(self)
        hooks = ProcedureTxnHooks(self.begin_transaction, self.commit_transaction,
                                  self.rollback_transaction, self.savepoint_mark,
                                  self.rollback_to_savepoint)
        return self._registry.procedures.call_procedure(
            name, args or {}, txn_id=txn_id, txn_hooks=hooks)

    def procedure_drop(self, name: str) -> bool:
        """Drop a stored procedure and its EXECUTE grants (AUD6-6-CALL).

        Grants on ``procedure:<name>`` (user, role and role-privilege) are
        removed, so a later procedure of the same name starts admin-only.
        """
        if not self._registry.procedures:
            raise RuntimeError("Procedures not enabled.")
        ok = self._registry.procedures.drop_procedure(name)
        if ok:
            self._proc_store.forget('proc', name)
            self._proc_drop_grants(name)
        return ok

    @staticmethod
    def _proc_acl_object(name: str) -> str:
        """ACL object name for procedure ``name`` (procedure names are case-insensitive)."""
        return f"procedure:{str(name).lower()}"

    def _proc_drop_grants(self, name: str) -> None:
        """Remove every grant on ``procedure:<name>`` and persist (AUD6-6-CALL)."""
        from services.data_plane.optional.admin.interface import ObjectType
        obj = self._proc_acl_object(name)
        n = 0
        ac = self._registry.access_control
        if ac is not None and hasattr(ac, 'drop_object_grants'):
            n += ac.drop_object_grants(ObjectType.PROCEDURE, obj)
        rm = self._registry.role_manager
        if rm is not None and hasattr(rm, 'drop_object_privileges'):
            n += rm.drop_object_privileges(obj)
        if n:
            self._admin_save()

    def _proc_install_guard(self) -> None:
        """Install ``_proc_call_guard`` on the procedures manager if unset.

        Called at engine init (AUD6-6-CALL-INIT) and again, idempotently, from
        procedure_register / procedure_call so a procedures service attached
        after construction is still gated. A no-op when procedures are off.
        """
        reg = getattr(self, '_registry', None)
        mgr = getattr(reg, 'procedures', None) if reg is not None else None
        if mgr is not None and getattr(mgr, 'call_guard', None) is None:
            mgr.call_guard = self._proc_call_guard  # AUD6-6-CALL: nested CALLs too

    def _proc_call_guard(self, name: str) -> None:
        """AUD6-6-CALL: refuse a call by a bound non-admin without EXECUTE.

        Unbound (trusted) and admin/bypass principals pass. Anyone else needs
        EXECUTE on ObjectType.PROCEDURE ``procedure:<name>`` (user or role
        grant); no grant, an unknown name, or an ACL error (fail closed) all
        raise the same ``ValueError("Procedure '<name>' not found")`` and write
        the same ACCESS_DENIED audit entry.
        """
        p = _SEC_CURRENT.get()
        if p is None:
            return
        g = self._sec_gate
        try:
            if g is not None and g.bypasses(p):
                return
        except Exception:  # noqa: BLE001 - fail closed
            pass
        from services.data_plane.optional.admin.interface import ObjectType, Privilege
        obj = self._proc_acl_object(name)
        ok = False
        ac = self._registry.access_control
        try:
            if ac is not None:
                # Same work for unknown and forbidden names (no timing oracle).
                granted = bool(ac.check_privilege(p.user, Privilege.EXECUTE,
                                                  ObjectType.PROCEDURE, obj))
                exists = bool(self._registry.procedures.procedure_exists(name))
                ok = granted and exists
        except Exception:  # noqa: BLE001 - fail closed
            ok = False
        if ok:
            return
        audit = getattr(g, '_audit', None) if g is not None else None
        if audit is not None:
            try:
                audit.log_access_denied(p.user, "procedure", obj, "EXECUTE",
                                        reason="no EXECUTE grant or unknown procedure",
                                        tenant_id=p.attributes.get("tenant_id"))
            except Exception:  # noqa: BLE001
                pass
        raise ValueError(f"Procedure '{name}' not found")

    def procedure_list(self) -> List[str]:
        """List all registered stored procedure names."""
        if not self._registry.procedures:
            raise RuntimeError("Procedures not enabled.")
        return [p.name for p in self._registry.procedures.get_procedures()]

    def procedure_exists(self, name: str) -> bool:
        """Return True if a stored procedure ``name`` is registered."""
        if not self._registry.procedures:
            raise RuntimeError("Procedures not enabled.")
        return self._registry.procedures.procedure_exists(name)

    def procedure_get(self, name: str) -> Optional[Dict[str, Any]]:
        """Return ``{name, body, params, language}`` of a procedure, or None."""
        if not self._registry.procedures:
            raise RuntimeError("Procedures not enabled.")
        sp = self._registry.procedures.get_procedure(name)
        if sp is None:
            return None
        return {'name': sp.name, 'body': sp.body, 'language': sp.language,
                'params': [{'name': q.name, 'type': str(q.data_type), 'mode': q.mode.name}
                           for q in sp.parameters]}

    def trigger_register(self, table_name: str, trigger_name: str,
                         timing: str, event: str, body: str,
                         level: str = 'ROW',
                         condition: Optional[str] = None,
                         ordering: int = 0) -> bool:
        """Register a trigger on a table.

        Args:
            table_name: Target table.
            trigger_name: Unique trigger name.
            timing: 'BEFORE' or 'AFTER'.
            event: 'INSERT', 'UPDATE', or 'DELETE'.
            body: Trigger body (PL/SQL-like).
            level: 'ROW' or 'STATEMENT'.
            condition: Optional WHEN clause, e.g. ``NEW.x > 10 AND OLD.s != 'done'``;
                the trigger fires only when it is TRUE. Validated here (malformed
                raises ValueError); not allowed on STATEMENT-level triggers.
            ordering: Fire order among triggers with the same timing/event on the
                table (ascending; persisted in procedures.json).

        Returns True on success.

        Raises:
            KeyError: ``table_name`` does not exist.
        """
        if not self._registry.triggers:
            raise RuntimeError("Triggers not enabled. Pass enable_procedures=True.")
        if is_internal_table(table_name) or not self._registry.storage.table_exists(table_name):
            raise KeyError(f"Unknown table: {table_name}")
        if isinstance(ordering, bool) or not isinstance(ordering, int):
            raise ValueError(f"ordering must be an int, got {type(ordering).__name__}")
        from services.data_plane.core.procedures.interface import (
            TriggerTiming, TriggerEvent, TriggerLevel
        )
        timing_enum = TriggerTiming[timing.upper()]
        event_enum = TriggerEvent[event.upper()]
        level_enum = TriggerLevel[level.upper()]
        ok = self._registry.triggers.create_trigger(
            trigger_name, table_name, timing_enum, [event_enum], level_enum, body,
            condition=condition, ordering=ordering
        )
        if ok and isinstance(body, str) and body:
            self._proc_store.record({
                'kind': 'trigger', 'name': trigger_name, 'table': table_name,
                'timing': timing_enum.name, 'events': [event_enum.name],
                'level': level_enum.name, 'body': body, 'condition': condition,
                'ordering': ordering, 'enabled': self._trigger_enabled(trigger_name)})
        return ok

    def _trigger_enabled(self, name: str) -> bool:
        t = self._registry.triggers.get_trigger(name)
        return bool(getattr(t, 'enabled', True)) if t is not None else True

    def trigger_enable(self, trigger_name: str) -> bool:
        """Enable a trigger and persist its enabled state. Returns False if unknown."""
        return self._set_trigger_enabled(trigger_name, True)

    def trigger_disable(self, trigger_name: str) -> bool:
        """Disable a trigger and persist its disabled state. Returns False if unknown."""
        return self._set_trigger_enabled(trigger_name, False)

    def _set_trigger_enabled(self, name: str, enabled: bool) -> bool:
        if not self._registry.triggers:
            raise RuntimeError("Triggers not enabled. Pass enable_procedures=True.")
        mgr = self._registry.triggers
        ok = mgr.enable_trigger(name) if enabled else mgr.disable_trigger(name)
        if ok:
            self._proc_store.update('trigger', name, enabled=enabled)
        return ok

    def trigger_drop(self, trigger_name: str) -> bool:
        """Drop a registered trigger by name."""
        if not self._registry.triggers:
            raise RuntimeError("Triggers not enabled.")
        ok = self._registry.triggers.drop_trigger(trigger_name)
        if ok:
            self._proc_store.forget('trigger', trigger_name)
        return ok

    def trigger_list(self, table_name: Optional[str] = None) -> List[str]:
        """List all triggers, optionally filtered by table."""
        if not self._registry.triggers:
            raise RuntimeError("Triggers not enabled.")
        return [t.name for t in self._registry.triggers.get_triggers(table_name)]

    def udf_register(self, name: str, body: str,
                     params: Optional[List[Dict[str, Any]]] = None,
                     return_type: str = 'any') -> bool:
        """Register a user-defined function. Returns True on success."""
        if not self._registry.functions:
            raise RuntimeError("Functions not enabled. Pass enable_procedures=True.")
        normalized = []
        for p in params or []:
            if isinstance(p, str):
                normalized.append((p, 'any'))
            elif isinstance(p, dict):
                normalized.append((p['name'], p.get('type', 'any')))
            else:
                normalized.append((p[0], p[1] if len(p) > 1 else 'any'))
        ok = self._registry.functions.create_function(name, normalized, return_type, body)
        if ok and isinstance(body, str) and body:
            self._proc_store.record({
                'kind': 'udf', 'name': name, 'return_type': str(return_type), 'body': body,
                'params': [[n, str(t)] for n, t in normalized]})
        return ok

    def udf_drop(self, name: str, param_count: Optional[int] = None) -> bool:
        """Drop a UDF (one overload by ``param_count``, or all overloads)."""
        if not self._registry.functions:
            raise RuntimeError("Functions not enabled.")
        ok = self._registry.functions.drop_function(name, param_count)
        if ok:
            self._proc_store.forget('udf', name, param_count)
        return ok

    def udf_call(self, name: str, args: Optional[Any] = None) -> Any:
        """Call a registered user-defined function.

        Args:
            name: Function name.
            args: Positional argument list, or a dict (values used in insertion order).
        """
        if not self._registry.functions:
            raise RuntimeError("Functions not enabled.")
        if isinstance(args, dict):
            args = list(args.values())
        return self._registry.functions.call_function(name, list(args or []))

    # -------------------------------------------------------------------------
    # Phase 11: Materialized Views
    # -------------------------------------------------------------------------

    def view_create(self, name: str, query: str, auto_refresh: bool = True,
                    refresh_mode: Optional[str] = None,
                    refresh_interval_seconds: Optional[float] = None) -> bool:
        """Create a materialized view backed by a SQL query.

        Args:
            name: View name.
            query: SQL SELECT query defining the view.
            auto_refresh: Recompute automatically when accessed (used when
                ``refresh_mode`` is None: ON_DEMAND if True, else MANUAL).
            refresh_mode: ``ON_DEMAND``, ``MANUAL``, ``ON_COMMIT`` (refresh
                after each committed write to a base table; never on rollback)
                or ``PERIODIC`` (refreshed by the maintenance scheduler every
                ``refresh_interval_seconds``; needs enable_background_tasks).
            refresh_interval_seconds: Interval for PERIODIC.

        Returns True on success.

        Raises:
            KeyError: A base table is unknown or hidden from the bound
                principal (same error for both; AUD4-P3).
            ValueError: Bad mode or interval.
            RuntimeError: PERIODIC without the background scheduler.
        """
        if not self._registry.views:
            raise RuntimeError("Views not enabled. Pass enable_views=True.")
        mode, interval = self._view_check_mode(auto_refresh, refresh_mode,
                                               refresh_interval_seconds)
        self._view_check_sources(query, name)
        # BKP-L1 r2: check + reserve the name under the DDL lock, create outside
        # it (a view refresh takes table read gates; never hold DDL across it).
        with self._ddl_lock():
            self._ddl_check_name_free(name, 'view')
            pending = self.__dict__.setdefault('_ddl_pending_views', set())
            pending.add(name)
        try:
            self._view_create_impl(name, query, auto_refresh, mode, interval)
        finally:
            with self._ddl_lock():
                pending.discard(name)
        self.__dict__.setdefault('_view_sql', {})[name] = query  # S3 RESTRICT (all storage)
        if self._views_path:
            self._view_defs = [v for v in self._view_defs if v['name'] != name]
            d = {'name': name, 'query': query, 'auto_refresh': auto_refresh}
            if refresh_mode is not None:
                d['refresh_mode'] = mode
                if interval is not None:
                    d['refresh_interval_seconds'] = interval
            self._view_defs.append(d)
            self._save_view_defs()
        return True

    def _view_check_mode(self, auto_refresh: bool, mode: Optional[str],
                         interval: Any) -> Tuple[str, Optional[float]]:
        """Normalise and validate a view refresh mode (AUD4-P3)."""
        if mode is None:
            mode = 'ON_DEMAND' if auto_refresh else 'MANUAL'
        if not isinstance(mode, str) or mode.upper() not in (
                'ON_DEMAND', 'MANUAL', 'ON_COMMIT', 'PERIODIC'):
            raise ValueError("refresh_mode must be ON_DEMAND, MANUAL, ON_COMMIT or PERIODIC")
        mode = mode.upper()
        if mode != 'PERIODIC':
            if interval is not None:
                raise ValueError("refresh_interval_seconds is only valid for PERIODIC")
            return mode, None
        import math
        if isinstance(interval, bool) or not isinstance(interval, (int, float)) \
                or not math.isfinite(interval) or interval <= 0:
            raise ValueError("PERIODIC needs a positive refresh_interval_seconds")
        if not self._registry.task_scheduler:
            raise RuntimeError("PERIODIC views need enable_background_tasks=True")
        return mode, interval

    def _view_check_sources(self, query: str, name: str = '') -> None:
        """Every base table of ``query`` must exist and be readable by the bound
        principal; hidden == missing (AUD4-P3). CTE names and views are fine."""
        import re
        ctes = {m.group(1).lower() for m in re.finditer(
            r'(?:\bWITH(?:\s+RECURSIVE)?|,)\s*([A-Za-z_]\w*)\s*(?:\([^()]*\))?\s+AS\s*\(',
            query, flags=re.IGNORECASE)}
        views = self._registry.views
        live = set(views.list_views())
        for t in sorted(self._tables_in_sql(query)):
            if t.lower() in ctes or t == name:  # self-reference: cycle error below
                continue
            if t in live:
                if (_SEC_CURRENT.get() is not None and self._sec_principal() is not None
                        and not self.security_view_visible(t)):
                    raise KeyError(f"Unknown table: {t}")
                continue
            if not self.security_can_read(t):
                raise KeyError(f"Unknown table: {t}")

    @staticmethod
    def _view_task_id(name: str) -> str:
        """Scheduler task id of a PERIODIC view's refresh."""
        return f"__view_refresh:{name}"

    def _view_create_impl(self, name: str, query: str, auto_refresh: bool,
                          mode: Optional[str] = None,
                          interval: Optional[float] = None) -> None:
        from services.data_plane.optional.views.materialized_view import (
            ViewDefinition, RefreshStrategy, validate_select_only
        )
        validate_select_only(query)  # AUD4-1: classify before any execution
        if self._registry.storage.table_exists(name):
            raise ValueError(f"View name {name!r} collides with an existing table")
        self._install_view_relation_executor()
        srcs = self._tables_in_sql(query)
        for t in srcs:
            if self._hidden(t):  # by name; ordinary names may be defined later
                raise KeyError(f"Unknown table: {t}")
        if mode is None:
            mode = 'ON_DEMAND' if auto_refresh else 'MANUAL'
        views = self._registry.views
        if mode == 'PERIODIC':
            views.external_periodic = True  # the maintenance scheduler drives it
        definition = ViewDefinition(
            name=name, query=query, source_tables=srcs,
            refresh_strategy=RefreshStrategy(mode),
            refresh_interval_seconds=interval,
        )
        views.create_view(definition)
        if mode == 'PERIODIC':
            self._view_schedule(name, interval)

    def _view_schedule(self, name: str, interval: float) -> None:
        """Register the PERIODIC refresh of ``name`` with the maintenance scheduler."""
        from services.data_plane.optional.maintenance.interface import MaintenanceTask
        sched = self._registry.task_scheduler

        def run() -> None:
            views = self._registry.views
            if views is None or views.get_view(name) is None:
                return
            with self._trusted(), self._read_gate(self._view_tables(name)):
                views.refresh_view(name, force=True)  # failure recorded on the view
        tid = self._view_task_id(name)
        sched.unschedule(tid)
        try:
            sched.schedule(MaintenanceTask(task_id=tid, name=f"view refresh {name}",
                                           task_fn=run, interval_seconds=interval))
            self._maint_ensure_started()
        except Exception:
            sched.unschedule(tid)
            self._registry.views.drop_view(name)
            raise

    def _install_view_relation_executor(self) -> None:
        """Let views read other views: the referenced views' rows are supplied
        to a private SQL service instance as named relations (CTE slots), so no
        shared executor state is touched."""
        views = self._registry.views
        if views is None or getattr(views, '_execute_with_relations', None) is not None:
            return
        qs = self._registry.query_sql

        def run(query: str, relations: Dict[str, List[Dict[str, Any]]]) -> List[Dict[str, Any]]:
            local = type(qs)(qs._storage, qs._catalog, qs._execution)
            for rel, rows in relations.items():
                local._cte_cache[rel.upper()] = [dict(r) for r in rows]
            return local.execute(query)
        views.set_relation_executor(run)

    def view_drop(self, name: str, cascade: bool = False) -> bool:
        """Drop a materialized view.

        Args:
            name: View name.
            cascade: Also drop every view that (transitively) reads it.

        Raises:
            ValueError: If other views depend on it and ``cascade`` is False.
        """
        if not self._registry.views:
            raise RuntimeError("Views not enabled.")
        if (_SEC_CURRENT.get() is not None and self._sec_principal() is not None
                and not self.security_view_visible(name)):  # SEC-CAT-VIEWS-R
            from services.data_plane.optional.views.materialized_view import ViewNotFoundError
            raise ViewNotFoundError(name)
        gone = {name} | set(self._registry.views.dependents_of(name))
        dropped = self._registry.views.drop_view(name, cascade=cascade)
        sched = self._registry.task_scheduler
        if sched:
            for n in gone:  # PERIODIC refresh tasks (AUD4-P3)
                sched.unschedule(self._view_task_id(n))
        if self._views_path and any(v['name'] in gone for v in self._view_defs):
            self._view_defs = [v for v in self._view_defs if v['name'] not in gone]
            self._save_view_defs()
        return dropped

    def view_query(self, name: str, txn_id: Optional[str] = None) -> List[Dict[str, Any]]:
        """Query a materialized view, returning its cached rows.

        Args:
            name: View name.
            txn_id: Open transaction to read in. The view's SQL is evaluated
                inside it (seeing its own uncommitted writes, under its locks);
                the materialized snapshot is neither read nor updated. RLS and
                masking apply as for any SQL read.
        """
        if not self._registry.views:
            raise RuntimeError("Views not enabled.")
        if (_SEC_CURRENT.get() is not None and self._sec_principal() is not None
                and not self.security_view_visible(name)):
            from services.data_plane.optional.views.materialized_view import ViewNotFoundError
            raise ViewNotFoundError(name)
        if txn_id is not None:
            return self._view_txn_rows(name, txn_id)
        # The (auto-)refresh reads storage directly via the SQL executor, so it runs
        # under the gate without re-entering select().
        if _SEC_CURRENT.get() is not None and self._sec_principal() is not None:
            # Cached rows were computed unrestricted: re-evaluate as the principal.
            with self._read_gate(self._view_tables(name)):
                return self._sec_view_rows(name)
        with self._read_gate(self._view_tables(name)):
            return self._registry.views.query_view(name)

    def _view_txn_rows(self, name: str, txn_id: str) -> List[Dict[str, Any]]:
        """Evaluate view ``name`` fresh inside ``txn_id`` (no snapshot/cache)."""
        views = self._registry.views
        view = views.get_view(name)
        if view is None:
            return views.query_view(name)  # raises the usual unknown-view error
        deps = views.view_dependencies(name)
        if not deps:
            res = self.execute_sql(view.definition.query, txn_id=txn_id)
        else:
            run = getattr(views, '_execute_with_relations', None)
            if run is None:
                raise RuntimeError("View-on-view needs the SQL query service")
            rels = {d: self._view_txn_rows(d, txn_id) for d in deps}
            if self._registry.txn is not None:  # shared locks on the direct base tables
                for t in sorted(self._sql_read_tables(view.definition.query)):
                    if t not in deps:
                        self._txn_lock(txn_id, t, 'shared')
            res = run(view.definition.query, rels)
        return [dict(r) for r in res] if isinstance(res, list) else res

    def _view_tables(self, name: str) -> List[str]:
        """Base tables a view's query reads (for the read gate)."""
        views = self._registry.views
        out: set = set()
        seen: set = set()
        stack = [name]
        while stack:  # include base tables of views this view reads
            n = stack.pop()
            if n in seen:
                continue
            seen.add(n)
            view = views.get_view(n)
            if view is None:
                continue
            out.update(self._sql_read_tables(view.definition.query))
            stack.extend(views.view_dependencies(n))
        return sorted(out)

    def view_refresh(self, name: str) -> bool:
        """Force a full refresh of a materialized view."""
        if not self._registry.views:
            raise RuntimeError("Views not enabled.")
        if (_SEC_CURRENT.get() is not None and self._sec_principal() is not None
                and not self.security_view_visible(name)):  # SEC-CAT-VIEWS-R
            from services.data_plane.optional.views.materialized_view import ViewNotFoundError
            raise ViewNotFoundError(name)
        with self._read_gate(self._view_tables(name)):
            ok = self._registry.views.refresh_view(name, force=True)
        # AUD15-7 F6: cached reads of this view (and views over it) are now stale.
        cache = self._registry.query_cache
        if cache is not None and hasattr(cache, 'invalidate_table'):
            names = [name]
            views = self._registry.views
            if hasattr(views, 'views_reading_table'):
                names.extend(views.views_reading_table(name))
            for n in names:
                cache.invalidate_table(n)
        return ok

    def view_list(self) -> List[str]:
        """List all materialized view names."""
        if not self._registry.views:
            raise RuntimeError("Views not enabled.")
        names = self._registry.views.list_views()
        if _SEC_CURRENT.get() is not None and self._sec_principal() is not None:
            names = [n for n in names if self.security_view_visible(n)]
        return names

    # -------------------------------------------------------------------------
    # Phase 12: Query Analytics & Health Monitoring
    # -------------------------------------------------------------------------

    def analytics_record_query(self, query: str, duration_ms: float,
                                rows_scanned: int = 0, rows_returned: int = 0) -> None:
        """Record a query execution event for analytics."""
        if not self._registry.analytics:
            raise RuntimeError("Analytics not enabled. Pass enable_analytics=True.")
        import hashlib
        from datetime import datetime as _dt, timezone as _tz
        from services.data_plane.optional.analytics.query_analytics import (
            QueryMetrics, MAX_QUERY_CHARS)
        import uuid
        import math
        # AUD5-10: fail closed on bad inputs, truncate text before normalizing.
        if not isinstance(query, str):
            raise ValueError("query must be a string")
        if (isinstance(duration_ms, bool)
                or not isinstance(duration_ms, (int, float))
                or not math.isfinite(duration_ms) or duration_ms < 0):
            raise ValueError("duration_ms must be a finite number >= 0")
        for _rv in (rows_scanned, rows_returned):
            if isinstance(_rv, bool) or not isinstance(_rv, int) or _rv < 0:
                raise ValueError("row counts must be integers >= 0")
        query = query[:MAX_QUERY_CHARS]
        _norm, _hash = self._registry.analytics.normalize_query(query)
        _now = _dt.now(_tz.utc)  # AUD26-OBS-1: windows compare in UTC
        metrics = QueryMetrics(
            query_id=str(uuid.uuid4()),
            query=_norm,
            normalized_query=_norm,
            query_hash=_hash,
            start_time=_now,
            end_time=_now,
            duration_ms=duration_ms,
            rows_examined=rows_scanned,
            rows_returned=rows_returned,
            tables_accessed=set(),
            indexes_used=[],
            cache_hit=False,
        )
        self._registry.analytics.record(metrics)

    def _record_sql_metrics(self, query: str, t0: float, res: Any,
                            err: Optional[str], txn_id: Optional[str]) -> None:
        """Feed one top-level SQL statement to query analytics.

        Stores only the normalized text (literals replaced); never params.
        Never raises: analytics failures must not affect the query.
        """
        try:
            import time as _time
            import uuid
            from datetime import datetime as _dt, timedelta as _td, timezone as _tz
            from services.data_plane.optional.analytics.query_analytics import QueryMetrics
            analytics = self._registry.analytics
            if not analytics:
                return
            duration_ms = max(0.0, (_time.monotonic() - t0) * 1000.0)
            from services.data_plane.optional.analytics.query_analytics import (
                MAX_QUERY_CHARS)
            norm, qhash = analytics.normalize_query(query[:MAX_QUERY_CHARS])
            end = _dt.now(_tz.utc)  # AUD26-OBS-1
            rows = len(res) if isinstance(res, list) else 0
            analytics.record(QueryMetrics(
                query_id=str(uuid.uuid4()),
                query=norm,
                normalized_query=norm,
                query_hash=qhash,
                start_time=end - _td(milliseconds=duration_ms),
                end_time=end,
                duration_ms=duration_ms,
                rows_examined=rows,
                rows_returned=rows,
                tables_accessed=set(),
                indexes_used=[],
                cache_hit=False,
                success=err is None,
                error=err,
                metadata={'txn_id': txn_id},
            ))
        except Exception:
            pass

    def _qa(self) -> Any:
        if not self._registry.analytics:
            raise RuntimeError("Analytics not enabled. Pass enable_analytics=True.")
        return self._registry.analytics

    @staticmethod
    def _metrics_window(window_seconds: Any) -> float:
        """AUD5-10: ValueError on NaN/inf/<=0/non-number; clamp huge windows."""
        from services.data_plane.optional.analytics.query_analytics import (
            MAX_WINDOW_SECONDS)
        import math
        if isinstance(window_seconds, bool) or not isinstance(window_seconds, (int, float)):
            raise ValueError("window_seconds must be a number > 0")
        if isinstance(window_seconds, int):
            if window_seconds <= 0:
                raise ValueError("window_seconds must be a number > 0")
            return float(min(window_seconds, int(MAX_WINDOW_SECONDS)))
        if not math.isfinite(window_seconds) or window_seconds <= 0:
            raise ValueError("window_seconds must be a finite number > 0")
        return min(window_seconds, MAX_WINDOW_SECONDS)

    def metrics_latency_percentiles(self, window_seconds: int = 300) -> Dict[str, float]:
        """Query latency percentiles (ms) over the last ``window_seconds``.

        Raises ValueError on NaN/inf/non-positive; huge windows are clamped.
        """
        qa = self._qa()
        return qa.get_latency_percentiles(self._metrics_window(window_seconds))

    def metrics_throughput(self, window_seconds: int = 60) -> float:
        """Queries per second over the last ``window_seconds`` (validated, clamped)."""
        qa = self._qa()
        return qa.get_throughput(self._metrics_window(window_seconds))

    def metrics_error_rate(self, window_seconds: int = 300) -> float:
        """Failed-query rate over the last ``window_seconds`` (validated, clamped),
        as a fraction 0..1 (not a percentage; multiply by 100 for percent)."""
        qa = self._qa()
        return qa.get_error_rate(self._metrics_window(window_seconds))

    def analytics_get_stats(self) -> Dict[str, Any]:
        """Return aggregate query statistics."""
        if not self._registry.analytics:
            raise RuntimeError("Analytics not enabled.")
        return self._registry.analytics.get_stats()

    def analytics_slow_queries(self, limit: int = 10) -> List[Dict[str, Any]]:
        """Return the top N slowest recent query patterns."""
        if not self._registry.analytics:
            raise RuntimeError("Analytics not enabled.")
        patterns = self._registry.analytics.get_slowest_patterns(limit)
        return [
            {'query': p.normalized_query, 'avg_ms': p.avg_duration_ms,
             'count': p.execution_count}
            for p in patterns
        ]

    def analytics_health_check(self) -> Dict[str, Any]:
        """Run all health checks and return a status dict (UNKNOWN when no checks exist)."""
        if not self._registry.health_monitor:
            raise RuntimeError("Analytics not enabled.")
        if not self._registry.health_monitor.get_component_health():
            return {'status': 'UNKNOWN'}  # no data: cannot claim healthy
        status = self._registry.health_monitor.check_health()
        return {'status': status.value if hasattr(status, 'value') else str(status)}

    # -------------------------------------------------------------------------
    # Phase 13: Constraints
    # -------------------------------------------------------------------------

    def _constraint_arg_check(self, table_name: Any, columns: Any,
                              name: Any = None, kind: str = 'constraint') -> None:
        """AUD6-4 engine half: fail closed on bad constraint arguments before
        anything is registered. Hidden tables/columns count as missing; lax
        tables accept any column name (same rule as insert). Persisted-def
        reload is not re-validated."""
        if not isinstance(table_name, str) or not table_name:
            raise TypeError("table_name must be a non-empty string")
        for c in columns:
            if not isinstance(c, str):
                raise TypeError("column names must be strings")
            if not c:
                raise ValueError("column names must be non-empty")
        if name is not None and (not isinstance(name, str) or not name):
            raise TypeError("constraint_name must be a non-empty string")
        if getattr(self, '_loading_constraints', False):
            return
        if not self.table_exists(table_name):
            raise ValueError(f"Cannot add {kind}: unknown table '{table_name}'")
        if self._strict_fields(table_name) is not None:
            visible = set(self.get_columns(table_name))
            for c in columns:
                if c not in visible:
                    raise ValueError(f"Cannot add {kind}: unknown column '{c}' "
                                     f"in table '{table_name}'")
        if name is not None:
            cons = self._registry.constraints
            if any(c.name == name for c in cons.get_constraints(table_name)):
                raise ValueError(f"Constraint '{name}' already exists on table "
                                 f"'{table_name}'")

    def constraint_add_fk(self, table_name: str, column: str,
                           ref_table: str, ref_column: str,
                           constraint_name: Optional[str] = None,
                           on_delete: str = 'NO ACTION') -> bool:
        """Add a foreign key constraint.

        on_delete: 'NO ACTION' (default), 'RESTRICT', 'CASCADE', 'SET NULL'
        (child column must be nullable) or 'SET DEFAULT' (child column needs a
        DEFAULT or must be nullable).

        Outside the persisted-definition reload/restore paths (AUD28-FK-1/2):
        ``ref_column`` must be covered by an enabled single-column non-partial
        UNIQUE (SQL PRIMARY KEY is UNIQUE + NOT NULL) on ``ref_table``, and
        every existing non-NULL child value must match a parent value (plain
        ``==``/hash like the runtime check, so 1/True/1.0 match). The scan and
        the registration run under the write gate of both tables, so no write
        slips in between; nothing is registered on failure.

        Returns True on success.

        Raises:
            ValueError: unknown table/column, no covering UNIQUE on
                ``ref_column``, or an existing child row has no parent (the
                value is not echoed).
        """
        if not self._registry.constraints:
            raise RuntimeError("Constraints not enabled. Pass enable_constraints=True.")
        from services.data_plane.core.constraints.foreign_key import (
            ForeignKeyConstraint, ForeignKeyAction
        )
        key = str(on_delete).strip().upper().replace(' ', '_')
        if key not in ('CASCADE', 'RESTRICT', 'NO_ACTION', 'SET_NULL', 'SET_DEFAULT'):
            raise ValueError(f"Unsupported ON DELETE action: {on_delete!r}")
        action = ForeignKeyAction[key]
        if not isinstance(column, str) or not isinstance(ref_column, str):
            raise TypeError("FK column and ref_column must be strings")
        self._constraint_arg_check(table_name, [column],
                                   constraint_name or f"fk_{table_name}_{column}",
                                   'FOREIGN KEY')
        if (not isinstance(ref_table, str)
                or (not getattr(self, '_loading_constraints', False)
                    and not self.table_exists(ref_table))
                or ref_table not in self.list_tables()):
            raise ValueError(f"Referenced table '{ref_table}' does not exist")
        if not getattr(self, '_loading_constraints', False):
            self._constraint_arg_check(ref_table, [ref_column], None, 'FOREIGN KEY')
        if action is ForeignKeyAction.CASCADE and table_name == ref_table:
            raise ValueError("Self-referencing ON DELETE CASCADE is not supported")
        if key in ('SET_NULL', 'SET_DEFAULT'):
            mgr = self._registry.constraints
            has_def = (key == 'SET_DEFAULT' and hasattr(mgr, 'defaults')
                       and mgr.defaults.has_default(table_name, column))
            if not has_def and column not in self._nullable_columns(table_name):
                raise ValueError(f"ON DELETE {key.replace('_', ' ')} requires column "
                                 f"'{column}' of '{table_name}' to be nullable")
            fkm = getattr(mgr, '_foreign_keys', None)
            if key == 'SET_DEFAULT' and fkm is not None and hasattr(mgr, 'defaults'):
                fkm.set_default_provider(mgr.defaults.get_default_value)
        name = constraint_name or f"fk_{table_name}_{column}"
        fk = ForeignKeyConstraint(
            name=name, table_name=table_name, columns=[column],
            referencing_columns=[column],
            referenced_table=ref_table, referenced_columns=[ref_column],
            on_delete=action, on_update=ForeignKeyAction.NO_ACTION
        )
        if getattr(self, '_loading_constraints', False):
            ok = self._registry.constraints.add_constraint(fk)
        else:
            self._fk_require_unique_ref(ref_table, ref_column)
            with self._write_gate(tuple(sorted({table_name, ref_table}))):
                self._fk_require_unique_ref(ref_table, ref_column)
                parents = self._select_nowait(ref_table, None)
                children = (parents if ref_table == table_name
                            else self._select_nowait(table_name, None))
                keys: set = set()
                unhashable: List[Any] = []
                for r in parents:
                    v = r.get(ref_column)
                    if v is None:
                        continue
                    try:
                        keys.add(v)
                    except TypeError:
                        unhashable.append(v)
                for r in children:
                    v = r.get(column)
                    if v is None:
                        continue
                    try:
                        found = v in keys
                    except TypeError:
                        found = False
                    if not found and not any(v == u for u in unhashable):
                        raise ValueError(
                            f"Cannot add FOREIGN KEY '{name}': an existing row of "
                            f"'{table_name}' has a '{column}' value with no matching "
                            f"'{ref_table}.{ref_column}'")
                ok = self._registry.constraints.add_constraint(fk)
        self._record_constraint_def({'kind': 'fk', 'table': table_name, 'name': name,
                                     'column': column, 'ref_table': ref_table,
                                     'ref_column': ref_column,
                                     'on_delete': fk.on_delete.name})
        return ok

    def _fk_require_unique_ref(self, ref_table: str, ref_column: str) -> None:
        """Raise ValueError unless ``ref_table.ref_column`` has an enabled
        single-column non-partial UNIQUE (AUD28-FK-2)."""
        uniques = getattr(self._registry.constraints, 'uniques', None)
        if uniques is not None:
            for uq in uniques.get_uniques(ref_table):
                if (list(uq.unique_columns) == [ref_column]
                        and getattr(uq, 'enabled', True)
                        and getattr(uq, 'where_fn', None) is None
                        and not getattr(uq, 'where_clause', None)):
                    return
        raise ValueError(f"FOREIGN KEY reference '{ref_table}.{ref_column}' needs a "
                         f"single-column UNIQUE or PRIMARY KEY on that column")

    def constraint_add_check(self, table_name: str, expression: str,
                              constraint_name: Optional[str] = None,
                              txn_id: Optional[str] = None) -> bool:
        """Add a CHECK constraint with a boolean expression.

        Existing rows (as seen by ``txn_id``) must not make the expression FALSE
        (UNKNOWN passes). Under the table's exclusive statement lock, in-flight
        writers are drained, rows are scanned, and the constraint is added only if
        no row violates it.
        Only the persisted-definition reload skips table/row validation.

        Raises:
            ValueError: unknown table, invalid expression, or an existing row violates it.
            RuntimeError: called with a ``txn_id`` (DDL is autocommit-only).
        """
        if txn_id is not None:
            from engine.sql_ddl import DDL_IN_TXN_ERROR
            raise RuntimeError(DDL_IN_TXN_ERROR)
        cons = self._registry.constraints
        if not cons:
            raise RuntimeError("Constraints not enabled.")
        from services.data_plane.core.constraints.check_constraint import CheckConstraint
        if not isinstance(expression, str):
            raise TypeError("CHECK expression must be a string")
        name = constraint_name or f"chk_{table_name}"
        self._constraint_arg_check(table_name, [], name, 'CHECK constraint')
        chk = CheckConstraint(name=name, table_name=table_name, expression=expression)
        reloading = getattr(self, '_loading_constraints', False)
        if reloading:
            # Explicit: persisted defs are re-registered without validating rows/columns.
            ok = cons.add_constraint(chk)
            return ok
        if not self.table_exists(table_name):
            raise ValueError(f"Cannot add CHECK constraint '{name}': "
                             f"unknown table '{table_name}'")
        # The table's exclusive statement lock keeps writers out while rows are
        # scanned and the constraint is added, so a concurrent valid insert is
        # never validated against a CHECK that is then removed.
        from services.data_plane.core.constraints.check_constraint import (
            CheckConstraintManager)
        mgr = getattr(cons, '_checks', None)
        # Compile and column-validate on a scratch manager (nothing registered yet).
        CheckConstraintManager(getattr(mgr, '_schema_source', None)).add_check(chk)
        with self._write_gate((table_name,)):
            if hasattr(cons, 'wait_for_writers'):
                cons.wait_for_writers(table_name, cons.check_generation(table_name),
                                      self._lock_wait())
            for row in self.select(table_name, txn_id=txn_id):
                if chk.check_fn(row) is False:
                    raise ValueError(f"Cannot add CHECK constraint '{name}' to "
                                     f"'{table_name}': existing row violates it: {row!r}")
            ok = cons.add_constraint(chk)
        self._record_constraint_def({'kind': 'check', 'table': table_name, 'name': name,
                                     'expression': expression})
        return ok

    def constraint_add_unique(self, table_name: str, columns: List[str],
                               constraint_name: Optional[str] = None) -> bool:
        """Add a UNIQUE constraint over one or more columns.

        Existing rows are scanned and the constraint registered under the
        table's write gate (the persisted-definition reload is lock-free).

        Raises:
            ValueError: bad arguments or existing rows violate it.
        """
        if not self._registry.constraints:
            raise RuntimeError("Constraints not enabled.")
        from services.data_plane.core.constraints.unique_constraint import UniqueConstraint
        # AUD6-T-UQSTR: a bare string is refused (it used to be split into
        # one-character column names); pass a list of column names.
        if (not isinstance(columns, (list, tuple)) or not columns
                or not all(isinstance(c, str) and c for c in columns)):
            raise ValueError("columns must be a non-empty list of column names")
        name = constraint_name or f"uq_{table_name}_{'_'.join(columns)}"
        self._constraint_arg_check(table_name, columns, name, 'UNIQUE constraint')
        uq = UniqueConstraint(name=name, table_name=table_name, unique_columns=list(columns))
        # Seed the uniqueness index from rows already in the table. Outside the
        # reload path the scan and registration run under the table's write
        # gate so a concurrent insert cannot slip a duplicate in between
        # (AUD28-UNIQUE-RACE). _select_nowait: raw rows (no RLS/masking).
        if getattr(self, '_loading_constraints', False):
            rows = self._select_nowait(table_name, None)
            self._registry.constraints.uniques.add_unique(uq, existing_rows=rows)
        else:
            with self._write_gate((table_name,)):
                rows = self._select_nowait(table_name, None)
                self._registry.constraints.uniques.add_unique(uq, existing_rows=rows)
        self._record_constraint_def({'kind': 'unique', 'table': table_name, 'name': name,
                                     'columns': list(columns)})
        return True

    def constraint_set_default(self, table_name: str, column: str, value: Any) -> None:
        """Set a LITERAL column default (persisted under file storage if JSON-safe)."""
        if not self._registry.constraints:
            raise RuntimeError("Constraints not enabled.")
        import json
        from services.data_plane.core.constraints.default_value import (
            DefaultValue, DefaultValueType)
        if not isinstance(column, str):
            raise TypeError("column must be a string")
        self._constraint_arg_check(table_name, [column], None, 'DEFAULT')
        self._registry.constraints.set_default(DefaultValue(
            table_name=table_name, column_name=column,
            default_type=DefaultValueType.LITERAL, value=value))
        try:
            json.dumps(value)
        except (TypeError, ValueError):
            return            # not JSON-safe: in-memory only
        self._record_constraint_def({'kind': 'default', 'table': table_name, 'column': column,
                                     'type': 'literal', 'value': value})

    def constraint_remove(self, table_name: str, constraint_name: str) -> bool:
        """Remove a named constraint and forget its persisted definition."""
        if not self._registry.constraints:
            raise RuntimeError("Constraints not enabled.")
        self._refuse_feed_key_drop(table_name, constraint_name)
        ok = self._registry.constraints.remove_constraint(table_name, constraint_name)
        self._forget_constraint_def(table_name, constraint_name)
        return ok

    def _refuse_feed_key_drop(self, table: str, name: str) -> None:
        """Raise ValueError if dropping UNIQUE ``name`` would leave a feed
        ``key_column`` (fts / vector / advanced index) without a single-column UNIQUE.

        Feed doc ids are ``table:key`` and must stay unique per row.
        """
        reg = self._feed_tables.get(table) or {}
        specs = [reg[k] for k in ('fts', 'vector') if k in reg]
        specs += list((reg.get('adv') or {}).values())
        keys = {sp.get('key_column') for sp in specs if sp.get('key_column') is not None}
        if not keys:
            return
        cons = self._registry.constraints
        uniques = getattr(cons, 'uniques', None) if cons else None
        if uniques is None:
            return
        covering: Dict[str, List[str]] = {}
        for uq in uniques.get_uniques(table):
            cols = list(uq.unique_columns)
            if len(cols) == 1 and uq.where_fn is None and not uq.where_clause:
                covering.setdefault(cols[0], []).append(uq.name)
        for kc in keys:
            names = covering.get(kc, [])
            if name in names and len(names) == 1:
                raise ValueError(f"Cannot drop UNIQUE '{name}': it is the only UNIQUE covering "
                                 f"feed key '{table}.{kc}' (drop the FTS/vector/advanced "
                                 f"index feed first)")

    def constraint_validate_record(self, table_name: str,
                                    record: Dict[str, Any]) -> bool:
        """Validate a record against all constraints for a table.

        Returns True if valid; raises ConstraintViolation on failure.
        """
        if not self._registry.constraints:
            raise RuntimeError("Constraints not enabled.")
        from services.data_plane.core.constraints.interface import ConstraintViolationError
        violations = self._registry.constraints.validate_insert(table_name, record)
        if violations:
            raise ConstraintViolationError(violations)
        return True

    # -------------------------------------------------------------------------
    # Phase 16: Full-Text Search
    # -------------------------------------------------------------------------

    # -------------------------------------------------------------------------
    # Deferred DML feeds: replication, full-text search and vector index
    # -------------------------------------------------------------------------
    # Writes append (op, table, old_rows, new_rows) to ctx.stmt_feed under the
    # table lock; a successful top-level statement publishes them (no txn) or
    # parks them in _txn_feed until commit. _publish runs with no engine lock
    # held, never calls back into the engine and never raises.

    def _feed_capture(self, op: str, table: str, old_rows: Optional[List[Dict[str, Any]]],
                      new_rows: Optional[List[Dict[str, Any]]]) -> None:
        """Buffer one write's row images on the current statement (not during undo)."""
        buf = self._sql_ctx.stmt_feed
        if buf is not None and not self._replaying_undo():
            # Caller holds the table lock, so seq order == storage write order.
            seqs = self._feed_seqs()
            seqs[table] = seq = seqs.get(table, 0) + 1
            with self._feed_pub_lock():
                self._feed_pending().setdefault(table, set()).add(seq)
            buf.append((op, table, old_rows, new_rows, seq))

    def _feed_pending(self) -> Dict[str, set]:
        """Per-table seqs captured but not yet published or discarded (publish lock)."""
        return self.__dict__.setdefault('_feed_pending_seqs', {})

    def _feed_settle(self, events: Optional[List[tuple]]) -> None:
        """Forget ``events``' pending seqs and prune ``_feed_last_seq`` (publish lock held or taken).

        An applied seq below every pending seq can never reject a future event,
        so such entries are dropped (all of a table's entries when none pend).
        """
        if not events:
            return
        with self._feed_pub_lock():
            pending = self._feed_pending()
            tables = set()
            for ev in events:
                tables.add(ev[1])
                pend = pending.get(ev[1])
                if pend is not None:
                    pend.discard(ev[4])
            last = self._feed_last()
            for table in tables:
                pend = pending.get(table)
                floor = min(pend) if pend else None
                if not pend:
                    pending.pop(table, None)
                stale = [k for k, v in last.items()
                         if k[1] == table and (floor is None or v < floor)]
                for k in stale:
                    del last[k]

    def _feed_seqs(self) -> Dict[str, int]:
        """Per-table monotonic feed sequence numbers (bumped under the table lock)."""
        return self.__dict__.setdefault('_feed_seq', {})

    def _feed_last(self) -> Dict[tuple, int]:
        """(kind, table, doc id) -> seq of the last applied event (publish lock)."""
        return self.__dict__.setdefault('_feed_last_seq', {})

    @staticmethod
    def _vector_error(v: Any, dim: Optional[int]) -> Optional[str]:
        """Why ``v`` is not a valid vector of dimension ``dim`` (None if valid)."""
        if not isinstance(v, (list, tuple)):
            return f"vector must be a list/tuple of numbers, got {type(v).__name__}"
        if any(isinstance(x, bool) or not isinstance(x, (int, float)) for x in v):
            return "vector must contain only numbers"
        if dim is not None and len(v) != dim:
            return f"vector dimension {len(v)} != index dimension {dim}"
        return None

    def _feed_validate(self, table: str, rows: Any) -> None:
        """Raise ValueError if a row's fed vector is invalid (called before the write)."""
        vreg = self._feed_tables.get(table, {}).get('vector')
        if not vreg or not self._registry.vector_index:
            return
        col = vreg['vector_column']
        for r in rows:
            err = self._feed_vector_row_error(vreg, r)
            if err:
                raise ValueError(f"Invalid vector in '{table}.{col}': {err}")

    def _feed_vector_row_error(self, vreg: Dict[str, Any], row: Dict[str, Any]) -> Optional[str]:
        """AUD4-2/AUD4-5: why ``row``'s fed vector (or metadata) would be refused
        by the index, or None. Same checks as facade ``vector_add``: type and
        dimension, the index's own ``validate_vector`` (finite, cosine
        non-zero), and the metadata cap plus strict JSON."""
        import json
        vi = self._registry.vector_index
        v = row.get(vreg['vector_column'])
        if v is not None:
            err = self._vector_error(v, vi.get_stats().get('dimension'))
            if err:
                return err
            check = getattr(vi, 'validate_vector', None)
            if check:
                try:
                    check(v)
                except ValueError as e:
                    return str(e)
        mc = vreg.get('metadata_column')
        if mc and row.get(mc) is not None:
            from services.data_plane.optional.advanced_vector.validation import validate_metadata
            try:
                raw = row[mc]
                meta = json.loads(raw, parse_constant=self._json_reject_constant) \
                    if isinstance(raw, str) else raw
                validate_metadata(meta)
                json.dumps(meta, allow_nan=False)
            except (TypeError, ValueError, RecursionError) as e:
                return f"invalid metadata: {type(e).__name__}"
        return None

    @staticmethod
    def _json_reject_constant(name: str) -> Any:
        raise ValueError(f"non-JSON constant {name}")

    def _feed_pub_lock(self) -> Any:
        lock = self.__dict__.get('_feed_pub_lock_obj')
        if lock is None:
            import threading
            lock = self.__dict__.setdefault('_feed_pub_lock_obj', threading.RLock())
        return lock

    def _feed_ids(self) -> Dict[str, set]:
        return self.__dict__.setdefault('_feed_id_sets', {})

    @staticmethod
    def _feed_text(row: Dict[str, Any], columns: List[str]) -> str:
        return " ".join(str(row[c]) for c in columns if row.get(c) is not None)

    def _feed_key_value(self, table: str, key_column: str, key: str) -> Any:
        """Convert a doc-id key back to the key column's type when possible."""
        try:
            t = self._registry.catalog.get_schema(table).get(key_column)
            t = t.get('type') if isinstance(t, dict) else t
            if t in (int, float):
                return t(key)
        except Exception:
            pass
        return key

    def _feed_apply(self, table: str, reg: Dict[str, Any], old: Optional[Dict[str, Any]],
                    new: Optional[Dict[str, Any]], errors: List[str], seq: int) -> None:
        """Apply one row change (old image -> new image) to FTS and the vector index.

        Per (kind, doc id) only an event newer than the last applied one takes
        effect, so a delayed publish can't overwrite a later write or resurrect a
        deleted row. NULL keys and invalid vectors are reported, never applied.
        """
        ids = self._feed_ids().setdefault(table, set())
        last = self._feed_last()
        for kind in ('fts', 'vector'):
            r = reg.get(kind)
            if not r:
                continue
            try:
                kc = r['key_column']
                if (old is not None and old.get(kc) is None) or \
                        (new is not None and new.get(kc) is None):
                    errors.append(f"{kind} feed on {table}: NULL key in '{kc}'; row not indexed")
                    continue
                fmt = (lambda k: str(k)) if r.get('raw_ids') else (lambda k: f"{table}:{k}")  # noqa: E731
                old_id = fmt(old[kc]) if old is not None else None
                new_id = fmt(new[kc]) if new is not None else None
                if kind == 'vector' and new is not None:
                    # AUD4-2: validate (vector + metadata) BEFORE any delete, so
                    # an invalid new image keeps the old index entry.
                    err = self._feed_vector_row_error(r, new)
                    if err:
                        errors.append(f"vector feed on {table}: {err}; row not indexed")
                        continue
                fresh = lambda i: seq > last.get((kind, table, i), 0)  # noqa: E731
                if old_id and old_id != new_id and fresh(old_id):
                    if kind == 'fts':
                        self._registry.fts.remove_document(old_id)
                    else:
                        self._registry.vector_index.delete_vector(old_id)
                    ids.discard(old_id)
                    last[(kind, table, old_id)] = seq
                if new_id and fresh(new_id):
                    same = old_id == new_id
                    wrote = False  # advance last[] only when the index was written
                    if kind == 'fts':
                        svc = self._registry.fts
                        text = self._feed_text(new, r['columns'])
                        fc = r.get('fields_column')
                        fields = None
                        if fc and new.get(fc) is not None:
                            import json
                            fields = json.loads(new[fc])
                        watched = list(r['columns']) + ([fc] if fc else [])
                        # Row link for fts_search; raw-id docs (fts_add_document) have none.
                        src = (None if r.get('raw_ids')
                               else {'table': table, 'key': new[kc]})
                        if not same:
                            svc.add_document(new_id, text, fields=fields, source=src)
                            wrote = True
                        elif any(old.get(c) != new.get(c) for c in watched):
                            svc.update_document(new_id, text, fields=fields, source=src)
                            wrote = True
                    else:
                        svc = self._registry.vector_index
                        vc = r['vector_column']
                        mc = r.get('metadata_column')
                        v = new.get(vc)
                        if not (same and old.get(vc) == v
                                and (not mc or old.get(mc) == new.get(mc))):
                            if same or v is None:
                                svc.delete_vector(new_id)
                            if v is not None:
                                if mc:
                                    import json
                                    meta = (json.loads(new[mc])
                                            if new.get(mc) is not None else None)
                                else:
                                    key = new[kc]
                                    # AUD24-VEC-12-F1: the index stores JSON
                                    # metadata; a bytes/datetime key would
                                    # make add_vector refuse and drop the row.
                                    if not isinstance(key, (str, int, float, bool)) \
                                            and key is not None:
                                        key = str(key)
                                    meta = {'table': table, 'key': key}
                                svc.add_vector(new_id, [float(x) for x in v], meta)
                            wrote = True
                    if wrote:
                        ids.add(new_id)
                        last[(kind, table, new_id)] = seq
            except Exception as e:  # noqa: BLE001 - collected, never raised
                errors.append(f"{kind} feed on {table}: {e}")
        for name, spec in (reg.get('adv') or {}).items():
            try:
                self._adv_apply(table, name, spec, old, new, seq)
            except Exception as e:  # noqa: BLE001 - collected, never raised
                errors.append(f"advanced index {name} on {table}: {e}")

    _ADV_NONE = object()

    def _adv_apply(self, table: str, name: str, spec: Dict[str, Any],
                   old: Optional[Dict[str, Any]], new: Optional[Dict[str, Any]],
                   seq: int) -> None:
        """Apply one row change to advanced index ``name`` (publish lock held).

        GiST/GIN: remove the doc's current entry, then insert the new image. The
        per-doc applied seq advances only when the index content was written
        (FAILED_ATTEMPTS 2026-11-09). BRIN is marked dirty and re-summarized lazily.
        """
        st = self.__dict__.setdefault('_adv', {}).get(name)
        if st is None:
            return
        if spec['kind'] == 'brin':
            st['dirty'] = True
            return
        kc, col = spec['key_column'], spec['column']
        if (old is not None and old.get(kc) is None) or (new is not None and new.get(kc) is None):
            raise ValueError(f"NULL key in '{kc}'; row not indexed")
        last = self._feed_last()
        lk = 'adv:' + name
        old_id = f"{table}:{old[kc]}" if old is not None else None
        new_id = f"{table}:{new[kc]}" if new is not None else None
        fresh = lambda i: seq > last.get((lk, table, i), 0)  # noqa: E731
        if old_id and old_id != new_id and fresh(old_id):
            self._adv_remove(st, old_id)
            last[(lk, table, old_id)] = seq  # absence is content: blocks a delayed re-add
        if new_id and fresh(new_id):
            v = new.get(col)
            target = self._ADV_NONE if v is None else v
            if st['keys'].get(new_id, self._ADV_NONE) == target:
                return  # index already holds this image: nothing written, seq not advanced
            if v is not None:
                key = self._adv_key(spec, v)  # validate before touching the index
            self._adv_remove(st, new_id)
            if v is not None:
                st['idx'].insert(key, new_id)
                st['keys'][new_id] = v
            last[(lk, table, new_id)] = seq

    @staticmethod
    def _adv_key(spec: Dict[str, Any], v: Any) -> Any:
        """The index key for column value ``v`` (GiST point/scalar, GIN element list)."""
        if spec['kind'] == 'gist':
            if isinstance(v, bool) or not isinstance(v, (int, float, list, tuple)):
                raise ValueError(f"GiST value must be a number or point, got {type(v).__name__}")
            return [float(x) for x in v] if isinstance(v, (list, tuple)) else float(v)
        if isinstance(v, (list, tuple, set)):
            return list(v)
        return [v]

    def _adv_remove(self, st: Dict[str, Any], doc_id: str) -> bool:
        """Remove ``doc_id``'s current entry from a GiST/GIN index; True if one existed."""
        cur = st['keys'].pop(doc_id, self._ADV_NONE)
        if cur is self._ADV_NONE:
            return False
        if st['spec']['kind'] == 'gist':
            st['idx'].delete(self._adv_key(st['spec'], cur), doc_id)
        else:
            st['idx'].delete(doc_id)
        return True

    def _publish(self, events: List[tuple]) -> List[str]:
        """Deliver committed write events to replication, FTS and the vector index.

        Runs with no engine lock held and never calls back into the engine.
        Errors are collected into ``self.feed_errors`` and warned.  The events
        (one commit) ship to replication as ONE batch; if the replication mode
        is not satisfied (SYNC follower failure, SEMI_SYNC with no ack) a
        ``ReplicationError`` is raised after everything else is delivered --
        the leader commit itself stands.
        """
        errors: List[str] = []
        repl_exc = None
        # Not a leaf lock: under it replicate_batch exports security state,
        # taking _sec_lock then ac, rm, um one at a time (never nested). Take
        # it with no engine/admin lock held; _sec_ship uses the same order.
        with self._feed_pub_lock():
            rep = self._registry.replication if self._repl_live else None
            if rep is not None:
                ops: List[tuple] = []
                for op, table, old_rows, new_rows, _seq in events:
                    # fts_add_document / fts_remove_document ship as dedicated
                    # FTS_ADD / FTS_REMOVE ops; the follower replays them through
                    # its own fts_* methods (its __fts_docs + FTS index).
                    if table == self._FTS_DOCS:
                        if op == 'delete':
                            ops.extend(('FTS_REMOVE', table, {'id': o.get('id')})
                                       for o in old_rows)
                        else:
                            ops.extend(('FTS_ADD', table,
                                        {'id': n.get('id'), 'text': n.get('text'),
                                         'fields': n.get('fields')})
                                       for n in new_rows)
                        continue
                    # Standalone vector_add / vector_delete ship as VEC_ADD /
                    # VEC_REMOVE; the follower replays them through vector_add.
                    if table == self._VEC_DOCS:
                        if op == 'delete':
                            ops.extend(('VEC_REMOVE', table, {'id': o.get('id')})
                                       for o in old_rows)
                        else:
                            ops.extend(('VEC_ADD', table,
                                        {'id': n.get('id'), 'vector': n.get('vector'),
                                         'metadata': n.get('metadata')})
                                       for n in new_rows)
                        continue
                    # Other internal tables are NOT replicated: a follower
                    # cannot apply them (they are unknown to user DML).
                    if is_internal_table(table):
                        continue
                    if op == 'insert':
                        ops.extend(('INSERT', table, n) for n in new_rows)
                    elif op == 'update':
                        ops.extend(('UPDATE', table, {'old': o, 'new': n})
                                   for o, n in zip(old_rows, new_rows))
                    else:
                        ops.extend(('DELETE', table, o) for o in old_rows)
                try:
                    if not ops:
                        pass  # only internal-table writes: nothing to ship
                    elif hasattr(rep, 'replicate_batch'):
                        st = rep.replicate_batch(ops)
                        for fid, msg in st.get('failed', {}).items():
                            errors.append(f"replication: {msg}")
                        if not st.get('ok', True):
                            from services.data_plane.optional.replication.service import ReplicationError
                            detail = "; ".join(st.get('failed', {}).values()) or "no follower acked"
                            repl_exc = ReplicationError(
                                f"committed on leader but not replicated ({rep.get_replication_mode().value}): "
                                f"{detail}", st)
                    else:
                        for o in ops:
                            rep.replicate_operation(*o)
                except Exception as e:  # noqa: BLE001
                    errors.append(f"replication: {e}")
            for op, table, old_rows, new_rows, seq in events:
                reg = self._feed_tables.get(table)
                if not reg:
                    continue
                if op == 'insert':
                    for n in new_rows:
                        self._feed_apply(table, reg, None, n, errors, seq)
                elif op == 'update':
                    for o, n in zip(old_rows, new_rows):
                        self._feed_apply(table, reg, o, n, errors, seq)
                else:
                    for o in old_rows:
                        self._feed_apply(table, reg, o, None, errors, seq)
            cdc = self.__dict__.get('_cdc_pub_obj')
            if cdc is not None:
                self._cdc_emit(cdc, events, errors)
            self._feed_settle(events)
        if errors:
            import warnings
            log = self.__dict__.setdefault('feed_errors', [])
            log.extend(errors)
            del log[:-1000]
            warnings.warn("DML feed errors: " + "; ".join(errors[:5]), RuntimeWarning, stacklevel=2)
        if repl_exc is not None:
            raise repl_exc
        return errors

    def _feed_register(self, table: str, kind: str, spec: Dict[str, Any],
                       persist: bool = True) -> int:
        """Register ``table`` for a feed and backfill it from a consistent snapshot.

        The registration and snapshot happen under the table lock; the publish lock
        is taken before the table lock is released, so writes captured after the
        snapshot publish after the backfill. Returns the number of rows backfilled.
        """
        if not self._registry.storage.table_exists(table):
            raise KeyError(f"Unknown table: {table}")
        adv = kind == 'adv'  # spec is ONE advanced index: {name, column, kind, key_column, opts}
        if spec.get('key_column') is not None and not is_internal_table(table):
            self._require_unique_key(table, spec['key_column'])
        lk = ('adv:' + spec['name']) if adv else kind
        if kind in ('fts', 'vector'):
            self._feed_ensure_key_index(table, spec.get('key_column'))
        pub = self._feed_pub_lock()
        tlock = self._table_lock(table)
        tlock.__enter__()
        try:
            regs = dict(self._feed_tables)
            if not adv and regs.get(table, {}).get(kind) == spec:
                return 0  # idempotent: a concurrent caller registered the same spec
            if adv:
                with pub:
                    self.__dict__.setdefault('_adv', {})[spec['name']] = self._adv_new(table, spec)
                amap = {**regs.get(table, {}).get('adv', {}), spec['name']: spec}
                regs[table] = {**regs.get(table, {}), 'adv': amap}
            else:
                regs[table] = {**regs.get(table, {}), kind: spec}
            self._feed_tables = regs
            self._feeds_on = True
            rows = [self._copy_row(r) for r in self._registry.execution.select(table, None)]
            snap = self._feed_seqs().get(table, 0)
            pub.acquire()
        finally:
            tlock.__exit__(None, None, None)
        try:
            errors: List[str] = []
            only = {'adv': {spec['name']: spec}} if adv else {kind: spec}
            last = self._feed_last()
            for k in [k for k in last if k[0] == lk and k[1] == table]:
                del last[k]
            if not (adv and not persist and self._adv_try_snapshot(table, spec, rows, snap)):
                for r in rows:  # seq 0 < snap+1: backfill counts as the snapshot's state
                    self._feed_apply(table, only, None, r, errors, snap + 1)
            for k in [k for k in last if k[0] == lk and k[1] == table]:
                last[k] = snap
        finally:
            pub.release()
        if errors and adv:
            self._adv_unregister(spec['name'], persist=False)
        if persist and not (errors and adv):
            self._feed_defs_set(table, kind, self._feed_tables[table]['adv'] if adv else spec)
        if errors:
            raise ValueError(f"Backfill of '{table}' failed: " + "; ".join(errors[:5]))
        return len(rows)

    def _require_unique_key(self, table: str, key_column: str) -> None:
        """Raise ValueError unless a single-column UNIQUE constraint covers ``key_column``.

        Index doc ids are ``table:key``; they must be unique per row.
        """
        uniques = getattr(self._registry.constraints, 'uniques', None)
        if uniques is None:
            raise ValueError(f"Feed key '{table}.{key_column}' must be UNIQUE; enable "
                             "constraints (enable_constraints=True) and add a UNIQUE constraint")
        for uq in uniques.get_uniques(table):
            if list(uq.unique_columns) == [key_column] and uq.where_fn is None \
                    and not uq.where_clause:
                return
        raise ValueError(f"Feed key '{table}.{key_column}' must be covered by a UNIQUE "
                         f"constraint (constraint_add_unique('{table}', ['{key_column}']))")

    # -- change data capture (committed writes only) ---------------------------

    _cdc_dir: Optional[str] = None

    _CDC_OUTBOX = 'cdc_outbox.jsonl'
    _cdc_auto_on = False  # autocommit DML runs as a txn (journal + outbox) while CDC is on

    def _cdc_pub(self) -> Any:
        """The CDC publisher (``<data_dir>/cdc/`` for file storage), created once.

        On first open each table's feed seq is bumped past every seq the CDC
        log or the outbox holds, so (table, seq, row) identifies one row change
        across reopens; committed outbox entries missing from the log are then
        published (exactly-once replay of at-least-once delivery).
        """
        pub = self.__dict__.get('_cdc_pub_obj')
        if pub is not None:
            return pub
        with self._feed_pub_lock():
            pub = self.__dict__.get('_cdc_pub_obj')
            if pub is not None:
                return pub
            from services.data_plane.optional.distributed.cdc_streaming import CDCStreamPublisher
            pub = CDCStreamPublisher(data_dir=self._cdc_dir, sync=True)
            # Per-table publish is in (seq, row) order, so the newest logged (seq, row)
            # of a table is a floor: everything at or below it is already in the log,
            # even rows that retention/compaction has since dropped from the buffer.
            logged = _CDCFloor()
            seqs = self._feed_seqs()
            for ev in list(getattr(pub, '_buffer', ())):
                md = ev.metadata or {}
                s = md.get('seq')
                if isinstance(s, int):
                    logged.note(ev.table, s, md.get('row', 0))
                    if seqs.get(ev.table, 0) < s:
                        seqs[ev.table] = s
            recs = self.__dict__.pop('_cdc_outbox_recs', None) or []
            for evs in recs:
                for _op, t, _o, _n, s in evs:
                    if seqs.get(t, 0) < s:
                        seqs[t] = s
            self._cdc_pub_obj = pub
            errors: List[str] = []
            for evs in recs:  # replay committed writes the log does not hold
                self._cdc_emit(pub, [tuple(e) for e in evs], errors, skip=logged, check_reg=False)
            if errors:
                self.__dict__.setdefault('feed_errors', []).extend(errors)
                # Rows wait in _cdc_retry, which gates truncation until it drains.
            elif recs:
                self._cdc_legacy_outbox_remove()
            self._journal_cdc_replayed(clean=not errors)
            return pub

    def _cdc_rows(self, events: List[tuple], check_reg: bool = True) -> List[tuple]:
        """Per-row CDC records ``(op, table, old, new, seq, row)`` of ``events``."""
        out = []
        for op, table, old_rows, new_rows, seq in events:
            if is_internal_table(table):
                continue
            if check_reg and 'cdc' not in (self._feed_tables.get(table) or {}):
                continue
            if op == 'insert':
                pairs = [(None, n) for n in new_rows]
            elif op == 'update':
                pairs = list(zip(old_rows, new_rows))
            else:
                pairs = [(o, None) for o in old_rows]
            out.extend((op, table, o, n, seq, i) for i, (o, n) in enumerate(pairs))
        return out

    def _cdc_emit(self, cdc: Any, events: List[tuple], errors: List[str],
                  skip: Optional[set] = None, check_reg: bool = True) -> None:
        """Publish one CDC event per row (publish lock held: LSN = publish order).

        A failed row and every row after it stay queued in ``_cdc_retry`` (and
        in the outbox) and are retried first on the next publish; nothing is dropped.
        """
        retry = self.__dict__.setdefault('_cdc_retry', [])
        rows = retry + self._cdc_rows(events, check_reg)
        del retry[:]
        for k, (op, table, o, n, seq, i) in enumerate(rows):
            if skip and (table, seq, i) in skip:
                continue
            try:
                cdc.publish_from_wal({
                    'operation': op, 'table': table,
                    'old_data': dict(o) if o is not None else None,
                    'new_data': dict(n) if n is not None else None,
                    'metadata': {'seq': seq, 'row': i}})
            except Exception as e:  # noqa: BLE001
                errors.append(f"cdc: {e} ({len(rows) - k} row change(s) pending retry)")
                retry.extend(rows[k:])
                return

    # -- CDC outbox (<data_dir>/cdc_outbox.jsonl) ------------------------------
    #
    # A txn's CDC row changes are appended (fsynced) after txn.commit and before
    # the journal's commit line. On open, records of txns the journal shows as
    # unfinished/aborted are dropped BEFORE journal recovery; the rest are replayed
    # into the CDC log (skipping rows it already holds). The file is truncated when
    # nothing is in flight and no row awaits retry.

    def _cdc_legacy_outbox_load(self, path: str) -> None:
        """Migration: read a pre-F4a ``cdc_outbox.jsonl`` once (committed records only).

        Its records are replayed by :meth:`_cdc_pub` like recovered commit lines, then
        the file is removed (:meth:`_cdc_legacy_outbox_remove`). Nothing writes it now.
        """
        import json, os
        self._cdc_legacy_outbox = path
        if not os.path.exists(path):
            return
        with open(path, 'rb') as f:
            data = f.read()
        recs = []
        for raw in data.split(b'\n')[:-1]:
            try:
                recs.append(json.loads(raw))
            except ValueError:
                break  # torn tail: that commit never reached its commit line
        opened, committed = set(), set()
        if os.path.exists(self._journal_path):
            with open(self._journal_path, 'rb') as f:
                for raw in f.read().split(b'\n')[:-1]:
                    try:
                        r = json.loads(raw)
                        txn = r['txn']
                    except (ValueError, KeyError, TypeError):
                        break
                    if r.get('end') == 'commit':
                        committed.add(txn)
                    else:
                        opened.add(txn)
        keep = [r for r in recs if r.get('txn') not in opened or r.get('txn') in committed]
        self.__dict__.setdefault('_cdc_outbox_recs', []).extend(
            self._journal_dec(r['ev']) for r in keep if 'ev' in r)

    def _cdc_legacy_outbox_remove(self) -> None:
        """Drop the migrated legacy outbox once its records are in the CDC log."""
        import os
        path = self.__dict__.get('_cdc_legacy_outbox')
        if path and os.path.exists(path):
            os.remove(path)
            self._journal_fsync_dir()

    def _cdc_commit_payload(self, events: Optional[List[tuple]]) -> Optional[list]:
        """``events``' CDC row changes, encoded for the journal commit line, or None."""
        if not events or not self._journal_cdc_on \
                or self.__dict__.get('_cdc_pub_obj') is None:
            return None
        evs = [list(e) for e in events if not is_internal_table(e[1])
               and 'cdc' in (self._feed_tables.get(e[1]) or {})]
        return self._journal_enc(evs) if evs else None

    def _journal_cdc_replayed(self, clean: bool = True) -> None:
        """Recovered commit lines' CDC payloads are in the CDC log (``clean``): mark
        them ``cdc_ok``; otherwise their rows wait in ``_cdc_retry``, which alone
        keeps gating truncation. Either way the replay flag is cleared now, on open."""
        with self._journal_guard:
            keys = self.__dict__.pop('_journal_cdc_replay', None) or []
            if not keys or getattr(self, '_journal_path', None) is None:
                return
            if self._journal_f is None:
                self._journal_f = open(self._journal_path, 'ab', buffering=0)
            if clean:
                for k in keys:
                    self._journal_f.write((json.dumps({'txn': k, 'cdc_ok': 1}) + '\n').encode())
                self._journal_f.flush()
            else:  # keep the recovered lines through compaction until retry drains
                self.__dict__.setdefault('_journal_cdc_unconfirmed_keys', set()).update(keys)
            self._journal_maybe_truncate_locked()

    def _cdc_auto_refresh(self) -> None:
        self._cdc_auto_on = bool(self.__dict__.get('_journal_path')) and any(
            'cdc' in r for r in self._feed_tables.values())

    def enable_cdc(self, table: str) -> bool:
        """Capture ``table``'s committed inserts/updates/deletes as CDC events (persisted).

        Raises:
            KeyError: unknown table. ValueError: internal table.
        """
        if is_internal_table(table):
            raise ValueError(f"CDC is not available on internal table '{table}'")
        self._cdc_pub()
        self._feed_register(table, 'cdc', {})
        self._cdc_auto_refresh()
        return True

    def disable_cdc(self, table: str) -> bool:
        """Stop capturing ``table`` (persisted). Returns False if it was not enabled."""
        if 'cdc' not in (self._feed_tables.get(table) or {}):
            return False
        self._feed_unregister(table, ('cdc',))
        self._cdc_auto_refresh()
        return True

    def cdc_subscribe(self, sub_id: str, tables: Optional[List[str]] = None,
                      from_lsn: Optional[int] = None) -> Dict[str, Any]:
        """Create (or resume) an at-least-once subscription. Admin only.

        Raw row images bypass RLS and masking, so any bound principal without
        an admin (RLS-bypass) role is refused, even when no gate is configured.

        Args:
            sub_id: Subscription id; offsets persist under ``<data_dir>/cdc/``.
            tables: Tables to receive (None = all).
            from_lsn: Start after this LSN; None resumes the committed offset.
        """
        p = _SEC_CURRENT.get()
        if p is not None:
            g = self._sec_gate
            if g is None:
                raise PermissionError("cdc_subscribe requires an admin role")
            self._sec_require_role('admin', 'cdc_subscribe')
        sub = self._cdc_pub().subscribe(sub_id, set(tables) if tables else None,
                                        from_lsn=from_lsn, auto_commit=False)
        return {'sub_id': sub_id, 'tables': sorted(sub.tables), 'committed_lsn': sub.last_lsn}

    def cdc_poll(self, sub_id: str, max_events: int = 100,
                 timeout_ms: int = 0) -> List[Dict[str, Any]]:
        """Events after the committed offset; unacked events are redelivered.

        Each event: ``lsn, op, table, old, new, seq, timestamp``.

        Raises:
            KeyError: unknown subscription. CDCGapError: retention dropped events.
        """
        pub = self._cdc_pub()
        if pub.get_subscription_info(sub_id) is None:
            raise KeyError(f"Unknown CDC subscription {sub_id!r}")
        pub.rewind(sub_id)
        return [{'lsn': e.lsn, 'op': e.event_type.value.lower(), 'table': e.table,
                 'old': e.old_row, 'new': e.new_row, 'seq': (e.metadata or {}).get('seq'),
                 'timestamp': e.timestamp}
                for e in pub.poll(sub_id, max_events=max_events, timeout_ms=timeout_ms)]

    def cdc_ack(self, sub_id: str, lsn: int) -> int:
        """Commit ``sub_id``'s offset through ``lsn``; returns the committed offset."""
        return self._cdc_pub().ack(sub_id, lsn)

    def cdc_unsubscribe(self, sub_id: str) -> bool:
        """Remove a subscription and its persisted offset."""
        return self._cdc_pub().unsubscribe(sub_id)

    def cdc_current_lsn(self) -> int:
        """Highest LSN published (0 when CDC has never published)."""
        pub = self.__dict__.get('_cdc_pub_obj')
        return pub.get_current_lsn() if pub is not None else 0

    def fts_index_table(self, table: str, columns: List[str], key_column: str) -> int:
        """Keep the full-text index in step with ``table`` (doc id ``table:key``).

        Existing rows are backfilled; later committed writes are fed.

        Returns:
            Number of rows backfilled.
        """
        if not self._registry.fts:
            raise RuntimeError("FTS not enabled. Pass enable_fts=True.")
        schema = self._registry.catalog.get_schema(table)
        missing = [c for c in list(columns) + [key_column] if c not in schema]
        if missing:
            raise KeyError(f"Unknown column(s) in '{table}': {missing}")
        return self._feed_register(table, 'fts', {'columns': list(columns),
                                                  'key_column': key_column})

    def vector_index_table(self, table: str, vector_column: str, key_column: str) -> int:
        """Keep the vector index in step with ``table`` (vector id ``table:key``).

        Raises:
            ValueError: if a stored vector's dimension differs from the index's.
        """
        vi = self._registry.vector_index
        if not vi:
            raise NotImplementedError("Vector index service not available")
        schema = self._registry.catalog.get_schema(table)
        missing = [c for c in (vector_column, key_column) if c not in schema]
        if missing:
            raise KeyError(f"Unknown column(s) in '{table}': {missing}")
        dim = vi.get_stats().get('dimension')
        bad = [r.get(key_column) for r in self.select(table)
               if r.get(vector_column) is not None
               and self._vector_error(r[vector_column], dim)]
        if bad:
            raise ValueError(f"Invalid vector (type or dimension) in '{table}.{vector_column}': "
                             f"index dimension is {dim}; keys {bad[:5]}")
        return self._feed_register(table, 'vector', {'vector_column': vector_column,
                                                     'key_column': key_column})

    # -- advanced indexes (GiST / GIN / BRIN) fed by committed DML ------------

    def _adv_new(self, table: str, spec: Dict[str, Any]) -> Dict[str, Any]:
        """Fresh in-memory state for one advanced index."""
        from services.data_plane.optional.advanced_index.gist import GiSTIndex
        from services.data_plane.optional.advanced_index.gin import GINIndex
        from services.data_plane.optional.advanced_index.brin import BRINIndex
        opts = dict(spec.get('opts') or {})
        kind = spec['kind']
        if kind == 'gist':
            idx = GiSTIndex(**{k: v for k, v in opts.items() if k == 'max_entries'})
        elif kind == 'gin':
            idx = GINIndex(case_sensitive=opts.get('case_sensitive', True))
        else:
            idx = BRINIndex(pages_per_range=opts.get('pages_per_range', 128))
        return {'table': table, 'spec': spec, 'idx': idx, 'keys': {},
                'dirty': True, 'blocks': []}

    # -- advanced-index snapshots (<data_dir>/adv_snapshots/<name>.json) -------

    @staticmethod
    def _adv_fingerprint(spec: Dict[str, Any], keys: Dict[str, Any]) -> str:
        """Hash of the spec plus every indexed (doc id, value): a snapshot is
        used only if the table still produces exactly this image."""
        import hashlib
        import json
        body = json.dumps([{k: spec.get(k) for k in ('kind', 'column', 'key_column', 'opts')},
                           sorted(keys.items(), key=lambda kv: kv[0])],
                          sort_keys=True, default=repr)
        return hashlib.sha256(body.encode()).hexdigest()

    def _adv_snap_paths(self, name: str) -> Optional[Tuple[str, str]]:
        import os
        d = self.__dict__.get('_adv_snap_dir')
        if not d:
            return None
        import hashlib
        stem = hashlib.sha256(str(name).encode()).hexdigest()[:32]  # path-safe for any name
        return os.path.join(d, f"{stem}.json"), os.path.join(d, f"{stem}.meta.json")

    def _adv_try_snapshot(self, table: str, spec: Dict[str, Any],
                          rows: List[Dict[str, Any]], snap: int) -> bool:
        """Install a saved GiST/GIN snapshot instead of re-inserting every row.

        Used only on reopen (publish lock held). Returns False (caller rebuilds)
        for BRIN, a missing/corrupt snapshot, or a fingerprint mismatch (the
        table changed after the save, or the index was dirty).
        """
        import json
        if spec['kind'] == 'brin':
            return False  # BRIN is re-summarized lazily from the table anyway
        paths = self._adv_snap_paths(spec['name'])
        if not paths:
            return False
        snap_path, meta_path = paths
        kc, col = spec['key_column'], spec['column']
        keys: Dict[str, Any] = {}
        for r in rows:
            if r.get(kc) is None:
                return False  # let the normal backfill report it
            if r.get(col) is not None:
                keys[f"{table}:{r[kc]}"] = r[col]
        try:
            with open(meta_path, 'r', encoding='utf-8') as fh:
                meta = json.load(fh)
            if meta.get('fingerprint') != self._adv_fingerprint(spec, keys):
                return False
        except (OSError, ValueError, AttributeError):
            return False
        st = self.__dict__.get('_adv', {}).get(spec['name'])
        if st is None:
            return False
        idx = type(st['idx']).load(snap_path, rebuild=lambda: None)
        if idx is None:
            return False
        st['idx'], st['keys'] = idx, keys
        last = self._feed_last()
        lk = 'adv:' + spec['name']
        for r in rows:
            last[(lk, table, f"{table}:{r[kc]}")] = snap
        self.__dict__.setdefault('_adv_snap_loaded', set()).add(spec['name'])
        return True

    def _adv_save_snapshots(self) -> None:
        """On close: snapshot every GiST/GIN index with a fingerprint of its image."""
        import json
        import os
        d = self.__dict__.get('_adv_snap_dir')
        if not d:
            return
        with self._feed_pub_lock():
            items = list(self.__dict__.get('_adv', {}).items())
            if not items:
                return
            os.makedirs(d, exist_ok=True)
            for name, st in items:
                if st['spec']['kind'] == 'brin':
                    continue
                snap_path, meta_path = self._adv_snap_paths(name)
                try:
                    # Meta goes stale-first: remove it, write the index, then the meta.
                    if os.path.exists(meta_path):
                        os.remove(meta_path)
                    st['idx'].save(snap_path)
                    tmp = meta_path + '.tmp'
                    with open(tmp, 'w', encoding='utf-8') as fh:
                        json.dump({'fingerprint': self._adv_fingerprint(st['spec'], st['keys'])}, fh)
                        fh.flush()
                        os.fsync(fh.fileno())
                    os.replace(tmp, meta_path)
                except Exception as e:  # noqa: BLE001 - a missing snapshot only costs a rebuild
                    import logging
                    logging.getLogger(__name__).warning("advanced index %s snapshot failed: %s",
                                                        name, e)

    def _adv_unregister(self, name: str, persist: bool = True) -> None:
        """Remove advanced index ``name``: registration, state, applied seqs, feeds.json."""
        with self._feed_pub_lock():
            st = self.__dict__.setdefault('_adv', {}).pop(name, None)
            if st is None:
                raise KeyError(f"Unknown advanced index: {name}")
            table = st['table']
            regs = dict(self._feed_tables)
            reg = dict(regs.get(table, {}))
            amap = {k: v for k, v in reg.get('adv', {}).items() if k != name}
            if amap:
                reg['adv'] = amap
            else:
                reg.pop('adv', None)
            if reg:
                regs[table] = reg
            else:
                regs.pop(table, None)
            self._feed_tables = regs
            self._feeds_on = bool(regs) or bool(getattr(self, '_repl_live', False))
            last = self._feed_last()
            for k in [k for k in last if k[0] == 'adv:' + name]:
                del last[k]
        if persist:
            self._feed_defs_set(table, 'adv', amap or None)
            import os
            for p in self._adv_snap_paths(name) or ():
                try:
                    os.remove(p)  # orphan snapshot of a dropped index
                except OSError:
                    pass

    def create_advanced_index(self, table: str, column: str, kind: str,
                              name: Optional[str] = None, **opts: Any) -> int:
        """Create a GiST, GIN or BRIN index on ``table.column``, kept in step with
        committed writes and rebuilt from the table on reopen (feeds.json).

        Args:
            table: Table name.
            column: Indexed column (GiST: number or point; GIN: list or scalar; BRIN: ordered).
            kind: 'gist', 'gin' or 'brin'.
            name: Index name (default ``{table}_{column}_{kind}``).
            **opts: ``key_column`` (required for gist/gin; must be UNIQUE), and
                ``max_entries`` (gist), ``case_sensitive`` (gin), ``pages_per_range`` (brin).

        Returns:
            Number of rows backfilled.
        """
        kind = str(kind).lower()
        if kind not in ('gist', 'gin', 'brin'):
            raise ValueError(f"Unknown advanced index kind {kind!r} (gist, gin, brin)")
        key_column = opts.pop('key_column', None)
        if kind != 'brin' and not key_column:
            raise ValueError(f"{kind} index needs key_column= (a UNIQUE column)")
        if kind == 'brin' and 'pages_per_range' in opts:
            ppr = opts['pages_per_range']
            if isinstance(ppr, bool) or not isinstance(ppr, int) or ppr < 1:
                raise ValueError(f"brin pages_per_range must be an int >= 1, got {ppr!r}")
        name = name or f"{table}_{column}_{kind}"
        if name in self.__dict__.get('_adv', {}):
            raise ValueError(f"Advanced index '{name}' already exists")
        if not self._registry.storage.table_exists(table) or is_internal_table(table):
            raise KeyError(f"Unknown table: {table}")
        schema = self._registry.catalog.get_schema(table)
        missing = [c for c in (column, key_column) if c and c not in schema]
        if missing:
            raise KeyError(f"Unknown column(s) in '{table}': {missing}")
        spec = {'name': name, 'column': column, 'kind': kind,
                'key_column': key_column, 'opts': opts}
        return self._feed_register(table, 'adv', spec)

    def drop_advanced_index(self, name: str) -> None:
        """Drop advanced index ``name`` (also from feeds.json). Raises KeyError if unknown."""
        self._adv_unregister(name)

    def list_advanced_indexes(self) -> List[Dict[str, Any]]:
        """Specs of every advanced index (with its table); only tables readable by
        the bound principal (AUD5-4)."""
        bound = self._sec_principal() is not None
        out: List[Dict[str, Any]] = []
        vis_cache: Dict[str, Optional[set]] = {}
        for st in list(self.__dict__.get('_adv', {}).values()):
            spec = st['spec']
            if bound:
                # AUD4-8: hidden == missing for the table AND its indexed columns.
                t = st['table']
                if t not in vis_cache:
                    try:
                        v = self.security_visible_columns_for(t)
                    except Exception:
                        v = None
                    vis_cache[t] = None if v is None else set(v)
                vis = vis_cache[t]
                if vis is None or spec.get('column') not in vis:
                    continue
                kc = spec.get('key_column')
                if kc and kc not in vis:
                    continue
            out.append({**spec, 'table': st['table']})
        return out

    def advanced_index_search(self, name: str, op: str, value: Any,
                              limit: Optional[int] = None) -> List[Dict[str, Any]]:
        """Search advanced index ``name``; returns copies of the matching rows.

        Ops -- gist: 'overlaps' / 'contains' ((min_point, max_point) box),
        'range' ((lo, hi) for scalars), 'nearest' (point; ordered by distance,
        k = ``limit`` or 1). gin: 'contains_all', 'contains_any', 'exact' (list).
        brin: '=', '<', '<=', '>', '>=', 'between' ((lo, hi), inclusive).
        """
        from services.data_plane.optional.advanced_index.validation import validate_limit
        limit = validate_limit(limit)  # AUD4-6: no -1/0/bool/float/huge slicing
        st = self.__dict__.get('_adv', {}).get(name)
        if st is None:
            raise KeyError(f"Unknown advanced index: {name}")
        if self._sec_principal() is not None:
            # AUD4-7 engine: an index hidden from the bound principal (same rule as
            # list_advanced_indexes) answers [] BEFORE shape checks, like the
            # _sec_advanced_search masked-column path, so errors are no oracle.
            try:
                vis = self.security_visible_columns_for(st['table'])
            except Exception:
                vis = None
            kc0 = st['spec'].get('key_column')
            if (vis is None or st['spec'].get('column') not in vis
                    or (kc0 and kc0 not in vis)):
                # AUD4-7-F1: hidden == missing, same KeyError as an unknown name.
                raise KeyError(f"Unknown advanced index: {name}")
        from services.data_plane.optional.advanced_index.interface import BoundingBox, Range
        from services.data_plane.optional.advanced_index.validation import validate_search
        spec, table = st['spec'], st['table']
        # AUD4-7 engine: the service's fixed ValueErrors pass through unchanged.
        value, limit = validate_search(spec['kind'], op, value, limit)
        if spec['kind'] == 'brin':
            return self._adv_brin_search(st, op, value, limit)
        ordered: Optional[List[str]] = None
        with self._feed_pub_lock():
            idx = st['idx']
            if spec['kind'] == 'gist':
                if op in ('overlaps', 'contains'):
                    lo, hi = value
                    box = BoundingBox(min_values=[float(x) for x in lo],
                                      max_values=[float(x) for x in hi])
                    ids = (idx.search_overlaps(box) if op == 'overlaps'
                           else idx.search_contains(box))
                elif op == 'range':
                    ids = idx.search_range(Range(value[0], value[1]))
                elif op == 'nearest':
                    pt = [float(x) for x in (value if isinstance(value, (list, tuple)) else [value])]
                    ordered = [d for d, _ in idx.search_nearest(pt, k=limit or 1)]
                    ids = set(ordered)
                else:
                    raise ValueError(f"Unknown gist op {op!r}")
            else:
                els = list(value) if isinstance(value, (list, tuple, set)) else [value]
                fn = {'contains_all': idx.search_contains_all,
                      'contains_any': idx.search_contains_any,
                      'exact': idx.search_exact}.get(op)
                if fn is None:
                    raise ValueError(f"Unknown gin op {op!r}")
                ids = set(fn(els))
            keys = {i for i in ids if i in st['keys']}
        kc = spec['key_column']
        prefix = f"{table}:"
        wanted = {self._feed_key_value(table, kc, i[len(prefix):]) for i in keys if i}
        rows = self.select(table, lambda r: r.get(kc) in wanted)
        if ordered is not None:
            pos = {self._feed_key_value(table, kc, i[len(prefix):]): n
                   for n, i in enumerate(ordered)}
            rows.sort(key=lambda r: pos.get(r.get(kc), len(pos)))
        else:
            rows.sort(key=lambda r: str(r.get(kc)))
        return rows[:limit] if limit is not None else rows

    def _adv_brin_search(self, st: Dict[str, Any], op: str, value: Any,
                         limit: Optional[int]) -> List[Dict[str, Any]]:
        """BRIN: re-summarize if dirty, prune blocks by min/max, then filter exactly."""
        import operator
        tests = {'=': operator.eq, '<': operator.lt, '<=': operator.le,
                 '>': operator.gt, '>=': operator.ge}
        if op not in tests and op != 'between':
            raise ValueError(f"Unknown brin op {op!r}")
        col = st['spec']['column']
        table = st['table']
        with self._feed_pub_lock():
            rebuild = st['dirty']
            st['dirty'] = False  # a write published after this re-dirties it
        rows = None
        if rebuild:  # read outside the publish lock (lock order: table, then publish)
            try:
                with self._read_gate((table,)):
                    rows = self._select_nowait(table, None)
            except BaseException:
                st['dirty'] = True
                raise
        if True:  # noqa: SIM108 - keeps the block below at its indentation
            with self._feed_pub_lock():
                if rows is not None:
                    # Atomic rebuild: summarize into a NEW index, swap only on success;
                    # a failure (e.g. TypeError on mixed types) keeps the old index
                    # and leaves the BRIN dirty so the next search retries.
                    from services.data_plane.optional.advanced_index.brin import BRINIndex
                    ppr = (st['spec'].get('opts') or {}).get('pages_per_range', 128)
                    try:
                        new_idx = BRINIndex(pages_per_range=ppr)
                        blocks = [rows[i:i + ppr] for i in range(0, len(rows), ppr)]
                        for b, chunk in enumerate(blocks):
                            for r in chunk:
                                new_idx.add_value(b, r.get(col))
                    except BaseException:
                        st['dirty'] = True
                        raise
                    st['idx'], st['blocks'] = new_idx, blocks
                idx, blocks = st['idx'], st['blocks']
                if op == 'between':
                    cand = idx.search_range(value[0], value[1])
                elif op == '=':
                    cand = idx.search_equals(value)
                elif op in ('<', '<='):
                    cand = idx.search_less_than(value, inclusive=op == '<=')
                else:
                    cand = idx.search_greater_than(value, inclusive=op == '>=')
        out = []
        for b in sorted(cand):
            for r in blocks[b]:
                v = r.get(col)
                if v is None:
                    continue
                try:
                    ok = (value[0] <= v <= value[1]) if op == 'between' else tests[op](v, value)
                except TypeError:
                    ok = False
                if ok:
                    out.append(self._copy_row(r))
        return out[:limit] if limit is not None else out

    def _feed_unregister(self, table: str, kinds: Tuple[str, ...] = ('fts', 'vector', 'adv', 'cdc'),
                         persist: bool = True) -> None:
        """Remove ``table``'s feed registrations and every ``table:*`` id it created."""
        if 'adv' in kinds:
            with self._feed_pub_lock():
                adv = self.__dict__.setdefault('_adv', {})
                for n in [n for n, st in adv.items() if st['table'] == table]:
                    del adv[n]
                last = self._feed_last()
                for k in [k for k in last if k[1] == table and str(k[0]).startswith('adv:')]:
                    del last[k]
        regs = dict(self._feed_tables)
        reg = dict(regs.get(table, {}))
        for k in kinds:
            reg.pop(k, None)
        if reg:
            regs[table] = reg
        else:
            regs.pop(table, None)
        self._feed_tables = regs
        with self._feed_pub_lock():
            ids = self._feed_ids().get(table, set())
            if 'fts' in kinds and self._registry.fts:
                if table == self._FTS_DOCS:  # standalone docs use raw ids
                    try:
                        ids = set(ids) | {str(r['id']) for r in
                                          self._registry.execution.select(table, None)}
                    except Exception:
                        pass
                for i in list(ids):
                    try:
                        self._registry.fts.remove_document(i)
                    except Exception:
                        pass
            if 'vector' in kinds and self._registry.vector_index:
                if table == self._VEC_DOCS:  # standalone vectors use raw ids
                    try:
                        ids = set(ids) | {str(r['id']) for r in
                                          self._registry.execution.select(table, None)}
                    except Exception:
                        pass
                for i in list(ids):
                    try:
                        self._registry.vector_index.delete_vector(i)
                    except Exception:
                        pass
            if not reg:
                self._feed_ids().pop(table, None)
            last = self._feed_last()
            for k in [k for k in last if k[1] == table and k[0] in kinds]:
                del last[k]
        self._feeds_on = bool(regs) or bool(getattr(self, '_repl_live', False))
        if persist:
            for k in kinds:
                self._feed_defs_set(table, k, None)

    def _feeds_after_alter(self, table: str, dropped: Optional[set] = None,
                           renamed: Optional[Dict[str, str]] = None) -> None:
        """Follow an ALTER: rename fed columns; a dropped fed column ends that feed."""
        reg = self._feed_tables.get(table)
        if not reg:
            return
        dropped, renamed = dropped or set(), renamed or {}
        for name, spec in list(reg.get('adv', {}).items()):
            cols = [spec['column']] + ([spec['key_column']] if spec.get('key_column') else [])
            if set(cols) & dropped:
                self._adv_unregister(name)
            elif set(cols) & set(renamed):
                new = {**spec, 'column': renamed.get(spec['column'], spec['column'])}
                if spec.get('key_column'):
                    new['key_column'] = renamed.get(spec['key_column'], spec['key_column'])
                with self._feed_pub_lock():
                    self._adv[name]['spec'] = new
                    regs = dict(self._feed_tables)
                    regs[table] = {**regs[table], 'adv': {**regs[table]['adv'], name: new}}
                    self._feed_tables = regs
                self._feed_defs_set(table, 'adv', self._feed_tables[table]['adv'])
        reg = self._feed_tables.get(table) or {}
        for kind, spec in list(reg.items()):
            if kind in ('adv', 'cdc'):  # cdc carries whole rows: no fed columns
                continue
            cols = (spec.get('columns', []) + [spec['key_column']]
                    + ([spec['vector_column']] if 'vector_column' in spec else []))
            if set(cols) & dropped:
                self._feed_unregister(table, (kind,))
                continue
            if set(cols) & set(renamed):
                new = {k: ([renamed.get(c, c) for c in v] if isinstance(v, list)
                           else renamed.get(v, v)) for k, v in spec.items()}
                regs = dict(self._feed_tables)
                regs[table] = {**regs[table], kind: new}
                self._feed_tables = regs
                self._feed_defs_set(table, kind, new)

    # -- feed / view persistence ---------------------------------------------

    def _init_feed_persistence(self, cfg: Dict[str, Any]) -> None:
        """Load feeds.json / views.json; corrupt files raise RuntimeError."""
        import os
        self.feed_load_errors: List[Dict[str, Any]] = []
        self._feed_defs: Dict[str, Dict[str, Any]] = {}
        self._view_defs: List[Dict[str, Any]] = []
        # AUD12-6: file and lsm persist feeds/views/adv snapshots; only file has a
        # durable CDC log, so lsm CDC stays in-memory and is never written here.
        self._cdc_durable = cfg.get('storage_type', 'memory') == 'file'
        if not _is_durable(cfg):
            return
        d = cfg.get('data_dir', './data')
        self._feeds_path = os.path.join(d, 'feeds.json')
        self._adv_snap_dir = os.path.join(d, 'adv_snapshots')
        self._views_path = os.path.join(d, 'views.json')
        self._feed_defs = self._load_json_strict(self._feeds_path, dict)
        self._view_defs = self._load_json_strict(self._views_path, list)
        if self._cdc_durable:
            self._cdc_dir = os.path.join(d, 'cdc')
            if os.path.isdir(self._cdc_dir) or self.__dict__.get('_cdc_outbox_recs'):
                self._cdc_pub()  # restore the seq floor before any write
        else:
            for kinds in self._feed_defs.values():
                kinds.pop('cdc', None)
            for t in [t for t, k in self._feed_defs.items() if not k]:
                self._feed_defs.pop(t)
        # c5: a DROP COLUMN cut by a crash before its feeds were forgotten leaves a
        # def on a missing column; forget it (it would revive on a same-name column).
        for table, kinds in list(self._feed_defs.items()):
            for kind, spec in list(kinds.items()):
                if kind == 'adv' and isinstance(spec, dict):
                    gone = [n for n, one in spec.items()
                            if self._feed_def_dropped_cols(table, 'adv', one)]
                    if gone:
                        _LOG.warning("forgetting adv index(es) %s on dropped column(s) of %s",
                                     gone, table)
                        kept = {n: one for n, one in spec.items() if n not in gone}
                        self._feed_defs_set(table, 'adv', kept or None)
                elif self._feed_def_dropped_cols(table, kind, spec):
                    _LOG.warning("forgetting %s feed on dropped column(s) of %s", kind, table)
                    self._feed_defs_set(table, kind, None)
        for table, kinds in list(self._feed_defs.items()):
            for kind, spec in kinds.items():
                try:
                    if kind == 'fts':
                        if not self._registry.fts:
                            raise RuntimeError("FTS not enabled")
                        self._feed_register(table, kind, spec, persist=False)
                    elif kind == 'vector':
                        if not self._registry.vector_index:
                            raise RuntimeError("vector index not enabled")
                        self._feed_register(table, kind, spec, persist=False)
                    elif kind == 'cdc':
                        self._cdc_pub()
                        self._feed_register(table, kind, spec, persist=False)
                        self._cdc_auto_refresh()
                    elif kind == 'adv':
                        if not isinstance(spec, dict):
                            raise RuntimeError(f"Corrupt metadata file {self._feeds_path}: "
                                               "'adv' must map index names to specs")
                        for name, one in spec.items():
                            try:
                                self._feed_register(table, 'adv', one, persist=False)
                            except Exception as e:
                                self.feed_load_errors.append(
                                    {'table': table, 'kind': kind, 'name': name, 'error': str(e)})
                    else:
                        raise ValueError(f"unknown feed kind {kind!r}")
                except Exception as e:  # keep the def on disk; surface the failure
                    self.feed_load_errors.append({'table': table, 'kind': kind, 'error': str(e)})
        for v in self._view_defs_in_dependency_order():
            try:
                if not self._registry.views:
                    raise RuntimeError("views not enabled")
                if v.get('_cycle'):
                    raise ValueError("view dependency cycle")
                from services.data_plane.optional.views.materialized_view import (
                    validate_select_only)
                try:  # AUD4-1: never execute a stored non-SELECT definition
                    validate_select_only(v.get('query'))
                except ValueError:
                    import warnings
                    warnings.warn(f"views.json: skipping non-SELECT view {v.get('name')!r}",
                                  RuntimeWarning, stacklevel=2)
                    raise
                live = set(self._registry.views.list_views()) if self._registry.views else set()
                missing = [t for t in self._tables_in_sql(v['query'])
                           if not self._registry.storage.table_exists(t) and t not in live]
                if missing:
                    raise KeyError(f"view source table(s) missing: {sorted(missing)}")
                self._view_create_impl(v['name'], v['query'], v.get('auto_refresh', True),
                                       v.get('refresh_mode'),
                                       v.get('refresh_interval_seconds'))
            except Exception as e:
                self.feed_load_errors.append({'view': v.get('name'), 'error': str(e)})

    def _view_defs_in_dependency_order(self) -> List[Dict[str, Any]]:
        """views.json entries topologically sorted (dependencies first); entries on
        a cycle come last, copied with ``_cycle`` set so they are reported."""
        names = {v['name'] for v in self._view_defs}
        deps = {v['name']: (self._tables_in_sql(v['query']) & names)
                for v in self._view_defs}
        done: set = set()
        out: List[Dict[str, Any]] = []
        pending = list(self._view_defs)
        while pending:
            ready = [v for v in pending if deps[v['name']] <= done]
            if not ready:
                out.extend({**v, '_cycle': True} for v in pending)
                break
            for v in ready:
                out.append(v)
                done.add(v['name'])
            pending = [v for v in pending if v['name'] not in done]
        return out

    @staticmethod
    def _load_json_strict(path: str, kind: type) -> Any:
        """Read a metadata file; missing -> empty, unreadable/corrupt -> RuntimeError."""
        import json, os
        if not os.path.exists(path):
            return kind()
        try:
            with open(path) as f:
                obj = json.load(f)
        except (OSError, ValueError) as e:
            raise RuntimeError(f"Corrupt metadata file {path}: {e}") from e
        if not isinstance(obj, kind):
            raise RuntimeError(f"Corrupt metadata file {path}: expected {kind.__name__}")
        return obj

    def _feed_defs_set(self, table: str, kind: str, spec: Optional[Dict[str, Any]]) -> None:
        if not self._feeds_path:
            return
        if kind == 'cdc' and not getattr(self, '_cdc_durable', False):
            return  # AUD12-6: lsm CDC is in-memory only
        defs = self._feed_defs
        if spec is None:
            if kind not in defs.get(table, {}):
                return
            defs[table].pop(kind)
            if not defs[table]:
                defs.pop(table)
        else:
            defs.setdefault(table, {})[kind] = spec
        self._atomic_write_json(self._feeds_path, defs)

    def _save_view_defs(self) -> None:
        if self._views_path:
            self._atomic_write_json(self._views_path, self._view_defs)

    def _drop_views_on_table(self, table: str) -> None:
        """Drop every view whose definition reads ``table`` (live and persisted)."""
        views = self._registry.views
        if views is not None:
            for name in list(views.list_views()):
                v = views.get_view(name)
                if v is not None and table in v.definition.source_tables:
                    views.drop_view(name, cascade=True)  # transitive dependents too
        if self._views_path:
            before = len(self._view_defs)
            gone = {table}
            changed = True
            while changed:  # transitive closure over persisted definitions
                changed = False
                for v in self._view_defs:
                    if v['name'] not in gone and self._tables_in_sql(v['query']) & gone:
                        gone.add(v['name'])
                        changed = True
            self._view_defs = [v for v in self._view_defs if v['name'] not in gone]
            if len(self._view_defs) != before:
                self._save_view_defs()

    def _internal_unique_id_ensure(self, t: str) -> None:
        """Idempotently add UNIQUE(id) ``uq_<t>_id`` to an internal table (BKP-ATOMIC r8).

        Check-then-add runs without the DDL lock (the add reads the rows), so two
        concurrent first uses can both try to add it; the loser sees "already
        exists" and treats an identical definition as success.
        """
        c = self._registry.constraints
        uniques = getattr(c, 'uniques', None) if c else None
        if uniques is None:
            return

        def same(u: Any) -> bool:
            return (list(u.unique_columns) == ['id'] and u.where_fn is None
                    and not u.where_clause)

        if any(same(u) for u in uniques.get_uniques(t)):
            return
        from services.data_plane.core.constraints.unique_constraint import UniqueConstraint
        uq = UniqueConstraint(name=f"uq_{t}_id", table_name=t, unique_columns=['id'])
        try:
            uniques.add_unique(uq, existing_rows=self._select_nowait(t, None))
        except ValueError:
            if any(u.name == uq.name and same(u) for u in uniques.get_uniques(t)):
                return  # a concurrent first use added the identical constraint
            raise
        self._record_constraint_def({'kind': 'unique', 'table': t, 'name': uq.name,
                                     'columns': ['id']})

    def _fts_docs_ensure(self) -> None:
        """Trusted wrapper (internal reads are hidden from bound principals)."""
        with self._trusted():
            self._fts_docs_ensure_impl()

    def _fts_docs_ensure_impl(self) -> None:
        """Create and feed-register the hidden ``__fts_docs`` table on first use."""
        t = self._FTS_DOCS
        if 'fts' in self._feed_tables.get(t, {}):
            return
        with self._ddl_lock():  # check + create atomic vs a concurrent first use
            if not self._registry.storage.table_exists(t):
                self.create_table(t, {'id': str, 'text': str, 'fields': str},
                                  _internal=True)
        self._internal_unique_id_ensure(t)
        self._feed_register(t, 'fts', {'columns': ['text'], 'key_column': 'id',
                                       'fields_column': 'fields', 'raw_ids': True})

    def fts_add_document(self, doc_id: str, text: str,
                          fields: Optional[Dict[str, str]] = None,
                          txn_id: Optional[str] = None) -> None:
        """Index a document for full-text search (insert or replace).

        Stored in the hidden ``__fts_docs`` table and fed to FTS on commit, so it
        survives reopen (file storage) and a rolled-back document is never indexed.
        Committed adds/removes replicate to followers (FTS_ADD / FTS_REMOVE ops),
        which apply them through their own fts_add_document / fts_remove_document.

        Args:
            doc_id: Unique document identifier.
            text: Primary text content to index.
            fields: Optional additional named fields to index.
            txn_id: Optional transaction.
        """
        # AUD4-9: standalone corpus writes are admin-only for bound principals.
        self._sec_require_admin('fts_add_document')
        if not self._registry.fts:
            raise RuntimeError("FTS not enabled. Pass enable_fts=True.")
        # AUD4-5 facade half: the service's caps (doc_id length, text size,
        # field count/names) BEFORE any write, feed, backup or index side effect.
        from services.data_plane.optional.fts.limits import validate_document
        validate_document(doc_id, text, fields, None)
        import json
        self._fts_docs_ensure()
        did = str(doc_id)
        row = {'id': did, 'text': text,
               'fields': json.dumps(fields) if fields is not None else None}
        q = lambda r: r.get('id') == did  # noqa: E731
        with self._internal_dml():
            if self.update(self._FTS_DOCS, q, {'text': row['text'], 'fields': row['fields']},
                           txn_id=txn_id) == 0:
                self.insert(self._FTS_DOCS, row, txn_id=txn_id)

    def fts_search(self, query: str, limit: int = 10,
                   fields: Optional[List[str]] = None) -> List[Dict[str, Any]]:
        """Full-text search query. Returns ranked result dicts with doc_id and score."""
        if not self._registry.fts:
            raise RuntimeError("FTS not enabled.")
        def fetch(n: int) -> List[Dict[str, Any]]:
            out = []
            for r in self._registry.fts.search(query, limit=n, fields=fields):
                item = {'doc_id': r.doc_id, 'score': r.score}
                src = getattr(r, 'source', None)  # set by the feed (_feed_apply)
                if src and src.get('table') and src['table'] in self._feed_tables:
                    item['table'] = src['table']
                    item['key'] = src.get('key')
                out.append(item)
            return out

        p = self._sec_retr_principal()
        if p is None:
            return fetch(limit)
        # Bound non-superuser: visible hits only, rank order, no raw scores.
        return self._sec_retr_page(fetch, 'fts', 'doc_id', limit, p)

    def fts_remove_document(self, doc_id: str, txn_id: Optional[str] = None) -> bool:
        """Remove a document from the full-text index (and from ``__fts_docs``).

        Replicated to followers (as an FTS_REMOVE op) like fts_add_document.
        """
        # AUD4-9: standalone corpus writes are admin-only for bound principals.
        self._sec_require_admin('fts_remove_document')
        if not self._registry.fts:
            raise RuntimeError("FTS not enabled.")
        if self._registry.storage.table_exists(self._FTS_DOCS):
            did = str(doc_id)
            with self._internal_dml():
                n = self.delete(self._FTS_DOCS, lambda r: r.get('id') == did, txn_id=txn_id)
            if n > 0:
                return True
        if txn_id is not None:
            return False
        return self._registry.fts.remove_document(doc_id)

    def fts_stats(self) -> Dict[str, Any]:
        """Return FTS index statistics (corpus-wide: admin role when bound)."""
        if not self._registry.fts:
            raise RuntimeError("FTS not enabled.")
        self._sec_require_admin('fts_stats')
        return self._registry.fts.get_stats()

    def fts_get_document(self, doc_id: str) -> Optional[Dict[str, Any]]:
        """Return the stored FTS document ``doc_id`` or None.

        With a bound principal, a document whose source row is hidden by
        row-level security (or matched on masked text) returns None.
        """
        if not self._registry.fts:
            raise RuntimeError("FTS not enabled.")
        doc = self._registry.fts.get_document(str(doc_id))
        if doc is None:
            return None
        p = self._sec_retr_principal()
        if p is not None:
            hit = {'doc_id': str(doc_id)}
            src = self._registry.fts.get_source(str(doc_id)) \
                if hasattr(self._registry.fts, 'get_source') else None
            if src and src.get('table') and src['table'] in self._feed_tables:
                hit['table'] = src['table']
                hit['key'] = src.get('key')
            try:
                sel = self._sec_retrieval_select([hit], 'fts', 'doc_id', p)
                if not sel:
                    return None  # hidden == nonexistent
                _, table, spec, row = sel[0]
                if table is None:
                    return dict(doc)
                cfg = getattr(self._registry.fts, '_config', None)
                out = {getattr(cfg, 'default_field', 'content'):
                       self._feed_text(row, spec['columns'])}
                fc = spec.get('fields_column')
                if fc and row.get(fc) is not None:
                    out.update(json.loads(row[fc]))
                return out
            except Exception:  # noqa: BLE001 - fail closed
                self._sec_retrieval_filter([None], 'fts', 'doc_id', p)  # audits
                return None
        return dict(doc)

    def fts_count(self) -> int:
        """Return the number of indexed FTS documents (admin role when bound)."""
        if not self._registry.fts:
            raise RuntimeError("FTS not enabled.")
        self._sec_require_admin('fts_count')
        return self._registry.fts.count()

    def fts_suggest(self, prefix: str, field: Optional[str] = None,
                    limit: int = 10) -> List[str]:
        """Suggest indexed terms starting with ``prefix``.

        Terms come from every indexed document (they cannot be row-filtered),
        so an admin role is required when a principal is bound.
        """
        if not self._registry.fts:
            raise RuntimeError("FTS not enabled.")
        self._sec_require_admin('fts_suggest')
        return self._registry.fts.suggest(prefix, field=field, limit=limit)

    # -------------------------------------------------------------------------
    # Phase 18: High Availability
    # -------------------------------------------------------------------------

    def ha_add_node(self, node_id: str, address: str, port: int = 5433) -> bool:
        """Add a node to the HA cluster.

        Metadata only; no transport, failover, Raft or replica promotion;
        see services/data_plane/optional/ha/README.md.
        """
        if not self._registry.ha:
            raise RuntimeError("HA not enabled. Pass enable_ha=True.")
        return self._registry.ha.add_node(node_id, address, port)

    def ha_remove_node(self, node_id: str) -> bool:
        """Remove a node from the HA cluster.

        Metadata only; no transport, failover, Raft or replica promotion;
        see services/data_plane/optional/ha/README.md.
        """
        if not self._registry.ha:
            raise RuntimeError("HA not enabled.")
        return self._registry.ha.remove_node(node_id)

    def ha_get_cluster_info(self) -> Dict[str, Any]:
        """Return cluster membership and health status (admin only).

        Metadata only; no transport, failover, Raft or replica promotion;
        see services/data_plane/optional/ha/README.md.

        Returns a fresh copy: node entries are plain dicts with enum
        fields as their ``.value`` (HA-INFO-LIVE-DICTS).
        """
        if not self._registry.ha:
            raise RuntimeError("HA not enabled.")
        import copy as _copy
        from enum import Enum as _Enum
        ha = self._registry.ha
        if hasattr(ha, 'get_cluster_status'):
            info = dict(ha.get_cluster_status())
        else:
            info = dict(ha.get_stats())

        def _plain(v: Any) -> Any:
            if isinstance(v, _Enum):
                return v.value
            if isinstance(v, dict):
                return {k: _plain(x) for k, x in v.items()}
            if isinstance(v, (list, tuple, set)):
                return [_plain(x) for x in v]
            return _copy.deepcopy(v)

        info = _plain(info)
        if 'nodes' not in info:
            info['nodes'] = [_plain(dict(getattr(n, '__dict__', None) or {}))
                             if hasattr(n, '__dict__') else _plain(n)
                             for n in ha.get_all_nodes()]
        return info

    # -------------------------------------------------------------------------
    # Phase 19: Query Optimizer, Cache & Profiler
    # -------------------------------------------------------------------------

    def optimize_query(self, sql: str) -> Dict[str, Any]:
        """Parse and optimize a SQL query, returning the execution plan.

        Returns dict with plan details and estimated cost.
        """
        if not self._registry.optimizer or not self._registry.query_sql:
            raise RuntimeError("Optimizer not enabled. Pass enable_optimizer=True.")
        from services.data_plane.optional.query.sql_parser import SQLParser
        parsed = SQLParser().parse(sql)
        plan = self._registry.optimizer.optimize(parsed)
        return {'plan_type': plan.operation, 'estimated_cost': plan.estimated_cost,
                'estimated_rows': plan.estimated_rows, 'table': plan.table,
                'explain': plan.explain()}

    def explain_query(self, sql: str) -> str:
        """Return a human-readable EXPLAIN string for a SQL query."""
        plan = self.optimize_query(sql)
        return plan['explain']

    def cache_lookup(self, query_key: str) -> Optional[Any]:
        """Look up a cached query result by key."""
        self._sec_require_admin('cache_lookup')  # AUD3-1/2: unfiltered results / stats
        if not self._registry.query_cache:
            raise RuntimeError("Query cache not enabled. Pass enable_optimizer=True.")
        return self._registry.query_cache.get(query_key)

    def cache_store(self, query_key: str, result: Any,
                    ttl: Optional[int] = None,
                    tables: Optional[List[str]] = None) -> None:
        """Store a query result in the cache.

        Args:
            query_key: Cache key (usually the SQL text).
            result: Value to cache.
            ttl: Seconds to live (optional).
            tables: Tables the result depends on; a write to any of them
                invalidates the entry. When None, they are parsed from
                ``query_key`` as SQL (best effort).
        """
        if not self._registry.query_cache:
            raise RuntimeError("Query cache not enabled.")
        # AUD15-7 F2: catalog-token match (covers s.t, comma joins, quoted, CTEs);
        # over-tracking only costs an extra invalidation, under-tracking is a stale read.
        # AUD15-7 F3: every identifier token is a dependency, so tables created
        # after the store (FROM a, late / FROM s.late) still invalidate the entry.
        import re as _re
        deps = ({t.lower() for t in _re.findall(r'[A-Za-z_]\w*', query_key)}
                if tables is None else {str(t) for t in tables})
        self._registry.query_cache.put(query_key, result, tables=deps, ttl_seconds=ttl)

    def cache_invalidate_query(self, query_key: str) -> bool:
        """Invalidate a cached query result."""
        if not self._registry.query_cache:
            raise RuntimeError("Query cache not enabled.")
        return self._registry.query_cache.invalidate(query_key)

    def cache_stats_query(self) -> Dict[str, Any]:
        """Return query cache statistics."""
        self._sec_require_admin('cache_stats_query')  # AUD3-1/2: unfiltered results / stats
        if not self._registry.query_cache:
            raise RuntimeError("Query cache not enabled.")
        return self._registry.query_cache.get_stats()

    def profile_query(self, sql: str) -> Dict[str, Any]:
        """Execute a SQL query and return profiling data (timing, rows, plan)."""
        if not self._registry.profiler or not self._registry.query_sql:
            raise RuntimeError("Profiler not enabled. Pass enable_optimizer=True.")
        with self._registry.profiler.profile_query(sql) as metrics:
            result = self._registry.query_sql.execute(sql)
            metrics.rows_returned = len(result) if result else 0
        return {
            'sql': sql,
            'execution_time_ms': metrics.execution_time_ms,
            'rows_returned': metrics.rows_returned,
        }

    # -------------------------------------------------------------------------
    # Phase 21: Backup / restore (BackupManager; needs enable_admin=True)
    # -------------------------------------------------------------------------

    def _backup_manager(self) -> Any:
        """Return the BackupManager with the facade restore hook installed."""
        mgr = getattr(self._registry, 'backup_manager', None)
        if mgr is None:
            raise RuntimeError("Backup not enabled. Pass enable_admin=True.")
        holder = getattr(mgr, '_restore_hook_holder', None)
        if holder is not None and holder.get('hook') is None:
            holder['hook'] = self._backup_restore_table
        if getattr(mgr, '_txn_scope', None) is None and hasattr(mgr, 'set_txn_scope'):
            mgr.set_txn_scope(self._backup_txn_scope)
        if getattr(mgr, '_table_meta_provider', None) is None \
                and hasattr(mgr, 'set_table_meta_provider'):
            mgr.set_table_meta_provider(self._backup_table_meta)
        if getattr(mgr, '_table_dropper', None) is None and hasattr(mgr, 'set_table_dropper'):
            mgr.set_table_dropper(self._backup_drop_tables)
        if getattr(mgr, '_txn_outcome_resolver', None) is None \
                and hasattr(mgr, 'set_txn_outcome_resolver'):
            mgr.set_txn_outcome_resolver(self._backup_txn_outcome)
        if not getattr(mgr, '_cs_aware', False):
            # BKP-L5: the registry providers read every listed table from row
            # storage; cs_create_table tables live only in the column engine.
            mgr._data_provider = self._backup_data
            mgr._schema_provider = self._backup_schemas
            # BKP2-4b F-1: per-table streaming source (create/incremental
            # pull one table at a time instead of the whole-database dict).
            if hasattr(mgr, 'set_row_source'):
                mgr.set_row_source(self._backup_table_names, self._backup_iter_rows)
            mgr._cs_aware = True
        if not mgr.__dict__.get('_extras_wired'):  # BKP-SIDECAR / BKP2-1
            self._backup_register_extras(mgr)
        if not mgr.__dict__.get('_audit_wired'):  # BKP2-3: key events -> audit log
            mgr._audit_wired = True
            mgr._audit_hook = self._backup_key_audit
            if getattr(mgr, '_key_regenerated', False):
                # The manager was built (and the key regenerated) before the
                # audit log existed: record it once now.
                self._backup_key_audit('backup_key_regenerated',
                                       {'signed_backups': mgr._signed_count()})
        return mgr

    def _backup_key_audit(self, event: str, details: Dict[str, Any]) -> None:
        """BKP2-3 audit hook: never carries key bytes or paths."""
        aud = self.__dict__.get('_sec_audit')
        if aud is None:
            return
        from services.data_plane.optional.security.audit_log import AuditAction
        try:
            aud.log_admin_action(AuditAction.CONFIG_CHANGED, 'system', 'backup_key',
                                 op=event, **{k: v for k, v in details.items()
                                              if isinstance(v, (int, bool))})
        except Exception as exc:  # noqa: BLE001 - audit must not block backups
            _LOG.warning("backup key audit failed: %s", type(exc).__name__)

    def _backup_cs_only(self, table: str) -> bool:
        """BKP-L5: ``table`` is a cs_create_table table (column engine only, no
        catalog entry, so the multi-engine router sends it to row storage)."""
        cs = self._registry.column_store_engine
        return bool(cs) and table in cs.list_tables() \
            and not self._registry.catalog.table_exists(table)

    def _backup_data(self) -> Dict[str, List[Dict[str, Any]]]:
        """BKP-L5 data provider: every table's rows, cs tables from the column engine."""
        st = self._registry.storage
        cs = self._registry.column_store_engine
        return {t: [dict(r) for r in (cs.scan(t) if self._backup_cs_only(t) else st.read(t))]
                for t in st.list_tables()}

    def _backup_table_names(self) -> List[str]:
        """BKP2-4b F-1 row-source ``list_fn``: every storage table."""
        return list(self._registry.storage.list_tables())

    def _backup_iter_rows(self, table: str) -> Iterator[Dict[str, Any]]:
        """BKP2-4b F-1 row-source ``iter_fn``: one table's rows as a generator.

        cs_create_table tables come from the column engine (BKP-L5); row
        tables stream through ``storage.begin_scan`` (bounded batches, rows
        as of scan start; binary-page file storage is weakly consistent per
        table, like any ``begin_scan``) with ``read`` as the fallback.
        """
        if self._backup_cs_only(table):
            for r in self._registry.column_store_engine.scan(table):
                yield dict(r)
            return
        st = self._registry.storage
        scan = getattr(st, 'begin_scan', None)
        cur = None
        if scan is not None:
            try:
                cur = scan(table)
            except NotImplementedError:
                cur = None
        if cur is None:
            for r in st.read(table):
                yield dict(r)
            return
        try:
            for r in cur:
                yield dict(r)
        finally:
            getattr(cur, 'close', lambda: None)()

    def _backup_schemas(self) -> Dict[str, Dict[str, type]]:
        """BKP-L5 schema provider: cs tables' schemas from the column engine."""
        st = self._registry.storage
        cs = self._registry.column_store_engine
        return {t: ((cs.get_schema(t) or {}) if self._backup_cs_only(t) else st.get_schema(t))
                for t in st.list_tables()}

    def _backup_drop_tables(self, tables: List[str]) -> List[str]:
        """AUD14-6-ENG dropper: called by BackupManager after the restore commit
        (no txn open, so DDL is allowed); drops each tombstoned table that
        exists and returns the tables actually dropped. User DDL on a table
        discards its intent (:meth:`_backup_forget_drop`), so an intent never
        reaches a table re-created after it was written."""
        dropped: List[str] = []
        with self._trusted():
            live = set(self.list_tables())
            for t in tables:
                if t in live:
                    self.drop_table(t)
                    dropped.append(t)
        return dropped

    def _backup_forget_drop(self, table: str) -> None:
        """AUD14-6-ENG: discard a pending/prepared tombstone-drop intent for
        ``table`` after user DDL dropped or (re-)creates it. Best effort:
        a failure is logged, never raised past the DDL."""
        mgr = getattr(self._registry, 'backup_manager', None)
        forget = getattr(mgr, 'forget_pending_drop', None)
        if forget is None:
            return
        try:
            forget(table)
        except Exception as e:  # noqa: BLE001
            _LOG.error(
                "could not discard the backup drop intent for %r (%s)",
                table, type(e).__name__)

    def _backup_txn_outcome(self, key: Any) -> str:
        """AUD14-6-ENG resolver for prepared drop intents: 'durable' / 'aborted'
        only for a run-qualified journal key ('<run>/<txn>') recovered at open;
        bare ids (older intents) and keys not in the journal are 'unknown'."""
        if not isinstance(key, str) or '/' not in key:
            return 'unknown'
        seen, commit = self.__dict__.get('_journal_recovered', (set(), set()))
        if key in commit:
            return 'durable'
        if key in seen:
            return 'aborted'
        return 'unknown'

    def _backup_table_meta(self, tables: List[str]) -> Dict[str, Dict[str, str]]:
        """BKP-ENGINE-TYPE: ``{table: {'engine', 'model_type'}}`` for a backup."""
        out: Dict[str, Dict[str, str]] = {}
        getter = getattr(self._registry.catalog, 'get_table_model', None)
        for t in tables:
            model = 'row'
            saved = getter(t) if getter is not None else None
            if saved and saved.get('type'):
                model = saved['type']
            elif self._registry.data_model:
                try:
                    model = self._registry.data_model.get_model(t).get('type', 'row')
                except Exception:  # noqa: BLE001 - no model: row
                    pass
            # BKP-L5: a cs table restores (when missing) as a column table.
            eng = 'column' if self._backup_cs_only(t) else (self.get_table_engine(t) or 'row')
            out[t] = {'engine': eng, 'model_type': model}
        return out

    # -- BKP-ATOMIC restore side files (one per restore txn) ------------------
    #
    # <data_dir>/restore_<run>_<txn>.json:
    #   {"v": 2, "txn": "<run>/<txn>", "state": "open|committed|aborted",
    #    "created": {"t": {"nonce": "<hex16>", "status": "pending|created"}},
    #    "intent": {...} | null}
    # The txn's journal lines are pinned (never truncated, kept by compaction and
    # by reopen recovery) while the file exists. Reopen predicate: stamped state
    # wins; else journal commit key -> committed; seen without commit -> aborted;
    # not seen -> pending (fail safe: intent kept, new restores refused, created
    # tables kept). Created tables carry ``restore_nonce`` in their persisted
    # table model; cleanup (live and reopen, one rule) drops a table only under
    # its statement X lock, when not committed, nonce matches and it is empty.

    def _restore_dir(self) -> Optional[str]:
        """data_dir of journaled storage (file/lsm), else None (memory: no side files)."""
        import os
        jp = getattr(self, '_journal_path', None)
        return os.path.dirname(jp) if jp else None

    def _restore_file(self, key: str) -> Optional[str]:
        import os
        d = self._restore_dir()
        return os.path.join(d, 'restore_' + key.replace('/', '_') + '.json') if d else None

    def _restore_files(self) -> List[str]:
        import os
        d = self._restore_dir()
        if not d or not os.path.isdir(d):
            return []
        return sorted(os.path.join(d, n) for n in os.listdir(d)
                      if n.startswith('restore_') and n.endswith('.json'))

    def _restore_rec_write(self, rec: Dict[str, Any]) -> None:
        """tmp + fsync + rename + dir fsync of a restore side file (no-op on memory)."""
        import json, os
        path = self._restore_file(rec['txn'])
        if path is None:
            return
        tmp = path + '.tmp'
        with open(tmp, 'w') as f:
            json.dump(rec, f)
            f.flush()
            if self._journal_sync():
                os.fsync(f.fileno())
        os.replace(tmp, path)
        self._journal_fsync_dir()

    def _restore_rec_delete(self, key: str) -> None:
        import os
        path = self._restore_file(key)
        if path is not None:
            try:
                os.remove(path)
            except FileNotFoundError:
                pass
            else:
                self._journal_fsync_dir()
        self.__dict__.setdefault('_journal_pinned', set()).discard(key)  # unpin last

    def _table_restore_nonce(self, table: str) -> Optional[str]:
        getter = getattr(self._registry.catalog, 'get_table_model', None)
        if getter is not None:
            m = getter(table) or {}
            if 'restore_nonce' in m:
                return m['restore_nonce']
        return self.__dict__.get('_restore_nonces', {}).get(table)

    def _restore_drop_created(self, created: Dict[str, Any], committed: bool = False) -> bool:
        """The one drop rule (live and reopen): drop ``t`` only under its statement X
        lock, when the restore did not commit, the table's ``restore_nonce`` equals
        the marker's and the table has no rows (after undo). Else keep and log.

        Returns:
            True when every table is resolved (dropped, kept by rule, or absent);
            False when a check or drop failed (the side file must stay pending).
        """
        if committed:
            return True
        ok = True
        cat = self._registry.catalog
        for t, info in sorted((created or {}).items()):
            try:
                if not self._registry.storage.table_exists(t):
                    # Crash inside create_table (catalog entry, no storage table):
                    # an orphan carrying THIS restore's nonce is ours to remove.
                    if cat.table_exists(t) and \
                            self._table_restore_nonce(t) == info.get('nonce'):
                        cat.unregister_table(t)
                        self.__dict__.get('_restore_nonces', {}).pop(t, None)
                        _LOG.warning("restore cleanup: removed catalog-only orphan %s", t)
                    continue
                with self._write_gate((t,)):
                    if self._table_restore_nonce(t) != info.get('nonce'):
                        _LOG.warning("restore cleanup: %s is not this restore's table; kept", t)
                        continue
                    if self._registry.execution.select(t, None):
                        _LOG.error("restore cleanup: %s has committed rows; kept", t)
                        continue
                    if is_internal_table(t):
                        with self._ddl_lock():
                            self._drop_table_locked(t, _internal=True)
                        if t == self._ASSETS:
                            self.__dict__.pop('_assets_ready', None)
                    else:
                        self.drop_table(t)
            except Exception as e:  # noqa: BLE001 - keep checking the others
                ok = False
                _LOG.error("restore cleanup of %s: %r", t, e)
        return ok

    def _restore_create_table(self, t: str, schema: Dict[str, type], nonce: str,
                              meta: Optional[Dict[str, str]] = None) -> None:
        """Create a table a restore needs. An internal table (``__fts_docs``,
        ``__vec_docs``, ``__ui_assets``) is created (nonce-tagged) and then finished
        by its own ensure helper: UNIQUE(id) and, when the service is enabled, the
        feed registration, so restored rows are indexed on commit."""
        internal = is_internal_table(t)
        kw: Dict[str, str] = {}
        if meta and not internal:  # BKP-ENGINE-TYPE; old backups: row/row
            kw = {'engine': meta['engine'], 'model_type': meta['model_type']}
        self.create_table(t, schema, _internal=internal, _restore_nonce=nonce, **kw)
        if not internal:
            return
        if t == self._FTS_DOCS and self._registry.fts:
            self._fts_docs_ensure_impl()
        elif t == self._VEC_DOCS and self._registry.vector_index:
            self._vec_docs_ensure_impl()
        elif t == self._ASSETS:
            self.__dict__.pop('_assets_ready', None)
            self._assets_ensure()

    def _backup_resolve_restores(self) -> Optional[str]:
        """Resolve every restore side file (reopen, and before a new restore).

        Returns None (no file), 'applied' / 'dropped' (all resolved) or 'pending'
        (a file stays: unknown txn, unregistered extra or failed replay)."""
        import json
        files = self._restore_files()
        if not files:
            return None
        seen, commit = self.__dict__.get('_journal_recovered', (set(), set()))
        result = 'dropped'
        for path in files:
            try:
                with open(path) as f:
                    rec = json.load(f)
                key = rec['txn']
            except (OSError, ValueError, KeyError, TypeError) as e:
                _LOG.error("unreadable restore file %s (%r); left pending", path, e)
                result = 'pending'
                continue
            self.__dict__.setdefault('_journal_pinned', set()).add(key)
            state = rec.get('state', 'open')
            if state == 'open':
                if key in commit or key.split('/', 1)[-1] in self.__dict__.get(
                        '_txn_committed', {}) and key.startswith(self._journal_run + '/'):
                    state = 'committed'
                elif key in seen:
                    state = 'aborted'
                else:
                    _LOG.error("restore %s: txn not in the journal; left pending", key)
                    result = 'pending'
                    continue
            if state == 'aborted':
                txn = key.split('/', 1)[-1]
                if key.startswith(self._journal_run + '/') and txn in self._txn_threads():
                    # this run's txn is still open (its rollback failed): its X locks
                    # are held, cleanup would wait on them; reopen resolves it
                    _LOG.error("restore %s: txn still open; left pending", key)
                    result = 'pending'
                    continue
                if not self._restore_cs_finalize_logged(rec, committed=False):
                    result = 'pending'
                    continue
                with self._trusted():
                    done = self._restore_drop_created(rec.get('created') or {})
                if not done:
                    result = 'pending'
                    continue
                self._restore_rec_delete(key)
                continue
            # committed: drop old cs rows (BKP-L5 r2), re-apply the prepared
            # extras (idempotent), then clear.
            if not self._restore_cs_finalize_logged(rec, committed=True):
                result = 'pending'
                continue
            if rec.get('state') == 'committed':
                # stamped: the stamp decides, the journal lines are not needed
                self.__dict__.setdefault('_journal_pinned', set()).discard(key)
            else:
                try:  # stamp it so a pending replay need not keep the journal pinned
                    self._restore_rec_write(dict(rec, state='committed'))
                    self.__dict__.setdefault('_journal_pinned', set()).discard(key)
                except Exception as e:  # noqa: BLE001 - stays pinned
                    _LOG.error("stamping restore %s committed: %r", key, e)
            if rec.get('intent') is not None:
                mgr = getattr(self._registry, 'backup_manager', None)
                if mgr is None:
                    result = 'pending'
                    continue
                if not mgr.__dict__.get('_extras_wired'):  # replay needs the extras
                    self._backup_register_extras(mgr)
                # NOTE (LOW, documented): a stale intent re-applies its prepared
                # extras over later state; appliers are additive/monotonic (ACL
                # merge never revokes, hwm takes the max).
                try:
                    missing = mgr.replay_restore_intent(rec['intent'])
                except Exception as e:  # noqa: BLE001 - stays pending
                    _LOG.error("replaying restore intent %s: %r", key, e)
                    result = 'pending'
                    continue
                if missing:
                    _LOG.error("restore intent %s pending: extras %s not registered",
                               key, missing)
                    result = 'pending'
                    continue
            if result != 'pending':
                result = 'applied'
            self._restore_rec_delete(key)
        return result

    def _restore_cs_finalize(self, rec: Dict[str, Any], committed: bool) -> bool:
        """BKP-L5 r2: settle a restore's column-store tables (idempotent).

        ``rec['cs']`` maps table -> ``{'lo', 'hi', 'old'}``: the row ids the
        restore inserted its rows at, and the old ids at restore start as
        ``[start, end)`` ranges (BKP-L5-F1). Committed: delete the recorded old
        ids (side files without ``old``: ids < lo); not committed: delete ids in
        [lo, hi). Absent ids are skipped, so repeats are safe. Returns True when
        done (a table no longer in the column engine is skipped).
        """
        import bisect
        cs = self._registry.column_store_engine
        for t, span in sorted((rec.get('cs') or {}).items()):
            if not cs or t not in cs.list_tables():
                continue
            lo, hi = int(span['lo']), int(span['hi'])
            old = span.get('old')
            if committed and old is not None:
                starts = [int(r[0]) for r in old]
                ends = [int(r[1]) for r in old]

                def _is_old(i: int) -> bool:
                    k = bisect.bisect_right(starts, i) - 1
                    return k >= 0 and i < ends[k]
                ids = [i for i in cs.row_ids_for(t) if _is_old(i)]
            else:
                ids = [i for i in cs.row_ids_for(t)
                       if (i < lo if committed else lo <= i < hi)]
            if ids:
                cs.delete_by_ids(t, ids, sync=True)
        return True

    def _restore_cs_finalize_logged(self, rec: Dict[str, Any], committed: bool) -> bool:
        """``_restore_cs_finalize`` for reopen resolution: errors logged, False."""
        try:
            return self._restore_cs_finalize(rec, committed)
        except Exception as e:  # noqa: BLE001 - stays pending
            _LOG.error("restore cs finalize %s: %r", rec.get('txn'), e)
            return False

    def _backup_resolve_intent(self) -> Optional[str]:
        """Back-compat name of :meth:`_backup_resolve_restores`."""
        return self._backup_resolve_restores()

    # -- BKP-SIDECAR / BKP2-1: backup extras (sidecar state) -----------------
    #
    # Every extra follows one pattern: the provider takes a deep copy under the
    # sidecar's own lock; the validator checks the payload and filters it to
    # the restored tables (no side effects); the applier is a no-op; the
    # persister merges into the LIVE state under that sidecar's lock (never a
    # snapshot write-back) and saves it. Persisters run only after the restore
    # txn committed (and on reopen replay), so a rolled-back restore leaves no
    # trace, and each one is idempotent and additive/monotonic. Per-item
    # failures (e.g. a feed whose UNIQUE key was not carried) are reported in
    # ``feed_load_errors`` / ``procedure_load_errors``, never raised: a raising
    # persister would leave the restore pending.

    _BKP_FEED_KINDS = ('fts', 'vector', 'adv')

    def _backup_register_extras(self, mgr: Any) -> None:
        """Register the facade's sidecar extras on ``mgr`` (once)."""
        noop = lambda prepared, ctx: None  # noqa: E731 - see the section comment
        for name, scope, prov, val, pers in (
                ('acl', 'global', self._bkx_acl_provide, self._bkx_acl_validate,
                 self._bkx_acl_persist),
                ('procedures', 'global', self._bkx_proc_provide,
                 self._bkx_proc_validate, self._bkx_proc_persist),
                ('feeds', 'table', self._bkx_feeds_provide, self._bkx_feeds_validate,
                 self._bkx_feeds_persist),
                ('views', 'table', self._bkx_views_provide, self._bkx_views_validate,
                 self._bkx_views_persist),
                ('row_ttl', 'table', self._bkx_ttl_provide, self._bkx_ttl_validate,
                 self._bkx_ttl_persist),
                ('hwm', 'table', self._bkx_hwm_provide, self._bkx_hwm_validate,
                 self._bkx_hwm_persist),
                ('annotations', 'table', self._bkx_ann_provide, self._bkx_ann_validate,
                 self._bkx_ann_persist),
                ('schema_versions', 'table', self._bkx_sv_provide, self._bkx_sv_validate,
                 self._bkx_sv_persist)):
            mgr.register_extra(name, prov, val, noop, scope=scope, persister=pers)
        # BKP2-SCHEMA: the one extra with a real applier (validates and
        # registers constraints in memory inside the restore txn).
        mgr.register_extra('schema', self._bkx_schema_provide, self._bkx_schema_validate,
                           self._bkx_schema_apply, scope='table',
                           persister=self._bkx_schema_persist)
        mgr.__dict__['_extras_wired'] = True

    @staticmethod
    def _bkx_filter(d: Dict[str, Any], tables: Optional[List[str]]) -> Dict[str, Any]:
        if not isinstance(d, dict):
            raise ValueError("backup extra payload must be an object")
        return {t: v for t, v in d.items() if isinstance(t, str)
                and (tables is None or t in tables)}

    def _bkx_error(self, kind: str, err: Any, **what: Any) -> None:
        log = self.__dict__.setdefault('feed_load_errors', [])
        log.append(dict(what, restore=kind, error=f"{type(err).__name__}: {err}"))
        del log[:-1000]
        _LOG.warning("backup restore %s: %s %r", kind, what, err)

    # acl: users / roles / grants (global, full admin restore only) ----------

    def _bkx_acl_provide(self, tables: Optional[List[str]], ctx: Dict[str, Any]) -> Any:
        um, rm = self._registry.user_manager, self._registry.role_manager
        ac = self._registry.access_control
        if um is None or rm is None or ac is None:
            return {'users': [], 'roles': [], 'grants': []}
        creds = bool(ctx.get('include_credentials'))
        # AUD14-LOCK-ORDER: ac -> rm -> um, each under its own lock.
        with ac._lock:
            grants = [{'grantee': p.grantee, 'grantee_type': p.grantee_type,
                       'object_type': p.object_type.name, 'object_name': p.object_name,
                       'privileges': sorted(x.name for x in p.privileges),
                       'with_grant_option': bool(p.with_grant_option)}
                      for p in ac._permissions.values()]
        with rm._lock:
            roles = [{'name': r.name, 'is_system': bool(r.is_system),
                      'privileges': {o: sorted(x.name for x in v)
                                     for o, v in r.privileges.items()},
                      'parent_roles': sorted(r.parent_roles),
                      'members': sorted(r.members)} for r in rm._roles.values()]
        with um._lock:
            users = []
            for u in um._users.values():
                e = {'username': u.username, 'roles': sorted(u.roles),
                     'is_active': bool(u.is_active), 'is_superuser': bool(u.is_superuser),
                     'attributes': copy.deepcopy(u.attributes)}
                if creds:  # never by default (BKP-SIDECAR decision 5)
                    e['password_hash'] = u.password_hash
                users.append(e)
        return {'users': users, 'roles': roles, 'grants': grants}

    def _bkx_acl_validate(self, payload: Any, tables: Optional[List[str]], full: bool,
                          ctx: Dict[str, Any]) -> Any:
        from services.data_plane.optional.admin.interface import ObjectType, Privilege
        if not full:
            raise ValueError("acl extra applies only on a full restore")
        if not isinstance(payload, dict):
            raise ValueError("acl extra is malformed")
        users, roles, grants = (payload.get('users'), payload.get('roles'),
                                payload.get('grants'))
        if not all(isinstance(x, list) for x in (users, roles, grants)):
            raise ValueError("acl extra is malformed")
        for u in users:
            if not isinstance(u, dict) or not isinstance(u.get('username'), str) \
                    or not isinstance(u.get('roles', []), list) \
                    or not isinstance(u.get('attributes', {}), dict):
                raise ValueError("acl extra: bad user entry")
        for r in roles:
            if not isinstance(r, dict) or not isinstance(r.get('name'), str) \
                    or not isinstance(r.get('privileges', {}), dict):
                raise ValueError("acl extra: bad role entry")
            for v in r['privileges'].values():
                [Privilege[x] for x in v]
        for g in grants:
            if not isinstance(g, dict) or not isinstance(g.get('grantee'), str) \
                    or not isinstance(g.get('object_name'), str) \
                    or g.get('grantee_type') not in (None, 'user', 'role'):
                raise ValueError("acl extra: bad grant entry")
            ObjectType[g['object_type']]
            if not g.get('privileges'):
                raise ValueError("acl extra: grant without privileges")
            [Privilege[x] for x in g['privileges']]
        return {'users': users, 'roles': roles, 'grants': grants,
                'creds': bool(ctx.get('include_credentials'))}

    def _bkx_acl_persist(self, prepared: Any, ctx: Dict[str, Any]) -> None:
        """Additive merge: existing users/roles/grants are never touched; backup
        users that do not exist are created DISABLED with no usable hash; admin
        (role, superuser flag) is never granted; grants are added only for
        principals created by this restore."""
        from services.data_plane.optional.admin.interface import (
            ObjectType, Privilege, Role, User)
        from services.data_plane.optional.admin.users import (
            SYSTEM_GRANTOR, is_reserved_username)
        um, rm = self._registry.user_manager, self._registry.role_manager
        ac = self._registry.access_control
        if um is None or rm is None or ac is None:
            _LOG.warning("backup restore: acl extra skipped (no user store)")
            return
        skipped: List[str] = []
        new_users: set = set()
        new_roles: set = set()
        with ac._lock, rm._lock, um._lock:  # ac -> rm -> um (AUD14-LOCK-ORDER)
            for r in prepared['roles']:
                n = r['name']
                if n in rm._roles:
                    continue
                if n == 'admin' or r.get('is_system'):
                    skipped.append(f"role:{n}")
                    continue
                rm._roles[n] = Role(
                    name=n, privileges={o: {Privilege[x] for x in v}
                                        for o, v in r['privileges'].items()})
                new_roles.add(n)
            for n in new_roles:  # parents only among roles that exist now, never admin
                src = next(r for r in prepared['roles'] if r['name'] == n)
                rm._roles[n].parent_roles = {p for p in src.get('parent_roles') or ()
                                             if p in rm._roles and p != 'admin'}
            for u in prepared['users']:
                n = u['username']
                if n in um._users or is_reserved_username(n):
                    continue
                if u.get('is_superuser'):
                    skipped.append(f"superuser:{n}")
                roles = set()
                for rn in u.get('roles') or ():
                    if rn == 'admin':
                        skipped.append(f"role:admin->{n}")
                    elif rn in rm._roles:
                        roles.add(rn)
                h = u.get('password_hash') if prepared.get('creds') else None
                um._users[n] = User(username=n, password_hash=h if isinstance(h, str) else '!',
                                    is_active=False, is_superuser=False, roles=roles,
                                    attributes=copy.deepcopy(u.get('attributes') or {}),
                                    must_change_password=True)
                for rn in roles:
                    rm._roles[rn].members.add(n)
                new_users.add(n)
            if new_users:
                um._version.bump()
            if new_roles or new_users:
                rm._version.bump()
            for g in prepared['grants']:
                gt = g.get('grantee_type') or ('role' if g['grantee'] in new_roles else 'user')
                if (gt, g['grantee']) not in {('user', x) for x in new_users} \
                        | {('role', x) for x in new_roles}:
                    continue  # existing principals keep their current grants
                otype = ObjectType[g['object_type']]
                if otype is ObjectType.TABLE and not self._registry.storage.table_exists(
                        g['object_name']):
                    continue
                try:
                    ac.grant({Privilege[x] for x in g['privileges']}, otype,
                             g['object_name'], g['grantee'], SYSTEM_GRANTOR,
                             with_grant_option=bool(g.get('with_grant_option')),
                             grantee_type=gt)
                except Exception as e:  # noqa: BLE001 - reported, restore stands
                    self._bkx_error('acl', e, grantee=g['grantee'])
        self.__dict__['backup_restore_skipped_privileges'] = skipped
        if skipped:
            _LOG.warning("backup restore: admin privileges not restored: %s", skipped)
        if new_users or new_roles:
            self._admin_save()

    # procedures / UDFs / triggers (global) -----------------------------------

    def _bkx_proc_provide(self, tables: Optional[List[str]], ctx: Dict[str, Any]) -> Any:
        store = self.__dict__.get('_proc_store')
        if store is not None and store._path:
            with store._lock:
                return copy.deepcopy(store.load())
        reg, out = self._registry, []  # memory: rebuild from the live managers
        if reg.functions:
            with reg.functions._lock:
                for ov in reg.functions._functions.values():
                    for f in ov.values():
                        if f.body:
                            out.append({'kind': 'udf', 'name': f.name,
                                        'return_type': str(f.return_type), 'body': f.body,
                                        'params': [[p.name, str(p.data_type)]
                                                   for p in f.parameters]})
        if reg.procedures:
            with reg.procedures._lock:
                for sp in reg.procedures._procedures.values():
                    if sp.body:
                        out.append({'kind': 'proc', 'name': sp.name, 'body': sp.body,
                                    'params': [[p.name, str(p.data_type), p.mode.name]
                                               for p in sp.parameters]})
        if reg.triggers:
            with reg.triggers._lock:
                for t in reg.triggers._triggers.values():
                    if t.body:
                        out.append({'kind': 'trigger', 'name': t.name, 'table': t.table_name,
                                    'timing': t.timing.name,
                                    'events': [e.name for e in t.events],
                                    'level': t.level.name, 'body': t.body,
                                    'condition': t.condition, 'ordering': t.ordering,
                                    'enabled': bool(t.enabled)})
        return out

    def _bkx_proc_validate(self, payload: Any, tables: Optional[List[str]], full: bool,
                           ctx: Dict[str, Any]) -> Any:
        from services.data_plane.core.procedures.store import def_key
        from services.data_plane.core.procedures.interface import (
            ParameterMode, TriggerEvent, TriggerLevel, TriggerTiming)
        from services.data_plane.core.procedures.plsql_parser import check_plsql_body
        if not isinstance(payload, list):
            raise ValueError("procedures extra is malformed")
        for d in payload:
            if not isinstance(d, dict) or not isinstance(d.get('name'), str) \
                    or not isinstance(d.get('body', ''), str) \
                    or not isinstance(d.get('params') or [], list):
                raise ValueError("procedures extra: bad definition")
            def_key(d)  # raises on an unknown kind
            if d['kind'] == 'proc':
                for p in d.get('params') or []:
                    if len(p) > 2:
                        ParameterMode[p[2]]
            if d['kind'] == 'trigger':
                TriggerTiming[d['timing']]
                TriggerLevel[d['level']]
                [TriggerEvent[e] for e in d['events']]
                if not isinstance(d.get('table'), str):
                    raise ValueError("procedures extra: trigger without a table")
            text = (d.get('body') or '').strip()
            if text[:7].upper().startswith(('BEGIN', 'DECLARE')):
                check_plsql_body(text)  # parse: syntax errors refuse the restore
        return payload

    def _bkx_proc_persist(self, prepared: Any, ctx: Dict[str, Any]) -> None:
        """Create missing definitions; an existing name is never overwritten."""
        from services.data_plane.core.procedures.store import ProceduresStore, _ORDER
        reg = self._registry
        procs, funcs, trigs = reg.procedures, reg.functions, reg.triggers
        if not (procs and funcs and trigs):
            if prepared:
                _LOG.warning("backup restore: procedures extra skipped (not enabled)")
            return
        for d in sorted(prepared, key=lambda x: _ORDER[x['kind']]):
            k = d['kind']
            if k == 'proc':
                exists = d['name'].lower() in procs._procedures
            elif k == 'udf':
                exists = len(d.get('params') or []) in funcs._functions.get(
                    d['name'].lower(), {})
            else:
                exists = trigs.get_trigger(d['name']) is not None
            if exists:
                continue
            try:
                with self._trusted():
                    ProceduresStore._apply_one(d, procs, funcs, trigs,
                                               self._registry.storage.table_exists)
                self._proc_store.record(d)
            except Exception as e:  # noqa: BLE001 - reported, restore stands
                self.__dict__.setdefault('procedure_load_errors', []).append(
                    {'key': (k, d['name']), 'error': f"{type(e).__name__}: {e}"})
                _LOG.warning("backup restore: definition %s not re-created: %r",
                             d['name'], e)

    # feeds: FTS / vector / advanced-index registrations (table scope) -------

    def _bkx_feeds_provide(self, tables: Optional[List[str]], ctx: Dict[str, Any]) -> Any:
        with self._feed_pub_lock():
            regs = copy.deepcopy(dict(self._feed_tables))
        out = {t: {k: v for k, v in kinds.items() if k in self._BKP_FEED_KINDS}
               for t, kinds in regs.items()}
        return {t: k for t, k in self._bkx_filter(out, tables).items() if k}

    def _bkx_feeds_validate(self, payload: Any, tables: Optional[List[str]], full: bool,
                            ctx: Dict[str, Any]) -> Any:
        out = self._bkx_filter(payload, tables)
        for t, kinds in out.items():
            if not isinstance(kinds, dict) or set(kinds) - set(self._BKP_FEED_KINDS):
                raise ValueError(f"feeds extra: bad entry for {t!r}")
            for k, spec in kinds.items():
                if not isinstance(spec, dict):
                    raise ValueError(f"feeds extra: bad {k} spec for {t!r}")
                if k == 'adv' and not all(isinstance(s, dict) and isinstance(s.get('name'), str)
                                          for s in spec.values()):
                    raise ValueError(f"feeds extra: bad adv spec for {t!r}")
        return out

    def _bkx_feeds_persist(self, prepared: Any, ctx: Dict[str, Any]) -> None:
        """Register missing feeds; the backfill rebuilds each index from the
        restored table (``__fts_docs`` / ``__vec_docs`` travel as table data)."""
        for t, kinds in prepared.items():
            for k, spec in kinds.items():
                try:
                    with self._trusted():
                        if not self._registry.storage.table_exists(t):
                            continue
                        if t == self._FTS_DOCS and k == 'fts':
                            self._fts_docs_ensure()
                        elif t == self._VEC_DOCS and k == 'vector':
                            self._vec_docs_ensure()
                        elif k == 'adv':
                            for one in spec.values():
                                if one['name'] not in self.__dict__.get('_adv', {}):
                                    self._feed_register(t, 'adv', one)
                        elif self._feed_tables.get(t, {}).get(k) is None:
                            if (k == 'fts' and not self._registry.fts) or (
                                    k == 'vector' and not self._registry.vector_index):
                                raise RuntimeError(f"{k} not enabled")
                            self._feed_register(t, k, spec)
                except Exception as e:  # noqa: BLE001 - reported, restore stands
                    self._bkx_error('feeds', e, table=t, kind=k)

    # views (table scope; dependencies first) ---------------------------------

    def _bkx_views_provide(self, tables: Optional[List[str]], ctx: Dict[str, Any]) -> Any:
        views = self._registry.views
        if views is None:
            return []
        out = []
        for n in views.list_views():  # the view service locks each read
            v = views.get_view(n)
            if v is None:
                continue
            dfn = v.definition
            mode = getattr(dfn.refresh_strategy, 'value', str(dfn.refresh_strategy))
            e = {'name': n, 'query': dfn.query, 'auto_refresh': mode != 'MANUAL',
                 'refresh_mode': mode}
            if dfn.refresh_interval_seconds is not None:
                e['refresh_interval_seconds'] = dfn.refresh_interval_seconds
            out.append(e)
        return self._bkx_views_filter(out, tables)

    def _bkx_views_filter(self, defs: List[Dict[str, Any]],
                          tables: Optional[List[str]]) -> List[Dict[str, Any]]:
        """Views whose base tables (through other kept views) are all in
        ``tables``, in dependency order (a cycle is dropped)."""
        names = {v['name'] for v in defs}
        deps = {v['name']: self._tables_in_sql(v['query']) for v in defs}
        done: set = set()
        out: List[Dict[str, Any]] = []
        pending = list(defs)
        while pending:
            ready = [v for v in pending if all(
                d in done or (d not in names and (tables is None or d in tables))
                for d in deps[v['name']] if d != v['name'])]
            if not ready:
                break
            for v in ready:
                out.append(v)
                done.add(v['name'])
            pending = [v for v in pending if v['name'] not in done]
        return out

    def _bkx_views_validate(self, payload: Any, tables: Optional[List[str]], full: bool,
                            ctx: Dict[str, Any]) -> Any:
        from services.data_plane.optional.views.materialized_view import (
            validate_select_only)
        if not isinstance(payload, list):
            raise ValueError("views extra is malformed")
        for v in payload:
            if not isinstance(v, dict) or not isinstance(v.get('name'), str) \
                    or not isinstance(v.get('query'), str):
                raise ValueError("views extra: bad view entry")
            validate_select_only(v['query'])
        return self._bkx_views_filter(payload, tables)

    def _bkx_views_persist(self, prepared: Any, ctx: Dict[str, Any]) -> None:
        views = self._registry.views
        if views is None:
            if prepared:
                _LOG.warning("backup restore: views extra skipped (views not enabled)")
            return
        for v in prepared:
            if views.get_view(v['name']) is not None:
                continue  # an existing view is never replaced
            try:
                with self._trusted():
                    self.view_create(v['name'], v['query'], v.get('auto_refresh', True),
                                     v.get('refresh_mode'), v.get('refresh_interval_seconds'))
            except Exception as e:  # noqa: BLE001 - reported, restore stands
                self._bkx_error('views', e, view=v['name'])

    # row TTL (table scope) ----------------------------------------------------

    def _bkx_ttl_provide(self, tables: Optional[List[str]], ctx: Dict[str, Any]) -> Any:
        with self._row_ttl_lock:
            return self._bkx_filter(dict(self._row_ttl), tables)

    def _bkx_ttl_validate(self, payload: Any, tables: Optional[List[str]], full: bool,
                          ctx: Dict[str, Any]) -> Any:
        out = self._bkx_filter(payload, tables)
        if not all(isinstance(c, str) for c in out.values()):
            raise ValueError("row_ttl extra: column names must be strings")
        return out

    def _bkx_ttl_persist(self, prepared: Any, ctx: Dict[str, Any]) -> None:
        for t, col in prepared.items():
            if self._row_ttl.get(t) == col:
                continue
            try:
                with self._trusted():
                    self.set_row_ttl(t, col)
            except Exception as e:  # noqa: BLE001 - reported, restore stands
                self._bkx_error('row_ttl', e, table=t)

    # table schema: column options + constraint defs (BKP2-SCHEMA) -----------
    #
    # Exception to the no-op applier pattern above: for tables the restore
    # creates, the applier validates the restored rows (read in the restore
    # txn) against the backup's constraints and registers them in memory
    # (never on disk) before the commit point, so a violation rolls the whole
    # restore back. Re-applying (the manager's revert, with a snapshot that has
    # no new tables) first unregisters what the previous apply registered.
    # The persister writes constraints.json only after the commit.

    _BKX_OPTION_KEYS = frozenset(('auto_increment', 'nullable', 'not_null', 'unique',
                                  'default', 'primary_key'))
    _BKX_CONS_FIELDS = {
        'unique': {'name': str, 'columns': list},
        'check': {'name': str, 'expression': str},
        'default': {'column': str},
        'fk': {'name': str, 'column': str, 'ref_table': str, 'ref_column': str},
    }
    _BKX_FK_ACTIONS = ('CASCADE', 'RESTRICT', 'NO_ACTION', 'SET_NULL', 'SET_DEFAULT')

    def _bkx_schema_provide(self, tables: Optional[List[str]], ctx: Dict[str, Any]) -> Any:
        getter = getattr(self._registry.catalog, 'get_column_options', None)
        defs = self._load_constraint_defs() if getattr(
            self, '_constraint_defs_path', None) else []
        out: Dict[str, Any] = {}
        for t in self._registry.storage.list_tables():
            if tables is not None and t not in tables:
                continue
            try:
                opts = getter(t) if getter else {}
            except KeyError:
                opts = {}
            out[t] = {'options': copy.deepcopy(opts),
                      'constraints': [copy.deepcopy(d) for d in defs if d['table'] == t]}
        return out

    @staticmethod
    def _bkx_scalar(v: Any) -> bool:
        return v is None or isinstance(v, (bool, int, float, str))

    def _bkx_schema_check_entry(self, t: str, ent: Any) -> Dict[str, Any]:
        """Whitelist one table entry (option keys, constraint kinds/fields); never eval."""
        if not isinstance(ent, dict) or not isinstance(ent.get('options', {}), dict) \
                or not isinstance(ent.get('constraints', []), list):
            raise ValueError(f"schema extra: bad entry for {t!r}")
        opts: Dict[str, Dict[str, Any]] = {}
        for c, o in ent.get('options', {}).items():
            if not isinstance(c, str) or not isinstance(o, dict):
                raise ValueError(f"schema extra: bad options for {t!r}")
            bad = sorted(k for k in o if k not in self._BKX_OPTION_KEYS)
            if bad or not all(self._bkx_scalar(v) for v in o.values()):
                raise ValueError(f"schema extra: unsupported options {bad} on {t}.{c}")
            opts[c] = dict(o)
        cons: List[Dict[str, Any]] = []
        for d in ent.get('constraints', []):
            fields = self._BKX_CONS_FIELDS.get(d.get('kind')) if isinstance(d, dict) else None
            if fields is None or d.get('table') != t or not all(
                    isinstance(d.get(f), ty) for f, ty in fields.items()):
                raise ValueError(f"schema extra: bad constraint def on {t!r}")
            k = d['kind']
            if k == 'unique' and not (d['columns'] and all(
                    isinstance(c, str) and c for c in d['columns'])):
                raise ValueError(f"schema extra: bad UNIQUE columns on {t!r}")
            if k == 'fk' and d.get('on_delete', 'NO_ACTION') not in self._BKX_FK_ACTIONS:
                raise ValueError(f"schema extra: bad FK action on {t!r}")
            if k == 'fk' and (is_internal_table(d.get('ref_table'))
                              or is_internal_table(t)):
                # BKP2-SCHEMA-F1: a signed extra may not wire user tables to
                # internal (__ui_/__fts_/__vec_/...) tables.
                raise ValueError(f"schema extra: FK to internal table on {t!r}")
            if k == 'default':
                if d.get('type', 'literal') != 'literal':
                    raise ValueError(f"schema extra: bad DEFAULT on {t!r}")
                try:
                    json.dumps(d.get('value'))
                except (TypeError, ValueError):
                    raise ValueError(f"schema extra: bad DEFAULT value on {t!r}") from None
            cons.append(copy.deepcopy(d))
        return {'options': opts, 'constraints': cons}

    @staticmethod
    def _bkx_schema_norm(ent: Dict[str, Any]) -> Any:
        dump = lambda v: json.dumps(v, sort_keys=True, default=str)  # noqa: E731
        return (dump(ent.get('options') or {}),
                sorted(dump(d) for d in ent.get('constraints') or []))

    def _bkx_schema_validate(self, payload: Any, tables: Optional[List[str]], full: bool,
                             ctx: Dict[str, Any]) -> Any:
        src = self._bkx_filter(payload, tables)
        out = {t: self._bkx_schema_check_entry(t, ent) for t, ent in src.items()}
        storage = self._registry.storage
        new = sorted(t for t in out if not storage.table_exists(t))
        existing = sorted(t for t in out if t not in new)
        if existing:
            live = self._bkx_schema_provide(existing, ctx)
            diff = sorted(t for t in existing if t in live and self._bkx_schema_norm(
                live[t]) != self._bkx_schema_norm(out[t]))
            if diff and not ctx.get('force'):
                from services.data_plane.optional.admin.backup import BackupRestoreRefused
                raise BackupRestoreRefused(
                    f"schema_mismatch: the backup's column options or constraints of "
                    f"existing tables {diff} differ from the live ones; restore refused "
                    f"(force=True restores the rows and keeps the live schema)")
        return {'tables': out, 'new': new}

    def _bkx_schema_unregister(self) -> None:
        pend = self.__dict__.setdefault('_bkx_schema_pending', [])
        cons = self._registry.constraints
        while pend:
            t, name = pend.pop()
            try:
                if cons:
                    cons.remove_constraint(t, name)
            except Exception as e:  # noqa: BLE001 - revert is best effort
                _LOG.error("restore schema revert %s.%s: %r", t, name, e)

    def _bkx_schema_apply(self, prepared: Any, ctx: Dict[str, Any]) -> None:
        """Validate + register (in memory) the constraints of restore-created tables.

        Live (``ctx['txn_id']`` set): rows are read in the restore txn and any
        violation raises (the restore rolls back). Replay (no txn): already
        registered constraints are skipped and failures are logged."""
        self._bkx_schema_unregister()
        cons = self._registry.constraints
        if not cons:
            return
        live = 'txn_id' in ctx
        txn = ctx.get('txn_id')
        order = {'unique': 0, 'check': 0, 'default': 0, 'fk': 1}
        pend = self.__dict__['_bkx_schema_pending']
        for t in prepared.get('new') or ():
            if is_internal_table(t) or not self._registry.storage.table_exists(t):
                continue  # internal tables: their ensure helper adds the constraints
            defs = sorted(prepared['tables'][t]['constraints'],
                          key=lambda d: order.get(d['kind'], 2))
            have = {c.name for c in cons.get_constraints(t)}
            for d in defs:
                if d['kind'] != 'default' and d['name'] in have:
                    continue  # created with the table (column options) or replayed
                try:
                    self._bkx_schema_add(t, d, txn if live else None, live)
                except Exception as e:
                    if live:
                        raise
                    self._bkx_error('schema', e, table=t, name=d.get('name'))
                    continue
                if d['kind'] != 'default':
                    pend.append((t, d['name']))

    def _bkx_schema_add(self, t: str, d: Dict[str, Any], txn: Optional[str],
                        validate: bool) -> None:
        cons = self._registry.constraints
        k = d['kind']
        rows = self.select(t, txn_id=txn) if validate else None
        if k == 'unique':
            from services.data_plane.core.constraints.unique_constraint import (
                UniqueConstraint)
            uq = UniqueConstraint(name=d['name'], table_name=t,
                                  unique_columns=list(d['columns']))
            if rows is None:
                rows = self._select_nowait(t, None)
            cons.uniques.add_unique(uq, existing_rows=rows)
            return
        if k == 'check' and validate:
            from services.data_plane.core.constraints.check_constraint import (
                CheckConstraint, CheckConstraintManager)
            chk = CheckConstraint(name=d['name'], table_name=t, expression=d['expression'])
            mgr = getattr(cons, '_checks', None)
            CheckConstraintManager(getattr(mgr, '_schema_source', None)).add_check(chk)
            for row in rows:
                if chk.check_fn(row) is False:
                    raise ValueError(f"Restore of '{t}' aborted: a restored row violates "
                                     f"CHECK constraint '{d['name']}'")
        if k == 'fk' and validate:
            refs = {r.get(d['ref_column']) for r in self.select(d['ref_table'], txn_id=txn)}
            for row in rows:
                v = row.get(d['column'])
                if v is not None and v not in refs:
                    raise ValueError(f"Restore of '{t}' aborted: a restored row violates "
                                     f"FOREIGN KEY '{d['name']}'")
        prev = self._loading_constraints
        self._loading_constraints = True  # register only; constraints.json after commit
        try:
            if k == 'check':
                self.constraint_add_check(t, d['expression'], d['name'])
            elif k == 'default':
                self.constraint_set_default(t, d['column'], d.get('value'))
            elif k == 'fk':
                self.constraint_add_fk(t, d['column'], d['ref_table'], d['ref_column'],
                                       d['name'], on_delete=d.get('on_delete', 'NO_ACTION'))
        finally:
            self._loading_constraints = prev

    def _bkx_schema_persist(self, prepared: Any, ctx: Dict[str, Any]) -> None:
        """After commit: the registrations are final; record the created tables'
        defs in constraints.json (replace by key; idempotent)."""
        self.__dict__['_bkx_schema_pending'] = []
        if not getattr(self, '_constraint_defs_path', None):
            return
        add = [d for t in prepared.get('new') or ()
               if not is_internal_table(t) and self._registry.storage.table_exists(t)
               for d in prepared['tables'][t]['constraints']]
        if not add:
            return
        defs = self._load_constraint_defs()
        keys = {self._constraint_def_key(d) for d in add}
        merged = [x for x in defs if self._constraint_def_key(x) not in keys] + add
        if merged != defs:
            self._atomic_write_json(self._constraint_defs_path, merged)

    # auto-increment high-water marks (table scope; never lowered) -------------

    def _bkx_hwm_provide(self, tables: Optional[List[str]], ctx: Dict[str, Any]) -> Any:
        dm = self._registry.data_model
        out: Dict[str, Dict[str, int]] = {}
        if dm is None or not hasattr(dm, '_auto_counters'):
            return out
        with dm._auto_lock:
            for (t, f), c in dm._auto_counters.items():
                out.setdefault(t, {})[f] = int(c)
        return self._bkx_filter(out, tables)

    def _bkx_hwm_validate(self, payload: Any, tables: Optional[List[str]], full: bool,
                          ctx: Dict[str, Any]) -> Any:
        out = self._bkx_filter(payload, tables)
        for t, marks in out.items():
            if not isinstance(marks, dict) or not all(
                    isinstance(f, str) and isinstance(v, int) and not isinstance(v, bool)
                    and v >= 1 for f, v in marks.items()):
                raise ValueError(f"hwm extra: bad marks for {t!r}")
        return out

    def _bkx_hwm_persist(self, prepared: Any, ctx: Dict[str, Any]) -> None:
        """counter = max(current, backup, max stored id + 1), never lower."""
        dm = self._registry.data_model
        if dm is None or not hasattr(dm, '_auto_counters'):
            return
        for t, marks in prepared.items():
            fields = self.__dict__.get('_auto_fields', {}).get(t) or ()
            todo = [f for f in marks if f in fields]
            if not todo:
                continue
            rows = self._registry.storage.read(t)
            with dm._auto_lock:
                for f in todo:
                    vals = [r.get(f) for r in rows if isinstance(r.get(f), int)
                            and not isinstance(r.get(f), bool)]
                    key = (t, f)
                    new = max(dm._auto_counters.get(key, 1), marks[f],
                              max(vals, default=0) + 1)
                    dm._auto_counters[key] = new
                    self._ensure_auto_increment_hwm(t, f, new)

    # catalog annotations (table scope) ----------------------------------------

    def _bkx_ann_provide(self, tables: Optional[List[str]], ctx: Dict[str, Any]) -> Any:
        exp = self._annotations_export()
        exp['tables'] = self._bkx_filter(exp['tables'], tables)
        return exp

    def _bkx_ann_validate(self, payload: Any, tables: Optional[List[str]], full: bool,
                          ctx: Dict[str, Any]) -> Any:
        if not isinstance(payload, dict):
            raise ValueError("annotations extra is malformed")
        src = self._bkx_filter(payload.get('tables'), tables)
        for t, ent in src.items():
            if not isinstance(ent, dict) or not isinstance(ent.get('table', {}), dict) \
                    or not isinstance(ent.get('columns', {}), dict) \
                    or not all(isinstance(c, dict) for c in ent.get('columns', {}).values()):
                raise ValueError(f"annotations extra: bad entry for {t!r}")
        return {'version': 1, 'tables': src}

    def _bkx_ann_persist(self, prepared: Any, ctx: Dict[str, Any]) -> None:
        """Replace the annotations of the backed-up tables that exist; owners or
        stewards that are not users here become None."""
        um = self._registry.user_manager
        with (um._lock if um is not None else contextlib.nullcontext()):
            users = set(um._users) if um is not None else set()
        src: Dict[str, Any] = {}
        for t, ent in prepared['tables'].items():
            if not self._registry.storage.table_exists(t):
                continue
            ent = copy.deepcopy(ent)
            tab = ent.setdefault('table', {})
            for k in ('owner', 'steward'):
                if tab.get(k) is not None and tab.get(k) not in users:
                    tab[k] = None
            src[t] = ent
        if src:
            self._annotations_import({'tables': src}, tables=sorted(src))

    # schema versions (table scope; max) ---------------------------------------

    def _bkx_sv_provide(self, tables: Optional[List[str]], ctx: Dict[str, Any]) -> Any:
        with self.__dict__.setdefault('_schema_ver_lock', threading.RLock()):
            if self._schema_versions_path():
                vers = dict(self._schema_versions_load())
            else:
                svc = self._registry.schema_evolution
                vers = {}
                if svc is not None:
                    with svc._lock:
                        vers = dict(svc._schema_versions)
        return self._bkx_filter(vers, tables)

    def _bkx_sv_validate(self, payload: Any, tables: Optional[List[str]], full: bool,
                         ctx: Dict[str, Any]) -> Any:
        out = self._bkx_filter(payload, tables)
        if not all(isinstance(v, int) and not isinstance(v, bool) and v >= 0
                   for v in out.values()):
            raise ValueError("schema_versions extra: bad version")
        return out

    def _bkx_sv_persist(self, prepared: Any, ctx: Dict[str, Any]) -> None:
        if not prepared:
            return
        with self.__dict__.setdefault('_schema_ver_lock', threading.RLock()):
            durable = bool(self._schema_versions_path())
            vers = dict(self._schema_versions_load()) if durable else {}
            svc = self._registry.schema_evolution
            if svc is not None:
                with svc._lock:
                    for t, v in prepared.items():
                        if self._registry.storage.table_exists(t):
                            svc._schema_versions[t] = max(svc._schema_versions.get(t, 0), v)
                            vers[t] = max(vers.get(t, 0), svc._schema_versions[t])
            else:
                for t, v in prepared.items():
                    if self._registry.storage.table_exists(t):
                        vers[t] = max(vers.get(t, 0), v)
            if durable:
                self._schema_versions_save(vers)
                self._schema_vers = vers

    def _backup_txn_scope(self, tables: List[str],
                          create: Optional[Dict[str, Dict[str, type]]] = None,
                          meta: Optional[Dict[str, Dict[str, str]]] = None):
        """Restore transaction scope (BKP-ATOMIC): one txn holding X locks on
        ``sorted(tables)``; tables in ``create`` are created under that lock (so
        nobody else can reach them before the restore owns them). A re-created
        table gets the backup's column types and, when the backup records it
        (``meta``, BKP-ENGINE-TYPE), its engine and model type; old backups
        re-create row/row. Column options come from the ``schema`` extra (BKP2-SCHEMA);
        its applier adds the constraints after the rows. Serialised by
        the engine restore lock. The commit outcome (``h.outcome['line']``:
        not_written / unknown / durable) decides what is undone. See
        ``BackupManager.set_txn_scope`` for the handle API."""
        import secrets
        engine = self
        create = dict(create or {})
        meta = dict(meta or {})

        class _Handle:
            def __init__(self) -> None:
                self.txn_id: Optional[str] = None
                self.journal_key: Optional[str] = None  # '<run>/<txn>' (AUD14-6-ENG)
                self.rec: Dict[str, Any] = {}
                self.outcome: Dict[str, Any] = {}
                self.done = False

            @property
            def committed(self) -> bool:
                return self.outcome.get('line') == 'durable'

            def write_intent(self, payload: Dict[str, Any]) -> None:
                self.rec['intent'] = payload
                engine._restore_rec_write(self.rec)

            def commit(self) -> None:
                engine.commit_transaction(self.txn_id, outcome=self.outcome)
                if self.committed and self.rec.get('cs'):
                    # BKP-L5 r2: drop the old cs rows; on failure the side file
                    # keeps 'cs' and reopen/resolve finishes it.
                    try:
                        if engine._restore_cs_finalize(self.rec, committed=True):
                            self.rec.pop('cs', None)
                            engine._restore_rec_write(self.rec)
                    except Exception as e:  # noqa: BLE001 - past the commit point
                        _LOG.error("restore cs finalize %s: %r", self.rec.get('txn'), e)

            def stamp(self, state: str) -> None:
                self.rec['state'] = state
                try:
                    engine._restore_rec_write(self.rec)
                except Exception as e:  # noqa: BLE001 - best effort (poisoned engine)
                    if state != 'aborted':
                        raise
                    _LOG.error("stamping restore %s aborted: %r", self.rec.get('txn'), e)

            def stamp_aborted(self) -> None:
                if self.rec.get('state') != 'aborted':
                    self.stamp('aborted')

            def persist_failed(self) -> None:
                """Committed but sidecar persist failed: keep the intent, pending replay."""
                self.stamp('committed')
                self.done = True  # finalised as pending: the scope must not clear it
                # The durable 'committed' stamp now decides on reopen: unpin, so the
                # journal can truncate again.
                engine.__dict__.setdefault('_journal_pinned', set()).discard(self.rec['txn'])

            def clear_intent(self) -> None:
                """Committed and persisted: stamp, clear intent + marker, unpin."""
                if self.done:
                    return
                self.stamp('committed')
                self.rec['intent'] = None
                self.done = True
                if self.rec.get('cs'):  # BKP-L5 r2: cs finalize pending: keep the file
                    engine._restore_rec_write(self.rec)
                    engine.__dict__.setdefault('_journal_pinned', set()).discard(
                        self.rec['txn'])
                    return
                # The durable stamp decides from here: unpin first; a failed remove
                # is only a warning (the stamped file is resolved later).
                engine.__dict__.setdefault('_journal_pinned', set()).discard(self.rec['txn'])
                try:
                    engine._restore_rec_delete(self.rec['txn'])
                except Exception as e:  # noqa: BLE001 - past the commit point
                    _LOG.warning("removing committed restore file %s: %r", self.rec['txn'], e)

        @contextlib.contextmanager
        def scope():
            rlock = self.__dict__.setdefault('_restore_lock', threading.RLock())
            with rlock:
                try:
                    yield from body()
                finally:  # restores are serialised by rlock: no other handle is live
                    self.__dict__.get('_restore_handles', {}).clear()

        def body():
            self._check_writable()
            if self._restore_files():
                self._backup_resolve_restores()
                if self._restore_files():
                    raise RuntimeError("an earlier restore is still pending (unknown outcome, "
                                       "extras not registered or persist failing); "
                                       "resolve it before restoring again")
            h = _Handle()
            h.txn_id = self.begin_transaction()
            self.__dict__.setdefault('_restore_handles', {})[h.txn_id] = h
            key = self._jk(h.txn_id)
            h.journal_key = key
            try:
                if getattr(self, '_journal_path', None) is not None:
                    with self._journal_guard:
                        self._journal_write_locked({'txn': h.txn_id, 'restore': 1})
                        self._journal_open.add(h.txn_id)
                self.__dict__.setdefault('_journal_pinned', set()).add(key)
                h.rec = {'v': 2, 'txn': key, 'state': 'open',
                         'created': {t: {'nonce': secrets.token_hex(8), 'status': 'pending'}
                                     for t in sorted(create)},
                         'intent': None}
                self._restore_rec_write(h.rec)
            except BaseException:
                try:
                    self.rollback_transaction(h.txn_id)
                finally:
                    self._restore_rec_delete(key)
                raise
            try:
                for t in sorted(set(tables) | set(create)):
                    self._txn_lock(h.txn_id, t, 'exclusive')
                    if t in create:
                        try:
                            self._restore_create_table(t, create[t],
                                                       h.rec['created'][t]['nonce'],
                                                       meta.get(t))
                        except ValueError as e:
                            if 'already exists' not in str(e):
                                raise
                            # The nonce is fresh, so this is a race with another
                            # session's create_table: never ours, never touched (crash
                            # orphans of earlier restores are the reopen rule's job).
                            del h.rec['created'][t]  # never ours: never dropped
                            self._restore_rec_write(h.rec)
                            raise ValueError(f"Restore target table '{t}' was created "
                                             f"concurrently; restore refused") from e
                        h.rec['created'][t]['status'] = 'created'
                        self._restore_rec_write(h.rec)
                # Re-check under the locks: dropped (or dropped and recreated) since validation.
                # Unfiltered storage view: a bound principal's read guard hides
                # internal (__ui_/__fts_/__vec_) tables from list_tables().
                present = set(self._registry.storage.list_tables())
                gone = sorted(t for t in set(tables) if t not in present
                              or (t in h.rec['created'] and self._table_restore_nonce(t)
                                  != h.rec['created'][t]['nonce']))
                if gone:
                    raise ValueError(f"Restore target tables do not exist: {gone}")
                yield h
                if h.outcome.get('line') is None:
                    h.commit()
                if h.committed:
                    h.clear_intent()
            except BaseException:
                line = h.outcome.get('line')
                if line == 'durable':
                    raise  # committed (e.g. ReplicationError): manager finalised it
                if line == 'unknown':
                    raise  # undo nothing; keep the side file; reopen decides
                h.stamp_aborted()
                rb_ok = True
                if h.txn_id in self._txn_threads():
                    try:
                        self.rollback_transaction(h.txn_id)
                    except TransactionAlreadyCommitted:
                        raise
                    except Exception as e:  # noqa: BLE001 - report the cause
                        rb_ok = False
                        _LOG.error("restore rollback of %s: %r", h.txn_id, e)
                if not rb_ok:
                    # Our X locks may still be held: cleanup would wait on itself.
                    # Leave the side file (stamped aborted) to reopen recovery.
                    raise
                if h.rec.get('intent') is not None:
                    h.rec['intent'] = None
                    try:
                        self._restore_rec_write(h.rec)
                    except Exception as e:  # noqa: BLE001
                        _LOG.error("clearing restore intent %s: %r", key, e)
                try:  # BKP-L5 r2: remove the new cs rows; old ones were never touched
                    cs_ok = self._restore_cs_finalize(h.rec, committed=False)
                except Exception as e:  # noqa: BLE001
                    cs_ok = False
                    _LOG.error("restore cs undo %s: %r", key, e)
                if not cs_ok:
                    raise  # side file stays (stamped aborted) for a later resolve
                if not self._restore_drop_created(h.rec.get('created') or {}):
                    raise  # side file stays (stamped aborted) for a later resolve
                try:
                    self._restore_rec_delete(key)
                except Exception as e:  # noqa: BLE001 - reopen resolves (state aborted)
                    _LOG.error("removing restore file %s: %r", key, e)
                raise
        return scope()

    def _backup_restore_table(self, table_name: str, rows: Iterable[Dict[str, Any]],
                              txn_id: Optional[str] = None) -> bool:
        """Replace ``table_name``'s rows with ``rows`` through the facade.

        BKP2-4b F-2: ``rows`` may be any iterable of row dicts (list, generator
        or chunked source); it is consumed once. BackupManager currently hands
        a full per-table list, because a v3 table is only applied after its
        digest (and, without a txn scope, the whole file's MAC) verified, so
        the restore peak stays O(largest table) by design.

        JSON-encoded values are decoded back by schema type (datetime/date
        from ISO strings, bytes from base64). Runs in the caller's ``txn_id``
        (the restore's single txn), or in its own transaction when None.
        """
        import base64
        from datetime import date, datetime as _dt
        cs_only = self._backup_cs_only(table_name)
        schema = ((self._registry.column_store_engine.get_schema(table_name) or {})
                  if cs_only else self.get_schema(table_name))

        def _decode(col: str, val: Any) -> Any:
            typ = schema.get(col)
            if not isinstance(val, str):
                return val
            if typ is _dt:
                return _dt.fromisoformat(val)
            if typ is date:
                return date.fromisoformat(val)
            if typ in (bytes, bytearray):
                return typ(base64.b64decode(val))
            return val

        decoded = [{k: _decode(k, v) for k, v in row.items()} for row in rows]
        if cs_only:
            # BKP-L5 r2: a cs_create_table table has no txn undo. The new rows
            # go in at freshly reserved ids [lo, hi) as ONE delta.log 'put'
            # record (validated first, atomic), after [lo, hi) is recorded in
            # the restore side file. The old rows (ids < lo) stay until the
            # outcome is known: commit deletes ids < lo, abort deletes [lo, hi)
            # (``_restore_cs_finalize``; live and on reopen, idempotent). So a
            # crash anywhere leaves the old rows or the new ones, never empty.
            cs = self._registry.column_store_engine
            h = self.__dict__.get('_restore_handles', {}).get(txn_id)
            if h is None:
                raise RuntimeError("column-store restore needs the restore scope")
            if (h.rec.get('cs') or {}).get(table_name):
                raise ValueError(f"table '{table_name}' restored twice in one restore")
            # BKP-L5-F1: record the old ids (under our X lock) as ranges; the
            # commit deletes exactly those, not "every id < lo".
            old_ranges: List[List[int]] = []
            for i in cs.row_ids_for(table_name):
                if old_ranges and old_ranges[-1][1] == i:
                    old_ranges[-1][1] = i + 1
                else:
                    old_ranges.append([i, i + 1])
            ids = cs.reserve_row_ids(table_name, len(decoded))
            lo = ids[0] if ids else cs.reserve_row_ids(table_name, 1)[0]
            h.rec.setdefault('cs', {})[table_name] = {'lo': lo, 'hi': lo + len(decoded),
                                                      'old': old_ranges}
            self._restore_rec_write(h.rec)
            if decoded:
                cs.restore_rows(table_name, list(zip(ids, decoded)), sync=True)
            return True
        if txn_id is not None:
            with self._internal_dml():  # a backup may hold __fts_docs / __vec_docs
                self.delete(table_name, None, txn_id=txn_id)
                for row in decoded:
                    self.insert(table_name, row, txn_id=txn_id)
            return True
        tx = self.begin_transaction()
        try:
            with self._internal_dml():  # a backup may hold __fts_docs / __vec_docs
                self.delete(table_name, None, txn_id=tx)
                for row in decoded:
                    self.insert(table_name, row, txn_id=tx)
            self.commit_transaction(tx)
        except Exception:
            self.rollback_transaction(tx)
            raise
        return True

    def backup_create(self, tables: Optional[List[str]] = None,
                      path: Optional[str] = None) -> Dict[str, Any]:
        """Create a full JSON backup.

        Args:
            tables: Tables to include (None = all).
            path: File name/path inside the backup directory (None = generated).

        Returns:
            Dict with backup_id, path, tables, checksum and size_bytes.

        Raises:
            ValueError: if ``path`` resolves outside the backup directory.
            RuntimeError: if admin is not enabled.
        """
        self._sec_require_admin('backup_create')
        for t in tables or ():  # naming an internal table: as missing (full backups include it)
            if self._hidden(t):
                raise KeyError(f"Unknown table: {t}")
        # BKP-L4: hold the DDL lock across list + read so the backup is a
        # consistent snapshot of the table set. Deadlock-free: drop/restore take
        # table X then _ddl_lock; the backup takes only _ddl_lock (its storage
        # reads take no table lock), so no X <-> ddl cycle can form.
        with self._trusted(), self._ddl_lock():
            info = self._backup_manager().create_backup(tables=tables, path=path)
        return self._backup_info_dict(info)

    def backup_create_incremental(self, base_backup_id: str,
                                  tables: Optional[List[str]] = None) -> Dict[str, Any]:
        """Create an incremental backup against ``base_backup_id`` (AUD14-6-ENG).

        The base chain is HMAC-verified; drops since the base are recorded as
        tombstones and replayed (via ``drop_table``) after a chain restore commits.

        Args:
            base_backup_id: Full or incremental backup to diff against.
            tables: Tables to include (None = all).

        Returns:
            Dict like ``backup_create``.

        Raises:
            PermissionError: bound non-admin. KeyError: hidden/internal table named.
            ValueError: unknown or tampered base.
        """
        self._sec_require_admin('backup_create_incremental')
        for t in tables or ():
            if self._hidden(t):
                raise KeyError(f"Unknown table: {t}")
        # BKP-L4 (incremental): same list + read snapshot under _ddl_lock.
        with self._trusted(), self._ddl_lock():
            info = self._backup_manager().create_incremental_backup(
                base_backup_id, tables=tables)
        return self._backup_info_dict(info)

    def backup_pending_drops(self, discard_unresolved: bool = False) -> Dict[str, Any]:
        """Admin: finish tombstone drops left by committed chain restores.

        Resolves prepared drop intents from the recovered txn journal, drops
        committed ones, and optionally discards the still-unresolved ones.

        Args:
            discard_unresolved: forget unresolved (unknown-outcome) intents
                without dropping anything.

        Returns:
            ``{'dropped', 'pending', 'unresolved', 'discarded', 'error'}``;
            a dropper failure keeps the intent and is reported in ``error``.
        """
        self._sec_require_admin('backup_pending_drops')
        mgr = self._backup_manager()
        out: Dict[str, Any] = {'dropped': [], 'discarded': [], 'error': None}
        with self._trusted():
            try:
                out['dropped'] = mgr.complete_pending_drops()
            except Exception as e:  # noqa: BLE001 - PendingDropsError: intent kept
                # AUD14-6-ENG: never echo dropper text (paths, names) to callers.
                _LOG.error("backup_pending_drops: %s", type(e).__name__)
                out['error'] = (f"{type(e).__name__}: pending tombstone drops could "
                                "not be completed; the intent is kept")
            if discard_unresolved:
                out['discarded'] = mgr.discard_unresolved_drops()
            out['pending'] = mgr.pending_drops()
            out['unresolved'] = mgr.unresolved_drops()
        return out

    def backup_restore(self, backup_id: str,
                       tables: Optional[List[str]] = None,
                       force: bool = False) -> bool:
        """Restore a backup, replacing the rows of each restored table.

        Args:
            backup_id: Id returned by ``backup_create``.
            tables: Restrict restore to these tables (None = all in backup).
            force: BKP2-SCHEMA: restore an existing table's rows even when the
                backup's column options or constraints differ (the live schema
                is kept). Without it such a restore is refused.

        Returns:
            True on success. BKP2-E2E-F1: a restore that committed but whose
            sidecar persist failed still returns True (it is committed; the
            intent is re-applied on reopen / before the next restore); the
            failed extras are listed in ``self.backup_restore_errors``
            (``[{'extra': name, 'error': ...}]``, ``[]`` when all persisted),
            reset by every ``backup_restore`` / ``backup_restore_incremental``.

        Raises:
            ValueError: unknown backup, checksum mismatch, or path escape.
        """
        self._sec_require_admin('backup_restore')
        for t in tables or ():  # naming an internal table: as missing (full backups include it)
            if self._hidden(t):
                raise KeyError(f"Unknown table: {t}")
        self.backup_restore_errors = []
        mgr = self._backup_manager()
        with self._trusted():
            ok = mgr.restore_backup(backup_id, target_tables=tables, force=bool(force))
        self.backup_restore_errors = mgr.last_restore_persist_failures()
        if self.backup_restore_errors:
            _LOG.warning("backup_restore %s: sidecar persist failed for %s",
                         backup_id, [e['extra'] for e in self.backup_restore_errors])
        return ok

    def backup_restore_resolve(self, force: bool = False,
                               confirm: bool = False) -> Dict[str, Any]:
        """Resolve restore side files (``<data_dir>/restore_*.json``) left pending.

        A pending record (crash with an unknown outcome, an extra not registered,
        a failing sidecar persist, a failed cleanup) refuses every later
        ``backup_restore``. This is the escape:

        - ``force=False``: re-run resolution (re-apply a committed restore's
          extras, finish an aborted one's cleanup).
        - ``force=True``: discard every pending record: drop only tables whose
          ``restore_nonce`` matches the record and that are empty, then delete
          the file. A committed restore's un-persisted extras are NOT re-applied
          (restore the backup again if they are wanted). Refused while the
          record's own transaction is still open in this process (close and
          reopen first). Requires ``confirm=True`` (BKP-L3): a record whose
          outcome is unknown may belong to a restore that actually committed,
          and force then drops its empty created tables. Without it (or with
          any value other than ``True``) a ``ValueError`` is raised before any
          side effect.

        Admin only; both modes are audited.

        Returns:
            ``{'status': <resolution status or None>, 'pending': [keys],
            'discarded': [keys]}``.
        """
        self._sec_require_admin('backup_restore_resolve')
        if force and confirm is not True:
            raise ValueError("backup_restore_resolve(force=True) requires confirm=True")
        import json
        p = _SEC_CURRENT.get()
        discarded: List[str] = []
        with self.__dict__.setdefault('_restore_lock', threading.RLock()):
            with self._trusted():
                status = self._backup_resolve_restores()
                if force:
                    for path in self._restore_files():
                        try:
                            with open(path) as f:
                                rec = json.load(f)
                            key = rec['txn']
                        except (OSError, ValueError, KeyError, TypeError):
                            import os
                            os.remove(path)
                            discarded.append(os.path.basename(path))
                            continue
                        txn = key.split('/', 1)[-1]
                        if key.startswith(self._journal_run + '/') \
                                and txn in self._txn_threads():
                            raise RuntimeError(f"restore {key}: its transaction is still "
                                               f"open; close and reopen before forcing")
                        if rec.get('state') != 'committed':
                            self._restore_drop_created(rec.get('created') or {})
                        self._restore_rec_delete(key)
                        discarded.append(key)
            pending = []
            for path in self._restore_files():
                try:
                    with open(path) as f:
                        pending.append(json.load(f)['txn'])
                except (OSError, ValueError, KeyError, TypeError):
                    pending.append(path)
        aud = self.__dict__.get('_sec_audit')
        if aud is not None:
            from services.data_plane.optional.security.audit_log import AuditAction
            try:
                aud.log_admin_action(AuditAction.CONFIG_CHANGED,
                                     p.user if p is not None else 'system',
                                     'backup_restore_resolve', force=bool(force),
                                     status=str(status), discarded=list(discarded),
                                     pending=list(pending))
            except Exception as exc:  # noqa: BLE001 - audit must not undo the change
                _LOG.warning("restore-resolve audit failed: %s", exc)
        return {'status': status, 'pending': pending, 'discarded': discarded}

    def backup_list(self) -> List[Dict[str, Any]]:
        """List known backups, newest first (admin only, BKP2-5a)."""
        self._sec_require_admin('backup_list')
        with self._trusted():
            return [self._backup_info_dict(b)
                    for b in self._backup_manager().list_backups()]

    def backup_verify(self, backup_id: str) -> bool:
        """Verify a backup's checksum. Returns False for unknown/invalid backups."""
        self._sec_require_admin('backup_verify')
        with self._trusted():
            return self._backup_manager().verify_backup(backup_id)

    def backup_rotate_key(self, include_legacy: bool = False,
                          confirm: bool = False) -> Dict[str, Any]:
        """Rotate the backup HMAC key and re-sign verifiable backups (admin
        only, BKP2-3). ``include_legacy=True`` (needs ``confirm=True``) also
        re-signs legacy sha256 backups that check out.

        Returns:
            ``{'rotated', 'resigned': [ids], 'unverifiable': [ids]}``.
        """
        self._sec_require_admin('backup_rotate_key')
        with self._trusted():
            mgr = self._backup_manager()
            res = mgr.rotate_key(include_legacy=include_legacy, confirm=confirm)
        self._backup_key_audit('backup_key_rotated',
                               {'resigned': len(res['resigned']),
                                'unverifiable': len(res['unverifiable']),
                                'include_legacy': bool(include_legacy)})
        return res

    def backup_key_status(self) -> Dict[str, Any]:
        """Backup key state (admin only, BKP2-3): ``key_present``,
        ``key_regenerated``, ``prev_exists``, ``next_exists``,
        ``unverifiable`` ids. Never key bytes or paths."""
        self._sec_require_admin('backup_key_status')
        with self._trusted():
            st = self._backup_manager().key_status()
        return {k: st[k] for k in ('key_present', 'key_regenerated', 'prev_exists',
                                   'next_exists', 'untrusted_key_files', 'unverifiable')}

    def backup_export(self, backup_id: str, export_path: str) -> bool:
        """Export a verified backup to ``export_path`` (admin only, BKP2-5b).

        The path is confined to the backup directory by the manager
        (AUD14-3/5): links, escapes and existing destinations are refused.

        Returns:
            True if exported, False if the backup id is unknown.

        Raises:
            ValueError: path escape, destination exists, or failed verification.
        """
        self._sec_require_admin('backup_export')
        with self._trusted():
            return self._backup_manager().export_backup(backup_id, export_path)

    def backup_import(self, import_path: str) -> Optional[Dict[str, Any]]:
        """Import a backup file from inside the backup directory (admin only, BKP2-5b).

        Returns:
            The imported backup's info dict (as ``backup_list`` returns), or None.

        Raises:
            ValueError: path escape, bad file, checksum failure, or id collision.
        """
        self._sec_require_admin('backup_import')
        with self._trusted():
            info = self._backup_manager().import_backup(import_path)
            return self._backup_info_dict(info) if info is not None else None

    def backup_cleanup(self, keep_count: int = 5,
                       keep_days: Optional[int] = None) -> int:
        """Delete old backups, keeping the newest ``keep_count`` (admin only, BKP2-5b).

        Args:
            keep_count: Number of most recent backups to keep (>= 0).
            keep_days: Also keep backups newer than this many days.

        Returns:
            Number of backups deleted.
        """
        self._sec_require_admin('backup_cleanup')
        if isinstance(keep_count, bool) or not isinstance(keep_count, int) or keep_count < 0:
            raise ValueError("keep_count must be a non-negative int")
        if keep_days is not None and (isinstance(keep_days, bool)
                                      or not isinstance(keep_days, int) or keep_days < 0):
            raise ValueError("keep_days must be a non-negative int or None")
        with self._trusted():
            return self._backup_manager().cleanup_old_backups(keep_count=keep_count,
                                                              keep_days=keep_days)

    def backup_chain(self, backup_id: str) -> List[Dict[str, Any]]:
        """Backups from the full base to ``backup_id``, in order (admin only, BKP2-5b)."""
        self._sec_require_admin('backup_chain')
        with self._trusted():
            return [self._backup_info_dict(b)
                    for b in self._backup_manager().get_backup_chain(backup_id)]

    def backup_restore_incremental(self, backup_id: str) -> bool:
        """Restore an incremental backup chain (admin only, BKP2-5b).

        Goes through the same path as ``backup_restore`` (the manager folds
        the verified chain and restores it in one BKP-ATOMIC
        ``_backup_txn_scope`` transaction with extras persistence).

        Returns:
            True on success.
        """
        self._sec_require_admin('backup_restore_incremental')
        self.backup_restore_errors = []
        mgr = self._backup_manager()
        with self._trusted():
            ok = mgr.restore_incremental(backup_id)
        self.backup_restore_errors = mgr.last_restore_persist_failures()
        return ok

    def backup_delete(self, backup_id: str) -> bool:
        """Delete a backup and its file.

        Returns:
            True if deleted, False if the backup id is unknown.

        Raises:
            ValueError: if the recorded path lies outside the backup directory
                (the file is left untouched).
        """
        self._sec_require_admin('backup_delete')
        return self._backup_manager().delete_backup(backup_id)

    @staticmethod
    def _backup_info_dict(info: Any) -> Dict[str, Any]:
        """Convert a BackupInfo into a plain dict."""
        return {
            'backup_id': info.backup_id,
            'type': info.backup_type.name,
            'status': info.status.name,
            'path': info.path,
            'tables': list(info.tables),
            'checksum': info.checksum,
            'size_bytes': info.size_bytes,
            'started_at': info.started_at,
        }

    # -------------------------------------------------------------------------
    # Phase 21: Administration — Users, Roles, Backup, Monitoring
    # -------------------------------------------------------------------------

    @staticmethod
    def _admin_actor() -> Optional[str]:
        """AUD14-7-ENG: the actor for user/role/ACL service mutators.

        The bound principal's user name (checked by the service against the
        live account, so an ad-hoc principal whose name is not an active
        admin account is refused on every mutator alike), or None for the
        trusted embedded caller (no principal bound). A bound principal
        named like the reserved SYSTEM_GRANTOR is refused outright.
        """
        from services.data_plane.optional.admin.users import is_reserved_username
        p = _SEC_CURRENT.get()
        if p is None:
            return None
        if not isinstance(p.user, str) or is_reserved_username(p.user):
            raise PermissionError("admin change refused: the bound principal "
                                  "may not act as the reserved system grantor")
        return p.user

    @classmethod
    def _admin_role_actor(cls) -> str:
        """Actor for UserManager.add_role/remove_role (which need a string)."""
        from services.data_plane.optional.admin.users import SYSTEM_GRANTOR
        actor = cls._admin_actor()
        return SYSTEM_GRANTOR if actor is None else actor

    def ensure_service_account(self, username: str = 'gateway') -> bool:
        """AUD14-7-ENG: make sure the admin service account ``username`` exists.

        Created once (actor SYSTEM_GRANTOR) as an active, admin-role user with
        a random password that is discarded, so it has no usable login. An
        existing account is left untouched (password, roles, active flag),
        so an operator who deactivated or demoted it keeps it that way.
        Trusted (no principal bound) or bound admin callers only.

        Returns:
            True if the account exists afterwards, False when admin is not
            enabled or the engine is read-only and the account is missing.
        """
        import secrets
        from services.data_plane.optional.admin.users import SYSTEM_GRANTOR
        um = self._registry.user_manager
        if not um:
            return False
        if _SEC_CURRENT.get() is not None:
            self._sec_require_admin('ensure_service_account')
        if um.get_user(username) is not None:
            return True
        if self.__dict__.get('_read_only'):
            return False
        try:
            um.create_user(username, secrets.token_urlsafe(48), roles=['admin'],
                           actor=SYSTEM_GRANTOR, service_account=True)
        except ValueError:
            return um.get_user(username) is not None  # lost a creation race
        rm = self._registry.role_manager
        if rm is not None and rm.get_role('admin') is not None:
            try:
                rm.grant_role('admin', username, actor=SYSTEM_GRANTOR)
            except PermissionError:
                pass  # membership on the user side is what admin checks use
        self._admin_save()
        return True

    def service_account_principal(self, username: str = 'gateway') -> Any:
        """AUD14-7-ENG: Principal for a service account, from its live account.

        Roles come from the account at call time (plus ``superuser`` for a
        superuser), so deactivating, demoting or dropping the account takes
        effect on the next request: a missing or inactive account yields a
        principal with no roles (fail closed). Returns None when admin is
        not enabled (no accounts exist to resolve against).
        """
        from services.data_plane.optional.security.context import Principal
        um = self._registry.user_manager
        if not um:
            return None
        u = um.get_user(username)
        if u is None or not u.is_active:
            return Principal(username, frozenset())
        roles = set(u.roles)
        if u.is_superuser:
            roles.add('superuser')
        return Principal(username, frozenset(roles))

    # -- UI2-8b: agent identities (agents.json sidecar) --------------------
    #: Roles an agent principal never carries (it is narrowed below its owner).
    _AGENT_STRIP_ROLES = frozenset({'admin', 'superuser', 'dba', 'security_admin'})
    _AGENT_DW_FIELDS = frozenset({'enabled', 'claim_tables', 'kv_prefixes'})
    _AGENT_MAX = 10000

    def _agent_now(self) -> float:
        import time as _t
        clk = self.__dict__.get('_agent_clock') or _t.time
        return float(clk())

    def _agent_store(self) -> Dict[str, Dict[str, Any]]:
        """Lazily loaded {agent_id: record}; durable only when acl.json is."""
        st = self.__dict__.get('_agents')
        if st is not None:
            return st
        import json, os, threading
        self.__dict__.setdefault('_agents_lock', threading.RLock())
        path = None
        if self.__dict__.get('_admin_path'):
            path = os.path.join(os.path.dirname(self._admin_path), 'agents.json')
        self._agents_path = path
        st = {}
        if path and os.path.exists(path):
            try:
                with open(path, 'r', encoding='utf-8') as f:
                    doc = json.load(f)
                recs = doc['agents'] if isinstance(doc, dict) else None
                if not isinstance(recs, list):
                    raise ValueError("agents.json: no agent list")
                for r in recs:
                    if not (isinstance(r, dict) and isinstance(r.get('agent_id'), str)
                            and isinstance(r.get('token_digest'), str)):
                        raise ValueError("agents.json: bad record")
                    st[r['agent_id']] = r
            except (OSError, ValueError, KeyError, TypeError) as exc:
                bad = f"{path}.corrupt-{int(self._agent_now())}"
                _LOG.warning("agents.json unreadable (%s); moved to %s", exc, bad)
                try:
                    os.replace(path, bad)
                except OSError:
                    pass
                st = {}
        self._agents = st
        return st

    def _agent_save(self) -> None:
        """Atomic tmp (created 0600) + fsync + rename + dir fsync."""
        path = self.__dict__.get('_agents_path')
        if not path:
            return
        import json, os, uuid
        data = json.dumps({'version': 1, 'agents': list(self._agents.values())},
                          sort_keys=True).encode('utf-8')
        tmp = f"{path}.{uuid.uuid4().hex}.tmp"
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL
                     | getattr(os, 'O_NOFOLLOW', 0), 0o600)
        try:
            os.fchmod(fd, 0o600)
            os.write(fd, data)
            os.fsync(fd)
        finally:
            os.close(fd)
        os.replace(tmp, path)
        try:
            dfd = os.open(os.path.dirname(os.path.abspath(path)),
                          os.O_RDONLY | getattr(os, 'O_DIRECTORY', 0))
            try:
                os.fsync(dfd)
            finally:
                os.close(dfd)
        except OSError:
            pass

    @staticmethod
    def _agent_digest(token: str) -> str:
        import hashlib
        return hashlib.sha256(token.encode('utf-8')).hexdigest()

    @staticmethod
    def _agent_public(r: Dict[str, Any]) -> Dict[str, Any]:
        import copy
        return {k: copy.deepcopy(v) for k, v in r.items() if k != 'token_digest'}

    def _agent_caller(self) -> Tuple[Optional[str], bool]:
        """(bound user or None, is_admin). No principal bound = trusted admin."""
        p = _SEC_CURRENT.get()
        if p is None:
            return None, True
        g = self._sec_gate
        adm = bool({'admin', 'superuser'} & set(p.roles)) or (
            g is not None and g.bypasses(p))
        return p.user, adm

    def _agent_check_manage(self, rec: Optional[Dict[str, Any]], what: str) -> Dict[str, Any]:
        user, adm = self._agent_caller()
        if rec is None or (not adm and rec.get('owner') != user):
            if rec is not None and not adm:
                raise PermissionError(f"{what}: not the agent's owner or an admin")
            raise ValueError(f"{what}: unknown agent")
        return rec

    def _agent_validate_scope(self, scope: Any) -> Dict[str, Any]:
        """ui_agent.validate_scope plus the ``direct_write`` flag (default off)."""
        from ui_agent import AgentPolicyError, validate_scope, _ident_ok
        if not isinstance(scope, dict):
            raise AgentPolicyError("invalid_scope", "scope must be an object")
        rest = {k: v for k, v in scope.items() if k != 'direct_write'}
        out = validate_scope(rest)
        dw = scope.get('direct_write', {'enabled': False})
        if not isinstance(dw, dict) or set(dw) - self._AGENT_DW_FIELDS:
            raise AgentPolicyError("invalid_scope", "direct_write: unknown field or not an object")
        en = dw.get('enabled', False)
        if not isinstance(en, bool):
            raise AgentPolicyError("invalid_scope", "direct_write.enabled must be a boolean")
        tabs, prefs = dw.get('claim_tables', []), dw.get('kv_prefixes', [])
        if not isinstance(tabs, list) or len(tabs) > 64 or not all(
                _ident_ok(t) and not t.startswith('__') for t in tabs):
            raise AgentPolicyError("invalid_scope", "direct_write.claim_tables invalid")
        if not isinstance(prefs, list) or len(prefs) > 64 or not all(
                isinstance(x, str) and 0 < len(x) <= 128 and not x.startswith('__')
                for x in prefs):
            raise AgentPolicyError("invalid_scope", "direct_write.kv_prefixes invalid")
        out['direct_write'] = {'enabled': en, 'claim_tables': list(dict.fromkeys(tabs)),
                               'kv_prefixes': list(dict.fromkeys(prefs))}
        return out

    def _agent_audit(self, op: str, agent_id: str) -> None:
        aud = self.__dict__.get('_sec_audit')
        if aud is None:
            return
        from services.data_plane.optional.security.audit_log import AuditAction
        user, _ = self._agent_caller()
        try:
            aud.log_admin_action(AuditAction.CONFIG_CHANGED, user or 'system',
                                 f"agent:{agent_id}", op=op)
        except Exception as exc:  # noqa: BLE001 - audit must not undo a durable change
            _LOG.warning("agent audit failed: %s", exc)

    def agent_create(self, owner: str, scope: Dict[str, Any],
                     guardrails: Optional[Dict[str, Any]] = None, ttl_days: int = 30,
                     name: Optional[str] = None, user: Optional[str] = None) -> Dict[str, Any]:
        """UI2-8b: create an agent bound to ``owner``; returns the record plus
        ``token`` (shown once; only its sha256 digest is stored).

        Admin may create for any owner, a bound non-admin only for themself.
        ``user`` (default: the owner) is the identity the agent acts as; it
        must be an existing non-admin user. ttl 1..90 days.

        Raises:
            PermissionError: a non-admin creating for someone else.
            ValueError: unknown/disabled owner, admin target user, bad ttl.
            ui_agent.AgentPolicyError: invalid scope or guardrails.
        """
        import secrets, uuid
        from ui_agent import validate_guardrails
        um = self._user_mgr()
        caller, adm = self._agent_caller()
        if not adm and owner != caller:
            raise PermissionError("agent_create: a non-admin may create agents for itself only")
        if isinstance(ttl_days, bool) or not isinstance(ttl_days, int) or not 1 <= ttl_days <= 90:
            raise ValueError("agent_create: ttl_days must be an integer in 1..90")
        o = um.get_user(owner) if isinstance(owner, str) else None
        if o is None or not o.is_active or o.attributes.get('type') == 'agent':
            raise ValueError("agent_create: owner must be an existing active non-agent user")
        target = owner if user is None else user
        if target != owner:
            t = um.get_user(target) if isinstance(target, str) else None
            if t is None or t.is_superuser or {'admin', 'superuser'} & set(t.roles):
                raise ValueError("agent_create: agent user must be an existing non-admin user")
        if name is not None and (not isinstance(name, str) or len(name) > 128):
            raise ValueError("agent_create: name must be a string of <= 128 chars")
        sc = self._agent_validate_scope(scope)
        gr = validate_guardrails(guardrails)
        token = secrets.token_urlsafe(32)
        now = self._agent_now()
        rec = {'agent_id': uuid.uuid4().hex, 'name': name, 'owner': owner, 'user': target,
               'created': now, 'expires_at': now + ttl_days * 86400.0, 'ttl_days': ttl_days,
               'revoked_at': None, 'token_digest': self._agent_digest(token),
               'token_prefix': token[:6], 'scope': sc, 'guardrails': gr}
        st = self._agent_store()
        with self._agents_lock:
            if len(st) >= self._AGENT_MAX:
                raise ValueError("agent_create: agent cap reached")
            st[rec['agent_id']] = rec
            try:
                self._agent_save()
            except Exception:
                st.pop(rec['agent_id'], None)
                raise
        self._agent_audit('agent_create', rec['agent_id'])
        out = self._agent_public(rec)
        out['token'] = token
        return out

    def _agent_mutate(self, agent_id: str, what: str, fn: Any) -> Dict[str, Any]:
        import copy
        st = self._agent_store()
        with self._agents_lock:
            rec = self._agent_check_manage(st.get(agent_id) if isinstance(agent_id, str)
                                           else None, what)
            old = copy.deepcopy(rec)
            fn(rec)
            try:
                self._agent_save()
            except Exception:
                st[agent_id] = old
                raise
        self._agent_audit(what, agent_id)
        return rec

    def agent_rotate(self, agent_id: str) -> Dict[str, Any]:
        """Issue a new token (old one invalid at once); returns record + ``token``."""
        import secrets
        token = secrets.token_urlsafe(32)

        def ch(r: Dict[str, Any]) -> None:
            if r.get('revoked_at') is not None:
                raise ValueError("agent_rotate: agent is revoked")
            now = self._agent_now()
            r['token_digest'] = self._agent_digest(token)
            r['token_prefix'] = token[:6]
            r['expires_at'] = now + float(r.get('ttl_days', 30)) * 86400.0
        out = self._agent_public(self._agent_mutate(agent_id, 'agent_rotate', ch))
        out['token'] = token
        return out

    def agent_revoke(self, agent_id: str) -> bool:
        """Revoke an agent immediately (idempotent). Returns True."""
        def ch(r: Dict[str, Any]) -> None:
            if r.get('revoked_at') is None:
                r['revoked_at'] = self._agent_now()
        self._agent_mutate(agent_id, 'agent_revoke', ch)
        return True

    def agent_update_scope(self, agent_id: str, scope: Dict[str, Any],
                           guardrails: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        """Replace an agent's scope (and guardrails when given), fail closed."""
        from ui_agent import validate_guardrails
        sc = self._agent_validate_scope(scope)
        gr = None if guardrails is None else validate_guardrails(guardrails)

        def ch(r: Dict[str, Any]) -> None:
            r['scope'] = sc
            if gr is not None:
                r['guardrails'] = gr
        return self._agent_public(self._agent_mutate(agent_id, 'agent_update_scope', ch))

    def agent_list(self) -> List[Dict[str, Any]]:
        """Agents visible to the caller (admin: all; else own), no digests."""
        user, adm = self._agent_caller()
        st = self._agent_store()
        with self._agents_lock:
            return [self._agent_public(r) for r in sorted(st.values(), key=lambda r: r['created'])
                    if adm or r.get('owner') == user]

    def agent_get(self, agent_id: str) -> Optional[Dict[str, Any]]:
        """One agent (no digest) or None; another owner's agent looks missing."""
        user, adm = self._agent_caller()
        st = self._agent_store()
        with self._agents_lock:
            r = st.get(agent_id) if isinstance(agent_id, str) else None
            if r is None or not (adm or r.get('owner') == user):
                return None
            return self._agent_public(r)

    def agent_authenticate(self, token: Any) -> Optional[Dict[str, Any]]:
        """Resolve an agent token to {agent_id, owner, user, scope, guardrails,
        principal} or None (unknown, revoked, expired, owner/user disabled).

        Every stored digest is compared with ``hmac.compare_digest`` (no early
        exit), so the work does not depend on whether or where a match is.
        """
        import hmac
        from services.data_plane.optional.security.context import Principal
        if not isinstance(token, str) or not 0 < len(token) <= 256:
            token = '\x00invalid'
        dig = self._agent_digest(token)
        st = self._agent_store()
        hit = decoy = None
        with self._agents_lock:
            for r in list(st.values()):
                decoy = r
                if hmac.compare_digest(r['token_digest'], dig) and hit is None:
                    hit = r
        um = self._registry.user_manager
        if um is None:
            return None
        # A miss does the same remaining work on a decoy record (equal timing).
        rec = hit if hit is not None else {
            'scope': {}, 'guardrails': {}, **(decoy or {}), 'agent_id': '0' * 32,
            'owner': '\x00', 'user': '\x00', 'revoked_at': None, 'expires_at': 0.0}
        o, u = um.get_user(rec['owner']), um.get_user(rec['user'])
        out = self._agent_public(rec)
        ok = (hit is not None and rec.get('revoked_at') is None
              and self._agent_now() < rec['expires_at']
              and o is not None and o.is_active and u is not None and u.is_active)
        roles = set(u.roles) if u is not None else set()
        prin = Principal(rec['user'], frozenset(roles - self._AGENT_STRIP_ROLES),
                         {'agent_id': rec['agent_id'], 'agent_owner': rec['owner']})
        if not ok:
            return None
        out['principal'] = prin
        return out

    def user_create(self, username: str, password: str,
                    roles: Optional[List[str]] = None) -> bool:
        """Create a database user. Returns True on success.

        Raises:
            PermissionError: a bound principal that is not a live admin.
        """
        if not self._registry.user_manager:
            raise RuntimeError("Admin not enabled. Pass enable_admin=True.")
        actor = self._admin_actor()
        kw = {} if actor is None else {'actor': actor}
        return self._admin_saved(self._registry.user_manager.create_user(
            username, password, roles=roles or [], **kw))

    def user_drop(self, username: str) -> bool:
        """Drop a database user (the last active admin cannot be dropped)."""
        if not self._registry.user_manager:
            raise RuntimeError("Admin not enabled.")
        actor = self._admin_actor()
        ac = self._registry.access_control
        if ac is not None:  # AUD14-10-ENG2: cascade grants made by the user
            return self._admin_saved(ac.drop_user(username, actor=actor))
        return self._admin_saved(self._registry.user_manager.drop_user(
            username, actor=actor))

    def user_authenticate(self, username: str, password: str,
                          source: Optional[str] = None) -> bool:
        """Authenticate a user by username and password.

        Args:
            source: Client identifier (e.g. remote IP). Failures are then
                counted per (user, source) plus a per-user aggregate, so a
                remote client cannot lock out other clients (AUD14-8-ENG).
        """
        if not self._registry.user_manager:
            raise RuntimeError("Admin not enabled.")
        if source is not None and not isinstance(source, str):
            source = str(source)
        return self._registry.user_manager.authenticate(username, password,
                                                        source=source)

    def role_create(self, role_name: str,
                    permissions: Optional[List[str]] = None) -> bool:
        """Create a named role."""
        if not self._registry.role_manager:
            raise RuntimeError("Admin not enabled.")
        return self._admin_saved(self._registry.role_manager.create_role(
            role_name, actor=self._admin_actor()))

    def role_drop(self, role_name: str) -> bool:
        """Drop a named role."""
        if not self._registry.role_manager:
            raise RuntimeError("Admin not enabled.")
        actor = self._admin_actor()
        rm = self._registry.role_manager
        um = self._registry.user_manager
        ac = self._registry.access_control
        if rm.get_role(role_name) is None:
            return self._admin_saved(rm.drop_role(role_name, actor=actor))
        role_actor = self._admin_role_actor()
        if getattr(rm.get_role(role_name), 'is_system', False):
            # Refuse BEFORE any cascade step (atomic: nothing changes).
            raise ValueError(f"Cannot drop system role '{role_name}'")

        def change() -> bool:
            # AUD14-10-ENG2 round 2: members lose the role, grants made TO
            # the role go (a re-created role starts empty), child roles lose
            # it as a parent (no silent re-inheritance), then the role.
            for r in list(rm.list_roles()):
                rname = getattr(r, 'name', r)
                rec = rm.get_role(rname)
                if rec is not None and role_name in rec.parent_roles:
                    rm.remove_parent_role(rname, role_name, actor=actor)
            if um is not None:
                for u in list(um.list_users()):
                    name = getattr(u, 'username', u)
                    rec = um.get_user(name)
                    if rec is not None and role_name in rec.roles:
                        um.remove_role(name, role_name, role_actor)
            if ac is not None:
                ac.revoke_all(role_name, actor=actor, grantee_type='role')
            return rm.drop_role(role_name, actor=actor)

        def run() -> bool:
            return (ac.cascade_principal_change(change) if ac is not None
                    else change())
        ok = self._role_drop_atomic(run, rm, um, ac)
        return self._admin_saved(ok)

    @staticmethod
    def _role_drop_atomic(run: "Callable[[], Any]", rm: Any, um: Any,
                          ac: Any) -> Any:
        """AUD14-10-ENG2-F1: run ``role_drop``'s change all-or-nothing.

        Holds the access-control, role and user locks (same order as
        ``cascade_principal_change``), snapshots roles, users and grants,
        and restores them in place if any step raises; versions are bumped
        on restore so ACL caches never serve the half-applied state.
        """
        import contextlib
        import copy
        with contextlib.ExitStack() as stack:
            for svc in (ac, rm, um):
                if svc is not None:
                    stack.enter_context(svc._lock)
            snaps = [(svc, attr, copy.deepcopy(getattr(svc, attr)))
                     for svc, attr in ((rm, '_roles'), (um, '_users'),
                                       (ac, '_permissions'))
                     if svc is not None]
            try:
                return run()
            except BaseException:
                for svc, attr, snap in snaps:
                    live = getattr(svc, attr)
                    live.clear()
                    live.update(snap)
                    svc._version.bump()
                if ac is not None:
                    ac._governed_cache = None
                raise

    _USER_ALTER_FIELDS = frozenset({'is_active', 'is_superuser', 'attributes'})

    @staticmethod
    def _user_info_dict(u: Any) -> Dict[str, Any]:
        """Public view of a User (never includes the password hash)."""
        return {'username': u.username, 'is_active': u.is_active,
                'is_superuser': u.is_superuser, 'roles': sorted(u.roles),
                'attributes': dict(u.attributes),
                'must_change_password': u.must_change_password,
                'created_at': u.created_at.isoformat() if u.created_at else None,
                'last_login': u.last_login.isoformat() if u.last_login else None}

    def _user_mgr(self) -> Any:
        if not self._registry.user_manager:
            raise RuntimeError("Admin not enabled. Pass enable_admin=True.")
        return self._registry.user_manager

    def _role_mgr(self) -> Any:
        if not self._registry.role_manager:
            raise RuntimeError("Admin not enabled. Pass enable_admin=True.")
        return self._registry.role_manager

    def user_list(self) -> List[Dict[str, Any]]:
        """List users (no password hashes), sorted by username."""
        return [self._user_info_dict(u) for u in
                sorted(self._user_mgr().list_users(), key=lambda u: u.username)]

    def user_get(self, username: str) -> Optional[Dict[str, Any]]:
        """Return one user (no password hash) or None."""
        u = self._user_mgr().get_user(username)
        return None if u is None else self._user_info_dict(u)

    def user_change_password(self, username: str, old_password: str,
                             new_password: str) -> bool:
        """Change a password; the current password is always verified.

        Returns:
            True on success, False for an unknown user or a wrong old password.

        Raises:
            ValueError: new password too short or equal to the old one.
        """
        if old_password is None:
            return False
        ok = self._user_mgr().change_password(username, new_password,
                                              old_password=old_password)
        return self._admin_saved(ok) if ok else ok

    def user_alter(self, username: str, **changes: Any) -> Dict[str, Any]:
        """Change ``is_active``, ``is_superuser`` and/or ``attributes`` of a user.

        Raises:
            ValueError: unknown user or a field outside the whitelist.
        """
        bad = set(changes) - self._USER_ALTER_FIELDS
        if bad:
            raise ValueError(f"user_alter: unsupported field(s) {sorted(bad)}; "
                             f"allowed: {sorted(self._USER_ALTER_FIELDS)}")
        um = self._user_mgr()
        actor = self._admin_actor()
        ac = self._registry.access_control
        if ac is not None:  # AUD14-10-ENG2: superuser loss cascades grants
            u = ac.alter_user(username, actor=actor, **changes)
        else:
            u = um.alter_user(username, actor=actor, **changes)
        return self._admin_saved(self._user_info_dict(u))

    def role_list(self) -> List[Dict[str, Any]]:
        """List roles with members and per-object privileges, sorted by name."""
        out = []
        for r in sorted(self._role_mgr().list_roles(), key=lambda r: r.name):
            out.append({'name': r.name, 'is_system': r.is_system,
                        'members': sorted(r.members), 'parent_roles': sorted(r.parent_roles),
                        'privileges': {o: sorted(p.name for p in ps)
                                       for o, ps in r.privileges.items()}})
        return out

    def role_grant(self, role_name: str, grantee: str) -> bool:
        """Grant role ``role_name`` to a user (or role). False if the role is unknown."""
        actor = self._admin_actor()
        role_actor = self._admin_role_actor()
        um, rm = self._user_mgr(), self._role_mgr()
        # AUD14-7-ENG: validate and authorise everything before any mutation,
        # so a refusal leaves neither manager half-applied.
        if rm.get_role(role_name) is None:
            return False
        is_user = um.get_user(grantee) is not None
        if not is_user and rm.get_role(grantee) is None:
            raise ValueError(f"role_grant: unknown grantee {grantee!r}")
        rm._authorize(actor, "grant_role")
        um._authorize_role_change(role_actor)
        if is_user:
            # Through UserManager (actor check, version bump).
            um.add_role(grantee, role_name, role_actor)
        try:
            ok = rm.grant_role(role_name, grantee, actor=actor)
        except BaseException:
            if is_user:
                um.remove_role(grantee, role_name, role_actor)
            raise
        self._admin_save()
        return ok

    def role_revoke(self, role_name: str, grantee: str) -> bool:
        """Revoke role ``role_name`` from a user (or role). False if the role is unknown."""
        actor = self._admin_actor()
        um, rm = self._user_mgr(), self._role_mgr()
        if rm.get_role(role_name) is None:
            return False
        role_actor = self._admin_role_actor()

        def change() -> bool:
            # AUD14-7-ENG: user side first, so UserManager's last-admin guard
            # (and actor check) can refuse before anything changes.
            um.remove_role(grantee, role_name, role_actor)
            return rm.revoke_role(role_name, grantee, actor=actor)
        ac = self._registry.access_control
        # AUD14-10-ENG2: grants resting on the revoked role cascade.
        ok = ac.cascade_principal_change(change) if ac is not None else change()
        self._admin_save()
        return ok

    def acl_audit_orphans(self) -> List[Dict[str, Any]]:
        """AUD14-10-ENG2: grants (or parts of them) no longer reachable from a
        root grantor. Admin-only; nothing is deleted.

        Returns:
            One dict per affected grant, holding only the unreachable
            privileges: grantee, grantee_type, object_type, object_name,
            privileges, provenance [[privilege, grantor, grant_option]].
        """
        ac = self._registry.access_control
        if ac is None:
            raise RuntimeError("Admin not enabled. Pass enable_admin=True.")
        out = []
        for p in ac.find_orphan_grants(actor=self._admin_actor()):
            out.append({
                'grantee': p.grantee, 'grantee_type': p.grantee_type,
                'object_type': getattr(p.object_type, 'name', str(p.object_type)),
                'object_name': p.object_name,
                'privileges': sorted(getattr(x, 'name', str(x)) for x in p.privileges),
                'provenance': [[getattr(pr, 'name', str(pr)), g, bool(o)]
                               for pr, g, o in p.provenance]})
        return out

    def privilege_add(self, role_name: str, object_name: str, privilege: Any) -> bool:
        """Add a privilege (Privilege enum or its name, e.g. ``'SELECT'``) to a role.

        Raises:
            ValueError: unknown privilege name.
        """
        from services.data_plane.optional.admin.interface import Privilege
        if not isinstance(privilege, Privilege):
            try:
                privilege = Privilege[str(privilege).upper()]
            except KeyError:
                raise ValueError(f"Unknown privilege {privilege!r}") from None
        ok = self._role_mgr().add_privilege(role_name, object_name, privilege,
                                            actor=self._admin_actor())
        return self._admin_saved(ok) if ok else ok

    def acl_grant(self, privileges: set, object_type: Any,
                  object_name: str, grantee: str, granted_by: Optional[str] = None,
                  grantee_type: Optional[str] = None) -> bool:
        """Grant privileges on an object to a grantee.

        Args:
            privileges: Set of Privilege enum values.
            object_type: ObjectType enum value (TABLE, SCHEMA, etc.).
            object_name: Name of the object.
            grantee: Username to grant to.
            granted_by: Username performing the grant. With a bound
                principal (admin or not) it defaults to, and must equal,
                that principal (AUD3-3; PermissionError otherwise). Unbound
                callers may name it; None means SYSTEM_GRANTOR.
            grantee_type: 'user' or 'role' (AUD14-9-ENG); None infers it and
                raises ValueError for a name that is both.
        """
        if not self._registry.access_control:
            raise RuntimeError("Admin not enabled.")
        if is_internal_table(object_name):
            raise ValueError(f"{object_name!r} is an engine-internal table; "
                             "ACL grants on it are not allowed")
        object_type, object_name = self._acl_norm_object(object_type, object_name)
        actor = self._admin_actor()
        # AUD3-3: a bound principal (admin or not) always grants as itself;
        # only the trusted embedded caller may name a grantor.
        if actor is not None:
            if granted_by is not None and granted_by != actor:
                raise PermissionError("acl_grant: granted_by must be the bound "
                                      "principal")
            granted_by = actor
        elif granted_by is None:
            from services.data_plane.optional.admin.users import SYSTEM_GRANTOR
            granted_by = SYSTEM_GRANTOR
        return self._admin_saved(self._registry.access_control.grant(
            privileges, object_type, object_name, grantee, granted_by,
            grantee_type=grantee_type
        ))

    def acl_revoke(self, privileges: set, object_type: Any,
                   object_name: str, grantee: str,
                   grantee_type: Optional[str] = None,
                   grant_option_only: bool = False,
                   cascade: bool = True) -> bool:
        """Revoke privileges (or only the grant option) on an object.

        Args:
            grantee_type: 'user' or 'role' (AUD14-9-ENG); None infers it.
            grant_option_only: Revoke only WITH GRANT OPTION (AUD14-10-ENG).
            cascade: Also drop dependent grants whose grantor lost the
                grant option (AUD14-10-ENG).
        """
        if not self._registry.access_control:
            raise RuntimeError("Admin not enabled.")
        if is_internal_table(object_name):
            raise ValueError(f"{object_name!r} is an engine-internal table; "
                             "ACL grants on it are not allowed")
        object_type, object_name = self._acl_norm_object(object_type, object_name)
        return self._admin_saved(self._registry.access_control.revoke(
            privileges, object_type, object_name, grantee,
            actor=self._admin_actor(), grantee_type=grantee_type,
            grant_option_only=bool(grant_option_only), cascade=bool(cascade)
        ))

    @staticmethod
    def _acl_norm_object(object_type: Any, object_name: Any) -> Tuple[Any, Any]:
        """AUD6-6-CALL: ``procedure:<name>`` objects are ObjectType.PROCEDURE,
        lower-cased; PROCEDURE grants must use that prefix.

        Raises:
            ValueError: a ``procedure:`` object with another type, or a
                PROCEDURE grant on a name without the prefix.
        """
        from services.data_plane.optional.admin.interface import ObjectType
        is_proc = (object_type is ObjectType.PROCEDURE
                   or str(getattr(object_type, 'name', object_type)).upper() == 'PROCEDURE')
        named = isinstance(object_name, str) and object_name.lower().startswith('procedure:')
        if named != is_proc:
            raise ValueError("procedure grants use ObjectType.PROCEDURE and "
                             "object name 'procedure:<name>'")
        if is_proc:
            return ObjectType.PROCEDURE, object_name.lower()
        return object_type, object_name

    # -- users / roles / ACL persistence (<data_dir>/acl.json) ------------------

    _admin_path: Optional[str] = None

    def _admin_saved(self, result: Any) -> Any:
        """Persist users/roles/grants after a successful facade change; return ``result``."""
        self._admin_save()
        return result

    @staticmethod
    def _admin_enc(obj: Any) -> Dict[str, Any]:
        import dataclasses, datetime, enum

        def enc(v: Any) -> Any:
            if isinstance(v, enum.Enum):
                return v.name
            if isinstance(v, datetime.datetime):
                return {'__dt__': v.isoformat()}
            if isinstance(v, (set, frozenset)):
                return sorted(enc(x) for x in v)
            if isinstance(v, dict):
                return {str(k): enc(x) for k, x in v.items()}
            if isinstance(v, (list, tuple)):
                return [enc(x) for x in v]
            return v
        return {f.name: enc(getattr(obj, f.name)) for f in dataclasses.fields(obj)}

    def _sec_ship(self) -> None:
        """ENG-ADMIN-LOCKS: ship a security-only change to synced followers now.

        Closes the stale-but-synced window (a revoke would otherwise reach
        followers only with the next data write).  No-op unless replication
        is live with a security source.  Runs with no admin/security lock
        held, under ``_feed_pub_lock`` so it orders with ``_publish`` (the
        same lock -> manager-lock order ``_publish`` already uses).  A
        failure is recorded in ``feed_errors``; the change itself stands
        and the service unsyncs followers that missed a forced reship.
        """
        rep = self._registry.replication if getattr(self, '_repl_live', False) else None
        if rep is None or getattr(rep, '_sec_tracker', None) is None:
            return
        with self._feed_pub_lock():
            try:
                rep.ship_security(force=False)
            except Exception as e:  # noqa: BLE001
                import warnings
                msg = f"security ship: {type(e).__name__}"
                log = self.__dict__.setdefault('feed_errors', [])
                log.append(msg)
                del log[:-1000]
                warnings.warn(msg, RuntimeWarning, stacklevel=2)

    def _admin_save(self) -> None:
        """Write users, roles and grants atomically (durable_io); file/lsm storage only."""
        if not self._admin_path:
            self._sec_ship()
            return
        import json
        from services.data_plane.core.storage.engines.column_store import durable_io
        um, rm = self._registry.user_manager, self._registry.role_manager
        ac = self._registry.access_control
        # AUD14-LOCK-ORDER: global admin lock order is ac -> rm -> um.
        # ENG-ADMIN-LOCKS: snapshot each manager under its OWN lock in that
        # order (never nested), re-read until two snapshots agree; only if
        # they never stabilise fall back to the nested ac -> rm -> um read.
        # The engine-level save lock (taken with no manager lock held) keeps
        # concurrent saves from writing an older snapshot last.

        def once() -> bytes:
            with ac._lock:
                grants = [self._admin_enc(p) for p in ac._permissions.values()]
            with rm._lock:
                roles = [self._admin_enc(r) for r in rm._roles.values()]
            with um._lock:
                users = [self._admin_enc(u) for u in um._users.values()]
            return json.dumps({'version': 1, 'users': users, 'roles': roles,
                               'grants': grants}, sort_keys=True).encode('utf-8')
        save_lock = self.__dict__.get('_admin_save_lock_obj')
        if save_lock is None:
            save_lock = self.__dict__.setdefault('_admin_save_lock_obj', threading.RLock())
        with save_lock:
            data, prev = None, once()
            for _ in range(5):
                cur = once()
                if cur == prev:
                    data = cur
                    break
                prev = cur
            if data is None:
                with ac._lock, rm._lock, um._lock:
                    data = once()
            try:
                durable_io.atomic_write_bytes(self._admin_path, data,
                                              sync=getattr(self, '_index_sync', 'fsync') != 'none')
            except BaseException as e:
                # The in-memory admin state changed but disk did not: poison
                # (like ROLLBACK-POISON) so memory and disk never silently
                # disagree; reopen reloads the last durable state.
                self._poison(e)
                raise
        self._sec_ship()

    def _admin_load(self) -> None:
        """Restore users, roles and grants; a corrupt file raises (fail closed)."""
        import datetime, json, os
        from services.data_plane.optional.admin.interface import (
            ObjectType, Permission, Privilege, Role, User)
        if not os.path.exists(self._admin_path):
            return
        try:
            with open(self._admin_path, 'rb') as f:
                doc = json.loads(f.read().decode('utf-8'))
            if doc.get('version') != 1:
                raise ValueError(f"unsupported version {doc.get('version')!r}")

            def dt(v: Any) -> Any:
                return datetime.datetime.fromisoformat(v['__dt__']) if isinstance(v, dict) else v
            users = {}
            for u in doc['users']:
                u = dict(u, created_at=dt(u['created_at']), last_login=dt(u.get('last_login')),
                         roles=set(u.get('roles', ())))
                users[u['username']] = User(**u)
            roles = {}
            for r in doc['roles']:
                r = dict(r, created_at=dt(r['created_at']), members=set(r.get('members', ())),
                         parent_roles=set(r.get('parent_roles', ())),
                         privileges={k: {Privilege[p] for p in v}
                                     for k, v in (r.get('privileges') or {}).items()})
                roles[r['name']] = Role(**r)
            # AUD14-9-ENG: a list, so a user grant and a role grant with the
            # same name/object both survive; replace_permissions keys by type.
            perms = []
            for g in doc['grants']:
                g = dict(g, granted_at=dt(g['granted_at']),
                         object_type=ObjectType[g['object_type']],
                         privileges={Privilege[p] for p in g['privileges']})
                perms.append(Permission(**g))
        except (OSError, ValueError, KeyError, TypeError) as e:
            raise RuntimeError(f"Corrupt metadata file {self._admin_path}: {e}") from e
        um, rm = self._registry.user_manager, self._registry.role_manager
        ac = self._registry.access_control
        # replace_* bump the ACL version counters (SEC-ACL gate cache key).
        # AUD14-11-F1: roles first; a RoleLimitError refuses before anything
        # (users included) is replaced, and is reported as corrupt metadata.
        try:
            rm.replace_roles(roles)
        except ValueError as e:
            raise RuntimeError(f"Corrupt metadata file {self._admin_path}: {e}") from e
        um.replace_users(users)
        ac.replace_permissions(perms)

    def acl_has_permission(self, username: str, object_type: Any,
                            object_name: str, privilege: Any) -> bool:
        """Check if a user has a specific privilege on an object."""
        if not self._registry.access_control:
            raise RuntimeError("Admin not enabled.")
        return self._registry.access_control.check_privilege(
            username, privilege, object_type, object_name
        )

    def monitoring_record(self, metric_name: str, value: float,
                           tags: Optional[Dict[str, str]] = None) -> None:
        """Record a monitoring metric value."""
        if not self._registry.monitoring:
            raise RuntimeError("Admin not enabled.")
        self._registry.monitoring.record_metric(metric_name, value, tags)

    def monitoring_get_stats(self, metric_name: str) -> Dict[str, Any]:
        """Get statistics for a metric: min, max, avg, count."""
        if not self._registry.monitoring:
            raise RuntimeError("Admin not enabled.")
        return self._registry.monitoring.get_metric_statistics(metric_name)

    def monitoring_list_metrics(self) -> List[str]:
        """List all recorded metric names."""
        if not self._registry.monitoring:
            raise RuntimeError("Admin not enabled.")
        return self._registry.monitoring.list_metrics()

    def _monitoring_svc(self) -> Any:
        if not self._registry.monitoring:
            raise RuntimeError("Admin not enabled.")
        return self._registry.monitoring

    @staticmethod
    def _alert_dict(a: Any) -> Dict[str, Any]:
        return {'alert_id': a.alert_id, 'severity': a.severity.name, 'title': a.title,
                'message': a.message, 'timestamp': a.timestamp.isoformat(),
                'metric_name': a.metric_name, 'metric_value': a.metric_value,
                'threshold': a.threshold, 'acknowledged': a.acknowledged,
                'resolved': a.resolved}

    def alert_add_rule(self, name: str, metric_name: str, condition: str,
                       threshold: float, severity: str = 'WARNING') -> bool:
        """Add (or replace) a metric alert rule.

        Args:
            name: Rule name.
            metric_name: Metric watched (see monitoring_record).
            condition: 'gt', 'lt', 'eq', 'gte' or 'lte'.
            threshold: Threshold value.
            severity: 'INFO', 'WARNING', 'ERROR' or 'CRITICAL'.

        Raises:
            ValueError: a new rule name when the rule cap (``max_alert_rules``,
                default 1000; AUD14-15) is reached; replacing a name is allowed.
            KeyError: unknown severity.
        """
        from services.data_plane.optional.admin.interface import AlertSeverity
        sev = severity if isinstance(severity, AlertSeverity) else AlertSeverity[str(severity).upper()]
        return self._monitoring_svc().register_alert_rule(
            name, metric_name, condition, float(threshold), sev)

    def alert_remove_rule(self, name: str) -> bool:
        """Remove an alert rule; False if it did not exist."""
        return self._monitoring_svc().remove_alert_rule(name)

    def alert_list_rules(self) -> List[Dict[str, Any]]:
        """List alert rules as dicts."""
        return self._monitoring_svc().list_alert_rules()

    def alert_active(self) -> List[Dict[str, Any]]:
        """Unresolved alerts (newest first) as dicts."""
        return [self._alert_dict(a)
                for a in self._monitoring_svc().get_alerts(unresolved_only=True)]

    def alert_acknowledge(self, alert_id: str) -> bool:
        """Acknowledge an alert; False if unknown."""
        return self._monitoring_svc().acknowledge_alert(alert_id)

    def alert_resolve(self, alert_id: str) -> bool:
        """Resolve an alert; False if unknown."""
        return self._monitoring_svc().resolve_alert(alert_id)

    def health_status(self) -> Dict[str, Any]:
        """Overall health: CRITICAL / WARNING / HEALTHY, or UNKNOWN with no data."""
        return self._monitoring_svc().get_health_status()

    # -------------------------------------------------------------------------
    # Phase 23: Distributed Transactions (2PC & Saga)
    # -------------------------------------------------------------------------

    def distributed_begin(self, transaction_id: Optional[str] = None) -> str:
        """Begin a distributed two-phase commit transaction.

        Returns transaction_id.
        """
        # FACADE-DIST-BROKEN: written against an API the coordinator never had.
        raise NotImplementedError("2PC/saga not supported via DatabaseEngine (single-writer data_dir; see docs/design/DISTRIBUTED_FACADE.md); use TwoPhaseCommitCoordinator/SagaOrchestrator directly")

    def distributed_commit(self, transaction_id: str) -> bool:
        """Commit a distributed transaction (2PC prepare + commit)."""
        raise NotImplementedError("2PC/saga not supported via DatabaseEngine (single-writer data_dir; see docs/design/DISTRIBUTED_FACADE.md); use TwoPhaseCommitCoordinator/SagaOrchestrator directly")

    def distributed_rollback(self, transaction_id: str) -> bool:
        """Roll back a distributed transaction."""
        raise NotImplementedError("2PC/saga not supported via DatabaseEngine (single-writer data_dir; see docs/design/DISTRIBUTED_FACADE.md); use TwoPhaseCommitCoordinator/SagaOrchestrator directly")

    def saga_execute(self, saga_definition: Any) -> Any:
        """Execute a saga orchestration and return the SagaExecution result."""
        raise NotImplementedError("2PC/saga not supported via DatabaseEngine (single-writer data_dir; see docs/design/DISTRIBUTED_FACADE.md); use TwoPhaseCommitCoordinator/SagaOrchestrator directly")

    # ------------------------------------------------------------------
    # Catalog convenience methods (always available)
    # ------------------------------------------------------------------

    def table_exists(self, table_name: str) -> bool:
        """Return True if *table_name* is registered in the catalog (False when
        hidden from the bound principal, AUD5-4)."""
        if not self._registry.catalog.table_exists(table_name):
            return False
        if self._sec_principal() is None:
            return True
        return self.security_can_read(table_name)

    def get_schema(self, table_name: str) -> Dict[str, type]:
        """Return the column-name→type schema for *table_name* (visible part only)."""
        return self._sec_meta_schema(table_name)

    def get_columns(self, table_name: str) -> List[str]:
        """Return the ordered list of column names for *table_name* (visible only)."""
        vis = self._sec_meta_visible(table_name)
        cols = self._registry.catalog.get_columns(table_name)
        if vis is None:
            return cols
        keep = set(vis)
        return [c for c in cols if c in keep]

    @_invalidates_schema
    def add_computed_column(
        self,
        table_name: str,
        column_name: str,
        expression: str,
    ) -> None:
        """Register a computed (derived) column expression on *table_name*.

        Args:
            table_name: Target table.
            column_name: New virtual column name.
            expression: Python expression referencing existing column names
                (e.g. ``'price * quantity'``).
        """
        self._registry.catalog.add_computed_column(
            table_name, column_name, expression
        )

    def get_computed_columns(self, table_name: str) -> Dict[str, str]:
        """Return all computed column expressions registered on *table_name*."""
        vis = self._sec_meta_visible(table_name)
        comp = self._registry.catalog.get_computed_columns(table_name)
        if vis is None:
            return comp
        keep = set(vis)
        return {c: e for c, e in comp.items() if c in keep}

    @_invalidates_schema
    def remove_computed_column(self, table_name: str, column_name: str) -> None:
        """Remove a computed column registration from *table_name*."""
        self._registry.catalog.remove_computed_column(table_name, column_name)

    def schema_diff(
        self,
        table_name: str,
        new_schema: Dict[str, type],
    ) -> Dict[str, Any]:
        """Compare the current schema of *table_name* against *new_schema*.

        Returns a dict with keys ``added``, ``removed``, ``modified``.
        Hidden columns are neither reported nor compared (AUD5-4).
        """
        current = self._sec_meta_schema(table_name)
        if self._sec_principal() is not None:
            hidden = set(self._registry.catalog.get_schema(table_name)) - set(current)
            new_schema = {c: t for c, t in new_schema.items() if c not in hidden}
        return self._registry.catalog.schema_diff(current, new_schema)

    def generate_migration(
        self,
        table_name: str,
        new_schema: Dict[str, type],
    ) -> List[Any]:
        """Generate an ordered list of DDL operation dicts needed to evolve
        *table_name* from its current schema to *new_schema*. Hidden columns
        are left out (AUD5-4)."""
        current = self._sec_meta_schema(table_name)
        if self._sec_principal() is not None:
            hidden = set(self._registry.catalog.get_schema(table_name)) - set(current)
            new_schema = {c: t for c, t in new_schema.items() if c not in hidden}
        return self._registry.catalog.generate_migration(table_name, current, new_schema)

    # ------------------------------------------------------------------
    # Execution: aggregate
    # ------------------------------------------------------------------

    def execute_aggregate(
        self,
        table_name: str,
        aggregations: List[Dict[str, str]],
        group_by: Optional[List[str]] = None,
        where: Optional[Dict[str, Any]] = None,
    ) -> List[Dict[str, Any]]:
        """Compute aggregations over *table_name*.

        Args:
            table_name: Source table.
            aggregations: List of ``{'function': 'SUM', 'column': 'price',
                'alias': 'total'}`` dicts.  Supported functions: SUM, AVG,
                MIN, MAX, COUNT.
            group_by: Optional list of column names to group by.
            where: Optional equality filter dict (same as *select*).

        Returns:
            List of result rows, one per group.
        """
        return self._registry.execution.aggregate(
            table_name, aggregations, group_by=group_by, where=where
        )

    # ------------------------------------------------------------------
    # MVCC stats
    # ------------------------------------------------------------------

    def mvcc_stats(self) -> Dict[str, Any]:
        """Version statistics of the facade's MVCC store (requires enable_mvcc=True).

        Phase 1 MVCC keeps before-images in the shadow store, so this reports it in
        the legacy shape (``total_versions``/``total_tables``/``version_counter``/
        ``tables``) plus the :meth:`mvcc_shadow_stats` gauge keys. Committed versions
        no live snapshot needs are reclaimed at commit, so counts are non-zero only
        while a writer is open or a snapshot pins them. The registry's VersionStore,
        SnapshotManager and VersionGC are not used by the facade in phase 1.
        """
        mv = getattr(self, '_mv', None)
        if mv is not None:
            out = dict(mv.stats())
            with mv._lock:
                per = {t: {'rows': len(c), 'versions': sum(len(v) for v in c.values())}
                       for t, c in mv._chains.items()}
                clock = mv._clock
            for v in per.values():
                v['avg_versions_per_row'] = v['versions'] / v['rows'] if v['rows'] else 0
            out.update(total_versions=out['entries'], total_tables=out['tables'],
                       version_counter=clock, tables=per)
            return out
        if not self._registry.mvcc_store:
            raise RuntimeError("MVCC not enabled. Pass enable_mvcc=True.")
        return self._registry.mvcc_store.get_stats()

    # ------------------------------------------------------------------
    # Extended SQL: window functions, CTEs, upsert
    # ------------------------------------------------------------------

    def sql_window(
        self,
        rows: List[Dict[str, Any]],
        window_specs: List[Dict[str, Any]],
    ) -> List[Dict[str, Any]]:
        """Apply window functions to an in-memory row set.

        Each element of *window_specs* is a dict with:
            ``function``      – window function name: ROW_NUMBER, RANK,
                                DENSE_RANK, NTILE, LAG, LEAD, FIRST_VALUE,
                                LAST_VALUE, SUM, AVG, MIN, MAX, COUNT.
            ``result_column`` – output column name (``alias`` is accepted too).
            ``column``        – source column for aggregate/offset fns.
            ``partition_by``  – (optional) list of column names.
            ``order_by``      – (optional) list of ``[col, 'ASC'/'DESC']``
                                pairs or plain column name strings.

        Returns *rows* augmented with the computed window columns.

        Example::

            db.sql_window(rows, [{
                'function': 'RANK',
                'result_column': 'salary_rank',
                'partition_by': ['department'],
                'order_by': [['salary', 'DESC']],
            }])
        """
        from services.data_plane.optional.query.window_executor import (
            WindowFunctionExecutor, WindowSpec, WindowFunction,
        )
        executor = WindowFunctionExecutor()
        wf_objects: List[Any] = []
        for spec in window_specs:
            partition_by = spec.get('partition_by', [])
            raw_order_by = spec.get('order_by', [])
            # Accept both ['col'] and [['col', 'ASC']] forms
            order_by: List[tuple] = []
            for item in raw_order_by:
                if isinstance(item, (list, tuple)):
                    order_by.append((item[0], item[1] if len(item) > 1 else 'ASC'))
                else:
                    order_by.append((item, 'ASC'))
            win_spec = WindowSpec(
                partition_by=partition_by,
                order_by=order_by,
            )
            wf_objects.append(
                WindowFunction(
                    name=spec.get('function', 'ROW_NUMBER').upper(),
                    column=spec.get('column'),
                    alias=spec.get('result_column') or spec.get('alias'),
                    window=win_spec,
                )
            )
        return executor.execute(rows, wf_objects)

    def sql_cte(
        self,
        ctes: List[Dict[str, Any]],
        main_query: Dict[str, Any],
    ) -> List[Dict[str, Any]]:
        """Execute a query with Common Table Expressions (CTEs).

        Args:
            ctes: List of CTE definition dicts, each with:
                ``name``      – CTE alias used in *main_query*.
                ``query``     – SELECT plan dict (same structure as the
                                internal JSON query format).
                ``columns``   – (optional) column aliases.
                ``recursive`` – (optional) bool.
            main_query: The primary SELECT plan dict that may reference CTE
                names as table sources.

        Returns:
            Result rows of *main_query*.
        """
        if not self._registry.query_sql:
            raise RuntimeError("SQL query service not enabled.")
        from services.data_plane.optional.query.cte_executor import CTEExecutor
        executor = CTEExecutor(self._registry.query_sql._execute_select)
        return executor.execute_with_ctes(ctes, main_query)

    def sql_upsert(
        self,
        table_name: str,
        records: List[Dict[str, Any]],
        key_columns: List[str],
    ) -> Dict[str, int]:
        """Insert or update rows in *table_name* based on *key_columns*.

        Rows whose key exists are updated; non-existing rows are inserted.

        Returns:
            Dict with keys ``inserted``, ``updated``, ``deleted``.
        Runs as ONE transaction through the facade insert/update paths, so
        constraints, indexes, triggers, feeds and the undo journal all apply;
        any failure rolls the whole upsert back.

        Raises:
            ValueError: empty ``key_columns`` or a record missing a key column.
        """
        keys = list(key_columns)
        if not keys:
            raise ValueError("sql_upsert needs at least one key column")
        self._sec_refuse_masked_refs(table_name, keys)  # AUD30-UNSET-F3 (b)
        recs = [dict(r) for r in records]
        for r in recs:
            missing = [k for k in keys if k not in r]
            if missing:
                raise ValueError(f"sql_upsert record missing key column(s) {missing}: {r}")
        out = {'inserted': 0, 'updated': 0, 'deleted': 0}
        tx = self.begin_transaction()
        try:
            for r in recs:
                kv = tuple(r[k] for k in keys)
                pred = (lambda row, kv=kv: tuple(row.get(k) for k in keys) == kv)
                changes = {c: v for c, v in r.items() if c not in keys}
                if changes:
                    # AUD30-UNSET-F3a: the key match is engine-built; keys are
                    # ref-checked like a dict filter, then exactly pred is exempt.
                    self._sec_refuse_masked_refs(table_name, list(keys))
                    with _sec_pred_exempt(pred):
                        n = self.update(table_name, pred, changes, txn_id=tx)
                else:
                    n = len(self.select(table_name, pred, txn_id=tx))
                if n:
                    out['updated'] += 1
                else:
                    self.insert(table_name, r, txn_id=tx)
                    out['inserted'] += 1
            self.commit_transaction(tx)
        except BaseException:
            self.rollback_transaction(tx)
            raise
        return out

    # ------------------------------------------------------------------
    # Advanced vector: clustering and batch distance
    # ------------------------------------------------------------------

    def vector_cluster(
        self,
        vectors: List[List[float]],
        k: int,
        max_iter: int = 100,
    ) -> Dict[str, Any]:
        """Cluster *vectors* into *k* groups using K-Means.

        Returns:
            Dict with ``centroids``, ``labels`` (cluster index per vector),
            ``inertia``, and ``stats``.
        """
        from services.data_plane.optional.advanced_vector.clustering import KMeansClustering
        clusterer = KMeansClustering(max_iterations=max_iter)
        labels = clusterer.fit(vectors, k)
        return {
            'centroids': clusterer.get_centroids(),
            'labels': labels,
            'inertia': clusterer.inertia,  # AUD24-VEC-1: a property, not a method
            'stats': clusterer.get_stats(),
        }

    def vector_batch_distance(
        self,
        query_vector: List[float],
        vectors: List[List[float]],
        metric: str = 'cosine',
    ) -> List[float]:
        """Compute distance from *query_vector* to each vector in *vectors*.

        Args:
            query_vector: Reference vector.
            vectors: Target vectors.
            metric: ``cosine``, ``euclidean``, ``dot_product``, ``manhattan``.

        Returns:
            List of float distances, one per entry in *vectors*.
        """
        from services.data_plane.optional.advanced_vector.distance import DistanceCalculator
        from services.data_plane.optional.advanced_vector.interface import DistanceMetric
        try:
            if not isinstance(metric, str):  # AUD24-VEC-2 facade half
                raise KeyError(metric)
            metric_enum = DistanceMetric[metric.upper()]
        except KeyError:
            raise ValueError(
                f"Unknown metric {metric!r}. "
                f"Choose from: {[m.name.lower() for m in DistanceMetric]}"
            )
        calc = DistanceCalculator(metric_enum)
        return calc.batch_distance(query_vector, vectors)

    # ------------------------------------------------------------------
    # Maintenance: background task scheduler
    # ------------------------------------------------------------------

    def _maint_ensure_started(self) -> None:
        """Start the task scheduler once, lazily (AUD12-3).

        Thread-safe: concurrent first callers start it exactly once. After
        ``close()`` (or a poison stop) it is never restarted.
        """
        sched = self._registry.task_scheduler
        lock = self.__dict__.setdefault('_maint_start_lock', threading.Lock())
        with lock:
            if self.__dict__.get('_maint_stopped'):
                raise RuntimeError("Background task scheduler has been stopped (engine closed).")
            if not sched.is_running():
                sched.start()

    def _maint_stop_scheduler(self, wait: bool = True) -> None:
        """Stop the task scheduler (AUD12-2) and forbid lazy restarts."""
        sched = getattr(self._registry, 'task_scheduler', None)
        lock = self.__dict__.setdefault('_maint_start_lock', threading.Lock())
        with lock:
            self._maint_stopped = True
        if sched is not None:
            sched.stop(wait=wait)

    def maintenance_schedule(
        self,
        task_id: str,
        name: str,
        fn: Any,
        interval_seconds: Optional[int] = None,
    ) -> str:
        """Register a background maintenance task.

        Args:
            task_id: Unique task identifier.
            name: Human-readable task name.
            fn: Zero-argument callable to run.
            interval_seconds: Repeat interval; ``None`` for a one-shot task.

        Returns:
            The *task_id* that was registered.
        """
        if not self._registry.task_scheduler:
            raise RuntimeError(
                "Background task scheduler not enabled. "
                "Pass enable_background_tasks=True."
            )
        from services.data_plane.optional.maintenance.interface import MaintenanceTask
        task = MaintenanceTask(
            task_id=task_id,
            name=name,
            task_fn=fn,
            interval_seconds=interval_seconds,
        )
        result = self._registry.task_scheduler.schedule(task)
        self._maint_ensure_started()
        return result

    def maintenance_unschedule(self, task_id: str) -> bool:
        """Remove a registered maintenance task. Returns True if removed."""
        if not self._registry.task_scheduler:
            raise RuntimeError("Background task scheduler not enabled.")
        return self._registry.task_scheduler.unschedule(task_id)

    def maintenance_run_now(self, task_id: str) -> bool:
        """Trigger an immediate run of a registered task. Returns True if queued."""
        if not self._registry.task_scheduler:
            raise RuntimeError("Background task scheduler not enabled.")
        self._maint_ensure_started()
        return self._registry.task_scheduler.run_now(task_id)

    def maintenance_list_tasks(self) -> List[Dict[str, Any]]:
        """Return summary dicts for all registered maintenance tasks."""
        if not self._registry.task_scheduler:
            raise RuntimeError("Background task scheduler not enabled.")
        return self._registry.task_scheduler.list_tasks()

    def maintenance_stats(self) -> Dict[str, Any]:
        """Return scheduler runtime statistics."""
        if not self._registry.task_scheduler:
            raise RuntimeError("Background task scheduler not enabled.")
        return self._registry.task_scheduler.get_stats()

    # ------------------------------------------------------------------
    # Column-level security and data masking
    # ------------------------------------------------------------------

    def security_add_column_policy(
        self,
        table_name: str,
        column_name: str,
        masking_type: str = 'FULL',
        allowed_roles: Optional[set] = None,
        visible_roles: Optional[set] = None,
    ) -> None:
        """Add a column-level security / data-masking policy.

        Args:
            table_name: Table that owns the column.
            column_name: Column to protect.
            masking_type: Masking strategy: FULL, PARTIAL, HASH, NULL,
                REDACT, EMAIL, PHONE, SSN, NONE.
            allowed_roles: Roles that see the raw value (default: empty →
                nobody sees raw value).
            visible_roles: Roles that see *any* value (default: empty →
                everybody sees the masked value).
        """
        if not self._registry.col_security:
            raise RuntimeError(
                "Column security not enabled. Pass enable_security=True."
            )
        from services.data_plane.optional.security.column_security import (
            ColumnPolicy, MaskingType,
        )
        try:
            mt = MaskingType[masking_type.upper()]
        except KeyError:
            raise ValueError(
                f"Unknown masking type {masking_type!r}. "
                f"Choose from: {[m.name for m in MaskingType]}"
            )
        policy = ColumnPolicy(
            table=table_name,
            column=column_name,
            allowed_roles=allowed_roles or set(),
            masking_type=mt,
        )
        if visible_roles is not None:
            policy.visible_roles = visible_roles
        self._registry.col_security.add_policy(policy)
        self._sec_save()

    def security_remove_column_policy(
        self, table_name: str, column_name: str
    ) -> bool:
        """Remove the security policy for a column. Returns True if removed."""
        if not self._registry.col_security:
            raise RuntimeError("Column security not enabled.")
        removed = self._registry.col_security.remove_policy(table_name, column_name)
        if removed:
            self._sec_save()
        return removed

    def security_mask_row(
        self,
        table_name: str,
        row: Dict[str, Any],
        user_roles: Optional[set] = None,
    ) -> Dict[str, Any]:
        """Return *row* with masked column values applied for *user_roles*.

        Columns without a policy are returned unmodified.
        """
        if not self._registry.col_security:
            raise RuntimeError("Column security not enabled.")
        return self._registry.col_security.mask_row(
            table_name, row, user_roles=user_roles or set()
        )

    def security_mask_rows(
        self,
        table_name: str,
        rows: List[Dict[str, Any]],
        user_roles: Optional[set] = None,
    ) -> List[Dict[str, Any]]:
        """Apply masking to every row in *rows* for *user_roles*."""
        if not self._registry.col_security:
            raise RuntimeError("Column security not enabled.")
        return self._registry.col_security.mask_rows(
            table_name, rows, user_roles=user_roles or set()
        )

    def _sec_effective_principal(self, principal: Any) -> Any:
        """AUD27-1: the principal a metadata-visibility answer is computed for.

        A bound non-admin always gets the answer for itself: a caller-supplied
        ``principal`` is ignored (no learning hidden tables/columns by passing
        an admin principal). Unbound callers and admins may ask for anyone.
        """
        bound = self._sec_principal()
        if principal is None or bound is None or principal is bound:
            return bound if principal is None else principal
        g = self.__dict__.get('_sec_gate')
        if g is not None and not g.bypasses(bound):
            return bound
        return principal

    def security_can_read(self, table: str, principal: Any = None) -> bool:
        """Whether ``principal`` (default: the bound one) may read ``table`` (SEC-VIS).

        Missing and internal (``__``) tables are False. No principal bound or
        security inactive -> True (trusted caller). Same rule as the read path.
        """
        if not isinstance(table, str) or is_internal_table(table) \
                or not self._registry.storage.table_exists(table):
            return False
        principal = self._sec_effective_principal(principal)
        if principal is None:
            return True
        g = self.__dict__.get('_sec_gate')
        if g is None or not g.active:
            return True
        try:
            return g.table_readable(table, principal)
        except PermissionError:
            return False  # policy evaluation failed: fail closed for metadata

    def security_visible_columns_for(self, table: str,
                                     principal: Any = None) -> Optional[List[str]]:
        """Columns of ``table`` visible to ``principal`` in schema order, or None
        if the table is not readable (callers answer as for a missing table).

        A column is visible unless its policy hides it (``column_access`` ==
        'hidden'); masked columns are visible. Same decision as read masking.
        """
        if not self.security_can_read(table, principal):
            return None
        cols = list(self._registry.catalog.get_schema(table).keys())
        principal = self._sec_effective_principal(principal)
        if principal is None:
            return cols
        cs = self._registry.col_security
        if cs is None:
            return cols
        roles = set(getattr(principal, 'roles', ()) or ())
        return [c for c in cols if cs.column_access(cs.get_policy(table, c), roles) != 'hidden']

    def _sec_meta_visible(self, table: Any) -> Optional[List[str]]:
        """Visible columns of ``table`` for the bound principal, or None when no
        principal is bound (trusted caller: full schema). Raises the missing-table
        ``KeyError`` when the table is unreadable (AUD5-4, hidden == missing)."""
        if self._sec_principal() is None:
            return None
        cols = self.security_visible_columns_for(table)
        if cols is None:
            raise KeyError(f"Unknown table: {table}")
        return cols

    def _sec_meta_schema(self, table: Any) -> Dict[str, Any]:
        """Catalog schema of ``table`` as the bound principal may see it (AUD5-4):
        full when unbound, missing-table ``KeyError`` when unreadable, otherwise
        restricted to visible columns."""
        vis = self._sec_meta_visible(table)
        schema = self._registry.catalog.get_schema(table)
        if vis is None:
            return schema
        keep = set(vis)
        return {c: t for c, t in schema.items() if c in keep}

    def security_get_visible_columns(
        self,
        table_name: str,
        user_roles: Optional[set] = None,
    ) -> List[str]:
        """Return column names visible to *user_roles* in *table_name*.

        Delegates to ``security_visible_columns_for`` with a principal built
        from *user_roles* ([] if the table is not readable).
        """
        if not self._registry.col_security:
            raise RuntimeError("Column security not enabled.")
        from services.data_plane.optional.security.context import Principal
        p = Principal('__roles__', frozenset(user_roles or ()), {})
        g = self.__dict__.get('_sec_gate')
        if g is None or not g.active:
            # Gate inactive: no table-level rule, column policies still apply.
            cs = self._registry.col_security
            return [c for c in self._registry.catalog.get_schema(table_name).keys()
                    if cs.column_access(cs.get_policy(table_name, c), set(p.roles)) != 'hidden']
        return self.security_visible_columns_for(table_name, p) or []

    # ------------------------------------------------------------------
    # Security enforcement (TODO P0, option A: session identity). One
    # SecurityGate applies RLS + column masking + DENIED audit. No principal
    # bound (embedded caller) = trusted; ``db.as_user(p)`` binds one; the
    # network handler and HTTP gateway bind the authenticated principal.
    # Read order: read gate -> fetch -> RLS -> mask (on the copy) -> projection.
    # ------------------------------------------------------------------

    _KV_TABLE = 'kv_store'
    _SEC_FILE = 'security.json'
    _SEC_MATCH = ('user', 'tenant')

    def _init_security(self, cfg: Dict[str, Any]) -> None:
        """Build the gate (always; inactive until a policy or secure flag exists)
        and load ``<data_dir>/security.json`` for file/lsm storage."""
        import os
        from engine.security_gate import SecurityGate
        from services.data_plane.optional.security.audit_log import AuditLogger
        from services.data_plane.optional.security.column_security import ColumnSecurity
        from services.data_plane.optional.security.row_level_security import RowLevelSecurity
        reg = self._registry
        if reg.col_security is None:
            reg.col_security = ColumnSecurity()
        self._sec_rls = RowLevelSecurity()
        log_path = cfg.get('audit_log_path')
        if log_path is None and _is_durable(cfg):
            # Durable by default on file/lsm: the HMAC chain is only active with a file.
            log_path = os.path.join(cfg.get('data_dir', './data'), 'audit.log')
        if log_path is not None:
            akey = os.path.realpath(log_path)
            prev = _AUDIT_HELD.get(akey)
            if prev is not None and getattr(self, '_takeover', False):
                prev.close()  # same-process crash simulation: steal the audit flock too
        self._sec_audit = AuditLogger(log_path=log_path, hmac_key=cfg.get('audit_hmac_key'),
                                      strict=bool(cfg.get('audit_strict', False)))
        if log_path is not None:
            _AUDIT_HELD[akey] = self._sec_audit
        # AUD27-3: a tampered log is accepted at open (unless audit_strict)
        # but never silently.
        bad = getattr(self._sec_audit, 'tampered', None)
        if bad is not None:
            _LOG.error("audit log %s failed verification at open: %s "
                       "(see audit_verify(); audit_strict=True refuses to open)",
                       log_path, getattr(bad, 'reason', 'unknown'))
        self._sec_users: Dict[str, Dict[str, Any]] = {}
        self._sec_rls_defs: List[Dict[str, Any]] = []
        self._sec_lock = threading.RLock()
        self._sec_gate = SecurityGate(self._sec_rls, reg.col_security, self._sec_audit,
                                      acl=reg.access_control,
                                      system_action=lambda: getattr(
                                          self._sql_ctx, 'cascade_depth', 0) > 0)
        # AR-SEC-1: a replication follower stays fail-closed across reopen.
        self._sec_gate.replica_unsynced = os.path.exists(os.path.join(
            cfg.get('data_dir', './data'), 'security_unsynced')) \
            if cfg.get('storage_type', 'memory') in ('file', 'lsm') else False
        if cfg.get('storage_type', 'memory') in ('file', 'lsm'):
            self._sec_path = os.path.join(cfg.get('data_dir', './data'), self._SEC_FILE)
            self._sec_load()
            if reg.user_manager is not None:
                self._admin_path = os.path.join(cfg.get('data_dir', './data'), 'acl.json')
                self._admin_load()
        self._wire_sql_returning_mask()

    def _sec_principal(self) -> Any:
        """The bound principal when the gate must run, else None (trusted / inactive)."""
        p = _SEC_CURRENT.get()
        if p is None:
            return None
        g = self._sec_gate
        if g is None or not g.active:
            return None
        return p

    def as_user(self, principal: Any, roles: Any = (),
                attributes: Optional[Dict[str, Any]] = None):
        """Context manager running the block as ``principal``.

        Args:
            principal: A ``Principal`` or a user name (then ``roles`` /
                ``attributes`` build one).

        Example:
            with db.as_user(Principal("alice", {"analyst"})):
                db.select("orders")      # RLS-filtered, masked
        """
        from services.data_plane.optional.security.context import (
            Principal, bind_principal)
        if not isinstance(principal, Principal):
            principal = Principal(principal, frozenset(roles), dict(attributes or {}))
        cur = _SEC_CURRENT.get()
        if cur is not None and self._sec_gate is not None and not self._sec_gate.bypasses(cur):
            self._sec_gate._deny('*', 'AS_USER', cur, "only an admin may switch principal")
        return bind_principal(principal)

    def _read_table(self, table: str, rows: List[Dict[str, Any]],
                    p: Any = None) -> List[Dict[str, Any]]:
        """Apply RLS + column masking to source rows of ``table`` (before projection)."""
        if p is None:
            p = self._sec_principal()
            if p is None:
                return rows
        return self._sec_gate.read(table, rows, p)

    @staticmethod
    def _sec_masked_cmp_error(exc: BaseException, row: Dict[str, Any]) -> bool:
        """True if ``exc`` is a MaskedValue comparison/arithmetic error (D6);
        anything else (e.g. Unknown column) must propagate as for unbound SQL."""
        from services.data_plane.optional.security.column_security import MaskedValue
        if not any(isinstance(v, MaskedValue) for v in row.values()):
            return False
        if isinstance(exc, (PermissionError, TypeError)):
            return True
        return type(exc).__name__ == 'SqlExprError' and str(exc).startswith('Cannot compare')

    @staticmethod
    def _sec_strip(rows: List[Dict[str, Any]], hidden: Any) -> List[Dict[str, Any]]:
        """Drop ``hidden`` keys in place. Callers pass rows freshly built by
        column masking (a hidden column implies a policy, so mask_rows copied
        them); popping a few keys beats rebuilding every dict."""
        if not hidden:
            return rows
        hs = tuple(hidden)
        for r in rows:
            for h in hs:
                r.pop(h, None)
        return rows

    def _sec_policy_hidden(self, table: str, p: Any) -> frozenset:
        """Policy columns of ``table`` (declared or not, e.g. undeclared document
        keys) whose access is 'hidden' for ``p`` (SEC-HIDDEN-DOCKEY). Empty when
        unbound or when ``p`` bypasses column security (superuser); same
        ``column_access`` decision as masking and metadata."""
        if p is None:
            return frozenset()
        cs = self._registry.col_security
        if cs is None:
            return frozenset()
        roles = set(getattr(p, 'roles', ()) or ())
        return frozenset(c for c, pol in cs.policy_columns(table).items()
                         if cs.column_access(pol, roles) == 'hidden')

    def _sec_hidden_cols(self, table: str, p: Any) -> frozenset:
        """Hidden columns of ``table`` for ``p`` (uncached; empty if unreadable or
        unknown). Fails closed: a visibility lookup error raises PermissionError."""
        try:
            if not (isinstance(table, str) and self._registry.storage.table_exists(table)):
                return frozenset()  # unknown table: the read path reports it
        except Exception:  # noqa: BLE001
            return frozenset()
        try:
            vis = self.security_visible_columns_for(table, p)
            if vis is None:
                return frozenset()
            return ((frozenset(self._registry.catalog.get_schema(table)) - set(vis))
                    | self._sec_policy_hidden(table, p))
        except Exception as e:  # noqa: BLE001 - fail closed: never read unshaped
            raise PermissionError(f"column visibility check failed for {table}") from e

    def _sql_vis(self, table: str, p: Any) -> Optional[frozenset]:
        """Hidden columns of ``table`` for ``p`` (None = unreadable), cached once
        per table per SQL statement. Unknown/internal tables: empty (pass-through)."""
        ctx = self._sql_ctx
        cache = ctx.vis
        if cache is None:
            cache = ctx.vis = {}
        hit = cache.get(table)
        if hit is not None and hit[0] is p:
            return hit[1]
        try:
            exists = (isinstance(table, str) and not is_internal_table(table)
                      and self._registry.storage.table_exists(table))
        except Exception:  # noqa: BLE001
            exists = False
        if not exists:
            res: Optional[frozenset] = frozenset()
        else:
            try:
                vis = self.security_visible_columns_for(table, p)
                res = (None if vis is None else
                       (frozenset(self._registry.catalog.get_schema(table)) - set(vis))
                       | self._sec_policy_hidden(table, p))
            except PermissionError:
                raise
            except Exception as e:  # noqa: BLE001 - fail closed like _sec_hidden_cols
                # SEC-HIDDEN-DOCKEY-F1: generic message, never the raw lookup error.
                raise PermissionError(
                    f"column visibility check failed for {table}") from e
        cache[table] = (p, res)
        return res

    def _sec_unknown_table(self, table: str, p: Any) -> None:
        """Audit the denied read (ACL / secure table) and raise the missing-table error (D1)."""
        try:
            self._sec_gate.read(table, [], p)
        except PermissionError:
            pass
        raise KeyError(f"Unknown table: {table}")

    def _sec_fetch(self, table: str, query: Any, fetch: Any, p: Any,
                   hidden: Any = None, vis_pred: Any = None,
                   raw_pred: Any = None) -> List[Dict[str, Any]]:
        """fetch(query) -> rows, gated. A predicate over a masked column is
        evaluated on the masked rows (hidden keys removed), so WHERE can't probe
        hidden values; ``hidden`` columns are dropped from every row.

        ``vis_pred`` (AR-3 r2, private): called on each row AFTER RLS, masking
        and hiding, inside the storage scan, so it sees (and can count / stop
        on) visible rows only; ``query`` must be None with it. ``raw_pred``
        (AR-3 r3, private) runs on every raw row BEFORE RLS (deadline ticks)."""
        if vis_pred is not None:
            gate = self._sec_gate

            def scan(r: Dict[str, Any]) -> bool:
                if raw_pred is not None:
                    raw_pred(r)
                vis = self._sec_strip(gate.read(table, [r], p), hidden)
                return bool(vis) and bool(vis_pred(vis[0]))
            return self._sec_strip(gate.read(table, fetch(scan), p), hidden)
        if query is not None and (hidden or self._sec_gate.masked_columns(table)):
            rows = self._sec_strip(self._sec_gate.read(table, fetch(None), p), hidden)
            pred = self._registry.execution._build_predicate(query)

            def safe(r: Dict[str, Any]) -> bool:
                try:
                    return bool(pred(r))
                except Exception as e:  # noqa: BLE001
                    if self._sec_masked_cmp_error(e, r):
                        return False  # masked value vs typed literal
                    raise
            return [r for r in rows if safe(r)]
        return self._sec_strip(self._sec_gate.read(table, fetch(query), p), hidden)

    def _sec_select(self, table: str, query: Any, txn_id: Optional[str],
                    p: Any, vis_pred: Any = None,
                    raw_pred: Any = None) -> List[Dict[str, Any]]:
        """select() for a bound principal: same locking, then the gate."""
        if txn_id and self._registry.txn:
            self._txn_lock(txn_id, table, 'shared')
            return self._sec_fetch(table, query, lambda q: self._select_nowait(table, q), p,
                                   self._sec_hidden_cols(table, p), vis_pred, raw_pred)
        with self._read_gate((table,)):
            return self._sec_fetch(table, query, lambda q: self._select_nowait(table, q), p,
                                   self._sec_hidden_cols(table, p), vis_pred, raw_pred)

    def _sec_check_write(self, table: str, op: str, old: Optional[Dict[str, Any]],
                         new: Optional[Dict[str, Any]]) -> None:
        """gate.check_write for the bound principal (no-op when trusted/inactive)."""
        p = self._sec_principal()
        if p is not None:
            self._sec_gate.check_write(table, op, old, new, p)

    def _sec_kv_rows(self, key: Any) -> List[Dict[str, Any]]:
        """Raw kv_store rows for ``key``; [] before the KV table exists (the write
        check then runs as an INSERT, so a governed kv_store still needs the grant)."""
        if not self._registry.catalog.table_exists(self._KV_TABLE):
            return []
        return self._select_nowait(self._KV_TABLE, {'key': key})

    def _sec_kv_restricted(self) -> bool:
        p = self._sec_principal()
        return p is not None and self._sec_gate.table_restricted(self._KV_TABLE)

    def _sec_require_admin(self, what: str) -> None:
        """Whole-database operations need an RLS-bypass role when a principal is bound."""
        p = _SEC_CURRENT.get()
        if p is None or self._sec_gate is None or self._sec_gate.bypasses(p):
            return
        self._sec_gate._deny('*', what.upper(), p, f"{what} requires an admin role")

    def _sec_require_unrestricted(self, table: str, what: str) -> None:
        """Aggregates/stats can't be filtered or masked: deny on restricted tables."""
        if _SEC_CURRENT.get() is None:
            return
        p = self._sec_principal()
        if p is None or self._sec_gate.bypasses(p) or not self._sec_gate.table_restricted(table):
            return
        self._sec_gate._deny(table, 'SELECT', p, f"{what} on a restricted table")

    # -- SEC-RETR-VIS: retrieval (FTS / vector) visibility -----------------
    #: Paging cap per call for bound principals (same as the gateway's).
    _SEC_RETR_MAX_CANDIDATES = 4096

    def _sec_retr_principal(self) -> Any:
        """The bound principal retrieval results must be filtered for, or None.

        None when no principal is bound, the gate is inactive, or the principal
        is a superuser (RLS bypass AND column-policy bypass: the read path then
        returns raw rows too, so retrieval passes unchanged).
        """
        if _SEC_CURRENT.get() is None:
            return None
        p = self._sec_principal()
        if p is None:
            return None
        try:
            if self._sec_gate.bypasses(p):
                cs = self._registry.col_security
                if cs is None or not getattr(cs, '_policies', None) or \
                        set(getattr(cs, '_bypass_roles', ()) or ()) & set(p.roles or ()):
                    return None
        except Exception:  # noqa: BLE001 - fail closed: filter
            pass
        return p

    def _feed_key_index(self, table: str, kc: str) -> Optional[str]:
        """Name of an index whose keys are exactly ``[kc]`` (None if none)."""
        reg_idx = self._registry.index
        if reg_idx is None:
            return None
        try:
            for d in reg_idx.list_indexes(table):
                if list(d.get('keys') or []) == [kc]:
                    return d.get('name')
        except Exception:  # noqa: BLE001
            return None
        return None

    def _feed_ensure_key_index(self, table: str, kc: Optional[str]) -> None:
        """Create (idempotently) a hash index on a feed's UNIQUE key so viewer
        key lookups (rows_by_keys) are O(keys). An existing index on exactly
        that column is reused; failures leave the scan fallback in place."""
        if kc is None or self._registry.index is None or self._feed_key_index(table, kc):
            return
        try:
            with self._trusted():
                self.create_index(table, f"feedkey_{table}_{kc}", [kc])
        except Exception as e:  # noqa: BLE001 - lookups fall back to one scan
            _logging.getLogger(__name__).warning(
                "feed key index on %s.%s not created: %s", table, kc, e)

    def rows_by_keys(self, table: str, key_column: str,
                     keys: Any) -> List[Dict[str, Any]]:
        """Rows of ``table`` whose ``key_column`` (as str) is in ``keys``, as the
        bound principal sees them (ACL/secure, RLS, masking, hidden columns
        removed; a masked/hidden key column returns []). Uses an index on
        ``key_column`` when present (O(len(keys))), else one predicate pass.
        Unknown or unreadable tables raise KeyError like a missing table.
        """
        keys = {str(k) for k in keys}
        p = self._sec_principal() if _SEC_CURRENT.get() is not None else None
        if p is not None and not self.security_can_read(table, p):
            self._sec_unknown_table(table, p)
        self._registry.catalog.get_schema(table)  # unknown: raises
        if not keys:
            return []
        if p is not None and self._sec_masks_for(table, key_column, p):
            return []  # lookup key is a hidden value: existence must not leak
        idx = self._feed_key_index(table, key_column)
        with self._read_gate((table,)):
            if idx is not None:
                with self._table_lock(table):
                    raw: List[Dict[str, Any]] = []
                    for k in keys:
                        raw.extend(self._registry.index.find(
                            table, idx, self._feed_key_value(table, key_column, k)))
                    raw = self._copy_rows(table, raw)
            else:
                raw = self._select_nowait(table, lambda r: str(r.get(key_column)) in keys)
        raw = [r for r in raw if str(r.get(key_column)) in keys]
        if p is None:
            return raw
        return self._sec_strip(self._sec_gate.read(table, raw, p),
                               self._sec_hidden_cols(table, p))

    def _sec_retrieval_select(self, hits: List[Dict[str, Any]], kind: str,
                              id_field: str, p: Any) -> List[Tuple[Dict[str, Any], Any, Any, Any]]:
        """Visible hits as (hit, table, spec, viewer row) in input order.

        Sourceless hits (no feed source table) are kept only for an RLS-bypass
        principal (table/spec/row None). A table whose indexed columns are not
        all raw-visible to ``p`` drops every hit (matched on hidden text).
        Raises on any lookup error (the caller fails closed).
        """
        g = self._sec_gate
        admin = g.bypasses(p)
        ids = self._feed_ids()
        cs = self._registry.col_security
        roles = set(p.roles or ())
        slots: List[Any] = [None] * len(hits)
        groups: Dict[str, List[Tuple[int, Dict[str, Any], str]]] = {}
        for i, h in enumerate(hits):
            did = str(h.get(id_field))
            table, key = h.get('table'), h.get('key')
            if table is None and ':' in did:
                t, k = did.split(':', 1)
                if kind in self._feed_tables.get(t, {}) and did in ids.get(t, ()):
                    table, key = t, k
            if not isinstance(table, str) or is_internal_table(table) \
                    or kind not in self._feed_tables.get(table, {}):
                if admin:
                    slots[i] = (h, None, None, None)
                continue
            if key is None:
                key = did.split(':', 1)[-1]
            groups.setdefault(table, []).append((i, h, str(key)))
        for table, items in groups.items():
            if not self.security_can_read(table, p):
                continue
            vis = self.security_visible_columns_for(table, p)
            if vis is None:
                continue
            spec = self._feed_tables[table][kind]
            kc = spec.get('key_column')
            if kc is None:
                continue
            if kind == 'fts':
                needed = list(spec.get('columns') or ())
            else:
                needed = [spec.get('vector_column')]
            needed += [c for c in (spec.get('fields_column'), spec.get('metadata_column')) if c]
            needed.append(kc)

            def raw_visible(c: str) -> bool:
                if c not in vis:
                    return False
                return cs is None or cs.column_access(cs.get_policy(table, c), roles) == 'raw'
            if not all(raw_visible(c) for c in needed):
                continue  # matched on / would return hidden or masked data
            rows = {str(r.get(kc)): r for r in
                    self.rows_by_keys(table, kc, {k for _, _, k in items})}
            for i, h, k in items:
                r = rows.get(k)
                if r is not None:
                    slots[i] = (h, table, spec, r)
        return [s for s in slots if s is not None]

    @staticmethod
    def _sec_retr_meta(spec: Dict[str, Any], table: str, row: Dict[str, Any]) -> Any:
        """Vector metadata rebuilt from the viewer's row (as the feed builds it)."""
        mc = spec.get('metadata_column')
        if mc:
            v = row.get(mc)
            return json.loads(v) if v is not None else {}
        return {'table': table, 'key': row.get(spec['key_column'])}

    def _sec_retrieval_filter(self, hits: List[Dict[str, Any]], kind: str,
                              id_field: str, p: Any = None) -> List[Dict[str, Any]]:
        """The single retrieval visibility filter (SEC-RETR-VIS).

        For a bound non-superuser: drops hits whose source row is not visible
        (ACL, secure table, RLS), whose indexed columns are hidden or masked,
        and sourceless hits (admin only); rebuilds the payload from the
        viewer's row; strips raw FTS scores (rank only). Never returns counts.
        Any error: audited, [] (fail closed). Callers cut to k afterwards.
        """
        if p is None:
            p = self._sec_retr_principal()
            if p is None:
                return hits
        try:
            sel = self._sec_retrieval_select(hits, kind, id_field, p)
            out = []
            for h, table, spec, row in sel:
                if kind == 'fts':
                    item = {k: v for k, v in h.items() if k != 'score'}
                    if table is not None:
                        item = {'doc_id': h.get('doc_id'), 'table': table,
                                'key': row.get(spec['key_column'])}
                else:
                    item = dict(h)
                    if table is not None:
                        item['metadata'] = self._sec_retr_meta(spec, table, row)
                        if 'vector' in item:
                            v = row.get(spec['vector_column'])
                            item['vector'] = [float(x) for x in v] if v is not None else None
                out.append(item)
            return out
        except Exception as exc:  # noqa: BLE001 - fail closed
            try:
                self._sec_audit.log_access_denied(
                    getattr(p, 'user', None), 'table', '*', 'SELECT',
                    reason=f"retrieval filter failed: {type(exc).__name__}",
                    tenant_id=(getattr(p, 'attributes', None) or {}).get('tenant_id'))
            except Exception:  # noqa: BLE001
                pass
            return []

    def _sec_retr_page(self, fetch: Any, kind: str, id_field: str, k: int,
                       p: Any) -> List[Dict[str, Any]]:
        """Up to ``k`` visible hits: the trusted candidate window starts at
        k*4+16 and doubles (to a cap) until k visible hits or exhaustion, so
        hidden matches cannot crowd visible ones out."""
        if k <= 0:
            return []
        cap = self._SEC_RETR_MAX_CANDIDATES
        n = min(k * 4 + 16, cap)
        out: List[Dict[str, Any]] = []
        seen: set = set()
        while True:
            cands = fetch(n)
            new = []
            for h in cands:
                hid = str(h.get(id_field))
                if hid not in seen:
                    seen.add(hid)
                    new.append(h)
            out.extend(self._sec_retrieval_filter(new, kind, id_field, p))
            if len(out) >= k or len(cands) < n or n >= cap:
                return out[:k]
            n = min(n * 2, cap)

    def _sec_view_rows(self, name: str) -> List[Dict[str, Any]]:
        """Evaluate view ``name`` as the bound principal (base reads gated)."""
        views = self._registry.views
        view = views.get_view(name)
        if view is None:
            return views.query_view(name)  # raises the usual unknown-view error
        run = getattr(views, '_execute_with_relations', None)
        rels = {d: self._sec_view_rows(d) for d in views.view_dependencies(name)}
        if run is not None:
            res = run(view.definition.query, rels)
        else:
            res = self._registry.query_sql.execute(view.definition.query)
        return [dict(r) for r in res] if isinstance(res, list) else res

    def _wire_sql_returning_mask(self) -> None:
        """Mask RETURNING rows (full row images, before projection)."""
        qs = getattr(self._registry, 'query_sql', None)
        orig = getattr(qs, '_execute_returning', None)
        if orig is None:
            return
        import re
        from services.data_plane.optional.query import sql_expr as _x

        def returning(plan: Dict[str, Any], _orig=orig, _qs=qs) -> List[Dict[str, Any]]:
            p = self._sec_principal() if _SEC_CURRENT.get() is not None else None
            if p is None:
                return _orig(plan)
            hidden = self._sql_vis(plan['table'], p)
            if plan.get('returning') == '*':
                rows = self._sec_gate.mask_only(plan['table'], _orig(plan), p)
                return self._sec_strip(rows, hidden)
            full = _orig({**plan, 'returning': '*'})
            full = self._sec_strip(self._sec_gate.mask_only(plan['table'], full, p), hidden)
            table = plan['table']
            items = []
            for c in plan['returning']:
                m = re.match(r'^(.*\S)\s+AS\s+("?)([A-Za-z_]\w*)\2$', c, re.IGNORECASE | re.DOTALL)
                if m:
                    expr, nm = m.group(1).strip(), m.group(3)
                else:
                    expr, nm = _x.split_implicit_alias(c)
                    nm = nm or c
                if re.fullmatch(r'[A-Za-z_]\w*', expr):
                    items.append((nm, lambda r, _c=expr: r.get(_c)))
                else:
                    items.append((nm, _qs._row_eval(expr, table, plan.get('table_alias'))))
            return [{nm: fn(r) for nm, fn in items} for r in full]
        qs._execute_returning = returning

    # -- policy administration (persisted in <data_dir>/security.json) ----------

    def security_set_secure(self, table: str, secure: bool = True) -> None:
        """Mark ``table`` default-deny for bound principals (no policy -> no access)."""
        self._sec_gate.set_secure(table, secure)
        self._sec_save()

    def security_is_secure(self, table: str) -> bool:
        """True if ``table`` is default-deny.

        AUD27-2: a bound principal that cannot read ``table`` gets the answer
        for a missing table (False), so this is no existence oracle.
        """
        if self._sec_principal() is not None and not self.security_can_read(table):
            return False
        return self._sec_gate.is_secure(table)

    def security_add_rls_policy(self, table: str, name: str, column: Optional[str] = None,
                                match: str = 'user', operations: Any = ('ALL',),
                                filter_fn: Any = None, check_fn: Any = None,
                                description: str = '') -> None:
        """Add a row-level security policy.

        Declarative form (persisted): rows pass when ``row[column]`` equals the
        principal's user (``match='user'``), tenant attribute (``'tenant'``) or
        attribute ``x`` (``'attr:x'``). A custom ``filter_fn(row, ctx)`` is
        honoured but memory-only (not persisted).

        Raises:
            ValueError: unknown operation/match, or neither column nor filter_fn.
        """
        from services.data_plane.optional.security.row_level_security import (
            RLSOperation, RLSPolicy)
        try:
            ops = {RLSOperation[str(o).upper()] for o in operations}
        except KeyError:
            raise ValueError(f"unknown RLS operation in {operations!r}")
        spec = None
        if filter_fn is None:
            if not column:
                raise ValueError("security_add_rls_policy needs column= or filter_fn=")
            if match not in self._SEC_MATCH and not str(match).startswith('attr:'):
                raise ValueError(f"unknown match {match!r} (user, tenant, attr:<name>)")
            filter_fn = self._sec_match_fn(column, match)
            spec = {'table': table, 'name': name, 'column': column, 'match': match,
                    'operations': sorted(o.name for o in ops), 'description': description}
        with self._sec_lock:
            self._sec_rls.remove_policy(table, name)
            self._sec_rls.add_policy(RLSPolicy(name=name, table=table, operations=ops,
                                               filter_fn=filter_fn, check_fn=check_fn,
                                               description=description))
            self._sec_rls_defs = [d for d in self._sec_rls_defs
                                  if not (d['table'] == table and d['name'] == name)]
            if spec is not None:
                self._sec_rls_defs.append(spec)
        self._sec_save()

    @staticmethod
    def _sec_match_fn(column: str, match: str) -> Any:
        if match == 'user':
            return lambda row, ctx: row.get(column) == ctx.user_id
        if match == 'tenant':
            return lambda row, ctx: (ctx.tenant_id is not None
                                     and row.get(column) == ctx.tenant_id)
        attr = match[5:]
        return lambda row, ctx: (attr in ctx.attributes
                                 and row.get(column) == ctx.attributes[attr])

    def security_remove_rls_policy(self, table: str, name: str) -> bool:
        """Remove an RLS policy. Returns True if it existed."""
        with self._sec_lock:
            removed = self._sec_rls.remove_policy(table, name)
            self._sec_rls_defs = [d for d in self._sec_rls_defs
                                  if not (d['table'] == table and d['name'] == name)]
        if removed:
            self._sec_save()
        return removed

    def security_list_rls_policies(self, table: Optional[str] = None) -> List[Dict[str, Any]]:
        """Describe RLS policies (name, table, operations, persisted)."""
        out = []
        persisted = {(d['table'], d['name']) for d in self._sec_rls_defs}
        for t, pols in list(self._sec_rls._policies.items()):
            if table is not None and t != table:
                continue
            for pol in pols:
                out.append({'table': t, 'name': pol.name, 'enabled': pol.enabled,
                            'operations': sorted(o.name for o in pol.operations),
                            'persisted': (t, pol.name) in persisted})
        return out

    def security_set_user(self, user: str, roles: Any = (),
                          attributes: Optional[Dict[str, Any]] = None,
                          disabled: bool = False) -> None:
        """Register the roles/attributes the network and gateway bind for ``user``.

        ``disabled=True`` makes :meth:`security_principal_for` fail closed.
        """
        with self._sec_lock:
            self._sec_users[user] = {'roles': sorted(set(roles)),
                                     'attributes': dict(attributes or {}),
                                     'disabled': bool(disabled)}
        self._sec_save()

    def security_principal_for(self, user: str) -> Any:
        """Principal for an authenticated ``user`` (registered roles, else none).

        Raises:
            PermissionError: the user is disabled.
        """
        from services.data_plane.optional.security.context import Principal
        info = self._sec_users.get(user) if self._sec_gate is not None else None
        if info is None:
            return Principal(user)
        if info.get('disabled'):
            raise PermissionError(f"user '{user}' is disabled")
        return Principal(user, frozenset(info.get('roles', ())),
                         dict(info.get('attributes', {})))

    def security_audit_log(self) -> Any:
        """The AuditLogger receiving ACCESS_DENIED events."""
        return self._sec_audit

    def audit_verify(self, all_segments: bool = False) -> Dict[str, Any]:
        """Verify the audit log HMAC chain (admin only, AUD27-3).

        Returns AuditLogger.verify()'s dict: ``ok``, ``mode``, ``path``,
        ``count``, ``last_mac``, ``tampered_at_open``, ``failure`` ...
        """
        self._sec_require_admin('audit_verify')
        if not isinstance(all_segments, bool):
            raise ValueError("all_segments must be a bool")
        return self._sec_audit.verify(all_segments=all_segments)

    def audit_query(self, user_id: Optional[str] = None,
                    actions: Optional[List[str]] = None,
                    resource_type: Optional[str] = None,
                    resource_name: Optional[str] = None,
                    start_time: Optional[Any] = None,
                    end_time: Optional[Any] = None,
                    success_only: Optional[bool] = None,
                    severity: Optional[List[str]] = None,
                    limit: int = 100, offset: int = 0) -> List[Dict[str, Any]]:
        """Query audit events newest first, as plain dicts (admin only, AUD27-3).

        ``actions`` / ``severity`` take enum names or values (e.g.
        ``'ACCESS_DENIED'``); ``start_time`` / ``end_time`` are datetimes or
        ISO strings; ``limit`` is 0..10000, ``offset`` >= 0.

        Raises:
            ValueError: an unknown action/severity or a bad bound.
        """
        self._sec_require_admin('audit_query')
        from datetime import datetime as _dt
        from services.data_plane.optional.security.audit_log import AuditAction, AuditSeverity

        def _enums(vals: Any, cls: Any, what: str) -> Optional[List[Any]]:
            if vals is None:
                return None
            if isinstance(vals, (str, cls)):
                vals = [vals]
            out = []
            for v in vals:
                if isinstance(v, cls):
                    out.append(v)
                    continue
                if not isinstance(v, str):
                    raise ValueError(f"{what} must be strings")
                m = cls.__members__.get(v.upper())
                if m is None:
                    m = next((x for x in cls if x.value == v), None)
                if m is None:
                    raise ValueError(f"unknown audit {what}")
                out.append(m)
            return out

        def _time(v: Any, what: str) -> Optional[Any]:
            if v is None or isinstance(v, _dt):
                return v
            if isinstance(v, str):
                try:
                    return _dt.fromisoformat(v)
                except ValueError:
                    pass
            raise ValueError(f"{what} must be a datetime or ISO string")

        for nm, v in (('user_id', user_id), ('resource_type', resource_type),
                      ('resource_name', resource_name)):
            if v is not None and not isinstance(v, str):
                raise ValueError(f"{nm} must be a string")
        if success_only is not None and not isinstance(success_only, bool):
            raise ValueError("success_only must be a bool or None")
        for nm, v, hi in (('limit', limit, 10000), ('offset', offset, None)):
            if isinstance(v, bool) or not isinstance(v, int) or v < 0 \
                    or (hi is not None and v > hi):
                raise ValueError(f"{nm} out of range")
        events = self._sec_audit.query(
            user_id=user_id, actions=_enums(actions, AuditAction, 'action'),
            resource_type=resource_type, resource_name=resource_name,
            start_time=_time(start_time, 'start_time'), end_time=_time(end_time, 'end_time'),
            success_only=success_only, severity=_enums(severity, AuditSeverity, 'severity'),
            limit=limit, offset=offset)
        return [e.to_dict() for e in events]

    def _sec_save(self) -> None:
        """Persist policies + secure flags atomically (durable_io) for file/lsm storage."""
        if not self._sec_path or self._sec_gate is None:
            self._sec_ship()
            return
        import json
        from services.data_plane.core.storage.engines.column_store import durable_io
        cols = []
        for pol in list(self._registry.col_security._policies.values()):
            if pol.mask_fn is not None:
                continue  # custom callables are memory-only
            cols.append({'table': pol.table, 'column': pol.column,
                         'allowed_roles': sorted(pol.allowed_roles),
                         'visible_roles': sorted(pol.visible_roles),
                         'masking_type': pol.masking_type.name,
                         'mask_value': pol.mask_value, 'enabled': pol.enabled})
        with self._sec_lock:
            doc = {'version': 1, 'secure': sorted(self._sec_gate._secure),
                   'rls_policies': list(self._sec_rls_defs), 'column_policies': cols,
                   'users': dict(self._sec_users)}
            data = json.dumps(doc, indent=2, sort_keys=True).encode('utf-8')
            sync = getattr(self, '_index_sync', 'fsync') != 'none'
            configured = bool(doc['secure'] or doc['rls_policies'] or doc['column_policies']
                              or doc['users'])
            if configured:  # marker first: a crash between leaves marker + old file (hash mismatch -> refuse)
                import hashlib
                durable_io.atomic_write_bytes(self._sec_path + '.marker',
                                              hashlib.sha256(data).hexdigest().encode(), sync=sync)
            durable_io.atomic_write_bytes(self._sec_path, data, sync=sync)
            if not configured:
                import os
                try:
                    os.remove(self._sec_path + '.marker')
                except FileNotFoundError:
                    pass
        self._sec_ship()

    def _sec_load(self) -> None:
        """Load security.json; a corrupt file raises (fail closed, never silently open)."""
        import hashlib, json, os
        marker = self._sec_path + '.marker'
        if os.path.exists(marker):
            # Fail closed: security was configured; a missing/emptied/altered file
            # must not open the database without its policies.
            with open(marker, 'rb') as f:
                want = f.read().decode('ascii', 'replace').strip()
            try:
                with open(self._sec_path, 'rb') as f:
                    got = hashlib.sha256(f.read()).hexdigest()
            except OSError:
                got = None
            if got != want:
                raise RuntimeError(f"{self._sec_path} is missing or does not match its "
                                   f"marker; refusing to open without security policies")
        if not os.path.exists(self._sec_path):
            return
        try:
            with open(self._sec_path, 'rb') as f:
                doc = json.loads(f.read().decode('utf-8'))
            if not isinstance(doc, dict):
                raise ValueError("not an object")
        except (OSError, ValueError) as e:
            raise RuntimeError(f"corrupt {self._sec_path}: {e}") from e
        from services.data_plane.optional.security.column_security import (
            ColumnPolicy, MaskingType)
        from services.data_plane.optional.security.row_level_security import (
            RLSOperation, RLSPolicy)
        for t in doc.get('secure', []):
            self._sec_gate.set_secure(t, True)
        for d in doc.get('rls_policies', []):
            self._sec_rls.add_policy(RLSPolicy(
                name=d['name'], table=d['table'],
                operations={RLSOperation[o] for o in d.get('operations', ['ALL'])},
                filter_fn=self._sec_match_fn(d['column'], d.get('match', 'user')),
                description=d.get('description', '')), warn=False)
            self._sec_rls_defs.append(d)
        # AUD27-8-ENG: policies load one at a time, so check write coverage
        # once per table after all are loaded (no false warning on reopen).
        for t in sorted({d['table'] for d in doc.get('rls_policies', [])}):
            self._sec_rls.check_write_coverage(t)
        for d in doc.get('column_policies', []):
            self._registry.col_security.add_policy(ColumnPolicy(
                table=d['table'], column=d['column'],
                allowed_roles=set(d.get('allowed_roles', [])),
                visible_roles=set(d.get('visible_roles', ['*'])),
                masking_type=MaskingType[d.get('masking_type', 'FULL')],
                mask_value=d.get('mask_value', '***'), enabled=d.get('enabled', True)))
        self._sec_users.update(doc.get('users', {}))

    _SQL_DDL_HEADS = frozenset({'CREATE', 'DROP', 'ALTER', 'RENAME',  # not TRUNCATE (AUD28-DDL-1: DELETE rights)
                                'GRANT', 'REVOKE', 'VACUUM', 'REINDEX', 'COMMENT'})

    def _sec_dml_view(self, table: str, query: Any, data: Any,
                      hidden: Optional[set] = None) -> Tuple[Any, Any]:
        """UPDATE/DELETE as a bound principal: the WHERE (dict or callable) and a
        callable SET see only the row view SELECT would return (RLS-invisible rows
        never match, masked columns show masked values), so DML can't be used as
        an oracle on hidden data."""
        p = self._sec_principal()
        g = self._sec_gate
        if isinstance(query, dict):  # AUD30-UNSET-F3: static, before any data check
            self._sec_refuse_masked_refs(table, list(query.keys()))
        if callable(data) and _SEC_ANALYSED_SET.get() is not data:
            self._sec_refuse_masked_callable(table)
        if callable(query) and _SEC_ANALYSED_PRED.get() is not query:
            self._sec_refuse_masked_callable(table, 'predicate')  # AUD30-UNSET-F3a
        if p is None or not g.table_restricted(table):
            return query, data
        hcols = self._sec_write_hidden(table)  # SEC-WRITE-VIS: hidden == missing
        strict_set = False
        if hcols:
            try:  # column store rejects an unknown SET column; row engines ignore it
                strict_set = (self._registry.storage.get_engine_type(table) == 'column'
                              or self._strict_fields(table) is not None)
            except Exception:  # noqa: BLE001
                strict_set = False

        def hide(d: Dict[str, Any]) -> Dict[str, Any]:
            if not any(k in hcols for k in d):
                return d
            if strict_set:  # sentinel: same error as a missing column (remapped in update)
                return {('\x00' + k if k in hcols else k): v for k, v in d.items()}
            return {k: v for k, v in d.items() if k not in hcols}
        if hcols and isinstance(data, dict):
            data = hide(data)
        pred = self._registry.execution._build_predicate(query)

        def strip(v: Optional[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
            if v is None or not hcols:
                return v
            return {k: x for k, x in v.items() if k not in hcols}

        def view_pred(r: Dict[str, Any]) -> bool:
            v = strip(g.view_row(table, r, p))
            if v is None:
                if hidden is not None:
                    try:
                        if pred(r):  # hidden row the raw WHERE would have touched
                            hidden.add(repr(sorted(r.items(), key=lambda kv: str(kv[0]))))
                    except Exception:  # noqa: BLE001
                        pass
                return False
            try:
                return bool(pred(v))
            except Exception as e:  # noqa: BLE001
                if self._sec_masked_cmp_error(e, v):
                    return False  # masked value vs typed literal
                raise
        if callable(data):
            fn = data

            def view_data(old: Dict[str, Any]) -> Any:
                v = strip(g.view_row(table, old, p))
                out = fn(v if v is not None else strip(old))
                if hcols and isinstance(out, dict):
                    out = hide(out)
                return out
            data = view_data
        return view_pred, data

    def _sec_masked_write_cols(self, table: str, cols: Any) -> List[str]:
        """AUD30-UNSET-F3: schema columns among ``cols`` (root of a dotted path,
        case-insensitive) that are MASKED (not hidden) for the bound principal.
        Empty for an unbound caller or a principal that sees raw values."""
        if _SEC_CURRENT.get() is None:
            return []
        p = self._sec_principal()
        if p is None or self._sec_gate is None:
            return []
        try:
            schema = self._registry.catalog.get_schema(table)
        except Exception:  # noqa: BLE001 - unknown table: the write path decides
            if self._sec_view_name(table) is not None:
                return self._sec_masked_view_cols(table, cols)
            return []
        lower = {c.lower(): c for c in schema if isinstance(c, str)}
        roots: List[str] = []
        for c in cols:
            if isinstance(c, str):
                r = lower.get(c.split('.')[0].lower())
                if r is not None and r not in roots:
                    roots.append(r)
        if not roots:
            return []
        try:
            vis = self.security_visible_columns_for(table, p)
        except Exception:  # noqa: BLE001
            vis = None
        out = []
        for r in roots:
            if vis is not None and r not in vis:
                continue  # hidden == missing: never named in the error
            if self._sec_masks_for(table, r, p):
                out.append(r)
        return out

    def _sec_refuse_masked_refs(self, table: str, cols: Any) -> None:
        """AUD30-UNSET-F3: a write predicate (or SET right-hand side, ON CONFLICT
        target, upsert key) naming a masked column raises PermissionError for a
        bound non-superuser. Static: independent of the table's rows.

        Raises:
            PermissionError: a referenced column is masked for the principal.
        """
        bad = self._sec_masked_write_cols(table, cols)
        if bad:
            raise PermissionError(
                f"column '{bad[0]}' is masked for {self._sec_principal().user}; "
                f"it cannot be used in a write predicate")

    #: AUD30-UNSET-F3 round 3: view-on-view lineage depth cap.
    _SEC_VIEW_LINEAGE_DEPTH = 16
    #: Lineage marker: the base columns of a view column cannot be determined.
    _SEC_UNKNOWN = None

    def _sec_view_name(self, name: Any) -> Optional[str]:
        """Stored name of view ``name`` (case-insensitive) unless a table of that
        name exists (tables shadow views); None otherwise."""
        views = self._registry.views
        if views is None or not isinstance(name, str):
            return None
        try:
            if self._registry.storage.table_exists(name):
                return None
            if views.get_view(name) is not None:
                return name
            low = name.lower()
            for v in views.list_views():
                if v.lower() == low:
                    return v
        except Exception:  # noqa: BLE001 - no views state
            return None
        return None

    def _sec_view_lineage(self, view: str, depth: int = 0) -> Optional[Tuple[Dict[str, Any], set]]:
        """AUD30-UNSET-F3 round 3: ``({out_col_lower: {(base_table, col)} | None}, row_deps)``
        of a view, resolved through views it reads (depth capped). A column maps
        to None when its base columns cannot be determined; ``row_deps`` are the
        base columns the view's row set depends on (WHERE / JOIN ON / GROUP BY /
        HAVING). None for a view whose shape cannot be analysed at all."""
        if depth > self._SEC_VIEW_LINEAGE_DEPTH:
            return None
        name = self._sec_view_name(view)
        qs = self._registry.query_sql
        if name is None or qs is None:
            return None
        try:
            plan = qs._parse(self._registry.views.get_view(name).definition.query)
        except Exception:  # noqa: BLE001 - unparsable: unknown shape
            return None
        if not isinstance(plan, dict) or plan.get('type') != 'SELECT' \
                or not isinstance(plan.get('table'), str):
            return None
        from services.data_plane.optional.query import sql_expr as _x
        # Frame: NAME/ALIAS (upper) -> {col_lower: deps|None}
        frames: Dict[str, Dict[str, Any]] = {}
        order: List[Dict[str, Any]] = []
        row_deps: set = set()
        srcs = [(plan['table'], plan.get('table_alias'))]
        for j in plan.get('joins') or ():
            if not isinstance(j, dict) or not isinstance(j.get('table'), str):
                return None
            srcs.append((j['table'], j.get('alias')))
        for t, alias in srcs:
            if self._sec_view_name(t) is not None:
                sub = self._sec_view_lineage(t, depth + 1)
                if sub is None:
                    return None
                cmap, rd = sub
                row_deps |= rd
            else:
                try:
                    schema = self._registry.catalog.get_schema(t)
                except Exception:  # noqa: BLE001 - CTE / unknown relation
                    return None
                cmap = {c.lower(): {(t, c)} for c in schema if isinstance(c, str)}
            frames[(alias or t).upper()] = cmap
            order.append(cmap)

        def resolve(ref: Any) -> Any:
            low = ref.name.lower()
            if ref.qual is not None:
                fr = frames.get(ref.qual.upper())
                return fr.get(low) if fr is not None and low in fr else None
            for fr in order:
                if low in fr:
                    return fr[low]
            return None

        def deps_of(node: Any) -> Any:
            out: set = set()
            ok = [True]

            def walk(n: Any) -> None:
                if isinstance(n, _x.ColumnRef):
                    if n.name == '*':
                        for fr in order:
                            for d in fr.values():
                                if d is None:
                                    ok[0] = False
                                else:
                                    out.update(d)
                        return
                    d = resolve(n)
                    if d is None:
                        ok[0] = False
                    else:
                        out.update(d)
                elif isinstance(n, _x.Subquery):
                    ok[0] = False  # subquery in a view expression: not analysed
                elif isinstance(n, dict):
                    for v in n.values():
                        walk(v)
                elif isinstance(n, (list, tuple)):
                    for v in n:
                        walk(v)
                elif isinstance(n, _x.Node) and hasattr(n, '__dataclass_fields__'):
                    for f in n.__dataclass_fields__:
                        walk(getattr(n, f))
            walk(node)
            return out if ok[0] else None

        def text_deps(text: Any) -> Any:
            if not isinstance(text, str):
                return None
            node = qs._expr_refs_node(text)
            return None if node is None else deps_of(node)

        # Row-set dependencies: anything the view filters / joins / groups on.
        for key in ('where_ast', 'having_ast', 'group_ast'):
            if plan.get(key) is not None:
                d = deps_of(plan[key])
                if d is None:
                    return None
                row_deps |= d
        if plan.get('where_ast') is None and plan.get('where_sql'):
            d = text_deps(plan['where_sql'])
            if d is None:
                return None
            row_deps |= d
        if plan.get('having') and plan.get('having_ast') is None:
            return None
        for j in plan.get('joins') or ():
            if j.get('on_ast') is not None:
                d = deps_of(j['on_ast'])
            elif j.get('on_text'):
                d = text_deps(j['on_text'])
            else:
                d = set()
            if d is None:
                return None
            row_deps |= d
        if plan.get('group_by') and plan.get('group_ast') is None:
            return None

        lineage: Dict[str, Any] = {}
        cols = plan.get('columns')
        if cols == '*':
            for fr in order:
                for c, d in fr.items():
                    lineage.setdefault(c, d)
        elif isinstance(cols, list):
            for c in cols:
                if isinstance(c, str):
                    m = re.match(r'^\s*(?:(\w+)\.)?(\w+|\*)\s*(?:(?:AS\s+)?(\w+))?\s*$',
                                 c, re.IGNORECASE)
                    if not m:
                        return None
                    if m.group(2) == '*':
                        fr = frames.get(m.group(1).upper()) if m.group(1) else None
                        for fm in ([fr] if fr is not None else order):
                            for k, d in fm.items():
                                lineage.setdefault(k, d)
                        continue
                    ref = _x.ColumnRef(qual=m.group(1), name=m.group(2))
                    lineage[(m.group(3) or m.group(2)).lower()] = resolve(ref)
                elif isinstance(c, dict):
                    out_name = c.get('alias') or c.get('name')
                    if not isinstance(out_name, str):
                        return None
                    if 'expr_ast' in c:
                        lineage[out_name.lower()] = deps_of(c['expr_ast'])
                    elif isinstance(c.get('name'), str):
                        lineage[out_name.lower()] = text_deps(c['name'])
                    else:
                        lineage[out_name.lower()] = None
                else:
                    return None
        else:
            return None
        for a in plan.get('aggregates') or ():
            if not isinstance(a, dict):
                return None
            out_name = a.get('alias') or (
                f"{a.get('function')}({a.get('column') or '*'})")
            col = a.get('column')
            lineage[str(out_name).lower()] = (
                set() if col in (None, '*') else text_deps(col))
        return lineage, row_deps

    def _sec_view_columns(self, view: str) -> Any:
        """Lower-cased output columns of a view (None if its shape is unknown)."""
        lin = self._sec_view_lineage(view)
        return None if lin is None else set(lin[0])

    def _sec_masked_view_cols(self, view: str, cols: Any) -> List[str]:
        """AUD30-UNSET-F3 round 3: view columns among ``cols`` deriving from a
        base column masked for the bound principal. A column (or a whole view)
        whose lineage is unknown counts as masked when any base table of the view
        has a masked column (fail closed). A masked row dependency (the view
        filters on a masked column) marks every referenced view column."""
        p = self._sec_principal()
        names = [c.split('.')[0] for c in cols if isinstance(c, str)]
        if not names or p is None:
            return []
        cache: Dict[Tuple[str, str], bool] = {}

        def masked(t: str, c: str) -> bool:
            k = (t, c)
            if k not in cache:
                try:
                    vis = self.security_visible_columns_for(t, p)
                except Exception:  # noqa: BLE001
                    vis = None
                cache[k] = (vis is None or c in vis) and bool(self._sec_masks_for(t, c, p))
            return cache[k]

        def any_base_masked() -> bool:
            try:
                tables = self._view_tables(self._sec_view_name(view) or view)
            except Exception:  # noqa: BLE001
                return True
            for t in tables:
                try:
                    schema = self._registry.catalog.get_schema(t)
                except Exception:  # noqa: BLE001
                    return True
                if any(masked(t, c) for c in schema if isinstance(c, str)):
                    return True
            return False

        lin = self._sec_view_lineage(view)
        if lin is None:
            return list(dict.fromkeys(names)) if any_base_masked() else []
        lineage, row_deps = lin
        row_masked = any(masked(t, c) for t, c in row_deps)
        out: List[str] = []
        for n in names:
            d = lineage.get(n.lower(), self._SEC_UNKNOWN)
            if row_masked or (d is None and any_base_masked()) \
                    or (d is not None and any(masked(t, c) for t, c in d)):
                if n not in out:
                    out.append(n)
        return out

    def _sec_refuse_masked_callable(self, table: str, what: str = 'SET') -> None:
        """AUD30-UNSET-F3 (c): a callable SET cannot be analysed; refuse it for a
        bound non-superuser when ``table`` has any masked column.

        Raises:
            PermissionError: the table has a column masked for the principal.
        """
        try:
            cols = list(self._registry.catalog.get_schema(table).keys())
        except Exception:  # noqa: BLE001
            return
        bad = self._sec_masked_write_cols(table, cols)
        if bad:
            raise PermissionError(
                f"column '{bad[0]}' is masked for {self._sec_principal().user}; "
                f"a callable {what} is not allowed on this table")

    def _sec_masks_for(self, table: str, column: str, p: Any) -> bool:
        """True if ``column`` of ``table`` is masked/hidden for principal ``p``."""
        if p is None or self._sec_gate is None:
            return False
        cols = self._registry.col_security
        pol = cols.get_policy(table, column)
        if pol is None or not pol.enabled:
            return False
        sentinel = object()
        return cols.mask_value(sentinel, pol, set(p.roles)) is not sentinel

    def _sec_require_role(self, kind: str, what: str) -> None:
        """Enforce a method class for the bound principal (none bound = trusted).

        admin: security administration, backup, cluster/user admin -- always
        needs an RLS-bypass role. ddl: schema changes -- needs one once any
        policy or secure table exists. read_any: reads the gate cannot filter
        (cached/derived results) -- denied on an active gate without bypass.
        """
        p = _SEC_CURRENT.get()
        g = self._sec_gate
        if p is None or g is None or g.bypasses(p):
            return
        acl = _SEC_ACL_STORE.get(what)
        if acl is not None and g.acl_governed(acl[0]):
            # AUD16-5: a governed blob/media namespace is decided by its ACL grant.
            if acl[1] != 'SELECT':
                g.table_writable(acl[0], acl[1], p)
            elif not g._acl_allows(acl[0], p, 'SELECT'):
                g._deny(acl[0], 'SELECT', p, "no ACL SELECT grant")
            return
        # AUD16-5: DDL and stream_* need admin for any bound non-admin principal
        # (the denial never names the object: same answer whether it exists).
        if kind in ('admin', 'destructive', 'ddl') or what.startswith('stream_') \
                or g.active:
            g._deny('*', what.upper(), p, f"{what} requires an admin role")

    def _sec_advanced_search(self, fn: Any, name: str, *a: Any, **k: Any) -> Any:
        st = self.__dict__.get('_adv', {}).get(name)
        p = self._sec_principal()
        if p is None or st is None or not self._sec_gate.table_restricted(st['table']):
            return fn(self, name, *a, **k)
        spec, table = st['spec'], st['table']
        cols = [spec.get('column')] + list(spec.get('columns') or [])
        # AUD4-7-F1: an index whose column/key_column is HIDDEN (not just masked)
        # answers exactly like an unknown index name (hidden == missing).
        try:
            vis = self.security_visible_columns_for(table, p)
        except Exception:
            vis = None
        idx_cols = [c for c in cols + [spec.get('key_column')] if c]
        if vis is None or any(c not in vis for c in idx_cols):
            raise KeyError(f"Unknown advanced index: {name}")
        if any(c and self._sec_masks_for(table, c, p) for c in cols):
            return []  # search key over hidden values
        rows = fn(self, name, *a, **k)
        if spec.get('kind') == 'brin':  # gist/gin already read through select()
            rows = self._read_table(table, rows, p)
        return rows


# Every public DatabaseEngine method, classified for the security gate
# (tests/test_security_enforcement.py fails on an unclassified one).
#   read  -- row data, gated internally (RLS + masking)      write -- check_write inside
#   ddl / admin / read_any -- wrapped with _sec_require_role  exempt -- no table rows
_SEC_METHOD_CLASS: Dict[str, str] = {}
# AUD16-5: blob/media data methods -> (ACL object, privilege). When the object
# ('blob_store' / 'media_store', like 'kv_store') is ACL-governed, a bound
# non-admin needs that grant; otherwise the 'store'/'destructive' class applies.
_SEC_ACL_STORE: Dict[str, Tuple[str, str]] = {
    'blob_put': ('blob_store', 'INSERT'), 'blob_put_file': ('blob_store', 'INSERT'),
    'blob_delete': ('blob_store', 'DELETE'), 'blob_get': ('blob_store', 'SELECT'),
    'blob_iter': ('blob_store', 'SELECT'),
    'blob_list': ('blob_store', 'SELECT'), 'blob_stat': ('blob_store', 'SELECT'),
    'media_upload': ('media_store', 'INSERT'), 'media_delete': ('media_store', 'DELETE'),
    'media_download': ('media_store', 'SELECT'),
    'media_download_range': ('media_store', 'SELECT'),
    'media_get_metadata': ('media_store', 'SELECT'), 'media_list': ('media_store', 'SELECT'),
    # TSA-9: time-series metrics are one 'ts_store' ACL object (admin bypass).
    # Only while the SecurityGate is active (bound principal, enable_admin)
    # and 'ts_store' is ACL-governed does a non-admin need the grant (fail
    # closed); otherwise the method's role class applies, and with no gate
    # nothing is checked.
    'ts_write_point': ('ts_store', 'INSERT'), 'ts_write_batch': ('ts_store', 'INSERT'),
    'ts_read_latest': ('ts_store', 'SELECT'), 'ts_read_range': ('ts_store', 'SELECT'),
    'ts_aggregate': ('ts_store', 'SELECT'), 'ts_list_metrics': ('ts_store', 'SELECT'),
    'ts_stats': ('ts_store', 'SELECT'),
}
for _k, _names in {
    'read': '''select join find_by_index rows_by_keys begin_scan cs_scan execute_sql execute_json view_query
        fts_search fts_get_document fts_suggest vector_search vector_get kv_get kv_keys kv_scan kv_exists kv_ttl advanced_index_search
        cs_aggregate cs_pushdown_aggregate cs_get_column_stats mpp_query''',
    'write': '''insert update delete insert_batch insert_with_undo update_with_undo delete_with_undo
        kv_put kv_delete kv_expire sql_upsert cs_insert cs_insert_batch fts_add_document
        fts_remove_document vector_add vector_delete procedure_call udf_call
        annotation_set annotation_clear
        asset_put asset_get asset_list asset_delete asset_import asset_run''',
    'read_any': '''execute execute_aggregate sql_cte sql_window cache_get cache_lookup profile_query
        vector_batch_distance vector_cluster''',
    'ddl': '''create_table drop_table create_index create_advanced_index drop_advanced_index
        add_computed_column remove_computed_column constraint_add_check constraint_add_fk
        constraint_add_unique constraint_remove constraint_set_default cs_create_table cs_drop_table
        ddl_add_column ddl_drop_column ddl_rename_column fts_index_table vector_index_table
        view_create view_drop view_refresh trigger_register trigger_drop trigger_enable
        trigger_disable procedure_register procedure_drop udf_register udf_drop set_row_ttl
        compact_table vacuum purge_expired_rows kv_purge_expired''',
    'admin': '''security_add_column_policy security_remove_column_policy security_add_rls_policy
        security_remove_rls_policy security_set_secure security_set_user security_audit_log
        audit_verify audit_query cs_stats
        security_list_rls_policies security_principal_for security_get_visible_columns backup_create backup_create_incremental backup_pending_drops backup_restore
        backup_restore_resolve backup_list backup_export backup_import backup_cleanup
        backup_chain backup_restore_incremental create_snapshot
        enable_cdc disable_cdc cdc_subscribe cdc_poll cdc_ack cdc_unsubscribe
        add_replica remove_replica add_shard remove_shard split_shard rebalance ha_add_node
        ha_remove_node ha_get_cluster_info acl_grant acl_revoke acl_audit_orphans ensure_service_account role_create role_drop user_create user_drop
        user_authenticate backup_verify backup_rotate_key backup_key_status backup_delete user_list user_get user_change_password
        user_alter role_list role_grant role_revoke privilege_add replication_status
        engine_warnings maintenance_run_now maintenance_schedule maintenance_unschedule
        recover_from_wal checkpoint start_compaction stop_compaction alert_add_rule
        alert_remove_rule cache_invalidate cache_invalidate_query cache_put cache_store
        distributed_begin distributed_commit distributed_rollback saga_execute
        enable_mpp disable_mpp stream_create_ingestion stream_ingest stream_consume stream_ack
        stream_create_multipart stream_upload_part stream_complete_multipart''',
    # Non-table stores (blob / media / time-series / streams / observability) carry
    # no row policy: once security is configured they are admin-only (fail closed).
    'store': '''blob_put blob_put_file blob_get blob_iter blob_list blob_stat blob_verify media_upload media_delete
        media_download media_download_range media_get_metadata media_list ts_write_batch
        ts_write_point ts_read_latest ts_read_range ts_aggregate stream_start_upload
        stream_upload_chunk stream_complete_upload stream_get_status stream_list_sessions
        monitoring_record record_metric analytics_record_query analytics_slow_queries
        get_traces get_metrics start_trace end_trace alert_acknowledge alert_resolve
        get_table_stats get_stats explain_query optimize_query constraint_validate_record
        metrics_latency_percentiles metrics_throughput metrics_error_rate fts_count
        ts_stats ts_list_metrics
        alert_active alert_list_rules monitoring_get_stats monitoring_list_metrics health_status
        analytics_get_stats analytics_health_check''',
    # AUD6-6: procedure/trigger metadata (names, bodies) is admin-only. A bound
    # non-admin gets the answer for a missing object (hidden == missing).
    'proc_meta': '''procedure_list procedure_get procedure_exists trigger_list''',
    # Destructive / configuration changes of non-table stores and the engine itself.
    'destructive': '''close blob_delete blob_gc blob_auto_tier blob_set_compression blob_set_tier
        ts_apply_retention ts_downsample stream_cancel''',
    # exempt = no row values and no mutation:
    # txn_owner: the bound principal must own the txn (began it) or be admin.
    'txn_owner': '''commit_transaction rollback_transaction savepoint_mark rollback_to_savepoint
        commit_with_undo rollback_with_undo''',
    'exempt': '''as_user write_gate batch begin_transaction
        begin_transaction_with_undo transaction_info
        service_account_principal security_is_secure security_mask_row
        security_can_read security_visible_columns_for security_view_visible
        security_mask_rows list_tables table_exists get_schema get_columns get_table_engine
        get_available_engines get_computed_columns get_row_ttl list_advanced_indexes
        view_list schema_diff generate_migration
        ddl_get_operation_status ddl_get_schema_version acl_has_permission
        cache_stats cache_stats_query
        cs_list_tables fts_stats vector_stats get_compaction_stats
        get_replication_stats get_shard_for_key get_sharding_stats
        maintenance_list_tasks maintenance_stats media_stats
        mvcc_stats mvcc_shadow_stats stream_stats blob_stats blob_tier_stats
        cdc_current_lsn annotation_get annotation_list annotation_search
        annotation_load_error
        agent_create agent_rotate agent_revoke agent_list agent_get agent_update_scope
        agent_authenticate''',
    # UI2-8b agent_*: exempt from the wrapper because an owner manages its own
    # agents; admin-or-owner is enforced inside (_agent_check_manage / _agent_caller).
    # batch (BATCH-FSYNC) only postpones fsyncs; the writes inside are gated themselves.
    # Why exempt: BEGIN (records the owner) and write_gate only order/lock work whose
    # reads and writes are gated themselves; as_user refuses escalation itself;
    # security_principal_for is the server's pre-bind resolver; the rest return
    # catalog metadata, policy metadata, or aggregate service counters with no
    # row values (row counts per table are 'store': get_table_stats/get_stats).
}.items():
    for _n in _names.split():
        _SEC_METHOD_CLASS[_n] = _k


def _sec_wrap_methods() -> None:
    """Wrap ddl / admin / read_any methods with the role check (one ContextVar
    read when no principal is bound) and advanced_index_search with the gate."""
    for name, kind in _SEC_METHOD_CLASS.items():
        fn = DatabaseEngine.__dict__.get(name)
        if fn is None:
            continue
        if name == 'advanced_index_search':
            def adv(self, *a, _fn=fn, **k):
                # EXPL-500(1): accept the index name positionally or as name=
                if a:
                    iname, a = a[0], a[1:]
                elif 'name' in k:
                    iname = k.pop('name')
                else:
                    raise TypeError("advanced_index_search() missing required argument: 'name'")
                if _SEC_CURRENT.get() is None:
                    return _fn(self, iname, *a, **k)
                return self._sec_advanced_search(_fn, iname, *a, **k)
            setattr(DatabaseEngine, name, functools.wraps(fn)(adv))
        elif kind == 'txn_owner':
            def tw(self, txn_id, *a, _fn=fn, _name=name, **k):
                if _SEC_CURRENT.get() is not None:
                    self._sec_txn_owner(txn_id, _name)
                return _fn(self, txn_id, *a, **k)
            setattr(DatabaseEngine, name, functools.wraps(fn)(tw))
        elif kind == 'proc_meta':
            hidden = {'procedure_list': list, 'trigger_list': list,
                      'procedure_get': lambda: None, 'procedure_exists': lambda: False}[name]

            def pm(self, *a, _fn=fn, _hidden=hidden, **k):
                p = _SEC_CURRENT.get()
                g = self._sec_gate
                if p is not None and g is not None and not g.bypasses(p):
                    return _hidden()  # AUD6-6: same answer as for a missing object
                return _fn(self, *a, **k)
            setattr(DatabaseEngine, name, functools.wraps(fn)(pm))
        elif kind in ('ddl', 'admin', 'read_any', 'store', 'destructive'):
            def w(self, *a, _fn=fn, _kind=kind, _name=name, **k):
                if _SEC_CURRENT.get() is not None:
                    self._sec_require_role(_kind, _name)
                return _fn(self, *a, **k)
            setattr(DatabaseEngine, name, functools.wraps(fn)(w))


# PERF-WRAPPERS: the unwrapped public methods, snapshotted before any of the
# setattr wrapper layers below (sec / internal-read / poison+read-only / cdc /
# constraint-sanitize / follower / txn-idle). The outermost wrapper calls these
# directly when every layer would be a pass-through (iw in _txn_idle_wrap_methods; an instance attribute
# ``_slow_wrap = True`` forces the full chain).
_RAW_METHODS = {n: f for n, f in DatabaseEngine.__dict__.items()
                if not n.startswith('_') and callable(f)
                and not isinstance(f, (staticmethod, classmethod, type))}
_sec_wrap_methods()
# advanced_index_search's wrapper normalises its arguments (name= / positional):
# not a pure security layer, so the fast path keeps it.
_RAW_METHODS['advanced_index_search'] = DatabaseEngine.__dict__['advanced_index_search']


_TABLE_ARG_NAMES = ('table', 'table_name', 'left_table', 'right_table', 'object_name', 'tables')
# Answer as for a missing table instead of raising.
_INTERNAL_READ_FALSE = {'table_exists': False, 'security_can_read': False,
                        'security_is_secure': False}


#: Internal prefixes whose reads are hidden from a bound principal (see
#: DatabaseEngine._install_internal_read_guard; engine code runs in _trusted()).
_READ_GUARDED_PREFIXES = ('__ui_', '__fts_', '__vec_')


#: AUD30F-1: KV TTL side tables (``<kv table>__ttl``) are engine-internal too:
#: hidden == missing for a bound principal (admin included) on every read path,
#: and bound DML on them answers as a missing table. Unbound (trusted) code and
#: the KV service (run under ``_internal_dml`` by the ``kv_*`` facade) keep access.
KV_TTL_TABLES = frozenset({'kv_store__ttl'})


def _read_guarded(name: Any) -> bool:
    return isinstance(name, str) and (name.startswith(_READ_GUARDED_PREFIXES)
                                      or name in KV_TTL_TABLES)


def _internal_read_wrap_methods() -> None:
    """Every public method taking a table name refuses read-guarded internal
    tables for a bound principal (admin included) with the missing-table error."""
    import inspect
    for name, fn in list(DatabaseEngine.__dict__.items()):
        if name.startswith('_') or not callable(fn) or isinstance(fn, (staticmethod, classmethod)):
            continue
        try:
            params = list(inspect.signature(fn).parameters)[1:]
        except (TypeError, ValueError):
            continue
        idx = [(i, n) for i, n in enumerate(params) if n in _TABLE_ARG_NAMES]
        if not idx:
            continue

        def w(self, *a, _fn=fn, _idx=tuple(idx), _name=name, **k):
            if _SEC_CURRENT.get() is not None and not self._sql_ctx.internal_dml:
                for i, n in _idx:
                    v = a[i] if i < len(a) else k.get(n)
                    vals = v if isinstance(v, (list, tuple, set, frozenset)) else (v,)
                    for t in vals:
                        if _read_guarded(t) and not self._replaying_undo():
                            if _name in _INTERNAL_READ_FALSE:
                                return _INTERNAL_READ_FALSE[_name]
                            if _name == 'security_visible_columns_for':
                                return None
                            raise KeyError(f"Unknown table: {t}")
            return _fn(self, *a, **k)
        setattr(DatabaseEngine, name, functools.wraps(fn)(w))


_internal_read_wrap_methods()

# Poison choke point: once a txn-journal fsync failed, every public method that
# is not a pure read is refused (EnginePoisonedError). Reads, stats/health,
# close() and rollback stay allowed; execute_sql allows read statements only.
_POISON_ALLOWED = frozenset('''close rollback_transaction rollback_with_undo rollback_to_savepoint
    transaction_info blob_get blob_iter audit_verify audit_query blob_list blob_stat blob_verify media_download media_download_range
    media_get_metadata media_list ts_read_latest ts_read_range ts_aggregate stream_get_status
    stream_list_sessions get_traces get_table_stats get_stats explain_query optimize_query
    constraint_validate_record analytics_slow_queries security_audit_log security_list_rls_policies
    backup_list cache_get cache_lookup as_user backup_verify user_list user_get role_list
    replication_status procedure_exists procedure_get metrics_latency_percentiles
    metrics_throughput metrics_error_rate fts_count engine_warnings'''.split())
_POISON_SQL_READ = ('SELECT', 'SHOW', 'DESCRIBE', 'DESC', 'EXPLAIN', 'ROLLBACK', 'VALUES')


# AUD16-1: read-only mode reuses the poison choke point. On top of the poison
# allow-list, transaction control (a read txn) and pure computations/observability
# stay allowed; every data, schema, store and security write is refused.
_RO_ALLOWED = _POISON_ALLOWED | frozenset('''begin_transaction begin_transaction_with_undo
    commit_transaction commit_with_undo savepoint_mark udf_call asset_get asset_list
    monitoring_record record_metric analytics_record_query start_trace end_trace
    user_authenticate cdc_poll ensure_service_account service_account_principal
    agent_list agent_get agent_authenticate'''.split())
# ensure_service_account itself returns False (no write) in read-only mode.
_RO_SQL_OK = _POISON_SQL_READ + ('BEGIN', 'START', 'COMMIT', 'END', 'SAVEPOINT', 'RELEASE')
_RO_SQL_WRITE_RE = re.compile(r'\b(INSERT|UPDATE|DELETE|MERGE|UPSERT|REPLACE|CREATE|DROP|'
                              r'ALTER|TRUNCATE)\b', re.IGNORECASE)


def _sql_skip_leading_comments(q: str) -> str:
    """AUD16-1-F1: ``q`` without leading whitespace, ``--`` and ``/* */`` comments
    (an unterminated block comment leaves an empty head, which is refused)."""
    while True:
        q = q.lstrip()
        if q.startswith('--'):
            nl = q.find('\n')
            q = '' if nl < 0 else q[nl + 1:]
        elif q.startswith('/*'):
            end = q.find('*/', 2)
            q = '' if end < 0 else q[end + 2:]
        else:
            return q


def _ro_sql_refused(q: Any) -> bool:
    """True if SQL ``q`` may write (read-only mode). WITH and EXPLAIN ANALYZE are
    allowed only when no write keyword appears (a keyword in a literal refuses)."""
    if not isinstance(q, str):
        return False
    parts = _sql_skip_leading_comments(q).lstrip('(').split(None, 2)
    head = parts[0].upper().rstrip(';') if parts else ''
    if head == 'WITH' or (head == 'EXPLAIN' and len(parts) > 1
                          and parts[1].upper() == 'ANALYZE'):
        return bool(_RO_SQL_WRITE_RE.search(q))
    return head not in _RO_SQL_OK


def _poison_wrap_methods() -> None:
    """Wrap every non-read public method with the poison and read-only checks."""
    for name, kind in _SEC_METHOD_CLASS.items():
        if name in _POISON_ALLOWED or (kind in ('read', 'read_any', 'exempt', 'proc_meta')
                                       and name not in ('execute_sql', 'begin_transaction',
                                                        'begin_transaction_with_undo', 'write_gate')):
            continue
        fn = DatabaseEngine.__dict__.get(name)
        if fn is None:
            continue
        if name == 'execute_sql':
            def sq(self, *a, _fn=fn, **k):
                if self.__dict__.get('_read_only') and \
                        _ro_sql_refused(a[0] if a else k.get('query', '')):
                    raise EngineReadOnlyError()
                if self.__dict__.get('_poisoned') is not None:
                    q = a[0] if a else k.get('query', '')
                    head = (_sql_skip_leading_comments(q).lstrip('(').split(None, 1)[:1]
                            if isinstance(q, str) else [])
                    head = head[0].upper().rstrip(';') if head else ''
                    if head not in _POISON_SQL_READ:
                        self._check_writable()
                return _fn(self, *a, **k)
            setattr(DatabaseEngine, name, functools.wraps(fn)(sq))
        else:
            def pw(self, *a, _fn=fn, _ro=name not in _RO_ALLOWED, **k):
                if _ro and self.__dict__.get('_read_only'):
                    raise EngineReadOnlyError()
                if self.__dict__.get('_poisoned') is not None:
                    self._check_writable()
                return _fn(self, *a, **k)
            setattr(DatabaseEngine, name, functools.wraps(fn)(pw))


_poison_wrap_methods()

# AR-SEC-1 choke point: on a security-unsynced replication follower every
# public method refuses a bound principal (no admin exemption; the follower has
# no replicated users/roles). Unbound trusted calls (the applier) pass.
_FOLLOWER_ALLOWED = frozenset(('close', 'replication_status'))


def _follower_wrap_methods() -> None:
    """Wrap every public method with the follower-unsynced check."""
    for name, fn in list(DatabaseEngine.__dict__.items()):
        if name.startswith('_') or name in _FOLLOWER_ALLOWED or not callable(fn) \
                or isinstance(fn, (staticmethod, classmethod, type)):
            continue

        def fw(self, *a, _fn=fn, **k):
            p = _SEC_CURRENT.get()
            if p is not None:
                gate = self.__dict__.get('_sec_gate')
                if gate is not None and gate.replica_unsynced:
                    gate.require_synced(p)
            return _fn(self, *a, **k)
        setattr(DatabaseEngine, name, functools.wraps(fn)(fw))

_CDC_DML_HEADS = ('INSERT', 'UPDATE', 'DELETE', 'MERGE', 'UPSERT', 'REPLACE', 'WITH')


def _cdc_autotxn_wrap() -> None:
    """While CDC is on (journaled storage), run top-level autocommit DML as a
    transaction so its CDC rows reach the outbox atomically with the commit."""
    for name, pos in (('insert', 2), ('update', 3), ('delete', 2),
                      ('insert_batch', 2), ('execute_sql', 2)):
        fn = DatabaseEngine.__dict__[name]

        def w(self, *a, _fn=fn, _pos=pos, _name=name, **k):
            if not self._cdc_auto_on or k.get('txn_id') or (len(a) > _pos and a[_pos]):
                return _fn(self, *a, **k)
            ctx = self._sql_ctx
            if getattr(ctx, 'cdc_auto', False) or getattr(ctx, 'stmt_depth', 0) \
                    or getattr(ctx, 'defer_pub', None) is not None or self._replaying_undo():
                return _fn(self, *a, **k)
            if _name == 'execute_sql':
                q = a[0] if a else k.get('query', '')
                if not isinstance(q, str) or q.lstrip().split(None, 1)[:1] == [] or \
                        q.lstrip().split(None, 1)[0].upper() not in _CDC_DML_HEADS:
                    return _fn(self, *a, **k)
            me = threading.get_ident()
            if me in self._txn_threads().values():
                return _fn(self, *a, **k)  # keep the existing "pass txn_id" error
            tx = self.begin_transaction()
            ctx.cdc_auto = True
            try:
                try:
                    r = _fn(self, *a, txn_id=tx, **k)
                except BaseException:
                    self.rollback_transaction(tx)
                    raise
            finally:
                ctx.cdc_auto = False
            self.commit_transaction(tx)
            return r
        setattr(DatabaseEngine, name, functools.wraps(fn)(w))


_cdc_autotxn_wrap()


_SEC_CV_LABEL = {'UNIQUE': 'duplicate key', 'PRIMARY_KEY': 'duplicate key',
                 'FOREIGN_KEY': 'foreign key violation', 'CHECK': 'check violation',
                 'NOT_NULL': 'not-null violation'}


def _sec_sanitize_constraint_errors() -> None:
    """With a principal bound, ConstraintViolationError carries no row values:
    "duplicate key on <constraint>" etc. Trusted callers keep detailed messages."""
    from services.data_plane.core.constraints.interface import (
        ConstraintViolation, ConstraintViolationError)
    for name in ('insert', 'update', 'delete', 'insert_batch', 'insert_with_undo',
                 'update_with_undo', 'delete_with_undo', 'sql_upsert', 'cs_insert',
                 'cs_insert_batch', 'kv_put', 'execute_sql'):
        fn = DatabaseEngine.__dict__.get(name)
        if fn is None:
            continue

        def w(self, *a, _fn=fn, **k):
            try:
                return _fn(self, *a, **k)
            except ConstraintViolationError as e:
                if _SEC_CURRENT.get() is None or getattr(e, '_sec_clean', False):
                    raise
                clean = []
                for v in e.violations:
                    ct = getattr(v.constraint_type, 'name', str(v.constraint_type))
                    clean.append(ConstraintViolation(
                        v.constraint_name, v.constraint_type, v.table_name, v.column_name,
                        f"{_SEC_CV_LABEL.get(ct, 'constraint violation')} on "
                        f"{v.constraint_name}"))
                err = ConstraintViolationError(clean)
                err._sec_clean = True
                raise err from None
        setattr(DatabaseEngine, name, functools.wraps(fn)(w))


_sec_sanitize_constraint_errors()


class _RowsStorage:
    """Read-only storage stand-in serving pre-gated rows to a join operator."""

    def __init__(self, tables: Dict[str, List[Dict[str, Any]]]):
        self._tables = tables

    def read(self, table: str) -> List[Dict[str, Any]]:
        return list(self._tables[table])


class _ListScanCursor:
    """ScanCursor over a materialized (gated) row list."""

    def __init__(self, rows: List[Dict[str, Any]]):
        self._it = iter(rows)

    def __iter__(self) -> "_ListScanCursor":
        return self

    def __next__(self) -> Dict[str, Any]:
        return next(self._it)

    def close(self) -> None:
        self._it = iter(())

    def fetch_one(self) -> Optional[Dict[str, Any]]:
        return next(self._it, None)

    def fetch_many(self, n: int) -> List[Dict[str, Any]]:
        return [r for _, r in zip(range(n), self._it)]

    def fetch_all(self) -> List[Dict[str, Any]]:
        return list(self._it)


_follower_wrap_methods()

_TXN_IDLE_SKIP = frozenset({'transaction_info', 'close', 'begin_transaction_with_undo'})


def _txn_idle_wrap_methods() -> None:
    """AUD8-I-5: outermost wrapper of every public method. With
    ``txn_idle_timeout_s`` set, a call naming a txn (``txn_id`` argument, or the
    SQL session txn for execute_sql) holds the txn's idle gate and re-stamps
    the idle timer on completion; every call tracks the facade call depth so a
    txn begun inside another call is never reaped. Disabled: one dict lookup."""
    import inspect
    for name, fn in list(DatabaseEngine.__dict__.items()):
        if name.startswith('_') or name in _TXN_IDLE_SKIP or not callable(fn) \
                or isinstance(fn, (staticmethod, classmethod, type)):
            continue
        try:
            params = list(inspect.signature(fn).parameters)
        except (TypeError, ValueError):
            continue
        pos = params.index('txn_id') - 1 if 'txn_id' in params else None

        raw = _RAW_METHODS.get(name, fn)

        def iw(self, *a, _fn=fn, _raw=raw, _pos=pos, _sql=(name == 'execute_sql'), **k):
            d = self.__dict__
            if _SEC_CURRENT.get() is None and d.get('_txn_idle_s') is None \
                    and not d.get('_read_only') and d.get('_poisoned') is None \
                    and not d.get('_cdc_auto_on') and not d.get('_slow_wrap'):
                # PERF-WRAPPERS fast path: with no principal bound, every
                # security / internal-read / follower / constraint-sanitize layer
                # is a pass-through; poison, read-only, CDC autocommit and idle
                # timeout are read from the live attributes (no cached flag can
                # go stale when main.py SIGHUP or a test sets them directly).
                return _raw(self, *a, **k)
            if d.get('_txn_idle_s') is None:
                return _fn(self, *a, **k)
            return self._txn_idle_call(_fn, _pos, _sql, a, k)
        setattr(DatabaseEngine, name, functools.wraps(fn)(iw))


_txn_idle_wrap_methods()


if __name__ == "__main__":
    db = DatabaseEngine()
    db.create_table("users", {"id": int, "name": str})
    db.insert("users", {"id": 1, "name": "Ada"})
    db.insert("users", {"id": 2, "name": "Linus"})
    print(db.select("users", {"id": 2}))
