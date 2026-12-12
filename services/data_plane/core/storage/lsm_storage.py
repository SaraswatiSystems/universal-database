# LSM-backed Storage Service - Adapts LSMEngine to the StorageService interface

import contextlib
import copy
import json
import logging
import os
import re
import threading
import time
from contextlib import contextmanager
from typing import Any, Callable, Dict, Iterator, List, Optional

from services.data_plane.core.storage.interface import StorageService
from services.data_plane.core.storage.path_safety import (
    safe_join, decode_name, legacy_components, resolve_existing,
)
from services.data_plane.core.storage.engines.lsm_store.lsm_engine import (
    LSMCorruptionError, LSMEngine,
)
from services.data_plane.core.storage import rid as rid_mod
from services.data_plane.core.storage import size_caps
from services.data_plane.core.storage.engines.column_store.durable_io import (
    decode_checked_json, encode_checked_json, fsync_dir_strict,
)

_RID = rid_mod.RID_KEY
_log = logging.getLogger(__name__)

# Uncatalogued LSM table directories are moved here on open (AUD8-5 round 2).
# encode_name() escapes '~', so no user table can encode to this name.
ORPHAN_DIR = "~lsm_orphans"
# Entries whose presence marks a directory as an LSM table directory.
_LSM_DIR_MARKERS = ("MANIFEST", "MANIFEST.tmp", "LSM_FORMAT", "LSM_FORMAT.tmp",
                    "memtable.wal")
# Dropped tables are parked in ~lsm_orphans/dropping/<dir>.<ns> until the
# catalog commit (AUD8-4/5 round 4); kept apart from the ``.q`` quarantine.
DROPPING_SUBDIR = "dropping"
_PARKED_RE = re.compile(r"^(.+)\.(\d+)$")


class StorageOperationalError(RuntimeError):
    """A storage operation cannot run now; the caller may retry later."""


class TableBusyError(StorageOperationalError):
    """drop_table refused: the table's engine has outstanding poison holds.

    Mapped to OPERATIONAL with a generic message on the wire (AUD8-4/5 r6).
    """


class _PoisonedEngine:
    """Stand-in engine for a table whose drop failed part way.

    Engine operations raise ``OSError``; any other attribute (dunders,
    ``hold_poison``, ...) raises ``AttributeError`` so ``hasattr`` and
    ``getattr(..., None)`` stay safe (AUD8-4/5 round 5).
    """

    _OPS = frozenset({
        'put', 'get', 'delete', 'scan', 'count', 'clear', 'flush', 'compact',
        'get_stats', 'list_keys', 'close', 'range_scan',
    })

    def __init__(self, table_name: str) -> None:
        self._name = table_name

    def poison_holds(self) -> int:
        """A poisoned stand-in never carries poison holds."""
        return 0

    def __getattr__(self, attr: str) -> Any:
        if attr in _PoisonedEngine._OPS:
            def _refuse(*_a: Any, **_k: Any) -> Any:
                raise OSError(f"LSM table {self._name!r}: a drop failed part "
                              f"way; retry drop_table")
            return _refuse
        raise AttributeError(attr)


# LSM2-4: values of these types are immutable, so a shallow row copy is enough.
_SCALAR_TYPES = frozenset({str, int, float, bool, type(None), bytes})


def _own_row(value: Dict[str, Any]) -> Dict[str, Any]:
    """Copy of a row that shares no mutable object with ``value`` (LSM2-4).

    Flat-scalar rows pay only a shallow ``dict()`` plus a type check per
    field; nested lists/dicts (or any other non-scalar) are deep-copied, so
    neither a caller's inserted object nor a returned row aliases storage.
    """
    out = dict(value)
    for k, v in out.items():
        if type(v) not in _SCALAR_TYPES:
            out[k] = copy.deepcopy(v)
    return out


def _strip(value: Dict[str, Any]) -> Dict[str, Any]:
    """User view of a stored value (the rid stays in storage); owned copy."""
    out = _own_row(value)
    out.pop(_RID, None)
    return out


def _num_key(key: str) -> tuple:
    """LSM2-3: numeric order of row-id keys (``str(int)``, no leading zeros)
    without changing the on-disk key: shorter first, then lexicographic."""
    return (len(key), key)


def _num_sorted(pairs: List[tuple]) -> List[tuple]:
    """``[(key, value)]`` from ``engine.scan()`` in numeric row-id order."""
    return sorted(pairs, key=lambda kv: (len(kv[0]), kv[0]))


class LSMStorageService(StorageService):
    """Storage service backed by per-table LSM engines.

    Each table gets its own LSMEngine instance. Records are stored as
    key-value pairs where the key is an auto-incremented row ID and the
    value is the record dict.

    This provides write-optimized storage with O(1) amortised inserts
    (writes go to the in-memory memtable) and automatic background
    compaction via leveled SSTables with Bloom filters.

    When data_dir is set, each table's LSM engine persists SSTables to
    disk and table metadata is saved to a catalog file. Data survives
    restarts.
    """

    def __init__(self, memtable_size_limit: int = 1000,
                 bloom_fp_rate: float = 0.01,
                 max_levels: int = 4,
                 level_size_multiplier: int = 10,
                 data_dir: Optional[str] = None,
                 sync_mode: str = 'fsync',
                 recover: bool = False,
                 memtable_bytes_limit: int = 64 * 1024 * 1024):
        """Initialize LSM storage service.

        Args:
            memtable_size_limit: Max entries in memtable before flush.
            memtable_bytes_limit: approximate memtable bytes before flush
                (LSM2-5); either limit triggers a flush.
            bloom_fp_rate: False positive rate for SSTable Bloom filters.
            max_levels: Maximum number of compaction levels.
            level_size_multiplier: Size multiplier between levels.
            data_dir: Directory for persisting data. None for in-memory only.
            recover: explicit repair opt-in. When ``catalog.json`` is missing
                but LSM table directories exist, the default open refuses
                (``LSMCorruptionError``); with ``recover=True`` those
                directories are moved to ``~lsm_orphans/`` (never deleted)
                and the service opens empty. Directories are not adopted as
                tables because their schemas live only in the lost catalog.
        """
        self._memtable_size_limit = memtable_size_limit
        self._memtable_bytes_limit = memtable_bytes_limit
        self._bloom_fp_rate = bloom_fp_rate
        self._max_levels = max_levels
        self._level_size_multiplier = level_size_multiplier
        self._data_dir: Optional[str] = data_dir
        self._sync_mode = sync_mode
        self._recover = recover
        # BATCH-FSYNC: >0 inside begin_batch(); engines then append to their
        # memtable WAL without fsync, and the outermost end_batch() fsyncs.
        # Per thread (TS-2-F1): {thread ident: depth}; the WAL override
        # defers only for threads inside a batch, others fsync per op.
        self._batch_threads: Dict[int, int] = {}
        # LSM-BATCH-ENGINES: engines whose WAL has deferred fsyncs, per
        # batched thread ({thread ident: [engine]}), under _global_lock. A
        # thread syncs only its own list; the entry goes at its outermost
        # end_batch, and drop/close removes the engine from every list.
        self._batch_engines_by_thread: Dict[int, List[Any]] = {}
        # TOOLSTORE-G1-ATOM: first deferred-fsync failure; writes refuse after.
        self._store_poison: Optional[BaseException] = None

        if data_dir:
            os.makedirs(data_dir, exist_ok=True)

        # table_name -> {'engine': LSMEngine, 'schema': dict, 'next_id': int}
        self._tables: Dict[str, Dict[str, Any]] = {}
        self._global_lock = threading.Lock()
        # Serialises catalog.json saves (inserts save under a table lock only).
        self._catalog_save_lock = threading.Lock()
        self._table_locks: Dict[str, threading.Lock] = {}

        # Load persisted tables
        if self._data_dir:
            self._load_tables()

    def _table_dir(self, table_name: str) -> Optional[str]:
        """Get the data directory for a specific table's LSM engine.

        A registered table keeps the directory it was opened from (a legacy
        raw-name spelling such as ``a~b`` included, AUD8-6 r3); otherwise the
        current encoding, falling back to an existing legacy spelling.
        """
        if self._data_dir is None:
            return None
        table = self._tables.get(table_name)
        if table is not None and table.get('dir'):
            return table['dir']
        return resolve_existing(self._data_dir, table_name)

    def _candidate_bases(self, table_name: str) -> List[str]:
        """Every directory base name ``table_name`` may live under."""
        return [os.path.basename(safe_join(self._data_dir, table_name))] + \
            legacy_components(table_name)

    def _new_engine(self, table_data_dir: Optional[str]) -> LSMEngine:
        """Construct an LSMEngine for ``table_data_dir`` with service settings
        and this store's batch hook (TOOLSTORE-G1-LSM)."""
        engine = LSMEngine(
            memtable_size_limit=self._memtable_size_limit,
            memtable_bytes_limit=self._memtable_bytes_limit,
            bloom_fp_rate=self._bloom_fp_rate,
            max_levels=self._max_levels,
            level_size_multiplier=self._level_size_multiplier,
            data_dir=table_data_dir,
            sync_mode=self._sync_mode,
        )
        engine._batch_hook = self._engine_batch_hook
        return engine

    def _engine_batch_hook(self, engine: LSMEngine) -> bool:
        """Called by ``LSMEngine._wal_append`` before every memtable-WAL write.

        Raises StoragePoisonedError on a poisoned store, for every thread.
        Returns True (skip this append's fsync) only when the calling thread
        is inside a batch; the engine is then added to the batch set so
        :meth:`sync_batch_pending` / :meth:`end_batch` fsync its WAL. Engines
        created inside the batch are covered too.
        """
        self._check_poison()
        if self._sync_mode == 'none' \
                or threading.get_ident() not in self._batch_threads:
            return False
        me = threading.get_ident()
        with self._global_lock:
            lst = self._batch_engines_by_thread.setdefault(me, [])
            if not any(e is engine for e in lst):
                lst.append(engine)
        return True

    @property
    def _batch_engines(self) -> List[Any]:
        """Every engine registered by any batched thread (diagnostic)."""
        with self._global_lock:
            out: List[Any] = []
            for lst in self._batch_engines_by_thread.values():
                for e in lst:
                    if not any(e is o for o in out):
                        out.append(e)
            return out

    def _forget_batch_engine(self, engine: Any) -> None:
        """Remove ``engine`` from every thread's batch list. Caller holds
        ``_global_lock``. Callers first make the engine's data durable
        (``LSMEngine.close`` flushes the memtable to a durable SSTable) or
        are dropping it for good."""
        for lst in self._batch_engines_by_thread.values():
            lst[:] = [e for e in lst if e is not engine]

    def _get_lock(self, table_name: str) -> threading.Lock:
        """Get or create the lock for a table name.

        Locks are stable per name and never removed (AUD8-4/5 round 5): a
        writer that fetched the lock before a drop + same-name create holds
        the same lock as the recreated table, so it is serialised with it.
        """
        with self._global_lock:
            lock = self._table_locks.get(table_name)
            if lock is None:
                lock = self._table_locks[table_name] = threading.Lock()
            return lock

    @contextmanager
    def _locked_table(self, table_name: str):
        """Hold the table lock and yield the *current* table entry.

        The entry is looked up again under the lock, so a writer never acts
        on a table object that was dropped (or replaced) while it waited.
        """
        self._require_table(table_name)
        with self._get_lock(table_name):
            table = self._tables.get(table_name)
            if table is None:
                raise KeyError(f"Unknown table: {table_name}")
            if 'parked' in table:
                raise OSError(f"LSM table {table_name!r}: a drop failed part "
                              f"way; retry drop_table")
            yield table

    def create_table(self, table_name: str, schema: Dict[str, type]) -> None:
        """Create a new table backed by a fresh LSM engine.

        An existing directory for the name blocks the create. Uncatalogued LSM
        table directories are moved aside on open (``_quarantine_orphan_dirs``),
        so a crashed create does not block the name for good. A directory
        that no registered table owns and that is empty or LSM-looking (e.g.
        left by a crash between ``mkdir`` and the first MANIFEST write) is
        moved to ``~lsm_orphans/`` at create time, never adopted or deleted
        (AUD8-6 r3); any other existing directory refuses the create. A directory owned by a registered table (e.g. a
        case-insensitive filesystem clash) still refuses the create.

        Raises:
            ValueError: the table exists, or its directory holds data.
            OSError: a strict fsync failed; the DDL is not acknowledged, the
                in-memory entry is removed and the new directory is moved to
                ``~lsm_orphans/`` (the on-disk outcome is indeterminate: after
                a crash the table may or may not exist, empty).
        """
        # AUD8-6 r4: a name whose legacy spelling is a quarantine root or the
        # hashed-name prefix is refused with a clear error.
        for comp in legacy_components(table_name):
            if comp in (ORPHAN_DIR, '~col_orphans') or comp.startswith('~sha256-'):
                raise ValueError(
                    f"Table name {table_name!r} is a reserved name "
                    f"(collides with the storage directory {comp!r})")
        with self._global_lock:
            if table_name in self._tables:
                raise ValueError(f"Table already exists: {table_name}")
            table_data_dir = self._table_dir(table_name)
            if table_data_dir and os.path.lexists(table_data_dir):
                self._free_orphan_dir(table_name, table_data_dir)
                table_data_dir = self._table_dir(table_name)
            engine = self._new_engine(table_data_dir)
            self._tables[table_name] = {
                'engine': engine,
                'schema': schema,
                'next_id': 0,
                'dir': table_data_dir,
            }
            self._table_locks.setdefault(table_name, threading.Lock())

            if self._data_dir:
                try:
                    if self._sync_mode != 'none' and table_data_dir:
                        # Entries the engine created inside its new dir
                        # (AUD8-5); the dir's own entry in data_dir is synced
                        # by the catalog save below. Strict: a failure raises,
                        # so the DDL is not acknowledged.
                        fsync_dir_strict(table_data_dir)
                    self._save_catalog()
                except BaseException:
                    # Not acknowledged: forget the table and move its (empty)
                    # directory aside so a retry is not blocked.
                    del self._tables[table_name]
                    try:
                        engine.close()
                    except Exception as exc:  # pragma: no cover - best effort
                        _log.warning("LSM create_table %r: close after failure: %s",
                                     table_name, exc)
                    if table_data_dir:
                        self._move_orphan(table_data_dir, "create_table failed")
                    raise

    def _free_orphan_dir(self, table_name: str, path: str) -> None:
        """Move an unowned directory at ``path`` aside (caller holds the
        global lock); refuse if a registered table owns it.

        Raises:
            ValueError: a registered table owns the directory, it is not a
                plain directory, or it could not be moved aside.
        """
        for other in self._tables.values():
            odir = other.get('dir')
            if not odir:
                continue
            try:
                if os.path.samefile(path, odir):
                    raise ValueError(
                        f"Storage for table {table_name!r} already exists on disk")
            except OSError:
                continue
        try:
            inner = [] if os.path.islink(path) else os.listdir(path)
        except OSError:
            inner = None
        # Only an empty or LSM-looking directory is provably a crashed
        # create; anything else (e.g. the facade's ``_catalog``) is foreign.
        orphan = inner is not None and not os.path.islink(path) and (
            not inner or any(m in inner for m in _LSM_DIR_MARKERS)
            or any(f.endswith('.sst') for f in inner))
        if not orphan or \
                self._move_orphan(path, "uncatalogued at create_table") is None:
            raise ValueError(
                f"Storage for table {table_name!r} already exists on disk")

    def insert(self, table_name: str, record: Dict[str, Any]) -> None:
        """Insert a record into the LSM engine."""
        with self._locked_table(table_name) as table:
            self._insert_locked(table_name, table, record,
                                rid_mod.take(table_name))

    def _insert_locked(self, table_name: str, table: Dict[str, Any],
                       record: Dict[str, Any], rid: int) -> None:
        """Insert under the table lock. The rid is stored in the same LSM value
        (one memtable-WAL record), so it is durable atomically with the row."""
        size_caps.check_value(record)           # AUD8-8: before next_id moves
        self._reserve_ids_locked(table, 1)      # LSM2-7: before the put
        row_id = str(table['next_id'])
        rec = _own_row(record)                  # LSM2-4: no caller alias
        rec[_RID] = rid
        before = self._eq_ver(table)
        table['engine'].put(row_id, rec)
        table['next_id'] += 1                   # LSM2-1: only after the put
        self._eq_maintain(table, before, [(row_id, None, rec)])
        rev = table.get('rev')
        if rev is not None:
            rev[rid] = row_id
        # No catalog save after the put (AUD8-5 round 2): the row is durable
        # once the put returns. Ids are reserved durably before it (LSM2-7).

    #: ids reserved per durable catalog save (LSM2-7)
    _HWM_RESERVE = 1024

    def _reserve_ids_locked(self, table: Dict[str, Any], n: int) -> None:
        """LSM2-7: make ids ``next_id .. next_id + n - 1`` durably reserved.

        ``hwm`` (catalog.json) is an exclusive bound on every id ever handed
        out; on open ``next_id = max(hwm, max key + 1)``, so ids may skip after
        a crash but are never reused once the highest rows are deleted. Saves
        the catalog (fsync) only when the reservation runs out; a failed save
        restores ``hwm`` and raises before any put. Caller holds the table lock.
        """
        if not self._data_dir:
            return
        need = table['next_id'] + n
        if need <= table.get('hwm', 0):
            return
        old = table.get('hwm', 0)
        table['hwm'] = need + self._HWM_RESERVE
        try:
            self._save_catalog()
        except BaseException:
            table['hwm'] = old
            raise

    def insert_batch(self, table_name: str,
                     records: List[Dict[str, Any]]) -> int:
        """Insert ``records`` in order; one id reservation for the batch."""
        records = list(records)
        if not records:
            return 0
        with self._locked_table(table_name) as table:
            for r in records:
                size_caps.check_value(r)
            self._reserve_ids_locked(table, len(records))
            for r in records:
                self._insert_locked(table_name, table, r,
                                    rid_mod.take(table_name))
        return len(records)

    def read(self, table_name: str) -> List[Dict[str, Any]]:
        """Read all records by scanning the LSM engine."""
        with self._locked_table(table_name) as table:
            engine = table['engine']
            return [_strip(value) for _key, value in _num_sorted(engine.scan())]

    #: rows returned per begin_scan batch (the table lock is held per batch)
    _SCAN_BATCH_ROWS = 1024

    def begin_scan(self, table_name: str,
                   columns: Optional[List[str]] = None,
                   predicate: Optional[Callable] = None):
        """Stream a table through the engine's merge iterator (AUD15-8-F1).

        Each batch holds the table lock (``_locked_table``, then the engine
        lock, the same order as writes) while ``LSMEngine.scan_batch`` merges
        memtable and SSTables lazily from the last key returned; the lock is
        released between batches. Keys come in order, each at most once,
        newest version at the time its batch is read; only row ids below
        ``next_id`` as of ``begin_scan`` are returned, so rows inserted during
        the scan are never seen (Halloween-safe). Rows are copies with the
        rid stripped, as in :meth:`read`. Dropping the table mid-scan raises.
        """
        from services.data_plane.core.storage.interface import BatchedScanCursor
        with self._locked_table(table_name) as tbl:
            # End bound fixed at open (round 2): keys are str(row id) from
            # next_id, so rows inserted during the scan are never yielded.
            hi = tbl['next_id']
        state: Dict[str, Any] = {'after': None, 'it': None, 'done': False,
                                 'numeric': True}   # LSM2-3

        def below_hi(key: str) -> bool:
            try:
                return int(key) < hi
            except (TypeError, ValueError):
                return False

        def fetch() -> Optional[List[Dict[str, Any]]]:
            while not state['done']:
                with self._locked_table(table_name) as table:
                    if table is not tbl:
                        raise KeyError(f"Unknown table: {table_name}")
                    pairs = table['engine'].scan_batch(
                        state, self._SCAN_BATCH_ROWS)
                    if not pairs:
                        state['done'] = True
                        state['it'] = None
                        return None
                    out = [_strip(v) for k, v in pairs if below_hi(k)]
                if out:
                    return out
            return None

        return BatchedScanCursor(fetch, columns, predicate)

    def update(self, table_name: str, predicate: Callable, updates: Dict[str, Any]) -> int:
        """Update records matching the predicate."""
        with self._locked_table(table_name) as table:
            engine = table['engine']
            # Two-pass: evaluate against the pre-statement state, then mutate.
            hits = []
            for key, value in _num_sorted(engine.scan()):
                user = _strip(value)
                if predicate(user):
                    hits.append((key, value, user))
            for _k, value, _u in hits:          # AUD8-8: refuse before any put
                size_caps.check_value(value, updates)
            before = self._eq_ver(table)
            changes = []
            # PERF-LSM-UPDATE: one memtable-WAL fsync per statement (nests
            # with db.batch(); a failed fsync in end_batch poisons the store
            # and raises, so the statement never returns un-synced).
            try:
                with self._statement_batch():
                    for key, value, user in hits:
                        old = dict(value)    # before-image for undo/index (shallow is enough: LSM2-4 stores owned rows)
                        user.update(_own_row(updates))   # LSM2-4
                        if _RID in value:
                            user[_RID] = value[_RID]
                        engine.put(key, user)
                        changes.append((key, old, user))
            finally:
                self._eq_maintain(table, before, changes)
            return len(hits)

    def delete(self, table_name: str, predicate: Callable) -> int:
        """Delete records matching the predicate."""
        with self._locked_table(table_name) as table:
            engine = table['engine']
            to_delete = [(key, value)
                         for key, value in _num_sorted(engine.scan())
                         if predicate(_strip(value))]
            rev = table.get('rev')
            before = self._eq_ver(table)
            done = []
            try:
                with self._statement_batch():   # PERF-LSM-UPDATE: see update
                    for key, value in to_delete:
                        rid = value.get(_RID)
                        engine.delete(key)
                        done.append((key, value, None))
                        if rev is not None and rid is not None:
                            rev.pop(rid, None)
            finally:
                self._eq_maintain(table, before, done)
            return len(to_delete)

    # ------------------------------------------------------------------
    # Equality index (KV-INDEX, 2026-11-14): a derived, in-memory
    # ``column value -> {row key}`` map used by the KV service so get/put/
    # delete are point operations instead of full scans. It is never
    # persisted: it is rebuilt by one scan on first use (so it always matches
    # what the engine recovered on open or after a crash), maintained by the
    # writes in this class, and dropped whenever the engine's mutation
    # counter moved through any other path (rid ops, clear, undo, ...).
    # ------------------------------------------------------------------

    @staticmethod
    def _eq_ver(table: Dict[str, Any]) -> Optional[int]:
        return getattr(table['engine'], 'mutations', 0)  # unset == no write since open

    def _eq_maintain(self, table: Dict[str, Any], before: Optional[int],
                     changes: List[tuple]) -> None:
        """Apply ``[(row_key, old_value|None, new_value|None)]`` to every
        equality index that was current at ``before``; drop the rest."""
        idxs = table.get('eqidx')
        if not idxs:
            return
        engine = table['engine']
        now = getattr(engine, 'mutations', 0)
        for col in list(idxs):
            ix = idxs[col]
            if before is None or now is None or ix['eng'] is not engine \
                    or ix['ver'] != before:
                del idxs[col]
                continue
            m = ix['map']
            try:
                for key, old, new in changes:
                    if old is not None:
                        ov = old.get(col)
                        ks = m.get(ov)
                        if ks is not None:
                            ks.discard(key)
                            if not ks:
                                del m[ov]
                    if new is not None:
                        m.setdefault(new.get(col), set()).add(key)
            except TypeError:            # unhashable value: stop indexing
                del idxs[col]
                continue
            ix['ver'] = now

    def _eq_index_locked(self, table: Dict[str, Any],
                         column: str) -> Optional[Dict[Any, set]]:
        """Current ``value -> {row key}`` map for ``column`` (built by one
        scan when missing or stale); None if the column cannot be indexed."""
        engine = table['engine']
        ver = getattr(engine, 'mutations', 0)
        if ver is None:
            return None
        idxs = table.setdefault('eqidx', {})
        ix = idxs.get(column)
        if ix is not None and ix['eng'] is engine and ix['ver'] == ver:
            return ix['map']
        idxs.pop(column, None)
        m: Dict[Any, set] = {}
        try:
            for key, value in engine.scan():
                m.setdefault(value.get(column), set()).add(key)
        except TypeError:
            return None
        idxs[column] = {'eng': engine, 'ver': ver, 'map': m}
        return m

    def _eq_hits_locked(self, table: Dict[str, Any], column: str,
                        value: Any) -> Optional[List[tuple]]:
        """``[(row_key, stored_value)]`` whose ``column == value``, in scan
        order; None when the index cannot answer (caller falls back)."""
        try:
            hash(value)
        except TypeError:
            return None
        m = self._eq_index_locked(table, column)
        if m is None:
            return None
        engine = table['engine']
        out = []
        for key in sorted(m.get(value, ()), key=_num_key):
            stored = engine.get(key)
            if stored is None or stored.get(column) != value:
                # Index disagrees with the data: drop it, let caller scan.
                table.get('eqidx', {}).pop(column, None)
                return None
            out.append((key, stored))
        return out

    def eq_lookup(self, table_name: str, column: str,
                  value: Any) -> Optional[List[Dict[str, Any]]]:
        """Rows with ``row[column] == value`` via the equality index (row
        copies, rid stripped), or None if the index cannot answer."""
        with self._locked_table(table_name) as table:
            hits = self._eq_hits_locked(table, column, value)
            return None if hits is None else [_strip(v) for _k, v in hits]

    def eq_dml_equivalent(self, table_name: str) -> bool:
        """P0b-1: eq_lookup / eq_update / eq_delete are exact equivalents of
        read+filter / update / delete with a dict query on this backend."""
        return True

    def eq_update(self, table_name: str, column: str, value: Any,
                  updates: Dict[str, Any],
                  extra_pred: Optional[Callable] = None) -> Optional[int]:
        """Indexed ``update(..., lambda r: r[column] == value [and extra_pred(r)],
        updates)``. Returns the row count, or None if the index cannot answer."""
        with self._locked_table(table_name) as table:
            hits = self._eq_hits_locked(table, column, value)
            if hits is None:
                return None
            if extra_pred is not None:          # P0b-1: rest of a dict query
                hits = [(k, v) for k, v in hits if extra_pred(_strip(v))]
            engine = table['engine']
            for _k, stored in hits:             # AUD8-8: refuse before any put
                size_caps.check_value(stored, updates)
            before = self._eq_ver(table)
            changes = []
            try:
                with self._statement_batch():   # PERF-LSM-EQ-BATCH
                    for key, stored in hits:
                        new = _strip(stored)
                        new.update(_own_row(updates))    # LSM2-4
                        if _RID in stored:
                            new[_RID] = stored[_RID]
                        engine.put(key, new)
                        changes.append((key, stored, new))
            finally:
                self._eq_maintain(table, before, changes)
            return len(hits)

    def eq_delete(self, table_name: str, column: str, value: Any,
                  extra_pred: Optional[Callable] = None) -> Optional[int]:
        """Indexed ``delete(..., lambda r: r[column] == value [and extra_pred(r)])``.
        Returns the row count, or None if the index cannot answer."""
        with self._locked_table(table_name) as table:
            hits = self._eq_hits_locked(table, column, value)
            if hits is None:
                return None
            if extra_pred is not None:          # P0b-1: rest of a dict query
                hits = [(k, v) for k, v in hits if extra_pred(_strip(v))]
            engine = table['engine']
            rev = table.get('rev')
            before = self._eq_ver(table)
            done = []
            try:
                with self._statement_batch():   # PERF-LSM-EQ-BATCH
                    for key, stored in hits:
                        engine.delete(key)
                        done.append((key, stored, None))
                        rid = stored.get(_RID)
                        if rev is not None and rid is not None:
                            rev.pop(rid, None)
            finally:
                self._eq_maintain(table, before, done)
            return len(hits)

    # ------------------------------------------------------------------
    # Row identities (storage/rid.py): the rid lives in the stored LSM value
    # (same put / WAL record as the row) and is stripped by every read.
    # ------------------------------------------------------------------

    def _rev_locked(self, table_name: str) -> Dict[int, str]:
        """rid -> key map (built once by a scan, then maintained); backfills
        rows without a rid durably (one put each)."""
        table = self._tables[table_name]
        rev = table.get('rev')
        if rev is None:
            rev = {}
            engine = table['engine']
            before = self._eq_ver(table)
            changes = []                        # P0b-1: keep the eq index current
            try:
                for key, value in list(engine.scan()):
                    rid = value.get(_RID)
                    if rid is None:
                        rid = rid_mod.new_rid()
                        rec = dict(value)
                        rec[_RID] = rid
                        engine.put(key, rec)
                        changes.append((key, value, rec))
                    rev[rid] = key
            finally:
                if changes:
                    self._eq_maintain(table, before, changes)
            table['rev'] = rev
        return rev

    def rid_backfill(self, table_name: str) -> int:
        """Durably give every row without a rid one. Returns rows changed."""
        with self._locked_table(table_name) as table:
            engine = table['engine']
            n = sum(1 for _k, v in engine.scan() if _RID not in v)
            table.pop('rev', None)
            self._rev_locked(table_name)
            return n

    def rid_rows(self, table_name: str) -> List[tuple]:
        """``[(rid, row copy), ...]`` in storage order."""
        with self._locked_table(table_name) as table:
            self._rev_locked(table_name)
            engine = table['engine']
            return [(value[_RID], _strip(value))
                    for _key, value in _num_sorted(engine.scan())]

    def rid_candidates(self, table_name: str, column: str,
                       value: Any) -> Optional[List[tuple]]:
        """``[(rid, row copy)]`` with ``row[column] == value`` in storage
        order, or None if the point index cannot answer."""
        with self._locked_table(table_name) as table:
            hits = self._eq_hits_locked(table, column, value)
            if hits is None:
                return None
            out = []
            for _key, v in hits:
                if not v.get(_RID):
                    return None
                out.append((v[_RID], _strip(v)))
            return out

    def rid_get(self, table_name: str, rid: int) -> Optional[Dict[str, Any]]:
        """Copy of the row with ``rid``, or None."""
        with self._locked_table(table_name) as table:
            key = self._rev_locked(table_name).get(rid)
            if key is None:
                return None
            value = table['engine'].get(key)
            return _strip(value) if value is not None else None

    def rid_remove(self, table_name: str, rid: int) -> bool:
        """Delete exactly the one row with ``rid``; False if absent."""
        with self._locked_table(table_name) as table:
            rev = self._rev_locked(table_name)
            key = rev.get(rid)
            if key is None:
                return False
            engine = table['engine']
            old = engine.get(key)
            before = self._eq_ver(table)
            try:
                engine.delete(key)
            finally:                            # P0b-1: no rebuild per txn statement
                self._eq_maintain(table, before, [(key, old, None)] if old is not None else [])
            del rev[rid]
            return True

    def rid_put(self, table_name: str, rid: int, record: Dict[str, Any]) -> None:
        """Make the row with ``rid`` equal ``record`` (insert it if absent)."""
        with self._locked_table(table_name) as table:
            key = self._rev_locked(table_name).get(rid)
            if key is None:
                self._insert_locked(table_name, table, record, rid)
                return
            rec = _own_row(record)              # LSM2-4
            rec[_RID] = rid
            engine = table['engine']
            old = engine.get(key)
            before = self._eq_ver(table)
            try:
                engine.put(key, rec)
            finally:                            # P0b-1: no rebuild per txn statement
                self._eq_maintain(table, before, [(key, old, rec)])

    def _require_table(self, table_name: str) -> None:
        """Ensure table exists."""
        with self._global_lock:
            if table_name not in self._tables:
                raise KeyError(f"Unknown table: {table_name}")
            if 'parked' in self._tables[table_name]:
                raise OSError(f"LSM table {table_name!r}: a drop failed part "
                              f"way; retry drop_table")

    def get_schema(self, table_name: str) -> Dict[str, type]:
        """Get schema for a table."""
        # Global lock only (never the table lock): update/delete predicates
        # run under the table lock and may call get_schema (AUD8-4/5 r7).
        with self._global_lock:
            table = self._tables.get(table_name)
            if table is None:
                raise KeyError(f"Unknown table: {table_name}")
            if 'parked' in table:
                raise OSError(f"LSM table {table_name!r}: a drop failed part "
                              f"way; retry drop_table")
            return dict(table['schema'])

    def table_exists(self, table_name: str) -> bool:
        """Check if table exists."""
        with self._global_lock:
            return table_name in self._tables

    def list_tables(self) -> List[str]:
        """List all table names."""
        with self._global_lock:
            return list(self._tables.keys())

    def count(self, table_name: str) -> int:
        """Count records in a table."""
        with self._locked_table(table_name) as table:
            return table['engine'].count()

    def drop_table(self, table_name: str) -> None:
        """Drop a table (AUD8-4/5 rounds 3-4: crash-atomic, locked).

        Under the global lock and then the per-table lock (the one
        insert/update/delete/rid_* use): 1. close the engine; 2. ``os.replace``
        the table directory to ``~lsm_orphans/dropping/<dir>.<ns>`` (atomic);
        3. strict-fsync both directories; 4. durably save the catalog (commit
        point); 5. ``rmtree`` the parked directory, best effort. A crash
        before step 4 leaves the catalog naming the table with its directory
        parked; ``_load_tables`` finishes the drop on reopen (never partial).

        Failure handling (rounds 4-5): a failure before the catalog save rolls
        the move back (strict fsync) and reopens the engine (the table still
        exists). If the rollback or its fsync fails, or the catalog save itself failed (its on-disk outcome
        is indeterminate), the name stays registered with a poisoned engine:
        every operation raises ``OSError``, ``create_table`` of the same name
        is refused, and retrying ``drop_table`` completes the drop.

        Per-table locks are never removed, so a writer that waited on the old
        table's lock is serialised with a same-name recreate and re-reads the
        current table entry under the lock (round 5).

        Raises:
            KeyError: unknown table.
            TableBusyError: the engine has an outstanding ``hold_poison()``.
            OSError: the move, fsync or catalog save failed (see above).
        """
        # Lock order (round 6): table lock first, then the global lock. The
        # global lock is never held while waiting for a table lock, because
        # update/delete predicates run under the table lock and may take the
        # global lock (table_exists, list_tables, get_schema, ...).
        with self._global_lock:
            if table_name not in self._tables:
                raise KeyError(f"Unknown table: {table_name}")
        lock = self._get_lock(table_name)
        with lock:
            with self._global_lock:
                # Re-validate: the entry may have been dropped or replaced
                # (or a failed drop parked it) while we waited; _drop_locked
                # reads the current entry and its parked state under both.
                if table_name not in self._tables:
                    raise KeyError(f"Unknown table: {table_name}")
                self._drop_locked(table_name)

    def _drop_locked(self, table_name: str) -> None:
        """Body of ``drop_table``; caller holds the global and table locks."""
        table = self._tables[table_name]
        engine = table['engine']
        holds = getattr(engine, 'poison_holds', None)
        if callable(holds) and holds() > 0:
            # ROLLBACK-POISON: an undo against this engine is still pending;
            # closing/replacing the engine would drop the hold (round 5).
            raise TableBusyError(
                f"LSM table {table_name!r}: drop refused while the engine has "
                f"{holds()} outstanding poison hold(s)")
        table_dir = self._table_dir(table_name) if self._data_dir else None
        parked = table.get('parked')
        if parked is not None:
            # Retry of a failed drop. The directory is parked at ``parked``,
            # or back at ``table_dir`` if a move rollback landed but its
            # fsync failed (round 5); re-park it in that case.
            if table_dir and os.path.isdir(table_dir) and \
                    not os.path.exists(parked):
                droot = os.path.dirname(parked)
                os.replace(table_dir, parked)
                if self._sync_mode != 'none':
                    fsync_dir_strict(droot)
                    fsync_dir_strict(os.path.dirname(droot))
                    fsync_dir_strict(self._data_dir)
            del self._tables[table_name]
            try:
                self._save_catalog()
            except BaseException:
                self._tables[table_name] = table
                raise
            import shutil
            shutil.rmtree(parked, ignore_errors=True)
            return
        if not table_dir or not os.path.isdir(table_dir):
            del self._tables[table_name]
            if self._data_dir:
                self._save_catalog()
            return

        if hasattr(engine, 'close'):
            # close() flushes the memtable to a durable SSTable (+ dir and
            # manifest fsync) before truncating the WAL, so every write any
            # thread's pending batch deferred is durable even if the drop
            # rolls back below; the engine can then leave the batch lists.
            engine.close()
        self._forget_batch_engine(engine)
        droot = os.path.join(self._data_dir, ORPHAN_DIR, DROPPING_SUBDIR)
        base = os.path.basename(table_dir)
        try:
            os.makedirs(droot, exist_ok=True)
            dest = os.path.join(droot, f"{base}.{time.time_ns()}")
            while os.path.exists(dest):
                dest = os.path.join(droot, f"{base}.{time.time_ns()}")
            os.replace(table_dir, dest)
        except BaseException:
            # Nothing moved: the table still exists; reopen its engine.
            table['engine'] = self._new_engine(table_dir)
            raise
        try:
            if self._sync_mode != 'none':
                fsync_dir_strict(droot)
                fsync_dir_strict(os.path.dirname(droot))
                fsync_dir_strict(self._data_dir)
        except BaseException:
            # Catalog untouched: roll the move back so the table stays whole.
            # The rollback must be durable (round 5): if the move back or its
            # strict fsync fails, a crash could leave the dir parked while the
            # live engine acknowledges writes into it, so poison instead.
            try:
                os.replace(dest, table_dir)
                if self._sync_mode != 'none':
                    fsync_dir_strict(self._data_dir)
                    fsync_dir_strict(droot)
            except BaseException as exc:
                _log.error("LSM drop_table %r: rollback of the move failed "
                           "(%s); table poisoned until drop_table is retried",
                           table_name, exc)
                table['engine'] = _PoisonedEngine(table_name)
                table['parked'] = dest
                raise
            table['engine'] = self._new_engine(table_dir)
            raise
        del self._tables[table_name]
        try:
            self._save_catalog()
        except BaseException:
            # Indeterminate commit: keep the name registered (poisoned) so a
            # same-name create cannot mix with the parked directory. The
            # catalog still names it on reopen only if the save did not land;
            # either way the parked dir makes reopen finish the drop.
            table['engine'] = _PoisonedEngine(table_name)
            table['parked'] = dest
            self._tables[table_name] = table
            raise
        import shutil
        shutil.rmtree(dest, ignore_errors=True)

    def clear_table(self, table_name: str) -> int:
        """Clear all records from a table."""
        with self._locked_table(table_name) as table:
            engine = table['engine']
            count = engine.count()
            engine.clear()
            # LSM2-7: next_id and 'hwm' are both kept, so row keys are never
            # reused across a clear (CDC/feeds/rid maps key on them).
            table.pop('rev', None)
            # No catalog save (AUD8-5 round 2): clear() is durable through the
            # engine's _clear WAL marker; a stale (higher) next_id in the
            # catalog only makes row ids skip, never collide.
            return count

    def begin_batch(self) -> None:
        """Group commit: this thread's memtable-WAL appends skip their per-op
        fsync until its outermost :meth:`end_batch` (TOOLSTORE-G1-LSM: the
        defer lives in ``LSMEngine._wal_append`` via ``_engine_batch_hook``,
        so tables created inside the batch are covered too). Other threads
        keep per-op fsync. SSTable flushes, compactions and catalog saves
        still sync inline."""
        me = threading.get_ident()
        with self._global_lock:
            self._batch_threads[me] = self._batch_threads.get(me, 0) + 1

    def end_batch(self) -> None:
        """Close a :meth:`begin_batch`; this thread's outermost call fsyncs
        every memtable WAL in the batch set (raises OSError if that fails)."""
        me = threading.get_ident()
        with self._global_lock:
            depth = self._batch_threads.get(me, 0) - 1
            if depth > 0:
                self._batch_threads[me] = depth
                return
            self._batch_threads.pop(me, None)
            engines = self._batch_engines_by_thread.pop(me, [])
        self._fsync_batch_wals(engines)

    @contextlib.contextmanager
    def _statement_batch(self) -> Iterator[None]:
        """One memtable-WAL fsync per statement (PERF-LSM-UPDATE /
        PERF-LSM-EQ-BATCH). If the body raised and the closing fsync also
        fails, the ORIGINAL exception propagates with the fsync error as its
        ``__cause__``; the store is still poisoned by ``_fsync_batch_wals``."""
        self.begin_batch()
        try:
            yield
        except BaseException as orig:
            try:
                self.end_batch()
            except BaseException as fsync_err:
                raise orig from fsync_err
            raise
        self.end_batch()

    def _fsync_batch_wals(self, engines: List[Any]) -> None:
        """fsync each engine's memtable WAL; any failure poisons the store."""
        first_err = None
        for eng in engines:
            fh = getattr(eng, '_wal_fh', None)
            if fh is None or fh.closed \
                    or getattr(eng, '_sync_mode', None) == 'none':
                continue
            try:
                fh.flush()
                eng._fsync_fd(fh.fileno())
            except OSError as e:
                first_err = first_err or e
        if first_err is not None:
            self._poison(first_err)
            raise first_err

    def _poison(self, cause: BaseException) -> None:
        if self._store_poison is None:
            self._store_poison = cause

    def _check_poison(self) -> None:
        """Raise StoragePoisonedError after a failed batch fsync."""
        if self._store_poison is not None:
            from services.data_plane.core.storage.file_backed import StoragePoisonedError
            raise StoragePoisonedError(self._store_poison)

    def sync_batch_pending(self) -> None:
        """TOOLSTORE-G1-ATOM: inside this thread's batch, fsync every memtable
        WAL in the batch set now (the batch continues; depth unchanged), so a
        txn commit line written next is never ahead of its rows. A failure
        poisons the store (StoragePoisonedError on later writes). No-op
        outside a batch."""
        if threading.get_ident() not in self._batch_threads \
                or self._sync_mode == 'none':
            return
        self._check_poison()
        with self._global_lock:
            engines = list(self._batch_engines_by_thread.get(
                threading.get_ident(), ()))
        self._fsync_batch_wals(engines)

    def flush(self, table_name: str = None) -> None:
        """Flush memtable to SSTables.

        Args:
            table_name: Table to flush, or None for all tables.
        """
        if table_name:
            with self._locked_table(table_name) as table:
                table['engine'].flush()
        else:
            self._each_table(lambda t: t['engine'].flush())

    def close(self) -> None:
        """Flush every memtable to SSTables so data survives reopen."""
        # Every engine is closed even if a flush/save/close fails; the first
        # error is re-raised after all handles are released (AUD8-4/5 r7).
        first_err = None
        try:
            if self._store_poison is None:   # poisoned: reopen replays the WAL
                self.flush()
        except BaseException as e:  # noqa: BLE001
            first_err = e
        try:
            self._save_catalog()
        except BaseException as e:  # noqa: BLE001
            first_err = first_err or e

        def _close_one(t):
            nonlocal first_err
            try:
                if hasattr(t['engine'], 'close'):
                    if self._store_poison is not None:
                        # Poisoned: no flush, keep the WAL; reopen replays it.
                        t['engine'].close(flush=False)
                    else:
                        t['engine'].close()
            except BaseException as e:  # noqa: BLE001
                first_err = first_err or e
            finally:
                with self._global_lock:
                    self._forget_batch_engine(t['engine'])
        # Each engine is closed under its table lock (never under the global
        # lock while waiting for a table lock; _each_table skips parked ones).
        self._each_table(_close_one)
        if first_err is not None:
            raise first_err

    def compact(self, table_name: str = None) -> int:
        """Force compaction.

        Args:
            table_name: Table to compact, or None for all tables.

        Returns:
            Number of levels compacted.
        """
        if table_name:
            with self._locked_table(table_name) as table:
                return table['engine'].compact()
        else:
            return sum(self._each_table(lambda t: t['engine'].compact()).values())

    def get_engine_stats(self, table_name: str = None) -> Dict[str, Any]:
        """Get LSM engine statistics.

        Args:
            table_name: Table to get stats for, or None for aggregate.

        Returns:
            Engine statistics dict.
        """
        if table_name:
            with self._locked_table(table_name) as table:
                return table['engine'].get_stats()
        else:
            return self._each_table(lambda t: t['engine'].get_stats())

    def _each_table(self, fn: Callable[[Dict[str, Any]], Any]) -> Dict[str, Any]:
        """Apply ``fn`` to every live table under its table lock.

        Tables dropped (or poisoned by a failed drop) concurrently are
        skipped, so the no-name forms of flush/compact/stats tolerate a
        concurrent ``drop_table``.
        """
        out: Dict[str, Any] = {}
        with self._global_lock:
            names = list(self._tables.keys())
        for name in names:
            with self._global_lock:
                lock = self._table_locks.get(name)
                table = self._tables.get(name)
            if lock is None or table is None:
                continue
            with lock:
                if self._tables.get(name) is not table or 'parked' in table:
                    continue
                out[name] = fn(table)
        return out

    # ------------------------------------------------------------------
    # Persistence helpers
    # ------------------------------------------------------------------

    def _save_catalog(self) -> None:
        """Save table catalog (schemas and next_id) to disk."""
        if not self._data_dir:
            return

        _SAFE_TYPE_NAMES = {
            int: 'int', float: 'float', str: 'str', bool: 'bool',
            bytes: 'bytes', list: 'list', dict: 'dict',
        }

        with self._catalog_save_lock:
            self._save_catalog_locked(_SAFE_TYPE_NAMES)

    def _save_catalog_locked(self, _SAFE_TYPE_NAMES: Dict[Any, str]) -> None:
        """Write catalog.json; caller holds ``_catalog_save_lock``."""
        catalog = {}
        for name, table in list(self._tables.items()):
            schema_serializable = {}
            for field, field_type in table['schema'].items():
                if isinstance(field_type, type):
                    schema_serializable[field] = _SAFE_TYPE_NAMES.get(field_type, str(field_type))
                else:
                    schema_serializable[field] = str(field_type)
            catalog[name] = {
                'schema': schema_serializable,
                'next_id': table['next_id'],
                'hwm': table.get('hwm', 0),     # LSM2-7
            }

        catalog_path = os.path.join(self._data_dir, "catalog.json")
        tmp_path = catalog_path + ".tmp"
        with open(tmp_path, 'wb') as f:
            f.write(encode_checked_json(catalog))   # CRC envelope (AUD8-5)
            f.flush()
            if self._sync_mode != 'none':
                os.fsync(f.fileno())
        os.replace(tmp_path, catalog_path)
        if self._sync_mode != 'none':
            # The rename (and any new per-table dir entry) is durable only
            # once the containing directory is fsynced (AUD8-5). Strict: an
            # OSError propagates so the change is not acknowledged.
            fsync_dir_strict(self._data_dir)

    def _load_tables(self) -> None:
        """Load table catalog and LSM engines from disk."""
        if not self._data_dir:
            return

        catalog_path = os.path.join(self._data_dir, "catalog.json")
        if not os.path.exists(catalog_path):
            # A parked drop is LSM data too: without the catalog we cannot
            # tell whether its drop committed (AUD8-4/5 round 4).
            lsm_dirs = self._lsm_looking_dirs(set()) + [
                f"{ORPHAN_DIR}/{DROPPING_SUBDIR}/{os.path.basename(p)}"
                for paths in self._dropping_bases().values() for p in paths]
            if lsm_dirs and not self._recover:
                raise LSMCorruptionError(
                    f"LSM data dir {self._data_dir} has no catalog.json but "
                    f"holds {len(lsm_dirs)} LSM table director"
                    f"{'y' if len(lsm_dirs) == 1 else 'ies'} "
                    f"({', '.join(sorted(lsm_dirs)[:5])}); the catalog was lost "
                    f"or deleted. Refusing to open. Restore catalog.json, or "
                    f"open with recover=True to move these directories to "
                    f"{ORPHAN_DIR}/ (nothing is deleted) and start empty.")
            self._quarantine_orphan_dirs(set())
            # recover=True: parked drops are quarantined, never deleted, and
            # nothing is swept without a catalog.
            for paths in self._dropping_bases().values():
                for p in paths:
                    self._move_orphan(p, "parked drop with no catalog")
            return

        _SAFE_TYPE_MAP = {
            'int': int, 'float': float, 'str': str, 'bool': bool,
            'bytes': bytes, 'list': list, 'dict': dict,
        }

        with open(catalog_path, 'rb') as f:
            raw = f.read()
        # Legacy plain JSON is accepted; a CRC mismatch or unparsable file
        # raises LogCorruptError (AUD8-5).
        catalog, _legacy = decode_checked_json(catalog_path, raw)

        # Finish drops interrupted before their catalog commit (AUD8-4/5 r3):
        # a catalogued table whose directory is gone but was parked as
        # ``~lsm_orphans/dropping/`` (exact base match) stays dropped.
        dropping = self._dropping_bases()
        unfinished = [n for n in catalog
                      if not os.path.exists(self._table_dir(n))
                      and any(b in dropping for b in self._candidate_bases(n))]
        if unfinished:
            for n in unfinished:
                _log.warning("LSM storage: completing interrupted drop of %r", n)
                del catalog[n]

        for name, meta in catalog.items():
            schema = {}
            for field, type_name in meta['schema'].items():
                schema[field] = _SAFE_TYPE_MAP.get(type_name, str)

            table_data_dir = self._table_dir(name)
            self._tables[name] = {
                'engine': self._new_engine(table_data_dir),
                'schema': schema,
                'next_id': max(int(meta.get('next_id', 0) or 0),
                               int(meta.get('hwm', 0) or 0)),   # LSM2-7
                'hwm': int(meta.get('hwm', 0) or 0),
                'dir': table_data_dir,
            }
            self._table_locks.setdefault(name, threading.Lock())
            # A crash can leave catalog.next_id behind rows recovered from the
            # memtable WAL; never hand out a row id that already exists.
            ids = [int(k) for k in self._tables[name]['engine'].list_keys() if str(k).isdigit()]
            if ids and max(ids) + 1 > self._tables[name]['next_id']:
                self._tables[name]['next_id'] = max(ids) + 1
        catalogued = {os.path.basename(self._table_dir(n)) for n in catalog}
        # Parked drops of a catalogued name under any spelling stay put.
        catalogued_any = set(catalogued)
        for n in catalog:
            catalogued_any.update(self._candidate_bases(n))
        if unfinished:
            self._save_catalog()
        self._quarantine_orphan_dirs(catalogued)
        self._sweep_dropping(catalogued_any)

    def _dropping_bases(self) -> Dict[str, List[str]]:
        """Map encoded dir name -> parked drop paths.

        Parked drops live only in ``~lsm_orphans/dropping/`` and are named
        ``<dir>.<ns>`` (``_PARKED_RE``); ``.q`` quarantine entries in
        ``~lsm_orphans/`` are never listed here (AUD8-4/5 round 4).
        """
        out: Dict[str, List[str]] = {}
        droot = os.path.join(self._data_dir, ORPHAN_DIR, DROPPING_SUBDIR)
        try:
            entries = os.listdir(droot)
        except OSError:
            return out
        for e in entries:
            m = _PARKED_RE.match(e)
            path = os.path.join(droot, e)
            if m and os.path.isdir(path) and not os.path.islink(path):
                out.setdefault(m.group(1), []).append(path)
        return out

    def _sweep_dropping(self, catalogued: set) -> None:
        """Best-effort removal of parked drops whose drop committed.

        Called only after a catalog was loaded (and re-saved if a drop was
        completed). A parked dir whose base is still catalogued is left alone.

        Known limit (AUD8-6 r4, documented, not fixed): ``catalogued`` holds
        every spelling of each catalogued name, so a parked drop of another
        table whose base equals a legacy spelling of a live name (e.g. the
        dropped ``a~b`` parks ``a%7Eb.<ns>`` while a raw ``a%7Eb`` table is
        catalogued) is kept rather than swept. This only leaks disk space,
        never data; parked dirs carry no table name, so telling the two apart
        safely would need a new on-disk marker.
        """
        import shutil
        for base, paths in self._dropping_bases().items():
            if base in catalogued:
                continue
            for p in paths:
                shutil.rmtree(p, ignore_errors=True)

    def _lsm_looking_dirs(self, catalogued: set) -> List[str]:
        """Uncatalogued subdirectories of data_dir that look like LSM tables."""
        found: List[str] = []
        try:
            entries = sorted(os.listdir(self._data_dir))
        except OSError:
            return found
        for name in entries:
            if name in catalogued or name == ORPHAN_DIR:
                continue
            path = os.path.join(self._data_dir, name)
            if not os.path.isdir(path) or os.path.islink(path):
                continue
            try:
                inner = os.listdir(path)
            except OSError:
                continue
            if any(m in inner for m in _LSM_DIR_MARKERS) or \
                    any(f.endswith('.sst') for f in inner):
                found.append(name)
        return found

    def _move_orphan(self, path: str, reason: str) -> Optional[str]:
        """Move ``path`` into ``<data_dir>/~lsm_orphans/`` (never delete).

        Returns the destination, or None if the move failed (logged).
        """
        qroot = os.path.join(self._data_dir, ORPHAN_DIR)
        base = os.path.basename(path)
        dest = os.path.join(qroot, f"{base}.q{time.time_ns()}")
        try:
            os.makedirs(qroot, exist_ok=True)
            while os.path.exists(dest):
                dest = os.path.join(qroot, f"{base}.q{time.time_ns()}")
            os.replace(path, dest)
        except OSError as exc:
            _log.error("LSM storage: could not move orphan table dir %s aside "
                       "(%s): %s", path, reason, exc)
            return None
        if self._sync_mode != 'none':
            for d in (qroot, self._data_dir):
                try:
                    fsync_dir_strict(d)
                except OSError as exc:
                    _log.warning("LSM storage: fsync of %s failed after orphan "
                                 "move: %s", d, exc)
        _log.warning("LSM storage: table dir %s (table %r) is not in "
                     "catalog.json (%s); moved to %s, nothing deleted",
                     path, decode_name(base), reason, dest)
        return dest

    def _quarantine_orphan_dirs(self, catalogued: set) -> List[str]:
        """Move uncatalogued LSM table directories aside (AUD8-5 round 2).

        A crash (or a strict-fsync failure) between engine creation and the
        durable catalog rename leaves a table directory that catalog.json does
        not name. Such a create was never acknowledged, so its directory holds
        no acknowledged data; it is moved to ``~lsm_orphans/<dir>.q<ns>`` and
        logged, never deleted. Only directories that look like LSM table dirs
        (MANIFEST, LSM_FORMAT, memtable.wal or ``*.sst``) are touched, so
        other subdirectories (e.g. ``_catalog``) are left alone.

        Args:
            catalogued: encoded directory names of catalogued tables.

        Returns:
            Destinations of the moved directories.
        """
        moved: List[str] = []
        for name in self._lsm_looking_dirs(catalogued):
            dest = self._move_orphan(os.path.join(self._data_dir, name),
                                     "uncatalogued on open")
            if dest:
                moved.append(dest)
        return moved


def _lsm_refuse_if_poisoned(method: Callable) -> Callable:
    """TOOLSTORE-G1-ATOM: refuse a write-path method on a poisoned store."""
    import functools

    @functools.wraps(method)
    def wrapper(self, *args, **kwargs):
        self._check_poison()
        return method(self, *args, **kwargs)
    return wrapper


for _name in ('create_table', 'drop_table', 'insert', 'insert_batch', 'update',
              'delete', 'clear_table', 'eq_update', 'eq_delete', 'rid_backfill',
              'rid_remove', 'rid_put', 'rid_put_many', 'begin_batch', 'flush',
              'compact'):
    _m = LSMStorageService.__dict__.get(_name)
    if callable(_m):
        setattr(LSMStorageService, _name, _lsm_refuse_if_poisoned(_m))
