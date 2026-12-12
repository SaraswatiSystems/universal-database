# B+Tree-backed Storage Service - Adapts BPlusTree to the StorageService interface

import json
import os
import re
import contextlib
import base64
import shutil
import threading
import time
from typing import Any, Callable, Dict, List, Optional

from services.data_plane.core.storage.interface import StorageService
from services.data_plane.core.storage import rid as rid_mod
from services.data_plane.core.storage import size_caps
from services.data_plane.core.storage.engines.row_store.row_engine import BPlusTree
from services.data_plane.core.storage.engines.column_store.durable_io import (
    LogCorruptError, decode_checked_json, encode_checked_json, encode_record, scan_log_strict,
)

# On-disk layout per table (v2, AUD8-3):
#   meta.json / snapshot.json : {"v":2,"crc":<crc32>,"data":...}, atomic replace
#   wal.log                   : CRC-framed records (durable_io frame format)
# Legacy files (plain meta/snapshot JSON, un-framed wal.jsonl) still load; the
# first write or checkpoint after loading upgrades them (checkpoint removes
# wal.jsonl). Only a torn final record is truncated; a bad record followed by
# a valid one raises LogCorruptError and the file is left untouched.
_WAL = 'wal.log'
# Dropped table directories are parked here, then deleted (DDL-CRASH-3).
_DROPPING_DIR = '~dropping'
_LEGACY_WAL = 'wal.jsonl'


class BTreeStorageService(StorageService):
    """Storage service backed by per-table B+Tree instances.

    Each table gets its own BPlusTree. Records are stored as key-value
    pairs where the key is an auto-incremented row ID (integer) and the
    value is the record dict.

    This provides read-optimized storage with O(log n) point lookups
    and efficient range scans via the leaf-level linked list.
    """

    _SAFE_TYPE_MAP = {
        'int': int, 'float': float, 'str': str, 'bool': bool,
        'bytes': bytes, 'list': list, 'dict': dict,
    }
    CHECKPOINT_WAL_ENTRIES = 1000

    def __init__(self, order: int = 50, data_dir: Optional[str] = None,
                 sync_mode: str = 'fsync'):
        """Initialize B+Tree storage service.

        Args:
            order: B+Tree order (max children per node). Must be >= 3.
            data_dir: Directory for per-table snapshot + WAL. None = in-memory.
            sync_mode: 'fsync' (default) | 'fdatasync' | 'none'.
        """
        if sync_mode not in ('none', 'fsync', 'fdatasync'):
            raise ValueError(f"Unsupported sync_mode: {sync_mode}")
        self._order = order
        self._data_dir = data_dir
        self._sync_mode = sync_mode
        # BATCH-FSYNC: >0 inside begin_batch(); WAL appends then skip their
        # fsync and end_batch() fsyncs every WAL file written meanwhile.
        # Per thread (TS-2-F1): a commit on another thread fsyncs as usual.
        self._batch_tls = threading.local()
        # TOOLSTORE-G1-ATOM: first batch fsync failure; writes refuse after.
        self._store_poison: Optional[BaseException] = None
        # table_name -> open WAL file handle / entry count since checkpoint
        self._wal_files: Dict[str, Any] = {}
        self._wal_poisoned: set = set()  # tables whose WAL tail could not be repaired
        self._wal_counts: Dict[str, int] = {}
        self._wal_seq: Dict[str, int] = {}
        self._legacy: set = set()  # tables with legacy on-disk files to upgrade

        # table_name -> {'tree': BPlusTree, 'schema': dict, 'next_id': int}
        self._tables: Dict[str, Dict[str, Any]] = {}
        self._global_lock = threading.Lock()
        self._table_locks: Dict[str, threading.Lock] = {}
        if data_dir:
            os.makedirs(data_dir, exist_ok=True)
            self._load_tables()

    # ------------------------------------------------------------------
    # Persistence helpers
    # ------------------------------------------------------------------

    _NAME_RE = re.compile(r'[A-Za-z_][A-Za-z0-9_]*\Z')
    _TAGS = ('$b', '$t', '$d')

    def _tdir(self, table_name: str) -> str:
        if not self._NAME_RE.match(table_name):
            # Table names become directory names: never allow '..', '/', absolute paths.
            raise ValueError(f"Invalid table name {table_name!r}: use letters, digits, '_'")
        return os.path.join(self._data_dir, table_name)

    @classmethod
    def _enc(cls, v: Any) -> Any:
        """Encode a value for JSON so it decodes to the same Python value."""
        if v is None or isinstance(v, (bool, int, float, str)):
            return v
        if isinstance(v, (bytes, bytearray)):
            return {'$b': base64.b64encode(bytes(v)).decode('ascii')}
        if isinstance(v, tuple):
            return {'$t': [cls._enc(x) for x in v]}
        if isinstance(v, list):
            return [cls._enc(x) for x in v]
        if isinstance(v, dict):
            if all(isinstance(k, str) for k in v) and not (len(v) == 1 and next(iter(v)) in cls._TAGS):
                return {k: cls._enc(x) for k, x in v.items()}
            return {'$d': [[cls._enc(k), cls._enc(x)] for k, x in v.items()]}
        raise TypeError(f"B+Tree storage cannot persist value of type {type(v).__name__}")

    @classmethod
    def _dec(cls, v: Any) -> Any:
        if isinstance(v, list):
            return [cls._dec(x) for x in v]
        if isinstance(v, dict):
            if len(v) == 1:
                (tag, inner), = v.items()
                if tag == '$b':
                    return base64.b64decode(inner)
                if tag == '$t':
                    return tuple(cls._dec(x) for x in inner)
                if tag == '$d':
                    return {cls._freeze(cls._dec(k)): cls._dec(x) for k, x in inner}
            return {k: cls._dec(x) for k, x in v.items()}
        return v

    @staticmethod
    def _freeze(k: Any) -> Any:
        return tuple(k) if isinstance(k, list) else k

    @contextlib.contextmanager
    def _table_locked(self, table_name: str):
        """Hold the table lock, failing if the table was dropped (or re-created) meanwhile."""
        self._require_table(table_name)
        lock = self._get_lock(table_name)
        with lock:
            with self._global_lock:
                if self._table_locks.get(table_name) is not lock or table_name not in self._tables:
                    raise KeyError(f"Unknown table: {table_name}")
            yield self._tables[table_name]

    def _sync(self, f) -> None:
        f.flush()
        if self._sync_mode == 'fsync':
            os.fsync(f.fileno())
        elif self._sync_mode == 'fdatasync':
            getattr(os, 'fdatasync', os.fsync)(f.fileno())

    def _sync_dir(self, path: str) -> None:
        if self._sync_mode == 'none':
            return
        try:
            fd = os.open(path, os.O_RDONLY)
        except OSError:
            return
        try:
            os.fsync(fd)
        except OSError:
            pass
        finally:
            os.close(fd)

    def _atomic_write_json(self, path: str, obj: Any) -> None:
        """Atomically replace ``path`` with ``obj`` in a CRC envelope."""
        tmp = path + '.tmp'
        with open(tmp, 'wb') as f:
            f.write(encode_checked_json(obj))
            self._sync(f)
        os.replace(tmp, path)
        self._sync_dir(os.path.dirname(path))

    @staticmethod
    def _read_checked_json(path: str) -> Any:
        """Read a checksummed (or legacy plain) JSON file; raise on corruption."""
        with open(path, 'rb') as f:
            return decode_checked_json(path, f.read())

    @property
    def _batch_depth(self) -> int:
        return getattr(self._batch_tls, 'depth', 0)

    @_batch_depth.setter
    def _batch_depth(self, value: int) -> None:
        self._batch_tls.depth = value

    @property
    def _batch_dirty(self) -> Dict[str, Any]:
        d = getattr(self._batch_tls, 'dirty', None)
        if d is None:
            d = self._batch_tls.dirty = {}
        return d

    @_batch_dirty.setter
    def _batch_dirty(self, value: Dict[str, Any]) -> None:
        self._batch_tls.dirty = value

    def _check_poison(self) -> None:
        """Raise StoragePoisonedError after a failed batch fsync."""
        if self._store_poison is not None:
            from services.data_plane.core.storage.file_backed import StoragePoisonedError
            raise StoragePoisonedError(self._store_poison)

    def begin_batch(self) -> None:
        """Group commit: defer this thread's per-op WAL fsyncs to its outermost
        end_batch() (per thread, TS-2-F1 / TS-2-BTREE-TLS)."""
        self._check_poison()
        self._batch_depth += 1           # thread-local; no lock needed

    def end_batch(self) -> None:
        """Close a begin_batch(); the outermost fsyncs the WALs written in it."""
        self._batch_depth = max(0, self._batch_depth - 1)
        if self._batch_depth:
            return
        dirty, self._batch_dirty = self._batch_dirty, {}
        self._fsync_dirty(dirty)

    def _fsync_dirty(self, dirty: Dict[str, Any]) -> None:
        """fsync the given WAL handles; any failure poisons the store."""
        if self._sync_mode == 'none':
            return
        for name, f in dirty.items():
            if self._wal_files.get(name) is not f or f.closed:
                continue          # rotated/closed: checkpoint already synced it
            try:
                f.flush()
                if self._sync_mode == 'fdatasync':
                    getattr(os, 'fdatasync', os.fsync)(f.fileno())
                else:
                    os.fsync(f.fileno())
            except (OSError, ValueError) as e:
                if isinstance(e, ValueError) and f.closed:
                    continue      # closed concurrently by a checkpoint (synced)
                if self._store_poison is None:
                    self._store_poison = e
                raise

    def sync_batch_pending(self) -> None:
        """TOOLSTORE-G1-ATOM: fsync THIS thread's deferred WAL appends now,
        keeping the batch open (depth unchanged), so a txn commit line written
        next is never ahead of its rows. Failure poisons the store. No-op
        outside a batch."""
        if not self._batch_depth:
            return
        self._check_poison()
        dirty, self._batch_dirty = self._batch_dirty, {}
        self._fsync_dirty(dirty)

    def _log(self, table_name: str, op: Dict[str, Any]) -> None:
        """Durably append one CRC-framed WAL entry. Caller holds the table
        lock and calls this BEFORE mutating the tree."""
        if not self._data_dir:
            return
        if table_name in self._legacy:
            self._checkpoint_locked(table_name)  # upgrade on first write
        self._check_poison()
        if table_name in self._wal_poisoned:
            raise OSError(f"btree WAL for table '{table_name}' is poisoned by an "
                          "earlier failed append that could not be undone; reopen the data dir")
        wal_path = os.path.join(self._tdir(table_name), _WAL)
        f = self._wal_files.get(table_name)
        if f is None:
            f = open(wal_path, 'ab')
            self._wal_files[table_name] = f
        good_end = f.tell()  # last offset known to end on a whole frame
        seq = self._wal_seq.get(table_name, 0) + 1
        frame = encode_record(seq, op)
        if len(frame) - 16 > size_caps.MAX_FRAME_BYTES:   # AUD8-8: nothing written
            raise ValueError(f"btree WAL record is {len(frame) - 16} bytes; the cap is "
                             f"{size_caps.MAX_FRAME_BYTES} (AUD8-8)")
        try:
            f.write(frame)
            if self._batch_depth:
                f.flush()
                self._batch_dirty[table_name] = f
            else:
                self._sync(f)
        except BaseException:
            # AUD8-3 r2: a partial frame must not stay in front of later appends
            # (reopen would see mid-log garbage and refuse the data dir).
            self._wal_files.pop(table_name, None)
            try:
                f.close()
            except Exception:
                pass
            # Poison first; clear only once the truncate is durable, so even a
            # BaseException inside the repair leaves the table refusing writes.
            self._wal_poisoned.add(table_name)
            try:
                with open(wal_path, 'r+b') as tf:
                    tf.truncate(good_end)
                    tf.flush()
                    os.fsync(tf.fileno())
                self._wal_poisoned.discard(table_name)
            except BaseException:
                pass
            raise
        self._wal_seq[table_name] = seq
        self._wal_counts[table_name] = self._wal_counts.get(table_name, 0) + 1

    def _maybe_checkpoint(self, table_name: str) -> None:
        """Checkpoint once the WAL exceeds the threshold (caller holds lock)."""
        if self._data_dir and self._wal_counts.get(table_name, 0) > self.CHECKPOINT_WAL_ENTRIES:
            self._checkpoint_locked(table_name)

    def _checkpoint_locked(self, table_name: str) -> None:
        table = self._tables[table_name]
        tdir = self._tdir(table_name)
        rids = table['rids']
        rows = [[k, self._enc(v), rids.get(k)] for k, v in table['tree'].items()]
        self._atomic_write_json(os.path.join(tdir, 'snapshot.json'), rows)
        meta_path = os.path.join(tdir, 'meta.json')
        meta, meta_legacy = self._read_checked_json(meta_path)
        if meta_legacy or meta.get('next_id') != table['next_id']:
            meta['next_id'] = table['next_id']  # ids are never reused, even after deletes
            self._atomic_write_json(meta_path, meta)
        f = self._wal_files.pop(table_name, None)
        if f is not None:
            f.close()
        with open(os.path.join(tdir, _WAL), 'wb') as wf:
            self._sync(wf)
        legacy_wal = os.path.join(tdir, _LEGACY_WAL)
        if os.path.exists(legacy_wal):
            os.remove(legacy_wal)  # its ops are in the snapshot just written
            self._sync_dir(tdir)
        self._wal_counts[table_name] = 0
        self._wal_seq[table_name] = 0
        self._legacy.discard(table_name)

    def checkpoint(self, table_name: str) -> None:
        """Write a snapshot of the table and truncate its WAL."""
        if not self._data_dir:
            return
        self._require_table(table_name)
        with self._get_lock(table_name):
            self._checkpoint_locked(table_name)

    def flush(self) -> None:
        """Checkpoint tables whose WAL has grown past the threshold."""
        for t in self.list_tables():
            with self._get_lock(t):
                if t in self._tables:
                    self._maybe_checkpoint(t)

    def close(self) -> None:
        """Checkpoint every table and close WAL handles."""
        # AUD15-8-F1 r3: open scan cursors raise on their next batch.
        self._scan_epoch = getattr(self, '_scan_epoch', 0) + 1
        if not self._data_dir:
            return
        for t in self.list_tables():
            with self._get_lock(t):
                if t in self._tables:
                    self._checkpoint_locked(t)
        for f in self._wal_files.values():
            f.close()
        self._wal_files.clear()

    @staticmethod
    def _scan_legacy_wal(path: str) -> List[Dict[str, Any]]:
        """Parse an un-framed legacy ``wal.jsonl`` (read-only).

        A bad final line is a torn tail and is ignored (the file is removed
        at the next checkpoint); a bad line followed by a parsable line
        raises LogCorruptError.
        """
        with open(path, 'rb') as f:
            data = f.read()
        lines = data.split(b'\n')
        ops: List[Dict[str, Any]] = []
        offset = 0
        for i, raw in enumerate(lines):
            if raw.strip():
                try:
                    op = json.loads(raw)
                    if not isinstance(op, dict) or 'op' not in op:
                        raise ValueError("not a WAL op")
                except ValueError:
                    for later in lines[i + 1:]:
                        if not later.strip():
                            continue
                        try:
                            json.loads(later)
                        except ValueError:
                            continue
                        raise LogCorruptError(path, offset, "bad line followed by a valid line")
                    break  # torn tail
                if i == len(lines) - 1 and not data.endswith(b'\n'):
                    break  # parsable but unterminated last line: never acknowledged
                ops.append(op)
            offset += len(raw) + 1
        return ops

    def _load_tables(self) -> None:
        """Restore tables from meta + snapshot + WAL replay.

        Raises:
            LogCorruptError: a checksum mismatch in meta/snapshot, or a bad
                WAL record followed by valid ones (files are not modified).
        """
        park = os.path.join(self._data_dir, _DROPPING_DIR)
        if os.path.isdir(park):  # DDL-CRASH-3: finish drops cut off by a crash
            shutil.rmtree(park, ignore_errors=True)
        for name in sorted(os.listdir(self._data_dir)):
            if not self._NAME_RE.match(name):
                continue  # not a table directory (e.g. ~dropping)
            tdir = self._tdir(name)
            meta_path = os.path.join(tdir, 'meta.json')
            if not os.path.isfile(meta_path):
                continue
            meta, legacy = self._read_checked_json(meta_path)
            schema = {k: self._SAFE_TYPE_MAP.get(v, str) for k, v in meta['schema'].items()}
            tree = BPlusTree(order=self._order)
            rids: Dict[int, int] = {}  # row id -> rid (storage-side, never in the row)
            snap = os.path.join(tdir, 'snapshot.json')
            if os.path.exists(snap):
                items, snap_legacy = self._read_checked_json(snap)
                legacy = legacy or snap_legacy
                for item in items:
                    k, v = item[0], item[1]
                    tree.insert(int(k), self._dec(v))
                    if len(item) > 2 and item[2]:
                        rids[int(k)] = int(item[2])
            ops: List[Dict[str, Any]] = []
            legacy_wal = os.path.join(tdir, _LEGACY_WAL)
            if os.path.exists(legacy_wal):
                legacy = True
                ops.extend(self._scan_legacy_wal(legacy_wal))
            wal = os.path.join(tdir, _WAL)
            records, good_end = scan_log_strict(  # raises before any change
                wal, max_frame=size_caps.MAX_FRAME_BYTES)
            ops.extend(obj for _, obj in records)
            if os.path.exists(wal) and os.path.getsize(wal) > good_end:
                # Torn final record only: cut it so later appends stay aligned.
                with open(wal, 'r+b') as f:
                    f.truncate(good_end)
                    f.flush()
                    os.fsync(f.fileno())
            count = 0
            max_put = -1
            for op in ops:
                count += 1
                if op['op'] == 'put':
                    tree.insert(int(op['id']), self._dec(op['rec']))
                    max_put = max(max_put, int(op['id']))
                    if op.get('rid'):
                        rids[int(op['id'])] = int(op['rid'])
                elif op['op'] == 'del':
                    tree.delete(int(op['id']))
                    rids.pop(int(op['id']), None)
                elif op['op'] == 'clear':
                    tree = BPlusTree(order=self._order)
                    rids = {}
            max_id = max((k for k, _ in tree.items()), default=-1)
            next_id = max(max_id + 1, max_put + 1, int(meta.get('next_id', 0)))
            self._tables[name] = {'tree': tree, 'schema': schema, 'next_id': next_id,
                                  'rids': rids, 'rev': {r: k for k, r in rids.items()}}
            self._table_locks[name] = threading.Lock()
            self._wal_counts[name] = count
            self._wal_seq[name] = records[-1][0] if records else 0
            if legacy:
                self._legacy.add(name)

    def _get_lock(self, table_name: str) -> threading.Lock:
        """Get or create a lock for a table."""
        with self._global_lock:
            if table_name not in self._table_locks:
                self._table_locks[table_name] = threading.Lock()
            return self._table_locks[table_name]

    def create_table(self, table_name: str, schema: Dict[str, type]) -> None:
        """Create a new table backed by a fresh B+Tree."""
        if not self._NAME_RE.match(table_name):
            raise ValueError(f"Invalid table name {table_name!r}: use letters, digits, '_'")
        with self._global_lock:
            if table_name in self._tables:
                raise ValueError(f"Table already exists: {table_name}")
            if self._data_dir:
                tdir = self._tdir(table_name)
                if os.path.exists(tdir):
                    shutil.rmtree(tdir)
                os.makedirs(tdir)
                self._atomic_write_json(os.path.join(tdir, 'meta.json'), {
                    'schema': {k: getattr(v, '__name__', str(v)) for k, v in schema.items()},
                    'next_id': 0,
                })
                self._sync_dir(self._data_dir)
            self._tables[table_name] = {
                'tree': BPlusTree(order=self._order),
                'schema': schema,
                'next_id': 0,
                'rids': {},
                'rev': {},
            }
            self._table_locks[table_name] = threading.Lock()

    def insert(self, table_name: str, record: Dict[str, Any]) -> None:
        """Insert a record into the B+Tree."""
        with self._table_locked(table_name) as table:
            self._insert_locked(table_name, table, dict(record), rid_mod.take(table_name))

    def _insert_locked(self, table_name: str, table: Dict[str, Any],
                       rec: Dict[str, Any], rid: int) -> None:
        """Insert under the table lock; the rid travels in the same WAL line."""
        size_caps.check_value(rec)              # AUD8-8: before anything moves
        row_id = table['next_id']
        before = table.get('mut', 0)
        table['mut'] = before + 1
        self._log(table_name, {'op': 'put', 'id': row_id, 'rec': self._enc(rec), 'rid': rid})
        table['next_id'] += 1
        table['tree'].insert(row_id, rec)
        table['rids'][row_id] = rid
        table['rev'][rid] = row_id
        self._eq_note(table, before, [(row_id, None, rec)])
        self._maybe_checkpoint(table_name)

    def read(self, table_name: str) -> List[Dict[str, Any]]:
        """Read all records by traversing the B+Tree."""
        self._require_table(table_name)
        lock = self._get_lock(table_name)
        with lock:
            tree = self._tables[table_name]['tree']
            return [dict(value) for _key, value in tree.items()]

    #: rows copied per begin_scan batch (the table lock is held per batch)
    _SCAN_BATCH_ROWS = 1024

    def begin_scan(self, table_name: str,
                   columns: Optional[List[str]] = None,
                   predicate: Optional[Callable] = None):
        """Stream a table by walking the B+Tree leaves (AUD15-8-F1).

        Each batch takes the table lock (``_table_locked``: table lock, then
        the global lock briefly; never the other way round), copies up to
        ``_SCAN_BATCH_ROWS`` rows with row id greater than the last one
        returned and below ``next_id`` as of ``begin_scan``, and releases the
        lock. Rows are seen in row-id order, each at most once; rows inserted
        during the scan are never seen (Halloween-safe); rows updated or
        deleted ahead of the cursor are seen in their state when read. Rows are copies
        (rids live in a side map and are never returned). Dropping or
        re-creating the table mid-scan raises ``KeyError``.
        """
        from services.data_plane.core.storage.interface import BatchedScanCursor
        with self._table_locked(table_name) as tbl:
            # End bound fixed at open (round 2): row ids are allocated from
            # next_id, so rows inserted during the scan are never yielded.
            hi = tbl['next_id']
        epoch = getattr(self, '_scan_epoch', 0)
        state: Dict[str, Any] = {'last': None, 'done': False}

        def fetch() -> Optional[List[Dict[str, Any]]]:
            if getattr(self, '_scan_epoch', 0) != epoch:
                raise RuntimeError("storage was closed during the scan")
            if state['done']:
                return None
            with self._table_locked(table_name) as table:
                if table is not tbl:
                    raise KeyError(f"Unknown table: {table_name}")
                tree = table['tree']
                last = state['last']
                if last is None:
                    node = tree._root
                    while not node.is_leaf:
                        node = node.children[0]
                else:
                    node = tree._find_leaf(last)
                out: List[Dict[str, Any]] = []
                while node is not None and len(out) < self._SCAN_BATCH_ROWS:
                    for i, k in enumerate(node.keys):
                        if last is not None and k <= last:
                            continue
                        if k >= hi:
                            node = None
                            break
                        out.append(dict(node.values[i]))
                        state['last'] = k
                        if len(out) >= self._SCAN_BATCH_ROWS:
                            break
                    else:
                        node = node.next_leaf
                        continue
                    break
                if not out:
                    state['done'] = True
                    return None
                return out

        return BatchedScanCursor(fetch, columns, predicate)

    def update(self, table_name: str, predicate: Callable, updates: Dict[str, Any]) -> int:
        """Update records matching the predicate."""
        with self._table_locked(table_name) as table:
            self._eq_bump(table)
            tree = table['tree']
            # Two-pass: evaluate against the pre-statement state, then mutate.
            hits = [(row_id, value) for row_id, value in list(tree.items()) if predicate(value)]
            for _r, value in hits:              # AUD8-8: refuse before any WAL put
                size_caps.check_value(value, updates)
            for row_id, value in hits:
                updated = dict(value)
                updated.update(updates)
                self._log(table_name, {'op': 'put', 'id': row_id, 'rec': self._enc(updated),
                                       'rid': self._rid_of(table, row_id)})
                tree.insert(row_id, updated)
            self._maybe_checkpoint(table_name)
            return len(hits)

    def delete(self, table_name: str, predicate: Callable) -> int:
        """Delete records matching the predicate."""
        with self._table_locked(table_name) as table:
            self._eq_bump(table)
            tree = table['tree']
            to_delete = [row_id for row_id, value in tree.items() if predicate(value)]
            for row_id in to_delete:
                self._log(table_name, {'op': 'del', 'id': row_id})
                tree.delete(row_id)
                rid = table['rids'].pop(row_id, None)
                table['rev'].pop(rid, None)
            self._maybe_checkpoint(table_name)
            return len(to_delete)

    # ------------------------------------------------------------------
    # Point index (POINT-INDEX, 2026-11-15): derived {column -> {value ->
    # {row_id}}} maps, built by one tree walk on first use (so they match
    # whatever was recovered from snapshot + WAL), kept current by inserts
    # and the eq_* writes, dropped when table['mut'] moved through any other
    # write path. Never persisted.
    # ------------------------------------------------------------------

    @staticmethod
    def _eq_bump(table: Dict[str, Any]) -> None:
        table['mut'] = table.get('mut', 0) + 1

    @staticmethod
    def _eq_note(table: Dict[str, Any], before: int, changes: List[tuple]) -> None:
        """Apply ``[(row_id, old | None, new | None)]`` to an index that was
        current at ``before``; drop a stale one."""
        ix = table.get('eqidx')
        if ix is None:
            return
        if ix['ver'] != before:
            table.pop('eqidx', None)
            return
        for col in list(ix['cols']):
            m = ix['cols'][col]
            try:
                for row_id, old, new in changes:
                    if old is not None:
                        b = m.get(old.get(col))
                        if b is not None:
                            b.discard(row_id)
                            if not b:
                                del m[old.get(col)]
                    if new is not None:
                        m.setdefault(new.get(col), set()).add(row_id)
            except TypeError:
                del ix['cols'][col]
        ix['ver'] = table.get('mut', 0)

    @staticmethod
    def _eq_hits(table: Dict[str, Any], column: str, value: Any) -> Optional[List[tuple]]:
        """``[(row_id, stored row)]`` with ``row[column] == value`` in row-id
        order, or None if the index cannot answer. Caller holds the lock."""
        try:
            hash(value)
        except TypeError:
            return None
        ver = table.get('mut', 0)
        ix = table.get('eqidx')
        if ix is None or ix['ver'] != ver:
            ix = table['eqidx'] = {'ver': ver, 'cols': {}}
        m = ix['cols'].get(column)
        tree = table['tree']
        if m is None:
            m = {}
            try:
                for row_id, v in tree.items():
                    m.setdefault(v.get(column), set()).add(row_id)
            except TypeError:
                return None
            ix['cols'][column] = m
        out = []
        for row_id in sorted(m.get(value, ())):
            v = tree.search(row_id)
            if v is None or v.get(column) != value:
                table.pop('eqidx', None)
                return None
            out.append((row_id, v))
        return out

    def eq_lookup(self, table_name: str, column: str,
                  value: Any) -> Optional[List[Dict[str, Any]]]:
        """Copies of the rows with ``row[column] == value`` (row-id order), or
        None if the index cannot answer."""
        with self._table_locked(table_name) as table:
            hits = self._eq_hits(table, column, value)
            return None if hits is None else [dict(v) for _k, v in hits]

    def eq_dml_equivalent(self, table_name: str) -> bool:
        """P0b-1: eq_lookup / eq_update / eq_delete are exact equivalents of
        read+filter / update / delete with a dict query on this backend."""
        return True

    def eq_update(self, table_name: str, column: str, value: Any,
                  updates: Dict[str, Any],
                  extra_pred: Optional[Callable] = None) -> Optional[int]:
        """Indexed ``update(table, lambda r: r[column] == value [and extra_pred(r)],
        updates)`` (one WAL put per row, like update()); None if it cannot answer."""
        with self._table_locked(table_name) as table:
            hits = self._eq_hits(table, column, value)
            if hits is None:
                return None
            if extra_pred is not None:          # P0b-1: rest of a dict query
                hits = [(r, v) for r, v in hits if extra_pred(dict(v))]
            for _r, value_ in hits:             # AUD8-8: refuse before any WAL put
                size_caps.check_value(value_, updates)
            before = table.get('mut', 0)
            self._eq_bump(table)
            changes = []
            try:
                for row_id, value_ in hits:
                    updated = dict(value_)
                    updated.update(updates)
                    self._log(table_name, {'op': 'put', 'id': row_id,
                                           'rec': self._enc(updated),
                                           'rid': self._rid_of(table, row_id)})
                    table['tree'].insert(row_id, updated)
                    changes.append((row_id, value_, updated))
            finally:
                self._eq_note(table, before, changes)
            self._maybe_checkpoint(table_name)
            return len(hits)

    def eq_delete(self, table_name: str, column: str, value: Any,
                  extra_pred: Optional[Callable] = None) -> Optional[int]:
        """Indexed ``delete(table, lambda r: r[column] == value [and extra_pred(r)])``;
        None if it cannot answer."""
        with self._table_locked(table_name) as table:
            hits = self._eq_hits(table, column, value)
            if hits is None:
                return None
            if extra_pred is not None:          # P0b-1: rest of a dict query
                hits = [(r, v) for r, v in hits if extra_pred(dict(v))]
            if not hits:
                return 0
            before = table.get('mut', 0)
            self._eq_bump(table)
            changes = []
            try:
                for row_id, v in hits:
                    self._log(table_name, {'op': 'del', 'id': row_id})
                    table['tree'].delete(row_id)
                    rid = table['rids'].pop(row_id, None)
                    table['rev'].pop(rid, None)
                    changes.append((row_id, v, None))
            finally:
                self._eq_note(table, before, changes)
            self._maybe_checkpoint(table_name)
            return len(hits)

    # ------------------------------------------------------------------
    # Row identities (storage/rid.py): row id -> rid map beside the tree,
    # persisted in the same WAL line / snapshot entry as the row.
    # ------------------------------------------------------------------

    def _rid_of(self, table: Dict[str, Any], row_id: int) -> int:
        """rid of ``row_id``; a row without one (older data) gets one in memory
        (persisted with its next write; :meth:`rid_backfill` persists all)."""
        rid = table['rids'].get(row_id)
        if rid is None:
            rid = rid_mod.new_rid()
            table['rids'][row_id] = rid
            table['rev'][rid] = row_id
        return rid

    def _rid_backfill_locked(self, table_name: str, table: Dict[str, Any]) -> int:
        missing = [k for k, _v in table['tree'].items() if k not in table['rids']]
        for k in missing:
            self._rid_of(table, k)
        if missing and self._data_dir:
            self._checkpoint_locked(table_name)  # snapshot carries the rids
        return len(missing)

    def rid_backfill(self, table_name: str) -> int:
        """Durably give every row without a rid one. Returns rows changed."""
        with self._table_locked(table_name) as table:
            return self._rid_backfill_locked(table_name, table)

    def rid_rows(self, table_name: str) -> List[tuple]:
        """``[(rid, row copy), ...]`` in storage order (rids already durable)."""
        with self._table_locked(table_name) as table:
            if len(table['rids']) != len(table['tree']):
                self._rid_backfill_locked(table_name, table)
            rids = table['rids']
            return [(rids[k], dict(v)) for k, v in table['tree'].items()]

    def rid_candidates(self, table_name: str, column: str,
                       value: Any) -> Optional[List[tuple]]:
        """``[(rid, row copy)]`` with ``row[column] == value`` in row-id
        order, or None if the point index cannot answer."""
        with self._table_locked(table_name) as table:
            if len(table['rids']) != len(table['tree']):
                return None
            hits = self._eq_hits(table, column, value)
            if hits is None:
                return None
            rids = table['rids']
            out = []
            for row_id, v in hits:
                rid = rids.get(row_id)
                if rid is None:
                    return None
                out.append((rid, dict(v)))
            return out

    def rid_get(self, table_name: str, rid: int) -> Optional[Dict[str, Any]]:
        """Copy of the row with ``rid``, or None."""
        with self._table_locked(table_name) as table:
            row_id = table['rev'].get(rid)
            if row_id is None:
                return None
            v = table['tree'].search(row_id)
            return dict(v) if v is not None else None

    def rid_remove(self, table_name: str, rid: int) -> bool:
        """Delete exactly the one row with ``rid``; False if absent."""
        with self._table_locked(table_name) as table:
            row_id = table['rev'].get(rid)
            if row_id is None:
                return False
            self._eq_bump(table)
            self._log(table_name, {'op': 'del', 'id': row_id})
            table['tree'].delete(row_id)
            table['rids'].pop(row_id, None)
            table['rev'].pop(rid, None)
            self._maybe_checkpoint(table_name)
            return True

    def rid_put(self, table_name: str, rid: int, record: Dict[str, Any]) -> None:
        """Make the row with ``rid`` equal ``record`` (insert it if absent)."""
        with self._table_locked(table_name) as table:
            rec = dict(record)
            row_id = table['rev'].get(rid)
            if row_id is None:
                self._insert_locked(table_name, table, rec, rid)
                return
            size_caps.check_value(rec)          # AUD8-8
            self._eq_bump(table)
            self._log(table_name, {'op': 'put', 'id': row_id, 'rec': self._enc(rec), 'rid': rid})
            table['tree'].insert(row_id, rec)
            self._maybe_checkpoint(table_name)

    def _require_table(self, table_name: str) -> None:
        """Ensure table exists."""
        with self._global_lock:
            if table_name not in self._tables:
                raise KeyError(f"Unknown table: {table_name}")

    def get_schema(self, table_name: str) -> Dict[str, type]:
        """Get schema for a table."""
        self._require_table(table_name)
        return dict(self._tables[table_name]['schema'])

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
        self._require_table(table_name)
        lock = self._get_lock(table_name)
        with lock:
            return len(self._tables[table_name]['tree'])

    def drop_table(self, table_name: str) -> None:
        """Drop a table."""
        self._require_table(table_name)
        lock = self._get_lock(table_name)
        with lock, self._global_lock:  # wait for in-flight writers on this table
            if table_name not in self._tables:
                raise KeyError(f"Unknown table: {table_name}")
            self._wal_poisoned.discard(table_name)
            del self._tables[table_name]
            self._table_locks.pop(table_name, None)
            f = self._wal_files.pop(table_name, None)
            if f is not None:
                f.close()
            self._wal_counts.pop(table_name, None)
            self._wal_seq.pop(table_name, None)
            self._legacy.discard(table_name)
            if self._data_dir:
                # DDL-CRASH-3: park the directory under ~dropping/ first (one
                # atomic rename, dir-fsynced), then delete it. A crash leaves
                # the table intact or gone, never half-deleted (empty);
                # _load_tables finishes deleting parked directories.
                tdir = self._tdir(table_name)
                if os.path.isdir(tdir):
                    park = os.path.join(self._data_dir, _DROPPING_DIR)
                    os.makedirs(park, exist_ok=True)
                    dest = os.path.join(park, f"{table_name}.{time.time_ns()}")
                    os.replace(tdir, dest)
                    self._sync_dir(park)
                    self._sync_dir(self._data_dir)
                    shutil.rmtree(dest, ignore_errors=True)
                    try:
                        os.rmdir(park)
                    except OSError:
                        pass

    def clear_table(self, table_name: str) -> int:
        """Clear all records from a table."""
        with self._table_locked(table_name) as table:
            count = len(table['tree'])
            self._eq_bump(table)
            self._log(table_name, {'op': 'clear'})
            table['tree'] = BPlusTree(order=self._order)
            table['rids'], table['rev'] = {}, {}
            return count  # next_id is kept: row ids are never reused

    def get_engine_stats(self, table_name: str = None) -> Dict[str, Any]:
        """Get B+Tree statistics.

        Args:
            table_name: Table to get stats for, or None for all.

        Returns:
            Tree statistics dict.
        """
        if table_name:
            self._require_table(table_name)
            return self._tables[table_name]['tree'].get_stats()
        else:
            with self._global_lock:
                tables = list(self._tables.keys())
            return {name: self._tables[name]['tree'].get_stats() for name in tables}
