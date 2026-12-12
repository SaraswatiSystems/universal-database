# COW B+tree storage service (P0b step 3 / P3): one CowTree directory per table.
#
# Opt-in per table through MultiEngineStorageService ('cow'); nothing else
# changes. Layout under data_dir:
#   <table>/meta.json : {"schema": {col: type name}, "key": <column> | ""}
#   <table>/tree/     : the CowTree (pager files, flock-locked)
#
# Tree key: encode_key(row[key]) when the table has a key column (its primary
# key), else encode_key(seq) for an insertion sequence number. Tree value:
# JSON [rid, row] with the B+Tree engine's lossless value encoding, so the
# rid travels in the same durable commit as the row.
#
# Writes outside a batch are one durable commit each (tree.put). Inside
# begin_batch()/end_batch() (the engine's transaction/group-commit hook) the
# first write on this thread opens tree.batch() on each touched table and
# takes the service write lock; end_batch() commits every open tree batch
# (one sync each) and releases it. atomic() is the same, except an exception
# aborts the tree batches (all-or-nothing). Other threads read committed
# state through tree.view() and do not see an open batch's writes until it
# commits.
#
# Derived in-memory state (never persisted, rebuilt lazily after open or an
# abort): rid -> tree key, next seq, and an equality index per column for
# eq_* on non-key columns. eq_* on the key column with an exact int/str/bytes
# value is one tree.get.

import contextlib
import json
import os
import re
import shutil
import tempfile
import threading
from typing import Any, Callable, Dict, List, Optional

from services.data_plane.core.storage.interface import StorageService, BatchedScanCursor
from services.data_plane.core.storage import rid as rid_mod
from services.data_plane.core.storage import size_caps
from services.data_plane.core.storage.btree_storage import BTreeStorageService
from services.data_plane.core.storage.cow.tree import CowTree, encode_key, MAX_KEY

_enc = BTreeStorageService._enc
_dec = BTreeStorageService._dec
_TYPES = BTreeStorageService._SAFE_TYPE_MAP


def _key_ok(v: Any) -> bool:
    return (type(v) is int and -(1 << 63) <= v < (1 << 63)) or type(v) in (str, bytes)


_ODD = b'\x00'      # key-column values that are not int/str/bytes (None, bool, float...)


def key_prefix(v: Any) -> bytes:
    """Prefix-free, order-preserving encoding of a key-column value
    (encode_key, with str/bytes bodies escaped and terminated)."""
    if not _key_ok(v):
        return _ODD
    try:
        b = encode_key(v)
    except (UnicodeEncodeError, TypeError, OverflowError):
        return _ODD                                # e.g. lone surrogate
    if b[0] != 1:
        b = b[:1] + b[1:].replace(b'\x00', b'\x00\xff') + b'\x00\x00'
    if len(b) + _SEQ_LEN > MAX_KEY:
        return _ODD                                # too long: odd bucket (full compare on read)
    return b


_SEQ_LEN = len(encode_key(0))      # seq suffix appended by _kbytes


class CowStorageService(StorageService):
    """Per-table copy-on-write B+tree storage (see module comment)."""

    _NAME_RE = re.compile(r'[A-Za-z_][A-Za-z0-9_]*\Z')
    _SCAN_BATCH_ROWS = 1024

    def __init__(self, data_dir: Optional[str] = None, sync_mode: str = 'fsync'):
        self._tmp = data_dir is None            # memory DB: private temp dir
        self._data_dir = data_dir or tempfile.mkdtemp(prefix='cow_tables_')
        self._sync_mode = sync_mode
        os.makedirs(self._data_dir, exist_ok=True)
        self._lock = threading.RLock()          # single writer (CowTree has one)
        self._tls = threading.local()
        self._tables: Dict[str, Dict[str, Any]] = {}
        self._pending_keys: Dict[str, str] = {}
        for name in sorted(os.listdir(self._data_dir)):
            if self._NAME_RE.match(name) and os.path.exists(self._meta_path(name)):
                self._open_table(name)

    # ------------------------------------------------------------------ helpers
    def _tdir(self, name: str) -> str:
        if not self._NAME_RE.match(name):
            raise ValueError(f"Invalid table name {name!r}: use letters, digits, '_'")
        return os.path.join(self._data_dir, name)

    def _meta_path(self, name: str) -> str:
        return os.path.join(self._data_dir, name, 'meta.json')

    def _open_table(self, name: str) -> None:
        with open(self._meta_path(name)) as f:
            meta = json.load(f)
        schema = {k: _TYPES.get(v, str) for k, v in meta['schema'].items()}
        self._tables[name] = {'tree': CowTree(os.path.join(self._tdir(name), 'tree')),
                              'schema': schema, 'key': meta.get('key', ''),
                              'rev': None, 'seq': None, 'eqidx': None, 'mut': 0}

    def _t(self, name: str) -> Dict[str, Any]:
        t = self._tables.get(name)
        if t is None:
            raise KeyError(f"Unknown table: {name}")
        return t

    @staticmethod
    def _pack(rid: int, rec: Dict[str, Any]) -> bytes:
        return json.dumps([rid, _enc(rec)], separators=(',', ':')).encode()

    @staticmethod
    def _unpack(b: bytes):
        rid, rec = json.loads(b)
        return rid, _dec(rec)

    def _kbytes(self, t: Dict[str, Any], rec: Dict[str, Any]) -> bytes:
        """Tree key of a new row: [key_prefix(row[key])] + encode_key(seq). The
        seq suffix keeps equal key values apart (storage does not enforce
        uniqueness, exactly like the other engines)."""
        seq = encode_key(self._next_seq(t))
        return key_prefix(rec.get(t['key'])) + seq if t['key'] else seq

    def _owns(self) -> bool:
        return getattr(self._tls, 'owner', False)

    # Readers: the writer thread (inside a batch / under the lock) sees its own
    # uncommitted writes on the live tree; every other thread a committed view.
    @contextlib.contextmanager
    def _reader(self, t: Dict[str, Any]):
        if self._owns() or self._lock._is_owned():
            yield t['tree']
            return
        v = t['tree'].view()
        try:
            yield v
        finally:
            v.release()

    # ------------------------------------------------------------------ batches
    def _batch_depth(self) -> int:
        return getattr(self._tls, 'depth', 0)

    @contextlib.contextmanager
    def _write(self, t: Dict[str, Any]):
        """Hold the writer lock and join this thread's open batch (if any)."""
        if self._batch_depth():
            if not self._owns():
                self._lock.acquire()
                self._tls.owner = True
                self._tls.open = {}
            opened = self._tls.open
            tree = t['tree']
            if id(tree) not in opened:
                cm = tree.batch()
                cm.__enter__()
                opened[id(tree)] = (tree, cm, t)
            yield
            return
        with self._lock:
            cm = t['tree'].batch()
            cm.__enter__()
            try:
                yield
            except BaseException:
                import sys
                cm.__exit__(*sys.exc_info())
                self._reset(t)
                raise
            try:
                cm.__exit__(None, None, None)
            except BaseException:
                self._reset(t)
                raise

    @staticmethod
    def _reset(t: Dict[str, Any]) -> None:
        t['rev'], t['seq'], t['eqidx'] = None, None, None
        t['mut'] += 1

    def _close_open(self, commit: bool) -> None:
        opened = getattr(self._tls, 'open', None) or {}
        self._tls.open = {}
        err = None
        for tree, cm, t in opened.values():
            try:
                if commit:
                    cm.__exit__(None, None, None)
                else:
                    try:
                        raise RuntimeError("cow batch aborted")
                    except RuntimeError as e:
                        try:
                            cm.__exit__(RuntimeError, e, e.__traceback__)
                        except RuntimeError:
                            pass
                    self._reset(t)
            except BaseException as e:  # noqa: BLE001 - close every tree
                self._reset(t)
                err = err or e
        if err is not None:
            raise err

    def begin_batch(self) -> None:
        self._tls.depth = self._batch_depth() + 1

    def end_batch(self, commit: bool = True) -> None:
        d = max(0, self._batch_depth() - 1)
        self._tls.depth = d
        if d or not self._owns():
            return
        try:
            self._close_open(commit)
        finally:
            self._tls.owner = False
            self._lock.release()

    def sync_batch_pending(self) -> None:
        """Commit this thread's open tree batches now; the batch stays open."""
        if self._batch_depth() and self._owns():
            self._close_open(True)

    @contextlib.contextmanager
    def atomic(self):
        """All-or-nothing group of writes: an exception aborts every touched tree."""
        self.begin_batch()
        try:
            yield self
        except BaseException:
            self.end_batch(commit=False)
            raise
        self.end_batch()

    # ------------------------------------------------------------------ derived state
    def _rev(self, t: Dict[str, Any]) -> Dict[int, bytes]:
        if t['rev'] is None:
            rev, top = {}, -1
            for k, v in t['tree'].range():
                rev[json.loads(v)[0]] = k
                top = max(top, int.from_bytes(k[-8:], 'big') - (1 << 63))
            t['rev'] = rev
            if t['seq'] is None:
                t['seq'] = top + 1
        return t['rev']

    def _next_seq(self, t: Dict[str, Any]) -> int:
        if t['seq'] is None:
            if t['key']:
                t['rev'] = None
                self._rev(t)                       # one scan finds the high-water seq
            else:
                last = next(iter(t['tree'].range(reverse=True)), None)
                t['seq'] = 0 if last is None else int.from_bytes(last[0][-8:], 'big') - (1 << 63) + 1
        s = t['seq']
        t['seq'] = s + 1
        return s

    def _eq_note(self, t, changes) -> None:
        """Keep a built equality index current: [(kbytes, old|None, new|None)]."""
        ix = t['eqidx']
        if ix is None:
            return
        for col in list(ix):
            m = ix[col]
            try:
                for k, old, new in changes:
                    if old is not None:
                        b = m.get(old.get(col))
                        if b is not None:
                            b.discard(k)
                            if not b:
                                del m[old.get(col)]
                    if new is not None:
                        m.setdefault(new.get(col), set()).add(k)
            except TypeError:
                del ix[col]

    def _eq_hits(self, t, tree, column: str, value: Any) -> Optional[List[tuple]]:
        """[(kbytes, rid, row)] with row[column] == value in tree order, or None."""
        if column == t['key'] and t['key'] and _key_ok(value):
            # Key path: the rows under key_prefix(value), plus any odd-bucket rows
            # (None/bool/float keys sort first) that compare == (True == 1).
            out = []
            for k, raw in tree.range(_ODD, _ODD + b'\xff'):
                rid, row = self._unpack(raw)
                if row.get(column) == value:
                    out.append((k, rid, row))
            p = key_prefix(value)
            if p == _ODD:                   # long/unencodable: lives in the odd bucket only
                return out
            for k, raw in tree.range(p, p + b'\xff'):
                rid, row = self._unpack(raw)
                if row.get(column) == value:
                    out.append((k, rid, row))
            return out
        try:
            hash(value)
        except TypeError:
            return None
        if tree is not t['tree']:           # committed view: scan (index tracks live)
            out = []
            for k, raw in tree.range():
                rid, row = self._unpack(raw)
                if row.get(column) == value:
                    out.append((k, rid, row))
            return out
        if t['eqidx'] is None:
            t['eqidx'] = {}
        m = t['eqidx'].get(column)
        if m is None:
            m = {}
            try:
                for k, raw in tree.range():
                    m.setdefault(self._unpack(raw)[1].get(column), set()).add(k)
            except TypeError:
                return None
            t['eqidx'][column] = m
        out = []
        for k in sorted(m.get(value, ())):
            raw = tree.get(k)
            if raw is None:
                t['eqidx'] = None
                return None
            rid, row = self._unpack(raw)
            if row.get(column) != value:
                t['eqidx'] = None
                return None
            out.append((k, rid, row))
        return out

    # ------------------------------------------------------------------ DDL
    def set_table_key(self, table_name: str, column: Optional[str]) -> None:
        """Key column (primary key) for the next create_table of this table."""
        if column:
            self._pending_keys[table_name] = column
        else:
            self._pending_keys.pop(table_name, None)

    def create_table(self, table_name: str, schema: Dict[str, type],
                     key: Optional[str] = None) -> None:
        with self._lock:
            if table_name in self._tables:
                raise ValueError(f"Table already exists: {table_name}")
            key = key or self._pending_keys.pop(table_name, None) or ''
            if key and key not in schema:
                raise ValueError(f"cow key column {key!r} is not in the schema")
            tdir = self._tdir(table_name)
            if os.path.exists(tdir):
                shutil.rmtree(tdir)
            os.makedirs(tdir)
            tmp = self._meta_path(table_name) + '.tmp'
            with open(tmp, 'w') as f:
                json.dump({'schema': {k: getattr(v, '__name__', str(v)) for k, v in schema.items()},
                           'key': key}, f)
                f.flush()
                if self._sync_mode != 'none':
                    os.fsync(f.fileno())
            os.replace(tmp, self._meta_path(table_name))
            self._tables[table_name] = {'tree': CowTree(os.path.join(tdir, 'tree')),
                                        'schema': dict(schema), 'key': key,
                                        'rev': {}, 'seq': 0, 'eqidx': None, 'mut': 0}

    def drop_table(self, table_name: str) -> None:
        with self._lock:
            t = self._t(table_name)
            del self._tables[table_name]
            t['tree'].close()
            shutil.rmtree(self._tdir(table_name), ignore_errors=True)

    def clear_table(self, table_name: str) -> int:
        with self._lock:
            t = self._t(table_name)
            keys = [k for k, _v in t['tree'].range()]
            with self._write(t):
                for k in keys:
                    t['tree'].delete(k)
                t['rev'], t['eqidx'] = {}, None
            return len(keys)

    def get_schema(self, table_name: str) -> Dict[str, type]:
        return dict(self._t(table_name)['schema'])

    def get_table_key(self, table_name: str) -> str:
        return self._t(table_name)['key']

    def table_exists(self, table_name: str) -> bool:
        return table_name in self._tables

    def list_tables(self) -> List[str]:
        return list(self._tables)

    def count(self, table_name: str) -> int:
        t = self._t(table_name)
        with self._reader(t) as tree:
            return len(tree)

    # ------------------------------------------------------------------ writes
    def _insert_locked(self, t, rec: Dict[str, Any], rid: int) -> None:
        size_caps.check_value(rec)
        tree = t['tree']
        rev = self._rev(t)
        k = self._kbytes(t, rec)
        tree.put(k, self._pack(rid, rec))
        rev[rid] = k
        self._eq_note(t, [(k, None, rec)])

    def insert(self, table_name: str, record: Dict[str, Any]) -> None:
        t = self._t(table_name)
        with self._write(t):
            self._insert_locked(t, dict(record), rid_mod.take(table_name))

    def insert_batch(self, table_name: str, records: List[Dict[str, Any]]) -> int:
        t = self._t(table_name)
        with self._write(t):
            for r in records:
                self._insert_locked(t, dict(r), rid_mod.take(table_name))
        return len(records)

    def _apply_updates(self, t, hits: List[tuple], updates: Dict[str, Any]) -> int:
        """hits = [(kbytes, rid, row)]; rewrite each row; key changes checked first."""
        for _k, _r, row in hits:
            size_caps.check_value(row, updates)
        news = []
        for k, rid, row in hits:
            new = dict(row)
            new.update(updates)
            moved = t['key'] and key_prefix(new.get(t['key'])) != key_prefix(row.get(t['key']))
            nk = self._kbytes(t, new) if moved else k
            news.append((k, rid, row, nk, new))
        tree = t['tree']
        rev = self._rev(t)
        with self._write(t):
            for k, rid, row, nk, new in news:
                if nk != k:
                    tree.delete(k)
            for k, rid, row, nk, new in news:
                tree.put(nk, self._pack(rid, new))
                rev[rid] = nk
            self._eq_note(t, [(k, row, None) for k, _r, row, _n, _w in news]
                          + [(nk, None, new) for _k, _r, _o, nk, new in news])
        return len(news)

    def _all(self, tree) -> List[tuple]:
        out = []
        for k, raw in tree.range():
            rid, row = self._unpack(raw)
            out.append((k, rid, row))
        return out

    def update(self, table_name: str, predicate: Callable, updates: Dict[str, Any]) -> int:
        t = self._t(table_name)
        with self._lock:
            hits = [h for h in self._all(t['tree']) if predicate(h[2])]
            return self._apply_updates(t, hits, updates)

    def _remove(self, t, hits: List[tuple]) -> int:
        rev = self._rev(t)
        with self._write(t):
            for k, rid, _row in hits:
                t['tree'].delete(k)
                rev.pop(rid, None)
            self._eq_note(t, [(k, row, None) for k, _r, row in hits])
        return len(hits)

    def delete(self, table_name: str, predicate: Callable) -> int:
        t = self._t(table_name)
        with self._lock:
            hits = [h for h in self._all(t['tree']) if predicate(h[2])]
            return self._remove(t, hits)

    # ------------------------------------------------------------------ reads
    def read(self, table_name: str) -> List[Dict[str, Any]]:
        t = self._t(table_name)
        with self._reader(t) as tree:
            return [_dec(json.loads(raw)[1]) for _k, raw in tree.range()]

    def get_by_key(self, table_name: str, value: Any) -> Optional[Dict[str, Any]]:
        """Point get by the key column (None if absent)."""
        t = self._t(table_name)
        with self._reader(t) as tree:
            col = t['key']
            if col and _key_ok(value):
                hits = self._eq_hits(t, tree, col, value)
                return hits[0][2] if hits else None
            # Odd values (None/bool/float): same == semantics as an lsm select
            # (True == 1, 1.0 == 1), first match in tree order.
            for _k, raw in tree.range():
                row = self._unpack(raw)[1]
                if col and row.get(col) == value:
                    return row
            return None

    def begin_scan(self, table_name: str, columns: Optional[List[str]] = None,
                   predicate: Optional[Callable] = None):
        """Stream from one snapshot taken at begin_scan (later writes unseen)."""
        t = self._t(table_name)
        view = t['tree'].view()
        it = iter(view.range())
        state = {'done': False}

        def fetch():
            if state['done']:
                return None
            out = []
            for _k, raw in it:
                out.append(_dec(json.loads(raw)[1]))
                if len(out) >= self._SCAN_BATCH_ROWS:
                    break
            if not out:
                state['done'] = True
                return None
            return out

        return BatchedScanCursor(fetch, columns, predicate, on_close=view.release)

    def get_table_stats(self, table_name: str) -> Dict[str, Any]:
        t = self._t(table_name)
        st = t['tree'].stats() if hasattr(t['tree'], 'stats') else {}
        return {'row_count': self.count(table_name), 'avg_row_size': 0,
                'page_count': st.get('pages', 0), 'total_size_bytes': 0,
                'schema': self.get_schema(table_name), 'cow': st}

    # ------------------------------------------------------------------ eq_* (P0b-1)
    def eq_lookup(self, table_name: str, column: str, value: Any):
        t = self._t(table_name)
        with self._lock:
            hits = self._eq_hits(t, t['tree'], column, value)
        return None if hits is None else [row for _k, _r, row in hits]

    def eq_dml_equivalent(self, table_name: str) -> bool:
        return True

    def eq_update(self, table_name: str, column: str, value: Any,
                  updates: Dict[str, Any], extra_pred: Optional[Callable] = None):
        t = self._t(table_name)
        with self._lock:
            hits = self._eq_hits(t, t['tree'], column, value)
            if hits is None:
                return None
            if extra_pred is not None:
                hits = [h for h in hits if extra_pred(dict(h[2]))]
            return self._apply_updates(t, hits, updates)

    def eq_delete(self, table_name: str, column: str, value: Any,
                  extra_pred: Optional[Callable] = None):
        t = self._t(table_name)
        with self._lock:
            hits = self._eq_hits(t, t['tree'], column, value)
            if hits is None:
                return None
            if extra_pred is not None:
                hits = [h for h in hits if extra_pred(dict(h[2]))]
            return self._remove(t, hits) if hits else 0

    # ------------------------------------------------------------------ rids
    def rid_rows(self, table_name: str) -> List[tuple]:
        t = self._t(table_name)
        with self._lock:
            return [(rid, row) for _k, rid, row in self._all(t['tree'])]

    def rid_candidates(self, table_name: str, column: str, value: Any):
        t = self._t(table_name)
        with self._lock:
            hits = self._eq_hits(t, t['tree'], column, value)
        return None if hits is None else [(rid, row) for _k, rid, row in hits]

    def rid_get(self, table_name: str, rid: int) -> Optional[Dict[str, Any]]:
        t = self._t(table_name)
        with self._lock:
            k = self._rev(t).get(rid)
            raw = None if k is None else t['tree'].get(k)
            return None if raw is None else self._unpack(raw)[1]

    def rid_remove(self, table_name: str, rid: int) -> bool:
        t = self._t(table_name)
        with self._lock:
            k = self._rev(t).get(rid)
            raw = None if k is None else t['tree'].get(k)
            if raw is None:
                return False
            self._remove(t, [(k, rid, self._unpack(raw)[1])])
            return True

    def rid_put(self, table_name: str, rid: int, record: Dict[str, Any]) -> None:
        t = self._t(table_name)
        with self._lock:
            rec = dict(record)
            k = self._rev(t).get(rid)
            raw = None if k is None else t['tree'].get(k)
            if raw is None:
                with self._write(t):
                    self._insert_locked(t, rec, rid)
                return
            old = self._unpack(raw)[1]
            self._replace(t, k, rid, old, rec)

    def _replace(self, t, k: bytes, rid: int, old: Dict[str, Any], rec: Dict[str, Any]) -> None:
        size_caps.check_value(rec)
        tree = t['tree']
        moved = t['key'] and key_prefix(rec.get(t['key'])) != key_prefix(old.get(t['key']))
        nk = self._kbytes(t, rec) if moved else k
        with self._write(t):
            if nk != k:
                tree.delete(k)
            tree.put(nk, self._pack(rid, rec))
            self._rev(t)[rid] = nk
            self._eq_note(t, [(k, old, None), (nk, None, rec)])

    # ------------------------------------------------------------------ lifecycle
    def flush(self) -> None:
        """Checkpoint: every write is already durable. With SOV_COW_COMPACT on, dense-compact packed
        (v3) tables that exceed the threshold (K12e3 c10); with it off this does nothing."""
        with self._lock:
            for t in self._tables.values():
                tree = t['tree']
                try:        # one table's failure must not skip the rest (K12e3 c11); writes are durable
                    tree.compact()
                except Exception as e:  # noqa: BLE001
                    tree.compact_errors = getattr(tree, 'compact_errors', 0) + 1
                    tree.compact_last_error = repr(e)

    def close(self) -> None:
        with self._lock:
            for t in self._tables.values():
                try:
                    t['tree'].close()
                except Exception:  # noqa: BLE001
                    pass
            self._tables = {}
        if self._tmp:
            shutil.rmtree(self._data_dir, ignore_errors=True)
