# File-backed Storage Service implementation
#
# Priority 2 features integrated:
#   - Buffer pool with clock-sweep eviction (PageBufferPool)
#   - CRC32 page checksums for corruption detection
#   - Zone maps (per-page column min/max) for predicate pushdown
#   - MVCC tuple headers (xmin/xmax) for snapshot isolation
#   - Vacuum / dead tuple reclamation
#   - TOAST overflow for oversized records
#   - Auto WAL replay on startup
#   - WAL support for UPDATE/DELETE (before/after images)
#   - Background writer for async dirty page flushing

import os
import json
import re
import struct
import zlib
import threading
from types import MappingProxyType
import weakref
import time
from typing import Any, Callable, Dict, List, Optional, Set, Tuple
from pathlib import Path
import datetime as _dt
import base64 as _b64
import logging as _logging
from services.data_plane.core import safe_eval as _safe_eval
from services.data_plane.core.storage.engines.column_store.durable_io import (
    append_records as _append_records, atomic_write_bytes as _atomic_write_bytes,
    encode_record as _encode_record, open_log_truncated as _open_log_truncated,
    LogCorruptError,
)
from services.data_plane.core.storage import size_caps


def _encode_tagged(value: Any) -> Any:
    """json.dumps default: tag datetime/date so the reader can restore them."""
    if isinstance(value, _dt.datetime):
        return {'__dt__': value.isoformat()}
    if isinstance(value, _dt.date):
        return {'__date__': value.isoformat()}
    if isinstance(value, (bytes, bytearray, memoryview)):
        return {'__bytes__': _b64.b64encode(bytes(value)).decode('ascii')}
    raise TypeError(f"Object of type {type(value).__name__} is not JSON serializable")


_TAG_KEYS = frozenset({'__dt__', '__date__', '__bytes__', '__esc__'})


def _escape_tagged(value: Any) -> Any:
    """Wrap user dicts whose keys collide with tag keys as
    ``{'__esc__': [[k, v], ...]}`` (pairs, so object_hook never sees the
    inner dict). Returns ``value`` itself when nothing needs escaping."""
    if isinstance(value, dict):
        out = None
        for k, v in value.items():
            e = _escape_tagged(v)
            if e is not v and out is None:
                out = dict(value)
            if out is not None:
                out[k] = e
        d = value if out is None else out
        if not _TAG_KEYS.isdisjoint(d.keys()):
            return {'__esc__': [[k, v] for k, v in d.items()]}
        return d
    if isinstance(value, (list, tuple)):
        items = [_escape_tagged(v) for v in value]
        if any(a is not b for a, b in zip(items, value)):
            return items
    return value


def _decode_tagged(obj: Dict[str, Any]) -> Any:
    """json.loads object_hook: inverse of _encode_tagged/_escape_tagged."""
    if len(obj) == 1:
        if '__dt__' in obj and isinstance(obj['__dt__'], str):
            return _dt.datetime.fromisoformat(obj['__dt__'])
        if '__date__' in obj and isinstance(obj['__date__'], str):
            return _dt.date.fromisoformat(obj['__date__'])
        if '__bytes__' in obj and isinstance(obj['__bytes__'], str):
            return _b64.b64decode(obj['__bytes__'])
        if '__esc__' in obj and isinstance(obj['__esc__'], list):
            return {k: v for k, v in obj['__esc__']}
    return obj


def _dumps_row(value: Any) -> str:
    return json.dumps(_escape_tagged(value), default=_encode_tagged)


def _loads_row(text: str) -> Any:
    return json.loads(text, object_hook=_decode_tagged)
from services.data_plane.core.storage.interface import (
    StorageService, ScanCursor, StorageSnapshot,
)
from services.data_plane.core.storage.page_cache import PageBufferPool
from services.data_plane.core.storage import rid as rid_mod
from services.data_plane.core.storage import path_safety

_logger = _logging.getLogger(__name__)

_RID = rid_mod.RID_KEY


class PageCorruptionError(Exception):
    """Raised when a page fails CRC32 checksum verification."""
    pass


class FrameCorruptionError(LogCorruptError, PageCorruptionError):
    """AUD8-9-JSON: a complete JSON frame failed its CRC32 (or lost its
    "crc32 follows" flag in a checksummed region). A LogCorruptError, and a
    PageCorruptionError so the AUD8-9-OPEN per-table quarantine applies."""


class ScanConcurrentModificationError(RuntimeError):
    """A streaming scan met a row whose out-of-row (TOAST) value was removed
    by a concurrent rewrite; the scan fails loudly instead of returning a
    wrong value (AUD15-8-F1). Retry the scan."""


class StoragePoisonedError(RuntimeError):
    """TS-1-F3-F2 r3: an fsync failed, so data the store has written is not
    known durable. Every write path, batch, checkpoint and metadata save is
    refused until the store is reopened (a new instance replays the WAL).
    Reads continue. ``__cause__`` / ``cause`` hold the original error."""

    def __init__(self, cause: Optional[BaseException] = None) -> None:
        super().__init__("storage is poisoned after an fsync failure; "
                         "reopen to recover from the WAL")
        self.cause = cause
        self.__cause__ = cause


class FileBackedStorageService(StorageService):
    """File-backed storage with page management, buffer pool, and WAL.

    Supports two serialization formats:
      - 'json': JSON text encoding (default, human-readable).
      - 'binary': Page-based binary format with a page directory for
        fast random access. Each page is PAGE_SIZE bytes with a header
        containing page type, record count, free space offset, and
        optional CRC32 checksum.

    Additional capabilities:
      - Clock-sweep buffer pool caching hot pages in memory
      - CRC32 page checksums for corruption detection
      - Zone maps (per-page column min/max) for data skipping
      - MVCC tuple headers (xmin/xmax) for snapshot isolation
      - TOAST overflow for records exceeding page capacity
      - Auto WAL replay on startup for crash recovery
      - Background writer thread for async dirty page flushing
    """

    PAGE_SIZE = 4096  # 4KB pages
    HEADER_SIZE = 64  # Legacy header size constant

    # Binary page format constants (V2 with checksum)
    _PAGE_MAGIC = b'\xDB\x50'  # "DB Page"
    _PAGE_TYPE_DATA = 0x01
    _PAGE_TYPE_OVERFLOW = 0x02
    _PAGE_TYPE_TOAST = 0x03  # TOAST overflow page

    # Header: magic(2) + type(1) + flags(1) + record_count(2) +
    #         free_offset(2) + page_id(4) + next_page(4) +
    #         compressed_size(4) + checksum(4) = 24 bytes
    _PAGE_HEADER_SIZE = 24
    _PAGE_HEADER_FMT = '<2sBBHHIIII'

    # Flag bits in page header
    _FLAG_COMPRESSED = 0x01
    _FLAG_CHECKSUM = 0x02
    # AUD8-9-HDR: the CRC covers header bytes 0..19 (everything but the
    # checksum field) plus the data region. Pages with only _FLAG_CHECKSUM
    # are legacy data-only CRC pages; unflagged pages are legacy unchecked.
    # Store-level marker: once a table writes a header-CRC page, its .meta
    # records ``hdr_crc_from`` = the page id count at that moment; any page
    # with id >= hdr_crc_from that lacks _FLAG_HDR_CRC is refused, so flag
    # stripping cannot disable verification. A full rewrite resets it to 0.
    _FLAG_HDR_CRC = 0x04
    _HDR_CRC_SPAN = 20
    _WRITE_HDR_CRC = True  # tests flip this to produce legacy pages

    # AUD8-9-JSON: JSON frame ``<u32 len><json>``; length bit 31 set means
    # "crc32 follows": ``<u32 len|bit31><json><u32 crc32(len word + json)>``
    # (sizes are capped at 64 MiB, so bit 31 is free). Only written once the
    # table .meta durably records ``frame_format: 2``; ``frame_crc_from`` is
    # the file offset where flagged frames start (0 after a full rewrite),
    # and an unflagged frame at or past it is refused. Legacy frames below
    # it still read and are never rewritten implicitly. No downgrade: an
    # older build would treat a flagged length as a torn tail.
    _FRAME_CRC_BIT = 0x80000000
    _WRITE_FRAME_CRC = True  # tests flip this to produce legacy frames

    # TOAST: records with binary size > this are stored via overflow
    _TOAST_THRESHOLD = 1800  # bytes

    # Hidden MVCC fields (stripped before returning to caller)
    _MVCC_FIELDS = frozenset({'__xmin__', '__xmax__'})

    # Hidden TOAST marker fields
    _TOAST_MARKER = '__toasted__'

    def __init__(self, data_dir: str = "./data", use_binary_pages: bool = False,
                 page_compression: str = 'none', buffer_pool_size: int = 256,
                 enable_checksums: bool = True, enable_mvcc: bool = False,
                 enable_background_writer: bool = False,
                 bg_writer_interval: float = 1.0,
                 auto_wal_replay: bool = True,
                 sync_mode: str = 'fsync',
                 wal_max_bytes: int = 64 * 1024 * 1024):
        """Initialize file-backed storage.

        Args:
            data_dir: Directory for data files.
            use_binary_pages: Use binary page format instead of JSON.
            page_compression: Compression algorithm for binary pages.
                Supported: 'none', 'zlib', 'lz4'. Default: 'none'.
            buffer_pool_size: Max pages in buffer pool (0 to disable).
            enable_checksums: Add CRC32 checksums to binary pages.
            enable_mvcc: Embed xmin/xmax in tuples for snapshot isolation.
            enable_background_writer: Start async dirty page flusher.
            bg_writer_interval: Seconds between background writer cycles.
            auto_wal_replay: Replay the WAL on startup (default True). Every
                WAL entry carries an LSN; each table persists an applied-LSN
                watermark atomically with its data (``__lsn__`` per JSON record
                frame, an ``__applied_lsn__`` header frame on rewrite), so only
                entries newer than the watermark are re-applied — exactly once.
                Binary-page mode stamps ``__lsn__`` into each row's page write
                and keeps an ``__applied_lsn__`` header record on page 0, so
                replay is gated on page data (atomic with the data itself).
            sync_mode: Durability of every write — 'fsync' (default; data,
                metadata, WAL and directory entries are fsynced before the
                call returns), 'fdatasync' (same, skips inode-metadata-only
                flushes), or 'none' (fastest; survives a process crash via the
                OS page cache but NOT power loss / kernel panic).
            wal_max_bytes: When ``wal/wal.log`` grows past this size, checkpoint
                it (sync all data, then truncate). Only when sync_mode is not
                'none' — the data files are then already durable, so the WAL
                is not needed to rebuild them. 0 disables. Default 64 MiB.
        """
        if page_compression not in ('none', 'zlib', 'lz4'):
            raise ValueError(
                f"Unsupported compression: {page_compression}. "
                "Use 'none', 'zlib', or 'lz4'."
            )

        if sync_mode not in ('none', 'fsync', 'fdatasync'):
            raise ValueError(
                f"Unsupported sync_mode: {sync_mode}. "
                "Use 'none', 'fsync', or 'fdatasync'."
            )
        self._sync_mode = sync_mode
        # BATCH-FSYNC deferral is per thread (TS-2-F1): another thread's
        # commit outside a batch fsyncs exactly as by default.
        self._sync_tls = threading.local()
        self._ovl_count: Dict[str, int] = {}   # TS-1-F3 overlay frames per table
        self._ovl_lsn: Dict[str, int] = {}
        self._wal_max_bytes = int(wal_max_bytes or 0)
        self._wal_checkpoint_pending = False

        self._data_dir = Path(data_dir)
        self._data_dir.mkdir(parents=True, exist_ok=True)
        self._use_binary_pages = use_binary_pages
        self._page_compression = page_compression
        self._enable_checksums = enable_checksums
        self._enable_mvcc = enable_mvcc

        self._tables: Dict[str, Dict] = {}
        # Point index (POINT-INDEX): per-table mutation counter, bumped by
        # every path that changes a table's data file, and the derived
        # {rid -> row} / {col -> {value -> rids}} cache it validates.
        self._eq_mut: Dict[str, int] = {}
        self._eq_cache: Dict[str, Dict[str, Any]] = {}
        self._wal_enabled = True
        self._wal_dir = self._data_dir / "wal"
        self._wal_dir.mkdir(exist_ok=True)

        # Page directory for binary mode: table -> {page_id -> file_offset}
        self._page_directory: Dict[str, Dict[int, int]] = {}

        # --- Buffer pool (clock-sweep) ---
        self._page_cache: Optional[PageBufferPool] = None
        if buffer_pool_size > 0:
            self._page_cache = PageBufferPool(max_pages=buffer_pool_size)

        # Serialises all file I/O; re-entrant because public methods call each other.
        self._io_lock = threading.RLock()

        # --- Zone maps: table -> {page_id -> {col -> (min, max)}} ---
        self._zone_maps: Dict[str, Dict[int, Dict[str, Tuple]]] = {}

        # --- MVCC state ---
        self._current_txn_id: int = 0

        # --- Dead tuple tracking ---
        self._dead_tuple_count: Dict[str, int] = {}

        # --- TOAST store: table -> {toast_id -> value} ---
        self._toast_store: Dict[str, Dict[str, Any]] = {}
        self._toast_counter: int = 0
        # Append-only <t>.toastlog: open handle, next seq, garbage records
        self._toast_logs: Dict[str, Any] = {}
        self._toast_seq: Dict[str, int] = {}
        self._toast_garbage: Dict[str, int] = {}
        self._toast_new_log: Set[str] = set()
        # Batching: list of pending ('put', tid, enc) records, or None
        self._toast_pending: Optional[List[Tuple[str, Any]]] = None
        # During _rewrite_table: (key, encoded value) -> old tid, and used set
        self._toast_reuse: Optional[Dict[Tuple[Any, str], str]] = None
        self._toast_used: Optional[Set[str]] = None

        # --- Background writer ---
        self._bg_writer_thread: Optional[threading.Thread] = None
        self._bg_writer_running = False
        self._bg_writer_interval = bg_writer_interval

        # --- LSN state: every WAL entry gets a monotonically increasing LSN ---
        self._next_lsn: int = 1
        self._applied_lsn: Dict[str, int] = {}   # table -> highest applied LSN
        self._header_lsn: Dict[str, int] = {}    # table -> __applied_lsn__ frame
        self._replay_lsn: Optional[int] = None   # LSN stamped during replay
        # AUD8-9-OPEN: tables whose data failed page verification on open.
        # table -> fixed message (never row data). Quarantined tables refuse
        # every op except drop_table; their WAL entries are kept.
        self._load_errors: Dict[str, str] = {}

        # Load existing tables from disk
        self._load_catalog()
        # Crash repair before anything reads or appends: drop torn tails.
        self._repair_wal_tail()
        for t in self._tables:
            if self._use_binary_pages:
                self._repair_binary_tail(t)
            else:
                try:
                    self._repair_json_tail(t)
                except PageCorruptionError:   # AUD8-9-JSON frame CRC
                    self._quarantine(t)
        self._init_lsn()

        # Load toast data for existing tables (deletes nothing)
        self._toast_legacy_pending: Set[str] = set()
        self._load_all_toast()

        # Auto WAL replay (before background writer starts)
        if auto_wal_replay:
            self._auto_wal_replay()

        # TOAST legacy cleanup + orphan GC need the final recovered rows. A
        # non-empty txn journal means engine recovery is pending: the engine
        # must call finalize_toast_after_recovery(); until then nothing is
        # deleted (at worst orphans linger).
        jp = self._data_dir / 'txn_undo.jsonl'
        self._toast_finalize_deferred = (
            not auto_wal_replay or (jp.exists() and jp.stat().st_size > 0))
        if not self._toast_finalize_deferred:
            self.finalize_toast_after_recovery()

        # Oversized WAL left by an earlier run: data files are durable once
        # synced, so checkpoint it now instead of carrying it forever.
        if (self._wal_max_bytes and self._sync_mode != 'none'
                and self.wal_size() > self._wal_max_bytes):
            self.checkpoint_wal()

        # Start background writer after everything is loaded
        if enable_background_writer and self._page_cache is not None:
            self._start_background_writer()

    # ==================================================================
    # StorageService interface
    # ==================================================================

    def create_table(self, table_name: str, schema: Dict[str, type]) -> None:
        """Create a new table with file-backed storage."""
        if table_name in self._tables:
            raise ValueError(f"Table already exists: {table_name}")

        table_path = self._table_file(table_name, '.dat')
        metadata_path = self._table_file(table_name, '.meta')
        if metadata_path.exists():
            # Another table already owns this file (hash/case collision or an
            # uncatalogued leftover): never overwrite its data.
            raise ValueError(
                f"Storage for table {table_name!r} already exists on disk")

        schema_names = {k: v.__name__ for k, v in schema.items()}
        lsn = self._write_wal_entry('CREATE_TABLE', table_name,
                                    {'schema': schema_names})
        metadata = {
            'schema': schema_names,
            'row_count': 0,
            'page_count': 0,
            'applied_lsn': lsn or 0,
        }
        # Real name + encoding marker: reload never guesses from the stem.
        metadata['table_name'] = table_name
        metadata['name_encoding'] = 1
        if not self._use_binary_pages and self._WRITE_FRAME_CRC:
            metadata['frame_format'] = 2       # AUD8-9-JSON
            metadata['frame_crc_from'] = 0

        self._atomic_write_text(metadata_path, json.dumps(metadata))

        with open(table_path, 'wb') as f:
            f.write(b'')
            self._sync_file(f)
        self._sync_dir(table_path.parent)

        self._tables[table_name] = {
            'schema': schema,
            'metadata': metadata,
            'table_path': table_path,
            'metadata_path': metadata_path,
            'file_stem': metadata_path.stem,
        }
        self._applied_lsn[table_name] = lsn or 0
        # AUD15-8-F1: a new table has no overlay frames, so begin_scan can
        # stream it (unknown count after reopen still takes the snapshot).
        self._ovl_count[table_name] = 0
        self._eq_bump(table_name)

    def drop_table(self, table_name: str, _log: bool = True) -> None:
        """Drop a table: remove its files and in-memory state.

        A quarantined table (AUD8-9-OPEN) CAN be dropped: it is the explicit
        way to discard data that failed verification. Its kept WAL entries
        then replay to CREATE..DROP (net nothing) and the next checkpoint
        drops them.

        Raises:
            KeyError: If the table does not exist.
        """
        if table_name not in self._tables:
            raise KeyError(f"Unknown table: {table_name}")
        if _log:
            self._write_wal_entry('DROP_TABLE', table_name, {})
        self._load_errors.pop(table_name, None)
        toast_paths = (self._toast_log_path(table_name),
                       self._table_file(table_name, '.toast'))
        info = self._tables.pop(table_name)
        self._eq_bump(table_name)
        self._applied_lsn.pop(table_name, None)
        self._header_lsn.pop(table_name, None)
        if self._page_cache is not None:
            self._page_cache.invalidate_table(table_name)
        for state in (self._page_directory, self._zone_maps,
                      self._dead_tuple_count, self._toast_store):
            state.pop(table_name, None)
        self._toast_close_log(table_name)
        for path in (info['table_path'], info['metadata_path'], *toast_paths):
            try:
                Path(path).unlink()
            except FileNotFoundError:
                pass
        self._sync_dir(self._data_dir)

    _RESERVED_KEYS = frozenset({'__lsn__', '__applied_lsn__', '__ovl__', _RID})

    # AUD8-8-FB r2: the cap is enforced on the WRITE side against the bytes
    # actually framed (readers keep the legacy bound). TOAST frames JSON-encode
    # the already-encoded value, so escapes count twice there.
    _FRAME_SLACK = 64 * 1024 + 256      # rid, lsn, toast id, frame header

    def _check_size(self, value: Dict[str, Any],
                    extra: Optional[Dict[str, Any]] = None) -> None:
        """Raise ValueError (nothing written) if a frame for the row would be over the cap."""
        size_caps.check_value(value, extra)
        budget = size_caps.MAX_FRAME_BYTES - self._FRAME_SLACK
        row = value
        if extra:
            row = dict(value)
            row.update(extra)
        toast = self._use_binary_pages
        if self._frame_fits(row, budget, toast):
            return
        if toast:
            rest = dict(row)
            for k, v in row.items():
                if (not str(k).startswith('__') and len(v) > 256
                        if isinstance(v, (str, bytes, bytearray)) else False):
                    self._frame_check(v, budget, True)
                    rest[k] = None
            row = rest
        self._frame_check(row, budget, toast)

    @staticmethod
    def _frame_fits(obj: Any, budget: int, toast: bool) -> bool:
        try:
            size_caps._bound(obj, budget // 6 if toast else budget)
            return True
        except size_caps._Over:
            return False

    @classmethod
    def _frame_check(cls, obj: Any, budget: int, toast: bool) -> None:
        if cls._frame_fits(obj, budget, toast):
            return
        enc = _dumps_row(obj)
        n = len(json.dumps(enc).encode('utf-8')) if toast else len(enc.encode('utf-8'))
        if n > budget:
            raise ValueError(f"encoded frame is {n} bytes; the cap is {budget} (AUD8-8)")

    def _reject_reserved(self, record: Dict[str, Any]) -> None:
        """Raise ValueError if user data supplies a storage-reserved key."""
        bad = self._RESERVED_KEYS.intersection(record)
        if bad:
            raise ValueError(
                f"Reserved column name(s) not allowed: {sorted(bad)}")

    def insert(self, table_name: str, record: Dict[str, Any]) -> None:
        """Insert a record into the table."""
        self._require_table(table_name)
        self._reject_reserved(record)
        self._check_size(record)           # AUD8-8-FB: before anything is written

        # Inject MVCC headers
        if self._enable_mvcc:
            record = dict(record)
            record['__xmin__'] = self._current_txn_id
            record['__xmax__'] = 0

        # Storage-side row identity: carried in the WAL entry and in the same
        # frame / page write as the row; stripped by every read path.
        rid = rid_mod.take(table_name)
        eq_before = self._eq_mut.get(table_name, 0)

        # Write WAL first
        lsn = self._write_wal_entry('INSERT', table_name,
                                    self._strip_mvcc(record), rid=rid)
        self._note_applied(table_name, lsn)

        record = dict(record)
        record[_RID] = rid
        if self._use_binary_pages:
            if lsn:
                # Watermark travels in the same page write as the row.
                record['__lsn__'] = lsn
            self._insert_binary(table_name, record)
            self._sync_path(self._tables[table_name]['table_path'])
        else:
            if lsn:
                # Watermark travels in the same frame as the row (atomic).
                record['__lsn__'] = lsn
            self._insert_json(table_name, record)
        self._eq_note_insert(table_name, eq_before, record)

        self._tables[table_name]['metadata']['row_count'] += 1
        self._save_metadata(table_name)

    def read(self, table_name: str) -> List[Dict[str, Any]]:
        """Read all records from the table."""
        return [self._strip_mvcc(r) for r in self._read_visible(table_name)]

    def _read_visible(self, table_name: str) -> List[Dict[str, Any]]:
        """Live records with TOAST resolved, hidden fields (rid, ...) still on."""
        self._require_table(table_name)

        table_path = self._tables[table_name]['table_path']
        if not table_path.exists() or table_path.stat().st_size == 0:
            return []

        if self._use_binary_pages:
            records = self._read_binary(table_name)
        else:
            records = self._read_json(table_name)

        # Resolve TOAST pointers
        records = [self._toast_resolve(table_name, r) for r in records]

        # MVCC visibility: filter dead tuples
        if self._enable_mvcc:
            return [r for r in records if r.get('__xmax__', 0) == 0]
        return records

    def _rows_with_rid(self, table_name: str) -> List[Dict[str, Any]]:
        """User rows (hidden fields stripped) that keep their storage rid, ready
        for :meth:`_rewrite_table`. Rows from before rids get a fresh one."""
        out = []
        for r in self._read_visible(table_name):
            u = self._strip_mvcc(r)
            u[_RID] = r.get(_RID) or rid_mod.new_rid()
            out.append(u)
        return out

    def update(self, table_name: str, predicate: Callable,
               updates: Dict[str, Any]) -> int:
        """Update records matching the predicate."""
        self._require_table(table_name)
        self._reject_reserved(updates)

        n = self._update_cached(table_name, predicate, updates)
        if n is not None:
            return n

        records = self._rows_with_rid(table_name)
        updated_count = 0
        affected: List[Dict] = []

        # Two-pass: evaluate against the pre-statement state, then mutate.
        hits = []
        for record in records:
            user = dict(record)
            rid = user.pop(_RID)
            if predicate(user):
                hits.append((record, user, rid))
        for record, before, rid in hits:
            self._check_size(before, updates)   # AUD8-8-FB: precheck all
        for record, before, rid in hits:
            record.update(updates)
            after = dict(record)
            del after[_RID]
            affected.append({'before': before, 'after': after, 'rid': rid})
            updated_count += 1

        if updated_count > 0:
            # WAL with before/after images for replay
            lsn = self._write_wal_entry('UPDATE', table_name, {
                'updates': updates,
                'affected': affected,
                'count': updated_count,
            })
            self._note_applied(table_name, lsn)

            # Invalidate buffer pool pages for this table
            if self._page_cache is not None:
                self._page_cache.invalidate_table(table_name)

            self._rewrite_table(table_name, records)

        return updated_count

    def _update_cached(self, table_name: str, predicate: Callable,
                       updates: Dict[str, Any]) -> Optional[int]:
        """TOOLSTORE-G2-SCAN step 1: answer a predicate ``update`` from a
        valid eq cache in overlay mode (no table read, no rewrite): one WAL
        entry, one overlay group frame, cache kept current. Returns None
        when the cache or the overlay cannot be used (caller scans)."""
        c = self._eq_current(table_name)
        if c is None or not self._ovl_ok(table_name, c):
            return None
        hits = []
        for rid, row in c['rows'].items():
            user = self._eq_copy(self._strip_mvcc(row))
            if predicate(user):
                hits.append(rid)
        if not hits:
            return 0
        affected: List[Dict] = []
        for rid in hits:
            before = self._strip_mvcc(c['rows'][rid])
            self._check_size(before, updates)   # AUD8-8-FB: precheck all
            after = dict(before)
            after.update(updates)
            affected.append({'before': before, 'after': after, 'rid': rid})
        self._eq_cache.pop(table_name, None)       # stale if anything raises
        lsn = self._write_wal_entry('UPDATE', table_name, {
            'updates': updates, 'affected': affected, 'count': len(affected)})
        self._note_applied(table_name, lsn)
        if self._page_cache is not None:
            self._page_cache.invalidate_table(table_name)
        self._ovl_append(table_name, c, [{'__ovl__': a['rid'], 'row': a['after']}
                                         for a in affected], lsn)
        for a in affected:
            rid = a['rid']
            new = self._eq_copy(a['after'])
            if lsn:
                new['__lsn__'] = lsn
            new[_RID] = rid
            self._eq_unindex(c, rid, c['rows'][rid])
            c['rows'][rid] = new
            self._eq_index_row(c, rid, new)
        self._ovl_done(table_name, c)
        return len(affected)

    def delete(self, table_name: str, predicate: Callable) -> int:
        """Delete records matching the predicate."""
        self._require_table(table_name)

        records = self._rows_with_rid(table_name)
        kept = []
        deleted_records: List[Dict] = []
        deleted_rids: List[int] = []

        for record in records:
            user = dict(record)
            rid = user.pop(_RID)
            if predicate(user):
                deleted_records.append(user)
                deleted_rids.append(rid)
            else:
                kept.append(record)

        if deleted_records:
            # WAL with deleted record images (and rids) for replay
            lsn = self._write_wal_entry('DELETE', table_name, {
                'deleted': deleted_records,
                'rids': deleted_rids,
                'count': len(deleted_records),
            })
            self._note_applied(table_name, lsn)

            # Invalidate buffer pool
            if self._page_cache is not None:
                self._page_cache.invalidate_table(table_name)

            self._rewrite_table(table_name, kept)

        return len(deleted_records)

    def count(self, table_name: str) -> int:
        """Count live records in a table (same answer as ``len(read())``).

        Raises:
            KeyError: If the table does not exist.
        """
        self._require_table(table_name)
        c = self._eq_current(table_name)
        if c is not None:
            return len(c['rows'])
        return len(self._read_visible(table_name))

    def clear_table(self, table_name: str) -> int:
        """Remove every record from a table and return how many were removed.

        Goes through :meth:`delete`, so the clear is WAL-logged (with rids,
        replayable after a crash) and the rows' rids leave with them.

        Raises:
            KeyError: If the table does not exist.
        """
        return self.delete(table_name, lambda _r: True)

    # ==================================================================
    # Row identities (storage/rid.py): the rid is stamped in the row's
    # frame / page record (same write as the row, like ``__lsn__``) and in
    # its WAL entry; every read path strips it.
    # ==================================================================

    def rid_backfill(self, table_name: str) -> int:
        """Durably give every row without a rid one (one atomic rewrite).

        Returns:
            Number of rows that got a rid.
        """
        self._check_poison()                 # TS-1-F3-F3
        raw = self._read_visible(table_name)
        missing = sum(1 for r in raw if not r.get(_RID))
        if missing:
            self._rewrite_table(table_name, self._rows_with_rid(table_name))
        return missing

    def rid_rows(self, table_name: str) -> List[tuple]:
        """``[(rid, row), ...]`` in storage order (rids already durable)."""
        raw = self._read_visible(table_name)
        if any(not r.get(_RID) for r in raw):
            self.rid_backfill(table_name)
            raw = self._read_visible(table_name)
        return [(r[_RID], self._strip_mvcc(r)) for r in raw]

    def rid_candidates(self, table_name: str, column: str,
                       value: Any) -> Optional[List[tuple]]:
        """``[(rid, row copy)]`` with ``row[column] == value`` in storage
        order, or None if the point index cannot answer. Loads (and so
        warms) the validated eq cache once, so later rid ops can take the
        overlay path."""
        h = self._eq_hits(table_name, column, value)
        if h is None:
            return None
        c, rids = h
        return [(rid, self._eq_copy(self._strip_mvcc(c['rows'][rid]))) for rid in rids]

    def rid_get(self, table_name: str, rid: int) -> Optional[Dict[str, Any]]:
        """The row with ``rid``, or None."""
        c = self._eq_current(table_name)
        if c is not None and self._ovl_ok(table_name, c):   # IFR-STORAGE-RID b
            row = c['rows'].get(rid)
            return None if row is None else self._eq_copy(self._strip_mvcc(row))
        for r in self._read_visible(table_name):
            if r.get(_RID) == rid:
                return self._strip_mvcc(r)
        return None

    def rid_remove(self, table_name: str, rid: int) -> bool:
        """Delete exactly the one physical row with ``rid``; False if absent."""
        self._check_poison()
        c = self._eq_current(table_name)
        if c is not None and self._ovl_ok(table_name, c):   # IFR-STORAGE-RID b
            row = c['rows'].get(rid)
            if row is None:
                return False
            user = self._strip_mvcc(row)
            self._eq_cache.pop(table_name, None)
            lsn = self._write_wal_entry('DELETE', table_name, {
                'deleted': [user], 'rids': [rid], 'count': 1})
            self._note_applied(table_name, lsn)
            if self._page_cache is not None:
                self._page_cache.invalidate_table(table_name)
            self._ovl_append(table_name, c, [{'__ovl__': rid, 'del': True}], lsn)
            self._eq_unindex(c, rid, row)
            del c['rows'][rid]
            md = self._tables[table_name]['metadata']
            md['row_count'] = max(0, int(md.get('row_count', 0) or 0) - 1)
            self._save_metadata(table_name)
            self._ovl_done(table_name, c)
            return True
        records = self._rows_with_rid(table_name)
        for i, r in enumerate(records):
            if r[_RID] == rid:
                user = dict(r)
                del user[_RID]
                lsn = self._write_wal_entry('DELETE', table_name, {
                    'deleted': [user], 'rids': [rid], 'count': 1})
                self._note_applied(table_name, lsn)
                del records[i]
                self._rewrite_table(table_name, records)
                return True
        return False

    def rid_put(self, table_name: str, rid: int, record: Dict[str, Any]) -> None:
        """Make the row with ``rid`` equal ``record`` (insert it if absent)."""
        self._check_poison()
        self._reject_reserved(record)
        self._check_size(record)           # AUD8-8-FB
        c = self._eq_current(table_name)
        if (c is not None and rid in c['rows']
                and self._ovl_ok(table_name, c)):         # IFR-STORAGE-RID b
            before = self._strip_mvcc(c['rows'][rid])
            after = dict(record)
            self._eq_cache.pop(table_name, None)       # stale if anything raises
            lsn = self._write_wal_entry('UPDATE', table_name, {
                'updates': {}, 'count': 1,
                'affected': [{'before': before, 'after': after, 'rid': rid}]})
            self._note_applied(table_name, lsn)
            if self._page_cache is not None:
                self._page_cache.invalidate_table(table_name)
            self._ovl_append(table_name, c, [{'__ovl__': rid, 'row': after}], lsn)
            new = self._eq_copy(after)
            if lsn:
                new['__lsn__'] = lsn
            new[_RID] = rid
            self._eq_unindex(c, rid, c['rows'][rid])
            c['rows'][rid] = new
            self._eq_index_row(c, rid, new)
            self._ovl_done(table_name, c)
            return
        records = self._rows_with_rid(table_name)
        for i, r in enumerate(records):
            if r[_RID] == rid:
                before = dict(r)
                del before[_RID]
                lsn = self._write_wal_entry('UPDATE', table_name, {
                    'updates': {}, 'count': 1,
                    'affected': [{'before': before, 'after': dict(record), 'rid': rid}]})
                self._note_applied(table_name, lsn)
                records[i] = dict(record, **{_RID: rid})
                self._rewrite_table(table_name, records)
                return
        rid_mod.push(table_name, [rid])
        try:
            self.insert(table_name, record)
        finally:
            rid_mod.clear(table_name)

    def rid_put_many(self, table_name: str, pairs: List[tuple]) -> None:
        """Make each ``(rid, record)`` row equal ``record`` in one WAL entry and
        one atomic table rewrite (absent rids are inserted one by one)."""
        records = self._rows_with_rid(table_name)
        pos = {r[_RID]: i for i, r in enumerate(records)}
        affected: List[Dict] = []
        missing: List[tuple] = []
        for rid, record in pairs:
            self._reject_reserved(record)
            self._check_size(record)       # AUD8-8-FB: before any write
            i = pos.get(rid)
            if i is None:
                missing.append((rid, record))
                continue
            before = dict(records[i])
            del before[_RID]
            affected.append({'before': before, 'after': dict(record), 'rid': rid})
            records[i] = dict(record, **{_RID: rid})
        if affected:
            lsn = self._write_wal_entry('UPDATE', table_name, {
                'updates': {}, 'count': len(affected), 'affected': affected})
            self._note_applied(table_name, lsn)
            if self._page_cache is not None:
                self._page_cache.invalidate_table(table_name)
            self._rewrite_table(table_name, records)
        for rid, record in missing:
            self.rid_put(table_name, rid, record)

    # ==================================================================
    # Point index (POINT-INDEX, 2026-11-15): eq_lookup / eq_update /
    # eq_delete. A derived, never-persisted cache of the visible rows
    # ({rid -> row}, TOAST resolved, MVCC-dead rows filtered: exactly what
    # _read_visible returns) plus lazily built {column -> {value -> rids}}
    # maps. Built by one _read_visible on first use, so it always matches
    # what was recovered on open or after a crash. It is valid only while
    # the table's mutation counter (_eq_bump, called at the start of every
    # write to the data file: frame/page appends, rewrites, truncations,
    # page flushes, create/drop) equals the cache's ``ver`` and the data
    # file's (inode, size, mtime) still match; insert() and the eq_* writes
    # maintain it in place, every other write path just makes it stale.
    # ==================================================================

    def _eq_bump(self, table_name: str) -> None:
        self._eq_mut[table_name] = self._eq_mut.get(table_name, 0) + 1

    def _eq_stat(self, table_name: str) -> Optional[tuple]:
        try:
            st = os.stat(self._tables[table_name]['table_path'])
        except (OSError, KeyError):
            return None
        return (st.st_ino, st.st_size, st.st_mtime_ns)

    @staticmethod
    def _eq_copy(row: Dict[str, Any]) -> Dict[str, Any]:
        """Copy deep enough that callers cannot reach cached nested values."""
        for v in row.values():
            if isinstance(v, (dict, list, set, bytearray)):
                import copy as _copy
                return _copy.deepcopy(row)
        return dict(row)

    def _eq_current(self, table_name: str) -> Optional[Dict[str, Any]]:
        """The table's cache if still valid (else dropped), or None."""
        c = self._eq_cache.get(table_name)
        if c is None:
            return None
        if (c['ver'] != self._eq_mut.get(table_name, 0)
                or c['stat'] != self._eq_stat(table_name)):
            del self._eq_cache[table_name]
            return None
        return c

    def _eq_load(self, table_name: str) -> Optional[Dict[str, Any]]:
        """Valid cache for ``table_name``, built by one scan if needed; None
        when the table cannot be indexed (rows without a rid)."""
        self._require_table(table_name)
        c = self._eq_current(table_name)
        if c is not None:
            return c
        ver = self._eq_mut.get(table_name, 0)
        rows: Dict[int, Dict[str, Any]] = {}
        for r in self._read_visible(table_name):
            rid = r.get(_RID)
            if not rid or rid in rows:
                return None
            rows[rid] = r
        c = {'ver': ver, 'stat': self._eq_stat(table_name), 'rows': rows, 'cols': {}}
        self._eq_cache[table_name] = c
        return c

    def _eq_col(self, c: Dict[str, Any], column: str) -> Optional[Dict[Any, Dict[int, None]]]:
        m = c['cols'].get(column)
        if m is None:
            if column in c.get('bad', ()):
                return None
            m = {}
            try:
                for rid, r in c['rows'].items():
                    m.setdefault(r.get(column), {})[rid] = None
            except TypeError:                       # unhashable values
                c.setdefault('bad', set()).add(column)
                return None
            c['cols'][column] = m
        return m

    @staticmethod
    def _eq_unindex(c: Dict[str, Any], rid: int, row: Dict[str, Any]) -> None:
        for col, m in c['cols'].items():
            v = row.get(col)
            bucket = m.get(v)
            if bucket is not None:
                bucket.pop(rid, None)
                if not bucket:
                    del m[v]

    @staticmethod
    def _eq_index_row(c: Dict[str, Any], rid: int, row: Dict[str, Any]) -> None:
        for col in list(c['cols']):
            try:
                c['cols'][col].setdefault(row.get(col), {})[rid] = None
            except TypeError:
                del c['cols'][col]
                c.setdefault('bad', set()).add(col)

    def _eq_note_insert(self, table_name: str, before: int,
                        record: Dict[str, Any]) -> None:
        """insert() just appended ``record``: keep a cache that was current."""
        c = self._eq_cache.get(table_name)
        if c is None:
            return
        rid = record.get(_RID)
        if (c['ver'] != before or not rid or rid in c['rows']
                or (self._enable_mvcc and record.get('__xmax__', 0) != 0)):
            self._eq_cache.pop(table_name, None)
            return
        row = self._eq_copy(record)
        c['rows'][rid] = row
        self._eq_index_row(c, rid, row)
        c['ver'] = self._eq_mut.get(table_name, 0)
        c['stat'] = self._eq_stat(table_name)

    def _eq_hits(self, table_name: str, column: str, value: Any):
        """(cache, [rid, ...] in storage order) or None if it cannot answer."""
        try:
            hash(value)
        except TypeError:
            return None
        c = self._eq_load(table_name)
        if c is None:
            return None
        m = self._eq_col(c, column)
        if m is None:
            return None
        rids = list(m.get(value, ()))
        if len(rids) > 1:
            # Bucket order can drift from storage order after an eq_update
            # moved a row between buckets; duplicates are rare, so re-sort
            # by walking the rows (O(n) only for duplicate values).
            want = set(rids)
            rids = [rid for rid in c['rows'] if rid in want]
        for rid in rids:
            if c['rows'][rid].get(column) != value:
                self._eq_cache.pop(table_name, None)
                return None
        return c, rids

    def eq_lookup(self, table_name: str, column: str,
                  value: Any) -> Optional[List[Dict[str, Any]]]:
        """Rows with ``row[column] == value`` in storage order (copies, hidden
        fields stripped), or None if the point index cannot answer."""
        h = self._eq_hits(table_name, column, value)
        if h is None:
            return None
        c, rids = h
        return [self._eq_copy(self._strip_mvcc(c['rows'][rid])) for rid in rids]

    def _eq_records(self, c: Dict[str, Any]) -> List[Dict[str, Any]]:
        """All cached rows as :meth:`_rows_with_rid` would return them."""
        out = []
        for rid, r in c['rows'].items():
            u = self._strip_mvcc(r)
            u[_RID] = rid
            out.append(u)
        return out

    def _eq_after_rewrite(self, table_name: str, c: Dict[str, Any],
                          records: List[Dict[str, Any]],
                          changed: List[tuple]) -> None:
        """The data file now holds exactly ``records``: re-point the cache."""
        rows = {r[_RID]: r for r in records}
        for rid, old, new in changed:
            if old is not None:
                self._eq_unindex(c, rid, old)
        c['rows'] = rows
        for rid, old, new in changed:
            if new is not None:
                self._eq_index_row(c, rid, new)
        c['ver'] = self._eq_mut.get(table_name, 0)
        c['stat'] = self._eq_stat(table_name)
        self._eq_cache[table_name] = c

    # TS-1-F3: in JSON-frame mode (no MVCC) eq_update / eq_delete append
    # overlay frames ({"__ovl__": rid, "row"|"del"}) after the WAL entry
    # instead of rewriting the table; _read_json folds them in. A torn
    # overlay frame is cut by _repair_json_tail and the WAL entry (rid
    # based) replays it. Once overlays outnumber max(1024, live rows) the
    # table is compacted by one rewrite, so the cost stays amortized O(1).

    def _ovl_ok(self, table_name: str, c: Dict[str, Any]) -> bool:
        return (not self._use_binary_pages and not self._enable_mvcc
                and c['stat'] == self._eq_stat(table_name))

    def _ovl_append(self, table_name: str, c: Dict[str, Any],
                    frames: List[Dict[str, Any]], lsn: Optional[int]) -> None:
        # TS-1-F3-F1: the whole group is ONE frame ({"__ovl__": [op, ...]}),
        # so a torn tail drops all of it (and _scan_applied_lsn never sees
        # its LSN) or none of it; WAL replay then redoes the whole group.
        self._eq_bump(table_name)
        group: Dict[str, Any] = {'__ovl__': frames}
        if lsn:
            group['__lsn__'] = lsn
        data = _dumps_row(group).encode('utf-8')
        buf = self._frame(data, self._ensure_frame_format(table_name))
        with open(self._tables[table_name]['table_path'], 'ab') as f:
            f.write(buf)
            self._sync_file(f)
        self._ovl_count[table_name] = self._ovl_count.get(table_name, 0) + len(frames)
        if lsn:
            self._ovl_lsn[table_name] = max(self._ovl_lsn.get(table_name, 0), lsn)

    def _ovl_done(self, table_name: str, c: Dict[str, Any]) -> None:
        c['ver'] = self._eq_mut.get(table_name, 0)
        c['stat'] = self._eq_stat(table_name)
        self._eq_cache[table_name] = c
        if self._ovl_count.get(table_name, 0) > max(1024, len(c['rows'])):
            records = self._eq_records(c)
            self._eq_cache.pop(table_name, None)
            self._rewrite_table(table_name, records)
            self._eq_after_rewrite(table_name, c,
                                   [dict(r) for r in records], [])

    def eq_dml_equivalent(self, table_name: str) -> bool:
        """P0b-1: eq_lookup / eq_update / eq_delete equal read+filter / update /
        delete with a dict query here — except under MVCC, where the indexed
        rewrite drops the per-row version stamps and reads are snapshot-filtered."""
        return not self._enable_mvcc

    def _eq_user_row(self, row: Dict[str, Any]) -> Dict[str, Any]:
        u = self._strip_mvcc(row)
        u.pop(_RID, None)
        return u

    def eq_update(self, table_name: str, column: str, value: Any,
                  updates: Dict[str, Any],
                  extra_pred: Optional[Callable] = None) -> Optional[int]:
        """Indexed ``update(table, lambda r: r[column] == value, updates)``:
        one WAL entry plus one appended overlay record (JSON mode) or one
        atomic table rewrite (binary / MVCC). Returns the row count, or None
        if the index cannot answer (caller scans)."""
        self._reject_reserved(updates)
        h = self._eq_hits(table_name, column, value)
        if h is None:
            return None
        c, rids = h
        if extra_pred is not None:              # P0b-1: rest of a dict query
            rids = [rid for rid in rids if extra_pred(self._eq_user_row(c['rows'][rid]))]
        if not rids:
            return 0
        affected: List[Dict] = []
        for rid in rids:
            before = self._strip_mvcc(c['rows'][rid])
            self._check_size(before, updates)   # AUD8-8-FB
            after = dict(before)
            after.update(updates)
            affected.append({'before': before, 'after': after, 'rid': rid})
        overlay = self._ovl_ok(table_name, c)
        self._eq_cache.pop(table_name, None)       # stale if anything raises
        lsn = self._write_wal_entry('UPDATE', table_name, {
            'updates': updates, 'affected': affected, 'count': len(affected)})
        self._note_applied(table_name, lsn)
        if overlay:
            self._ovl_append(table_name, c, [{'__ovl__': a['rid'], 'row': a['after']}
                                             for a in affected], lsn)
            for a in affected:
                rid = a['rid']
                new = self._eq_copy(a['after'])
                if lsn:
                    new['__lsn__'] = lsn
                new[_RID] = rid
                self._eq_unindex(c, rid, c['rows'][rid])
                c['rows'][rid] = new
                self._eq_index_row(c, rid, new)
            self._ovl_done(table_name, c)
            return len(affected)
        records = self._eq_records(c)
        by_rid = {a['rid']: a for a in affected}
        changed: List[tuple] = []
        for k, rec in enumerate(records):
            a = by_rid.get(rec[_RID])
            if a is not None:
                records[k] = dict(a['after'], **{_RID: a['rid']})
                changed.append((a['rid'], c['rows'][a['rid']], records[k]))
        if self._page_cache is not None:
            self._page_cache.invalidate_table(table_name)
        self._rewrite_table(table_name, records)
        fresh = {rid: self._eq_copy(rec) for rid, _old, rec in changed}
        records = [fresh.get(r[_RID], r) for r in records]
        self._eq_after_rewrite(table_name, c, records,
                               [(rid, old, fresh[rid]) for rid, old, _n in changed])
        return len(affected)

    def eq_delete(self, table_name: str, column: str, value: Any,
                  extra_pred: Optional[Callable] = None) -> Optional[int]:
        """Indexed ``delete(table, lambda r: r[column] == value)``: one WAL
        entry plus one appended overlay record (JSON mode) or one atomic table
        rewrite (binary / MVCC). Returns the row count, or None if the index
        cannot answer (caller scans)."""
        h = self._eq_hits(table_name, column, value)
        if h is None:
            return None
        c, rids = h
        if extra_pred is not None:              # P0b-1: rest of a dict query
            rids = [rid for rid in rids if extra_pred(self._eq_user_row(c['rows'][rid]))]
        if not rids:
            return 0
        gone = [(rid, c['rows'][rid]) for rid in rids]
        deleted = [self._strip_mvcc(row) for _rid, row in gone]
        overlay = self._ovl_ok(table_name, c)
        self._eq_cache.pop(table_name, None)
        lsn = self._write_wal_entry('DELETE', table_name, {
            'deleted': deleted, 'rids': list(rids), 'count': len(rids)})
        self._note_applied(table_name, lsn)
        if overlay:
            self._ovl_append(table_name, c,
                             [{'__ovl__': rid, 'del': True} for rid in rids], lsn)
            for rid, row in gone:
                self._eq_unindex(c, rid, row)
                del c['rows'][rid]
            md = self._tables[table_name]['metadata']
            md['row_count'] = max(0, int(md.get('row_count', 0) or 0) - len(rids))
            self._save_metadata(table_name)
            self._ovl_done(table_name, c)
            return len(rids)
        hit = set(rids)
        kept = [r for r in self._eq_records(c) if r[_RID] not in hit]
        if self._page_cache is not None:
            self._page_cache.invalidate_table(table_name)
        self._rewrite_table(table_name, kept)
        self._eq_after_rewrite(table_name, c, kept,
                               [(rid, row, None) for rid, row in gone])
        return len(rids)

    # ==================================================================
    # JSON format
    # ==================================================================

    def _insert_json(self, table_name: str, record: Dict[str, Any]) -> None:
        """Insert using JSON format."""
        self._eq_bump(table_name)
        record_data = _dumps_row(record).encode('utf-8')
        buf = self._frame(record_data, self._ensure_frame_format(table_name))
        table_path = self._tables[table_name]['table_path']
        with open(table_path, 'ab') as f:
            f.write(buf)
            self._sync_file(f)

    def _frame(self, data: bytes, crc: bool) -> bytes:
        """One JSON frame; flagged with a trailing CRC32 when ``crc``."""
        if not crc:
            return struct.pack('I', len(data)) + data
        head = struct.pack('I', len(data) | self._FRAME_CRC_BIT)
        return head + data + struct.pack(
            'I', zlib.crc32(data, zlib.crc32(head)) & 0xFFFFFFFF)

    def _ensure_frame_format(self, table_name: str) -> bool:
        """True if new frames of this table carry a CRC (AUD8-9-JSON).

        The first time, records ``frame_format: 2`` and ``frame_crc_from`` =
        current file size in .meta, durably, BEFORE any flagged frame is
        written: a crash after this save leaves only legacy frames below the
        marker (no false corruption), never flagged frames without it.
        """
        meta = self._tables[table_name]['metadata']
        if meta.get('frame_format') == 2:
            return True
        if self._use_binary_pages or not self._WRITE_FRAME_CRC:
            return False
        path = self._tables[table_name]['table_path']
        try:
            size = os.path.getsize(path)
        except FileNotFoundError:
            size = 0
        meta['frame_format'] = 2
        meta['frame_crc_from'] = size
        defer, self._sync_defer = self._sync_defer, 0
        try:
            self._save_metadata(table_name, durable=True)
        except BaseException:
            meta.pop('frame_format', None)
            meta.pop('frame_crc_from', None)
            raise
        finally:
            self._sync_defer = defer
        return True

    def _crc_from(self, table_name: str) -> Optional[int]:
        meta = self._tables[table_name]['metadata']
        if meta.get('frame_format') != 2:
            return None
        return int(meta.get('frame_crc_from', 0) or 0)

    def _note_durable_size(self, table_name: str) -> None:
        """AUD8-9-JSON r2: record the data file size as ``durable_size`` in
        the in-memory .meta (caller saves it durably) once the file is known
        to be fsynced. At open, only a frame starting at or past it may be
        cut as a torn tail. JSON mode with real fsyncs only."""
        if self._use_binary_pages or self._sync_mode == 'none':
            return
        try:
            size = os.path.getsize(self._tables[table_name]['table_path'])
        except FileNotFoundError:
            size = 0
        self._tables[table_name]['metadata']['durable_size'] = size

    def _durable_size(self, table_name: str) -> int:
        return int(self._tables[table_name]['metadata'].get('durable_size', 0) or 0)

    def _frame_bad(self, table_name: str, pos: int, detail: str) -> None:
        raise FrameCorruptionError(
            str(self._tables[table_name]['table_path']), pos, detail)

    def _check_frame(self, table_name: str, pos: int, raw: int, body: bytes,
                     crc_from: Optional[int]) -> bytes:
        """Verify one complete frame (``body`` = payload + crc if flagged);
        return the payload. Raises FrameCorruptionError."""
        if raw & self._FRAME_CRC_BIT:
            data = body[:-4]
            want = struct.unpack('I', body[-4:])[0]
            got = zlib.crc32(data, zlib.crc32(struct.pack('I', raw))) & 0xFFFFFFFF
            if got != want:
                self._frame_bad(table_name, pos, "JSON frame checksum mismatch")
            return data
        if crc_from is not None and pos >= crc_from:
            self._frame_bad(table_name, pos,
                            "JSON frame lacks the checksum flag required "
                            "by its table format")
        return body

    def _repair_json_tail(self, table_name: str) -> None:
        """Truncate a JSON-frame .dat file to its last complete, parseable frame.

        A crash mid-append leaves a partial frame at the tail; appending after
        it would hide every later row. An unparseable *complete* frame that is
        the last one in the file is also treated as a torn tail (e.g. a size
        prefix landed but the payload is zero-filled). An unparseable frame
        followed by more data is real corruption: raise instead of silently
        discarding the valid rows after it.

        Raises:
            RuntimeError: on corruption in the middle of the file.
        """
        path = self._tables[table_name]['table_path']
        if not path.exists():
            return
        with open(path, 'rb') as f:
            data = f.read()
        size = len(data)
        # Everything after the last non-zero byte is zero fill (e.g. a file
        # extended but not written before a power cut): treat it as torn tail.
        last_nz = len(data.rstrip(b'\x00'))
        crc_from = self._crc_from(table_name)
        # AUD8-9-JSON r2: bytes below the durable watermark were fsynced
        # before a checkpoint/rewrite; they can be corrupt, never torn.
        dur = self._durable_size(table_name)
        if dur > size:
            self._frame_bad(table_name, size, "data file is shorter than its "
                            "durable watermark")
        pos = 0
        good = 0
        while pos < size:
            if size - pos < 4 or pos >= last_nz:
                # short or zero-filled rest of file: torn tail
                if pos < dur:
                    self._frame_bad(table_name, pos, "zero-filled or short "
                                    "frame below the durable watermark")
                break
            raw = struct.unpack('I', data[pos:pos + 4])[0]
            flagged = raw & self._FRAME_CRC_BIT
            n = raw & ~self._FRAME_CRC_BIT
            # An over-cap length is judged by the watermark below: before it
            # (and past EOF) corruption; past it a torn tail (AUD8-8 rule);
            # a complete over-cap legacy frame still reads (AUD8-8-FB r2).
            end = pos + 4 + n + (4 if flagged else 0)
            if pos < dur < end or (pos < dur and end > size):
                self._frame_bad(table_name, pos, "JSON frame crosses the "
                                "durable watermark")
            if end > size:
                break                    # torn tail first (AUD8-8 lesson)
            try:
                try:
                    payload = self._check_frame(table_name, pos, raw,
                                                data[pos + 4:end], crc_from)
                except FrameCorruptionError:
                    # AUD8-9-JSON: a flagged final frame ending in zero
                    # fill (payload not durable before a power cut) is a
                    # torn tail; any other mismatch fails closed.
                    if flagged and last_nz < end and pos >= dur:
                        break
                    raise
                json.loads(payload.decode('utf-8'))
            except (ValueError, UnicodeDecodeError):
                # A zero-filled region (file extended but not written before a
                # power cut) is a torn tail, not mid-file corruption.
                if last_nz > end:
                    raise RuntimeError(
                        f"Corrupt record frame at offset {pos} in data file "
                        f"'{path}' (table '{table_name}') followed by more "
                        f"data; refusing to open. Restore from backup or "
                        f"truncate the file manually.")
                if pos < dur:
                    self._frame_bad(table_name, pos, "unparseable frame below "
                                    "the durable watermark")
                break
            pos = end
            good = end
        if good < size:
            # The metadata applied_lsn hint may cover the lost frame; data
            # frames are authoritative for this table from now on.
            self._tables[table_name]['metadata']['applied_lsn'] = 0
            self._eq_bump(table_name)
            with open(path, 'r+b') as f:
                f.truncate(good)
                f.flush()
                if self._sync_mode != 'none':
                    self._fsync_fileno(f.fileno())

    def _repair_wal_tail(self) -> None:
        """Truncate wal.log to its last complete (newline-terminated) line.

        A torn last line (never acknowledged) would otherwise be glued to the
        next appended entry, and recovery would drop both.
        """
        wal_file = self._wal_dir / "wal.log"
        try:
            with open(wal_file, 'rb') as f:
                data = f.read()
        except FileNotFoundError:
            return
        if not data or data.endswith(b'\n'):
            return
        keep = data.rfind(b'\n') + 1
        with open(wal_file, 'r+b') as f:
            f.truncate(keep)
            f.flush()
            if self._sync_mode != 'none':
                self._fsync_fileno(f.fileno())

    def _read_json(self, table_name: str) -> List[Dict[str, Any]]:
        """Read records in JSON format."""
        table_path = self._tables[table_name]['table_path']
        records = []
        ovl: List[Dict[str, Any]] = []
        first = True
        self._ovl_count[table_name] = 0
        crc_from = self._crc_from(table_name)
        dur = self._durable_size(table_name)

        with open(table_path, 'rb') as f:
            fsize = os.fstat(f.fileno()).st_size
            while True:
                pos = f.tell()
                size_data = f.read(4)
                if not size_data or len(size_data) < 4:
                    break
                raw = struct.unpack('I', size_data)[0]
                record_size = (raw & ~self._FRAME_CRC_BIT) + (
                    4 if raw & self._FRAME_CRC_BIT else 0)
                if pos + 4 + record_size > fsize:
                    if pos < dur:        # AUD8-9-JSON r2
                        self._frame_bad(table_name, pos, "JSON frame crosses "
                                        "the durable watermark")
                    break                # torn tail, checked before the cap
                record_data = f.read(record_size)
                if len(record_data) < record_size:
                    break
                record_data = self._check_frame(table_name, pos, raw,
                                                record_data, crc_from)
                rec = _loads_row(record_data.decode('utf-8'))
                is_first, first = first, False
                if is_first and len(rec) == 1 and '__applied_lsn__' in rec:
                    # Watermark header written by _rewrite_table (first frame
                    # only — recognised by position, never by shape alone).
                    self._header_lsn[table_name] = int(rec['__applied_lsn__'])
                    continue
                if '__ovl__' in rec and isinstance(rec.get('__ovl__'), (int, list)):
                    ovl.append(rec)
                    records.append(rec)
                    continue
                records.append(rec)

        if ovl:
            records = self._apply_overlays(table_name, records)
        return records

    def _apply_overlays(self, table_name: str,
                        frames: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """TS-1-F3: fold overlay frames (``{"__ovl__": rid, "row": {...}}``
        replaces the row with that rid in place; ``{"__ovl__": rid,
        "del": true}`` removes it) into the base frames, storage order kept."""
        out: List[Optional[Dict[str, Any]]] = []
        pos: Dict[int, int] = {}
        top = 0
        n = 0
        def _expand(frames):
            # A group frame (TS-1-F3-F1) holds its ops in order; legacy
            # single-op frames carry their own rid.
            for rec in frames:
                g = rec.get('__ovl__')
                if isinstance(g, list):
                    for op in g:
                        if isinstance(op, dict) and isinstance(op.get('__ovl__'), int):
                            if rec.get('__lsn__'):
                                op = dict(op, __lsn__=rec['__lsn__'])
                            yield op
                    continue
                yield rec

        for rec in _expand(frames):
            rid = rec.get('__ovl__')
            if isinstance(rid, int) and ('row' in rec or rec.get('del')):
                n += 1
                top = max(top, int(rec.get('__lsn__', 0) or 0))
                i = pos.get(rid)
                if i is None:
                    continue
                if rec.get('del'):
                    out[i] = None
                    del pos[rid]
                else:
                    row = dict(rec['row'])
                    row[_RID] = rid
                    if rec.get('__lsn__'):
                        row['__lsn__'] = rec['__lsn__']
                    out[i] = row
                continue
            r = rec.get(_RID)
            if r:
                pos[r] = len(out)
            out.append(rec)
        self._ovl_count[table_name] = n
        self._ovl_lsn[table_name] = top
        return [r for r in out if r is not None]

    # ==================================================================
    # Compression helpers
    # ==================================================================

    def _compress_data(self, data: bytes) -> bytes:
        """Compress data using the configured algorithm."""
        if self._page_compression == 'zlib':
            return zlib.compress(data)
        elif self._page_compression == 'lz4':
            return zlib.compress(data, level=1)
        return data

    def _decompress_data(self, data: bytes, algorithm: str = '') -> bytes:
        """Decompress data."""
        algo = algorithm or self._page_compression
        if algo in ('zlib', 'lz4'):
            return zlib.decompress(data)
        return data

    # ==================================================================
    # Binary page format
    # ==================================================================

    def _compute_checksum(self, data: bytes) -> int:
        """Compute CRC32 checksum for page data."""
        return zlib.crc32(data) & 0xFFFFFFFF

    def _make_page_header(self, ptype: int, flags: int, rec_count: int,
                          free_off: int, page_id: int, next_page: int,
                          compressed_size: int, data_for_checksum: bytes,
                          table_name: Optional[str] = None) -> bytes:
        """Build a binary page header with optional checksum.

        AUD8-9-HDR: new pages get _FLAG_CHECKSUM|_FLAG_HDR_CRC and a CRC over
        header bytes 0..19 plus the data. A table that already has the
        ``hdr_crc_from`` marker always writes header-CRC pages, even with
        checksums disabled (an unflagged page there would be refused).
        """
        meta = None
        if table_name is not None and table_name in self._tables:
            meta = self._tables[table_name]['metadata']
        marked = meta is not None and meta.get('hdr_crc_from') is not None
        hdr = self._WRITE_HDR_CRC and (self._enable_checksums or marked)
        if hdr:
            flags |= self._FLAG_CHECKSUM | self._FLAG_HDR_CRC
            if meta is not None and not marked:
                # AUD8-9-HDR-MARK: the marker reaches .meta durably BEFORE
                # the first header-CRC page is written, so no crash window
                # leaves flagged pages without it. Value = page_count before
                # the write; an in-place rewrite of the last page stays
                # legacy-classified (below the marker), so no false alarm.
                meta['hdr_crc_from'] = int(meta.get('page_count', 0) or 0)
                defer, self._sync_defer = self._sync_defer, 0
                try:
                    self._save_metadata(table_name, durable=True)
                except BaseException:
                    meta.pop('hdr_crc_from', None)
                    raise
                finally:
                    self._sync_defer = defer
        elif self._enable_checksums:
            flags |= self._FLAG_CHECKSUM
        checksum = 0
        if flags & self._FLAG_CHECKSUM and not hdr:
            checksum = self._compute_checksum(data_for_checksum)
        packed = struct.pack(
            self._PAGE_HEADER_FMT,
            self._PAGE_MAGIC, ptype, flags,
            rec_count, free_off, page_id, next_page,
            compressed_size, checksum,
        )
        if hdr:
            checksum = zlib.crc32(data_for_checksum,
                                  zlib.crc32(packed[:self._HDR_CRC_SPAN])) & 0xFFFFFFFF
            packed = packed[:self._HDR_CRC_SPAN] + struct.pack('<I', checksum)
        return packed

    def _verify_page(self, table_name: str, page_id: int, header: bytes,
                     flags: int, checksum: int, data_region: bytes) -> None:
        """Verify one on-disk page (AUD8-9-HDR); raise PageCorruptionError."""
        meta = self._tables.get(table_name, {}).get('metadata') or {}
        hfrom = meta.get('hdr_crc_from')
        if flags & self._FLAG_HDR_CRC:
            actual = zlib.crc32(data_region,
                                zlib.crc32(header[:self._HDR_CRC_SPAN])) & 0xFFFFFFFF
        elif hfrom is not None and page_id >= int(hfrom):
            raise PageCorruptionError(
                f"Page {page_id} of table '{table_name}' lacks the header "
                f"checksum flag required by its page format")
        elif flags & self._FLAG_CHECKSUM:
            actual = self._compute_checksum(data_region)
        else:
            return
        if actual != checksum:
            raise PageCorruptionError(
                f"Checksum mismatch on page {page_id} of "
                f"table '{table_name}': expected "
                f"{checksum:#010x}, got {actual:#010x}")

    def _insert_binary(self, table_name: str, record: Dict[str, Any]) -> None:
        """Insert using page-based binary format with buffer pool."""
        self._eq_bump(table_name)
        # TOAST: if record is too large, externalize big values
        record = self._toast_externalize(table_name, record)

        record_data = self._serialize_record_binary(record)
        record_size = len(record_data)
        table_path = self._tables[table_name]['table_path']

        if table_name not in self._page_directory:
            self._page_directory[table_name] = {}

        page_dir = self._page_directory[table_name]
        page_count = self._tables[table_name]['metadata'].get('page_count', 0)

        entry_size = 2 + record_size
        usable_space = self.PAGE_SIZE - self._PAGE_HEADER_SIZE

        if entry_size > usable_space:
            # TOAST overflow: store as chained overflow pages
            self._insert_toast_overflow(table_name, record, record_data)
            return

        use_compression = self._page_compression != 'none'

        # Try to fit in the last page (uncompressed only)
        if page_count > 0 and not use_compression:
            last_page_id = page_count - 1
            page_offset = page_dir.get(last_page_id, last_page_id * self.PAGE_SIZE)

            with open(table_path, 'r+b') as f:
                f.seek(page_offset)
                header = f.read(self._PAGE_HEADER_SIZE)
                if len(header) == self._PAGE_HEADER_SIZE:
                    parsed = struct.unpack(self._PAGE_HEADER_FMT, header)
                    _magic, _ptype, _flags, rec_count, free_off = parsed[:5]
                    _pid, _nxt, _csize, _cksum = parsed[5:]

                    if free_off + entry_size <= self.PAGE_SIZE:
                        f.seek(page_offset + free_off)
                        f.write(struct.pack('<H', record_size))
                        f.write(record_data)

                        # Build new data region for checksum
                        f.seek(page_offset + self._PAGE_HEADER_SIZE)
                        data_region = f.read(free_off + entry_size - self._PAGE_HEADER_SIZE)

                        new_header = self._make_page_header(
                            self._PAGE_TYPE_DATA, 0,
                            rec_count + 1, free_off + entry_size,
                            last_page_id, 0, 0, data_region, table_name=table_name,
                        )
                        f.seek(page_offset)
                        f.write(new_header)

                        # Update buffer pool
                        if self._page_cache is not None:
                            f.seek(page_offset)
                            full_page = f.read(self.PAGE_SIZE)
                            self._page_cache.put(table_name, last_page_id,
                                                 full_page, dirty=False)

                        # Update zone map
                        self._update_zone_map(table_name, last_page_id, record)
                        return

        # Compressed pages: try appending to last page
        if page_count > 0 and use_compression:
            last_page_id = page_count - 1
            page_offset = page_dir.get(last_page_id, last_page_id * self.PAGE_SIZE)

            with open(table_path, 'r+b') as f:
                f.seek(page_offset)
                header = f.read(self._PAGE_HEADER_SIZE)
                if len(header) == self._PAGE_HEADER_SIZE:
                    parsed = struct.unpack(self._PAGE_HEADER_FMT, header)
                    _magic, _ptype, _flags, rec_count, free_off = parsed[:5]
                    _pid, _nxt, compressed_size, _cksum = parsed[5:]

                    if free_off + entry_size <= self.PAGE_SIZE:
                        if _flags & self._FLAG_COMPRESSED and compressed_size > 0:
                            compressed_data = f.read(compressed_size)
                            page_data = self._decompress_data(compressed_data)
                        else:
                            page_data = f.read(free_off - self._PAGE_HEADER_SIZE)

                        page_data += struct.pack('<H', record_size) + record_data
                        new_free_off = free_off + entry_size
                        compressed = self._compress_data(page_data)
                        new_compressed_size = len(compressed)

                        if self._PAGE_HEADER_SIZE + new_compressed_size <= self.PAGE_SIZE:
                            new_header = self._make_page_header(
                                self._PAGE_TYPE_DATA,
                                self._FLAG_COMPRESSED,
                                rec_count + 1, new_free_off,
                                last_page_id, 0, new_compressed_size,
                                compressed, table_name=table_name,
                            )
                            f.seek(page_offset)
                            f.write(new_header)
                            f.write(compressed)
                            remaining = self.PAGE_SIZE - self._PAGE_HEADER_SIZE - new_compressed_size
                            if remaining > 0:
                                f.write(b'\x00' * remaining)

                            # Update buffer pool
                            if self._page_cache is not None:
                                f.seek(page_offset)
                                full_page = f.read(self.PAGE_SIZE)
                                self._page_cache.put(table_name, last_page_id,
                                                     full_page, dirty=False)

                            self._update_zone_map(table_name, last_page_id, record)
                            return

        # Allocate new page
        new_page_id = page_count
        new_offset = new_page_id * self.PAGE_SIZE
        page_dir[new_page_id] = new_offset

        with open(table_path, 'r+b' if os.path.getsize(table_path) > 0 else 'w+b') as f:
            f.seek(new_offset)
            record_entry = struct.pack('<H', record_size) + record_data
            free_off = self._PAGE_HEADER_SIZE + entry_size

            if use_compression:
                compressed = self._compress_data(record_entry)
                compressed_size = len(compressed)
                header = self._make_page_header(
                    self._PAGE_TYPE_DATA, self._FLAG_COMPRESSED,
                    1, free_off, new_page_id, 0, compressed_size, compressed, table_name=table_name,
                )
                f.write(header)
                f.write(compressed)
                remaining = self.PAGE_SIZE - self._PAGE_HEADER_SIZE - compressed_size
                if remaining > 0:
                    f.write(b'\x00' * remaining)
            else:
                header = self._make_page_header(
                    self._PAGE_TYPE_DATA, 0,
                    1, free_off, new_page_id, 0, 0, record_entry, table_name=table_name,
                )
                f.write(header)
                f.write(record_entry)
                remaining = self.PAGE_SIZE - free_off
                if remaining > 0:
                    f.write(b'\x00' * remaining)

            # Cache the new page
            if self._page_cache is not None:
                f.seek(new_offset)
                full_page = f.read(self.PAGE_SIZE)
                self._page_cache.put(table_name, new_page_id,
                                     full_page, dirty=False)

        self._tables[table_name]['metadata']['page_count'] = new_page_id + 1

        # Zone map
        self._update_zone_map(table_name, new_page_id, record)

    def _insert_toast_overflow(self, table_name: str, record: Dict[str, Any],
                               record_data: bytes) -> None:
        """Store an oversized record using TOAST overflow pages.

        Falls back to JSON-serialized storage in a separate toast file.
        """
        toast_id = self._toast_take_id(table_name, None, record)
        self._toast_flush(table_name)   # fsync .toastlog before the stub

        # Insert a stub record pointing to the toast entry
        stub = {self._TOAST_MARKER: toast_id}
        # Preserve MVCC fields in stub if present
        for f in self._MVCC_FIELDS | {'__lsn__', _RID}:
            if f in record:
                stub[f] = record[f]
        stub_data = self._serialize_record_binary(stub)
        stub_size = len(stub_data)

        # Insert stub via JSON fallback if still too large (shouldn't happen)
        if 2 + stub_size > self.PAGE_SIZE - self._PAGE_HEADER_SIZE:
            self._insert_json(table_name, stub)
        else:
            # Re-serialize and insert the stub normally
            # Temporarily swap record data and insert
            table_path = self._tables[table_name]['table_path']
            page_dir = self._page_directory.get(table_name, {})
            page_count = self._tables[table_name]['metadata'].get('page_count', 0)

            new_page_id = page_count
            new_offset = new_page_id * self.PAGE_SIZE
            if table_name not in self._page_directory:
                self._page_directory[table_name] = {}
            self._page_directory[table_name][new_page_id] = new_offset

            entry_size = 2 + stub_size
            free_off = self._PAGE_HEADER_SIZE + entry_size
            record_entry = struct.pack('<H', stub_size) + stub_data

            header = self._make_page_header(
                self._PAGE_TYPE_DATA, 0,
                1, free_off, new_page_id, 0, 0, record_entry, table_name=table_name,
            )

            with open(table_path, 'r+b' if os.path.getsize(table_path) > 0 else 'w+b') as f:
                f.seek(new_offset)
                f.write(header)
                f.write(record_entry)
                remaining = self.PAGE_SIZE - free_off
                if remaining > 0:
                    f.write(b'\x00' * remaining)

            self._tables[table_name]['metadata']['page_count'] = new_page_id + 1

    @staticmethod
    def _serialize_record_binary(record: Dict[str, Any]) -> bytes:
        """Serialize a record to compact binary format.

        Format: [field_count:1B] per field: [name_len:1B][name][type:1B][value]
        Types: 0x01=int(8B), 0x02=float(8B), 0x03=str(2B len + data),
               0x04=bool(1B), 0x05=null, 0xFF=json(2B len + data)
        """
        parts = [struct.pack('B', len(record))]
        for key, value in sorted(record.items()):
            key_bytes = key.encode('utf-8')
            parts.append(struct.pack('B', len(key_bytes)))
            parts.append(key_bytes)

            if value is None:
                parts.append(b'\x05')
            elif isinstance(value, bool):
                parts.append(b'\x04')
                parts.append(b'\x01' if value else b'\x00')
            elif isinstance(value, int):
                parts.append(b'\x01')
                parts.append(struct.pack('<q', value))
            elif isinstance(value, float):
                parts.append(b'\x02')
                parts.append(struct.pack('<d', value))
            elif isinstance(value, str):
                parts.append(b'\x03')
                str_bytes = value.encode('utf-8')
                parts.append(struct.pack('<H', len(str_bytes)))
                parts.append(str_bytes)
            else:
                parts.append(b'\xFF')
                json_bytes = _dumps_row(value).encode('utf-8')
                parts.append(struct.pack('<H', len(json_bytes)))
                parts.append(json_bytes)

        return b''.join(parts)

    @staticmethod
    def _deserialize_record_binary(data: bytes, offset: int = 0) -> Dict[str, Any]:
        """Deserialize a record from compact binary format."""
        record = {}
        field_count = data[offset]
        offset += 1

        for _ in range(field_count):
            name_len = data[offset]
            offset += 1
            name = data[offset:offset + name_len].decode('utf-8')
            offset += name_len

            type_tag = data[offset]
            offset += 1

            if type_tag == 0x05:
                record[name] = None
            elif type_tag == 0x04:
                record[name] = data[offset] != 0
                offset += 1
            elif type_tag == 0x01:
                record[name] = struct.unpack_from('<q', data, offset)[0]
                offset += 8
            elif type_tag == 0x02:
                record[name] = struct.unpack_from('<d', data, offset)[0]
                offset += 8
            elif type_tag == 0x03:
                str_len = struct.unpack_from('<H', data, offset)[0]
                offset += 2
                record[name] = data[offset:offset + str_len].decode('utf-8')
                offset += str_len
            elif type_tag == 0xFF:
                json_len = struct.unpack_from('<H', data, offset)[0]
                offset += 2
                record[name] = _loads_row(
                    data[offset:offset + json_len].decode('utf-8'))
                offset += json_len

        return record

    def _read_page_records(self, page_data: bytes,
                           rec_count: int) -> List[Dict[str, Any]]:
        """Extract records from uncompressed page data (after header)."""
        records = []
        offset = 0
        for _ in range(rec_count):
            if offset + 2 > len(page_data):
                break
            rec_size = struct.unpack_from('<H', page_data, offset)[0]
            offset += 2
            if offset + rec_size > len(page_data):
                break
            rec_data = page_data[offset:offset + rec_size]
            records.append(self._deserialize_record_binary(rec_data))
            offset += rec_size
        return records

    def _read_binary(self, table_name: str) -> List[Dict[str, Any]]:
        """Read records from page-based binary format.

        Checks buffer pool first for each page. On cache miss, reads
        from disk and caches the page. Verifies checksums when enabled.
        """
        table_path = self._tables[table_name]['table_path']
        records = []
        file_size = table_path.stat().st_size
        self._header_lsn.pop(table_name, None)

        page_id = 0
        page_offset = 0

        with open(table_path, 'rb') as f:
            while page_offset < file_size:
                # Check buffer pool first
                cached = None
                if self._page_cache is not None:
                    cached = self._page_cache.get(table_name, page_id)

                if cached is not None:
                    # Parse from cached page bytes
                    header_data = cached[:self._PAGE_HEADER_SIZE]
                    parsed = struct.unpack(self._PAGE_HEADER_FMT, header_data)
                    magic, ptype, flags, rec_count = parsed[:4]
                    free_off, _pid, _nxt, compressed_size, checksum = parsed[4:]

                    if magic != self._PAGE_MAGIC:
                        break

                    if flags & self._FLAG_COMPRESSED and compressed_size > 0:
                        cdata = cached[self._PAGE_HEADER_SIZE:
                                       self._PAGE_HEADER_SIZE + compressed_size]
                        page_data = self._decompress_data(cdata)
                    else:
                        data_size = free_off - self._PAGE_HEADER_SIZE
                        page_data = cached[self._PAGE_HEADER_SIZE:
                                           self._PAGE_HEADER_SIZE + data_size]

                    page_records = self._drop_lsn_header(
                        table_name, page_id, self._read_page_records(page_data, rec_count))
                    records.extend(page_records)

                else:
                    # Read from disk
                    f.seek(page_offset)
                    full_page = f.read(self.PAGE_SIZE)
                    if len(full_page) < self._PAGE_HEADER_SIZE:
                        break

                    header_data = full_page[:self._PAGE_HEADER_SIZE]
                    parsed = struct.unpack(self._PAGE_HEADER_FMT, header_data)
                    magic, ptype, flags, rec_count = parsed[:4]
                    free_off, _pid, _nxt, compressed_size, checksum = parsed[4:]

                    if magic != self._PAGE_MAGIC:
                        # JSON fallback
                        f.seek(page_offset)
                        fsize = os.fstat(f.fileno()).st_size
                        while True:
                            fpos = f.tell()
                            size_data = f.read(4)
                            if not size_data or len(size_data) < 4:
                                return records
                            raw = struct.unpack('I', size_data)[0]
                            record_size = (raw & ~self._FRAME_CRC_BIT) + (
                                4 if raw & self._FRAME_CRC_BIT else 0)
                            if fpos + 4 + record_size > fsize:
                                return records
                            record_data = f.read(record_size)
                            if len(record_data) < record_size:
                                return records
                            record_data = self._check_frame(
                                table_name, fpos, raw, record_data, None)
                            records.append(
                                _loads_row(record_data.decode('utf-8')))
                        return records

                    # Verify checksum (AUD8-9-HDR: header + data)
                    if flags & self._FLAG_COMPRESSED and compressed_size > 0:
                        data_region = full_page[self._PAGE_HEADER_SIZE:
                                                self._PAGE_HEADER_SIZE + compressed_size]
                    else:
                        data_size = free_off - self._PAGE_HEADER_SIZE
                        data_region = full_page[self._PAGE_HEADER_SIZE:
                                                self._PAGE_HEADER_SIZE + data_size]
                    self._verify_page(table_name, page_id, header_data,
                                      flags, checksum, data_region)

                    # Cache in buffer pool
                    if self._page_cache is not None:
                        self._page_cache.put(table_name, page_id, full_page)

                    if flags & self._FLAG_COMPRESSED and compressed_size > 0:
                        cdata = full_page[self._PAGE_HEADER_SIZE:
                                          self._PAGE_HEADER_SIZE + compressed_size]
                        page_data = self._decompress_data(cdata)
                    else:
                        data_size = free_off - self._PAGE_HEADER_SIZE
                        page_data = full_page[self._PAGE_HEADER_SIZE:
                                              self._PAGE_HEADER_SIZE + data_size]

                    page_records = self._drop_lsn_header(
                        table_name, page_id, self._read_page_records(page_data, rec_count))
                    records.extend(page_records)

                    # Build zone map for this page
                    self._build_zone_map_for_page(table_name, page_id,
                                                  page_records)

                page_offset += self.PAGE_SIZE
                page_id += 1

        return records

    def read_page(self, table_name: str, page_id: int) -> List[Dict[str, Any]]:
        """Read records from a specific page (random access).

        Uses buffer pool when available.
        """
        if not self._use_binary_pages:
            raise ValueError("Random page access requires binary page mode")

        self._require_table(table_name)

        # Check buffer pool
        if self._page_cache is not None:
            cached = self._page_cache.get(table_name, page_id)
            if cached is not None:
                header_data = cached[:self._PAGE_HEADER_SIZE]
                parsed = struct.unpack(self._PAGE_HEADER_FMT, header_data)
                magic, _ptype, flags, rec_count = parsed[:4]
                free_off, _pid, _nxt, compressed_size, _cksum = parsed[4:]

                if magic != self._PAGE_MAGIC:
                    return []

                if flags & self._FLAG_COMPRESSED and compressed_size > 0:
                    page_data = self._decompress_data(
                        cached[self._PAGE_HEADER_SIZE:
                               self._PAGE_HEADER_SIZE + compressed_size])
                else:
                    data_size = free_off - self._PAGE_HEADER_SIZE
                    page_data = cached[self._PAGE_HEADER_SIZE:
                                       self._PAGE_HEADER_SIZE + data_size]

                return self._drop_lsn_header(
                    table_name, page_id, self._read_page_records(page_data, rec_count))

        # Disk read
        table_path = self._tables[table_name]['table_path']
        page_dir = self._page_directory.get(table_name, {})
        page_offset = page_dir.get(page_id, page_id * self.PAGE_SIZE)

        with open(table_path, 'rb') as f:
            f.seek(page_offset)
            full_page = f.read(self.PAGE_SIZE)
            if len(full_page) < self._PAGE_HEADER_SIZE:
                return []

            parsed = struct.unpack(self._PAGE_HEADER_FMT,
                                   full_page[:self._PAGE_HEADER_SIZE])
            magic, _ptype, flags, rec_count = parsed[:4]
            free_off, _pid, _nxt, compressed_size, checksum = parsed[4:]

            if magic != self._PAGE_MAGIC:
                return []

            # Verify checksum (AUD8-9-HDR: header + data)
            if flags & self._FLAG_COMPRESSED and compressed_size > 0:
                data_region = full_page[self._PAGE_HEADER_SIZE:
                                        self._PAGE_HEADER_SIZE + compressed_size]
            else:
                data_size = free_off - self._PAGE_HEADER_SIZE
                data_region = full_page[self._PAGE_HEADER_SIZE:
                                        self._PAGE_HEADER_SIZE + data_size]
            self._verify_page(table_name, page_id, full_page,
                              flags, checksum, data_region)

            # Cache it
            if self._page_cache is not None:
                self._page_cache.put(table_name, page_id, full_page)

            if flags & self._FLAG_COMPRESSED and compressed_size > 0:
                page_data = self._decompress_data(
                    full_page[self._PAGE_HEADER_SIZE:
                              self._PAGE_HEADER_SIZE + compressed_size])
            else:
                data_size = free_off - self._PAGE_HEADER_SIZE
                page_data = full_page[self._PAGE_HEADER_SIZE:
                                      self._PAGE_HEADER_SIZE + data_size]

            return self._drop_lsn_header(
                table_name, page_id, self._read_page_records(page_data, rec_count))

    def _drop_lsn_header(self, table_name: str, page_id: int,
                         records: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """Remove the ``{'__applied_lsn__': n}`` header, remembering n.

        The header is recognised by position only — the first record of
        page 0, as written by ``_rewrite_table`` — so a user row with the
        same shape elsewhere is never swallowed.
        """
        if (page_id == 0 and records and len(records[0]) == 1
                and '__applied_lsn__' in records[0]):
            self._header_lsn[table_name] = int(
                records[0]['__applied_lsn__'] or 0)
            return records[1:]
        return records

    def _repair_binary_tail(self, table_name: str) -> None:
        """Truncate a binary-page .dat file after its last complete page.

        Every page is written as one full PAGE_SIZE block (header, rows, zero
        padding; TOAST values live in the separate ``.toast`` file, not in
        data pages), and an in-place append writes the row before the header,
        so a crash leaves either a short trailing page or zero-filled pages at
        the end. Only those are dropped. A full page with a bad checksum is
        not a torn write: it is left for the readers to report
        (PageCorruptionError). A zero page followed by more data is mid-file
        corruption and raises. Legacy JSON-frame files are left untouched.

        Raises:
            RuntimeError: on corruption in the middle of the file.
        """
        path = self._tables[table_name]['table_path']
        if not path.exists():
            return
        with open(path, 'rb') as f:
            data = f.read()
        size = len(data)
        if size == 0 or (data[:2] != self._PAGE_MAGIC
                         and data[:self.PAGE_SIZE].rstrip(b'\x00')):
            return   # empty, or a legacy JSON-frame file: not ours to repair
        good = 0
        while good + self.PAGE_SIZE <= size:
            page = data[good:good + self.PAGE_SIZE]
            if not page.rstrip(b'\x00'):
                if data[good:].rstrip(b'\x00'):
                    raise RuntimeError(
                        f"Zero-filled page at offset {good} in data file "
                        f"'{path}' (table '{table_name}') followed by more "
                        f"data; refusing to open. Restore from backup or "
                        f"truncate the file manually.")
                break
            good += self.PAGE_SIZE
        if good < size:
            self._eq_bump(table_name)
            with open(path, 'r+b') as f:
                f.truncate(good)
                f.flush()
                if self._sync_mode != 'none':
                    self._fsync_fileno(f.fileno())
            # The metadata hint may cover the lost row; in-file stamps rule.
            self._tables[table_name]['metadata']['applied_lsn'] = 0
            self._build_page_directory(table_name)
            self._save_metadata(table_name, durable=True)

    def get_page_count(self, table_name: str) -> int:
        """Get the number of pages for a table."""
        if not self._use_binary_pages:
            raise ValueError("Page count requires binary page mode")
        self._require_table(table_name)
        return self._tables[table_name]['metadata'].get('page_count', 0)

    # ==================================================================
    # Table rewrite
    # ==================================================================

    # ==================================================================
    # Durability (fsync)
    # ==================================================================

    @property
    def _sync_defer(self) -> int:
        return getattr(self._sync_tls, 'depth', 0)

    @_sync_defer.setter
    def _sync_defer(self, value: int) -> None:
        self._sync_tls.depth = value

    @property
    def _dirty_paths(self) -> Set[str]:
        d = getattr(self._sync_tls, 'dirty', None)
        if d is None:
            d = self._sync_tls.dirty = set()
        return d

    @_dirty_paths.setter
    def _dirty_paths(self, value: Set[str]) -> None:
        self._sync_tls.dirty = value

    def _fsync_fileno(self, fileno: int) -> None:
        try:
            if self._sync_mode == 'fdatasync' and hasattr(os, 'fdatasync'):
                os.fdatasync(fileno)
            else:
                os.fsync(fileno)
        except OSError as e:
            self._poison(e)              # TS-1-F3-F2 r3: batch or not
            raise

    def _poison(self, cause: BaseException) -> None:
        """Mark the store poisoned (first cause wins)."""
        if self.__dict__.get('_store_poison') is None:
            self._store_poison = cause

    def _check_poison(self) -> None:
        """Raise StoragePoisonedError if an fsync failed earlier."""
        cause = self.__dict__.get('_store_poison')
        if cause is not None:
            raise StoragePoisonedError(cause)

    def _sync_file(self, f) -> None:
        """Flush + fsync an open file object (call inside its `with` block)."""
        if self._sync_mode == 'none':
            return
        f.flush()
        if self._sync_defer:
            self._dirty_paths.add(os.path.abspath(f.name))
            return
        self._fsync_fileno(f.fileno())

    def _sync_path(self, path) -> None:
        """fsync a file by path (fsync on any fd flushes the file's pages)."""
        if self._sync_mode == 'none':
            return
        path = os.path.abspath(str(path))
        if self._sync_defer:
            self._dirty_paths.add(path)
            return
        try:
            fd = os.open(path, os.O_RDONLY)
        except FileNotFoundError:
            return
        try:
            self._fsync_fileno(fd)
        finally:
            os.close(fd)

    def _sync_dir(self, path) -> None:
        """fsync a directory so creates / renames inside it are durable."""
        if self._sync_mode == 'none':
            return
        path = os.path.abspath(str(path))
        if self._sync_defer:
            self._dirty_paths.add(path)
            return
        try:
            fd = os.open(path, os.O_RDONLY | getattr(os, 'O_DIRECTORY', 0))
        except (FileNotFoundError, NotADirectoryError, PermissionError):
            return
        try:
            os.fsync(fd)                 # directories: always full fsync
        except OSError:
            pass                         # some platforms can't fsync dirs
        finally:
            os.close(fd)

    def _begin_deferred_sync(self) -> None:
        self._check_poison()
        self._sync_defer += 1

    def _end_deferred_sync(self) -> None:
        self._sync_defer -= 1
        if self._sync_defer == 0 and self.__dict__.get('_store_poison') is not None:
            self._dirty_paths = set()
            self._sync_tls.hints = {}
            self._wal_checkpoint_pending = False
            self._check_poison()
        if self._sync_defer == 0 and self._dirty_paths:
            paths, self._dirty_paths = self._dirty_paths, set()
            try:
                for p in sorted(paths, key=os.path.isdir):   # files first, then dirs
                    if os.path.isdir(p):
                        self._sync_dir(p)
                    else:
                        self._sync_path(p)
            except BaseException as e:
                # r3: poison the store; _applied_lsn still holds the failed
                # LSNs, so a later write + checkpoint_wal would cover them.
                self._poison(e)
                # TS-1-F3-F2 r2: the batch's data is not known durable, so its
                # applied-LSN hints must never be published (a later batch on
                # this thread would otherwise advertise frames that were never
                # fsynced); WAL replay redoes them on reopen.
                self._sync_tls.hints = {}
                raise
        if self._sync_defer == 0:
            hints = getattr(self._sync_tls, 'hints', None)
            if hints:
                self._sync_tls.hints = {}
                for t, lsn in hints.items():   # data is durable now
                    meta = self._tables.get(t, {}).get('metadata')
                    if meta is not None and lsn > int(meta.get('applied_lsn', 0) or 0):
                        meta['applied_lsn'] = lsn
        if self._sync_defer == 0 and self._wal_checkpoint_pending:
            self._wal_checkpoint_pending = False
            self.checkpoint_wal()

    def sync_batch_pending(self) -> None:
        """TOOLSTORE-G1-ATOM: make THIS thread's deferred batch writes durable
        now, without ending the batch (its depth is unchanged and later writes
        keep deferring). Called before a txn commit line is fsynced, so the
        line never gets ahead of its data. WAL files first, then data and
        metadata files, then directories; afterwards this thread's pending
        applied-LSN hints are published. Any fsync failure poisons the store
        (StoragePoisonedError) and drops the hints. Outside a batch (or with
        sync_mode 'none') this is a no-op."""
        if not self._sync_defer or self._sync_mode == 'none':
            return
        with self._io_lock:
            self._check_poison()
            paths, self._dirty_paths = self._dirty_paths, set()
            wal = os.path.abspath(str(self._wal_dir)) + os.sep
            defer, self._sync_defer = self._sync_defer, 0
            try:
                for p in sorted(paths, key=lambda q: (os.path.isdir(q),
                                                      not q.startswith(wal))):
                    if os.path.isdir(p):
                        self._sync_dir(p)
                    else:
                        self._sync_path(p)
            except BaseException as e:
                self._poison(e)
                self._sync_tls.hints = {}
                raise
            finally:
                self._sync_defer = defer
            hints = getattr(self._sync_tls, 'hints', None)
            if hints:
                self._sync_tls.hints = {}
                for t, lsn in hints.items():   # data is durable now
                    meta = self._tables.get(t, {}).get('metadata')
                    if meta is not None and lsn > int(meta.get('applied_lsn', 0) or 0):
                        meta['applied_lsn'] = lsn

    def begin_batch(self) -> None:
        """Group commit (BATCH-FSYNC): defer WAL / data-file fsyncs until the
        outermost :meth:`end_batch`. Writes stay ordered and visible; only
        their durability is postponed. Table rewrites still fsync inline."""
        with self._io_lock:
            self._begin_deferred_sync()

    def end_batch(self) -> None:
        """Close a :meth:`begin_batch`; the outermost one fsyncs every file
        written in the batch (raises OSError if that fails)."""
        with self._io_lock:
            if self._sync_defer <= 0:
                self._check_poison()
            self._end_deferred_sync()

    def wal_size(self) -> int:
        """Current size of wal/wal.log in bytes."""
        try:
            return (self._wal_dir / "wal.log").stat().st_size
        except FileNotFoundError:
            return 0

    def _atomic_write_text(self, path, text: str, durable: bool = True) -> None:
        """Write a small file atomically: tmp → (fsync) → rename → (fsync dir).

        Always atomic (a crash never leaves a truncated file). `durable=False`
        skips the fsyncs — used for per-insert JSON-mode metadata, which only
        carries a stats counter.
        """
        self._check_poison()
        path = Path(path)
        tmp = path.with_name(path.name + '.tmp')
        deferring = durable and self._sync_defer and self._sync_mode != 'none'
        with open(tmp, 'w') as f:
            f.write(text)
            if durable and not deferring:
                self._sync_file(f)
            elif deferring:
                f.flush()
        tmp.replace(path)
        if deferring:
            # TS-2-F2: the .tmp name no longer exists after the rename;
            # end_batch fsyncs the destination file, then its directory.
            self._dirty_paths.add(os.path.abspath(str(path)))
        if durable:
            self._sync_dir(path.parent)

    def _rewrite_table(self, table_name: str,
                       records: List[Dict[str, Any]]) -> None:
        """Rewrite entire table file with new records."""
        self._eq_bump(table_name)
        defer, self._sync_defer = self._sync_defer, 0
        try:
            self._rewrite_table_inner(table_name, records)
        finally:
            self._sync_defer = defer

    def _rewrite_table_inner(self, table_name: str,
                             records: List[Dict[str, Any]]) -> None:
        # Runs with deferral off: inside a batch a rename of an unsynced tmp
        # file could lose the whole table on power loss, not just the batch.
        table_path = self._tables[table_name]['table_path']
        temp_path = table_path.with_suffix('.tmp')

        # Invalidate buffer pool for this table
        if self._page_cache is not None:
            self._page_cache.invalidate_table(table_name)

        # Clear zone maps
        self._zone_maps.pop(table_name, None)

        applied = self._applied_lsn.get(table_name, 0)
        old_tids = set(self._toast_store.get(table_name, {}))
        if self._use_binary_pages:
            self._toast_begin_rewrite(table_name, records)
        try:
            self._rewrite_table_files(table_name, records, table_path,
                                      temp_path, applied)
        finally:
            used = self._toast_used or set()
            self._toast_reuse = None
            self._toast_used = None
            self._toast_pending = None
        # .dat replaced and dir synced: old tids nobody references are garbage.
        dead = old_tids - used
        if dead:
            self._toast_delete_many(table_name, dead)

        self._ovl_count[table_name] = 0
        self._ovl_lsn.pop(table_name, None)
        self._tables[table_name]['metadata']['row_count'] = len(records)
        self._save_metadata(table_name, durable=True)

    def _rewrite_table_files(self, table_name: str, records, table_path,
                             temp_path, applied: int) -> None:
        if self._use_binary_pages:
            # Atomic: build the new pages in a tmp file (by pointing the table
            # at it), fsync, then os.replace + dir fsync. A crash leaves the
            # old or the new file, never a partial one; on reopen the page
            # directory / page_count are rebuilt from the file.
            # The applied-LSN travels in the file: a {'__applied_lsn__': n}
            # pseudo-record first in page 0, plus per-row __lsn__ stamps.
            meta = self._tables[table_name]['metadata']
            old_dir = self._page_directory.get(table_name, {})
            old_count = meta.get('page_count', 0)
            old_hfrom = meta.pop('hdr_crc_from', None)  # AUD8-9-HDR
            self._page_directory[table_name] = {}
            meta['page_count'] = 0
            if self._WRITE_HDR_CRC and (self._enable_checksums
                                        or old_hfrom is not None):
                # AUD8-9-HDR-MARK: the new file is all header-CRC pages;
                # set the marker up front so _make_page_header never saves
                # this transient (page_count 0) metadata mid-rewrite.
                meta['hdr_crc_from'] = 0
            open(temp_path, 'wb').close()
            self._tables[table_name]['table_path'] = temp_path
            try:
                if applied:
                    self._insert_binary(table_name,
                                        {'__applied_lsn__': applied})
                for record in records:
                    self._insert_binary(table_name, record)
                self._toast_flush(table_name, end_batch=True)
                self._sync_path(temp_path)
            except BaseException:
                self._tables[table_name]['table_path'] = table_path
                self._page_directory[table_name] = old_dir
                meta['page_count'] = old_count
                meta.pop('hdr_crc_from', None)
                if old_hfrom is not None:
                    meta['hdr_crc_from'] = old_hfrom
                raise
            finally:
                self._tables[table_name]['table_path'] = table_path
            if self._page_cache is not None:
                self._page_cache.invalidate_table(table_name)
            temp_path.replace(table_path)
            self._sync_dir(table_path.parent)
            if applied:
                meta['applied_lsn'] = max(
                    applied, int(meta.get('applied_lsn', 0) or 0))
            self._header_lsn[table_name] = applied
        else:
            # AUD8-9-JSON: marker durable before the flagged file exists.
            crc = self._ensure_frame_format(table_name)
            with open(temp_path, 'wb') as f:
                if applied:
                    hdr = json.dumps({'__applied_lsn__': applied}).encode('utf-8')
                    f.write(self._frame(hdr, crc))
                for record in records:
                    record = {k: v for k, v in record.items() if k != '__lsn__'}
                    record_data = _dumps_row(record).encode('utf-8')
                    f.write(self._frame(record_data, crc))
                self._sync_file(f)
            meta = self._tables[table_name]['metadata']
            if meta.get('durable_size'):
                # AUD8-9-JSON r2: the file is about to shrink; a crash before
                # the new watermark is saved must not leave a stale one.
                meta['durable_size'] = 0
                self._save_metadata(table_name, durable=True)
            temp_path.replace(table_path)
            self._sync_dir(table_path.parent)
            self._note_durable_size(table_name)   # saved by the caller
            if crc:
                # every frame is flagged now; saved durably by the caller
                self._tables[table_name]['metadata']['frame_crc_from'] = 0
            self._header_lsn[table_name] = applied

    # ==================================================================
    # Page directory
    # ==================================================================

    def _build_page_directory(self, table_name: str) -> Dict[int, int]:
        """Scan a binary file and build page_id -> file offset mapping."""
        self._require_table(table_name)
        table_path = self._tables[table_name]['table_path']

        if not table_path.exists() or table_path.stat().st_size == 0:
            self._page_directory[table_name] = {}
            return {}

        page_dir: Dict[int, int] = {}
        file_size = table_path.stat().st_size

        with open(table_path, 'rb') as f:
            offset = 0
            while offset < file_size:
                f.seek(offset)
                header_data = f.read(self._PAGE_HEADER_SIZE)
                if len(header_data) < self._PAGE_HEADER_SIZE:
                    break

                magic = header_data[:2]
                if magic != self._PAGE_MAGIC:
                    break

                parsed = struct.unpack(self._PAGE_HEADER_FMT, header_data)
                page_id = parsed[5]
                page_dir[page_id] = offset
                offset += self.PAGE_SIZE

        self._page_directory[table_name] = page_dir
        self._tables[table_name]['metadata']['page_count'] = len(page_dir)
        return page_dir

    # ==================================================================
    # WAL
    # ==================================================================

    def _write_wal_entry(self, operation: str, table_name: str,
                         data: Any, rid: Optional[int] = None) -> Optional[int]:
        """Append an LSN-stamped entry to the write-ahead log.

        Returns:
            The entry's LSN. While the WAL is disabled (replay), returns the
            LSN of the entry being replayed (or None) and writes nothing.
        """
        self._check_poison()
        if not self._wal_enabled:
            return self._replay_lsn

        wal_file = self._wal_dir / "wal.log"
        lsn = self._next_lsn
        entry = {
            'lsn': lsn,
            'operation': operation,
            'table': table_name,
            'data': data,
        }
        if rid is not None:
            entry['rid'] = rid
        # Serialize BEFORE touching the log or the LSN counter: an
        # unsupported type raises here and nothing is written (no lossy
        # default=str fallback that replay would resurrect as a string).
        line = _dumps_row(entry) + '\n'
        self._next_lsn += 1

        with open(wal_file, 'a') as f:
            f.write(line)
            self._sync_file(f)
            wal_size = f.tell()
        if (self._wal_max_bytes and self._sync_mode != 'none'
                and wal_size > self._wal_max_bytes):
            if self._sync_defer:
                self._wal_checkpoint_pending = True   # after the batch's syncs
            else:
                self.checkpoint_wal()
        return lsn

    def _note_applied(self, table_name: str, lsn: Optional[int]) -> None:
        """Advance a table's in-memory applied-LSN watermark."""
        if lsn and lsn > self._applied_lsn.get(table_name, 0):
            self._applied_lsn[table_name] = lsn
            if self._sync_defer and self._sync_mode != 'none':
                # TS-1-F3-F2: inside a batch the data frame for `lsn` is not
                # fsynced yet, but a later metadata save renames at once; a
                # power cut could keep that hint and drop the frame, so replay
                # would skip a WAL-acknowledged write. Publish the hint only
                # after end_batch has fsynced the data (_end_deferred_sync).
                pend = getattr(self._sync_tls, 'hints', None)
                if pend is None:
                    pend = self._sync_tls.hints = {}
                pend[table_name] = max(pend.get(table_name, 0), lsn)
                return
            meta = self._tables.get(table_name, {}).get('metadata')
            if meta is not None:
                meta['applied_lsn'] = lsn      # hint only; data frames rule

    def _wal_max_lsn(self) -> int:
        """Highest LSN present in wal/wal.log (0 if none)."""
        best = 0
        try:
            with open(self._wal_dir / "wal.log", 'r') as f:
                for line in f:
                    try:
                        best = max(best, int(json.loads(line).get('lsn') or 0))
                    except (ValueError, TypeError, AttributeError):
                        continue
        except FileNotFoundError:
            pass
        return best

    def _scan_applied_lsn(self, table_name: str) -> int:
        """Applied LSN = max(meta hint, header frame, max record __lsn__)."""
        meta = self._tables[table_name]['metadata']
        best = int(meta.get('applied_lsn', 0) or 0)
        path = self._tables[table_name]['table_path']
        if path.exists() and path.stat().st_size > 0:
            self._header_lsn.pop(table_name, None)
            reader = (self._read_binary if self._use_binary_pages
                      else self._read_json)
            live = 0
            try:
                for r in reader(table_name):
                    best = max(best, int(r.get('__lsn__', 0) or 0))
                    live += 1
            except (ValueError, UnicodeDecodeError, struct.error):
                live = -1  # corrupt tail: repaired on open; never fail the scan
            if live >= 0 and not self._use_binary_pages and not self._enable_mvcc:
                # TS-1-F3-F2 minor: a crash between an overlay group's fsync
                # and the (non-durable) metadata save leaves row_count stale;
                # the scan already folded the overlays, so recount here.
                meta['row_count'] = live
            best = max(best, self._header_lsn.get(table_name, 0),
                       self._ovl_lsn.get(table_name, 0))
        return best

    def _hwm_path(self) -> Path:
        return self._wal_dir / "lsn_hwm"

    def _init_lsn(self) -> None:
        """Compute applied watermarks and a monotonic next LSN on open."""
        wal_max = self._wal_max_lsn()
        hwm = 0
        try:
            hwm = int(self._hwm_path().read_text().strip() or 0)
        except (FileNotFoundError, ValueError):
            pass
        for t in self._tables:
            # Data files are only scanned when the WAL may need replay.
            if wal_max or self.wal_size():
                try:
                    self._applied_lsn[t] = self._scan_applied_lsn(t)
                except PageCorruptionError:
                    self._quarantine(t)
                    self._applied_lsn[t] = int(
                        self._tables[t]['metadata'].get('applied_lsn', 0) or 0)
            else:
                self._applied_lsn[t] = int(
                    self._tables[t]['metadata'].get('applied_lsn', 0) or 0)
        self._next_lsn = 1 + max([wal_max, hwm] + list(self._applied_lsn.values()))

    def _auto_wal_replay(self) -> int:
        """Replay the WAL (LSN-gated, so already-applied entries are skipped).

        Runs on startup for crash recovery; also called by
        ``DatabaseEngine.recover_from_wal``. Returns the number of entries applied.

        AUD29-5: per-run outcome is left in ``self._last_replay_errors`` (one
        ``"<table>: <ExcType>"`` string per failed entry, at most 100) and
        ``self._last_replay_tables`` (sorted tables with an applied entry). On
        any failure the WAL is kept (no checkpoint).
        """
        self._last_replay_errors = []
        self._last_replay_tables = []
        wal_file = self._wal_dir / "wal.log"
        if not wal_file.exists() or wal_file.stat().st_size == 0:
            return 0
        errors: List[str] = []
        tables: set = set()
        # UPG-DUP-ROW (option c): lines without an ``lsn`` are legacy
        # (064ab8b, WAL written before data, never replayed on open by that
        # release). They are never replayed, decided per line; they are kept
        # (``_preserve_legacy_wal`` copies them to ``wal/legacy_wal.log``
        # before any checkpoint truncates the log).
        legacy_skipped: Dict[str, int] = {}

        old_wal_enabled = self._wal_enabled
        self._wal_enabled = False
        replayed = 0
        failed = False

        try:
            with open(wal_file, 'r') as f:
                for line in f:
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        entry = _loads_row(line)
                    except json.JSONDecodeError:
                        continue          # torn tail write
                    if isinstance(entry, dict) and entry.get('lsn') is None:
                        t = entry.get('table')
                        t = t if isinstance(t, str) else '?'
                        legacy_skipped[t] = legacy_skipped.get(t, 0) + 1
                        continue
                    try:
                        if self._replay_wal_entry(entry):
                            replayed += 1
                            t = entry.get('table') if isinstance(entry, dict) else None
                            if isinstance(t, str):
                                tables.add(t)
                    except Exception as e:     # noqa: BLE001 — keep WAL on failure
                        failed = True
                        if len(errors) < 100:
                            t = entry.get('table') if isinstance(entry, dict) else None
                            errors.append(f"{t}: {type(e).__name__}")
                    finally:
                        self._replay_lsn = None
        finally:
            self._wal_enabled = old_wal_enabled
            self._last_replay_errors = errors
            self._last_replay_tables = sorted(tables)

        self._wal_has_legacy = bool(legacy_skipped)
        if legacy_skipped:
            _logger.warning(
                "WAL %s: skipped %d legacy WAL line(s) without an lsn "
                "(pre-upgrade format, never replayed on open) for table(s) "
                "%s; they are kept in wal/wal.log or %s. If the old release "
                "crashed mid-write, run recover_from_wal with the old "
                "release on these lines before relying on the data.",
                wal_file, sum(legacy_skipped.values()),
                ', '.join(f"{t} ({n})" for t, n in sorted(legacy_skipped.items())),
                self._wal_dir / "legacy_wal.log")

        # Persist watermarks, then drop the replayed log (never on failure).
        # (Skipped entries are already reflected in the data files.)
        if not failed:
            self.checkpoint_wal()
        return replayed

    def _replay_wal_entry(self, entry: Dict[str, Any]) -> bool:
        """Replay a single WAL entry during auto-recovery.

        Entries carrying an LSN are applied iff ``lsn > applied[table]`` (no
        content matching), and the re-applied op is stamped with that LSN.
        Entries without an LSN (old logs) use legacy content matching.

        Returns:
            True if the entry was (re)applied.
        """
        operation = entry.get('operation')
        table = entry.get('table')
        data = entry.get('data')
        lsn = entry.get('lsn')
        if table in self._load_errors:
            return False      # AUD8-9-OPEN: kept in the WAL, never applied
        if lsn is not None:
            lsn = int(lsn)
            if operation == 'CREATE_TABLE':
                if table in self._tables:
                    return False
            elif table not in self._tables or lsn <= self._applied_lsn.get(table, 0):
                return False
            self._replay_lsn = lsn
            if operation == 'INSERT':
                if entry.get('rid'):
                    rid_mod.push(table, [int(entry['rid'])])
                try:
                    self.insert(table, data)
                finally:
                    rid_mod.clear(table)
                return True
            if operation == 'DROP_TABLE':
                self.drop_table(table, _log=False)
                return True
            if operation in ('UPDATE', 'DELETE'):
                self._note_applied(table, lsn)   # stamped by _rewrite_table

        _safe_types = _safe_eval.SAFE_TYPES

        if operation == 'CREATE_TABLE':
            if table not in self._tables:
                schema_dict = data.get('schema', {})
                schema = {}
                for fname, tname in schema_dict.items():
                    schema[fname] = _safe_types.get(tname, str)
                self.create_table(table, schema)
                return True

        elif operation == 'DROP_TABLE' and lsn is None:
            if table in self._tables:
                self.drop_table(table, _log=False)

        elif operation == 'INSERT' and lsn is None:
            if table in self._tables:
                existing = self.read(table)
                record_exists = any(
                    all(er.get(k) == v for k, v in data.items())
                    for er in existing
                )
                if not record_exists:
                    try:
                        self.insert(table, data)
                    except Exception:
                        pass

        elif operation == 'UPDATE':
            affected = data.get('affected', [])
            if affected and table in self._tables and all('rid' in c for c in affected):
                # Exact: match rows by storage rid, never by value.
                records = self._rows_with_rid(table)
                pos = {r[_RID]: i for i, r in enumerate(records)}
                for change in affected:
                    i = pos.get(change['rid'])
                    if i is not None:
                        records[i] = dict(change.get('after', {}), **{_RID: change['rid']})
                self._rewrite_table(table, records)
            elif affected and table in self._tables:
                records = self._rows_with_rid(table)
                changed = False
                for change in affected:
                    before = change.get('before', {})
                    after = change.get('after', {})
                    for i, r in enumerate(records):
                        if all(r.get(k) == v for k, v in before.items()):
                            records[i] = dict(after, **{_RID: r[_RID]})
                            changed = True
                            break
                if changed or lsn is not None:
                    self._rewrite_table(table, records)

        elif operation == 'DELETE':
            deleted = data.get('deleted', [])
            if deleted and table in self._tables and data.get('rids'):
                gone = set(data['rids'])
                self._rewrite_table(table, [r for r in self._rows_with_rid(table)
                                            if r[_RID] not in gone])
            elif deleted and table in self._tables:
                records = self._rows_with_rid(table)
                for del_rec in deleted:
                    records = [
                        r for r in records
                        if not all(r.get(k) == v for k, v in del_rec.items())
                    ]
                self._rewrite_table(table, records)
        return True

    # ==================================================================
    # MVCC helpers
    # ==================================================================

    def set_txn_id(self, txn_id: int) -> None:
        """Set the current transaction ID for MVCC."""
        self._current_txn_id = txn_id

    def read_snapshot(self, table_name: str,
                      snapshot_txn_id: int) -> List[Dict[str, Any]]:
        """Read table with MVCC snapshot visibility.

        Returns only tuples visible to the given transaction:
          - xmin <= snapshot_txn_id (created before or at snapshot)
          - xmax == 0 OR xmax > snapshot_txn_id (not yet deleted)
        """
        self._require_table(table_name)

        table_path = self._tables[table_name]['table_path']
        if not table_path.exists() or table_path.stat().st_size == 0:
            return []

        if self._use_binary_pages:
            raw_records = self._read_binary(table_name)
        else:
            raw_records = self._read_json(table_name)

        raw_records = [self._toast_resolve(table_name, r) for r in raw_records]

        visible = []
        for r in raw_records:
            xmin = r.get('__xmin__', 0)
            xmax = r.get('__xmax__', 0)
            if xmin <= snapshot_txn_id and (xmax == 0 or xmax > snapshot_txn_id):
                visible.append(self._strip_mvcc(r))

        return visible

    def mark_deleted(self, table_name: str, predicate: Callable,
                     txn_id: int) -> int:
        """MVCC delete: set __xmax__ instead of physically removing.

        Args:
            table_name: Table name.
            predicate: Function selecting records to mark deleted.
            txn_id: Transaction performing the delete.

        Returns:
            Number of tuples marked dead.
        """
        self._require_table(table_name)

        if self._use_binary_pages:
            raw = self._read_binary(table_name)
        else:
            raw = self._read_json(table_name)

        marked = 0
        for record in raw:
            if record.get('__xmax__', 0) == 0 and predicate(
                    self._strip_mvcc(record)):
                record['__xmax__'] = txn_id
                marked += 1

        if marked > 0:
            # Invalidate cache
            if self._page_cache is not None:
                self._page_cache.invalidate_table(table_name)
            self._rewrite_table(table_name, raw)
            self._dead_tuple_count[table_name] = (
                self._dead_tuple_count.get(table_name, 0) + marked
            )

        return marked

    @staticmethod
    def _strip_mvcc(record: Dict[str, Any]) -> Dict[str, Any]:
        """Return a copy of record without MVCC / TOAST hidden fields."""
        return {
            k: v for k, v in record.items()
            if k not in ('__xmin__', '__xmax__', '__toasted__', '__lsn__', _RID)
        }

    # ==================================================================
    # Vacuum
    # ==================================================================

    def vacuum(self, table_name: str) -> Dict[str, int]:
        """Reclaim space from dead tuples (MVCC __xmax__ > 0).

        Args:
            table_name: Table to vacuum.

        Returns:
            Dict with 'dead_removed' and 'live_remaining' counts.
        """
        self._check_poison()                 # TS-1-F3-F3
        self._require_table(table_name)

        table_path = self._tables[table_name]['table_path']
        if not table_path.exists() or table_path.stat().st_size == 0:
            return {'dead_removed': 0, 'live_remaining': 0}

        if self._use_binary_pages:
            raw = self._read_binary(table_name)
        else:
            raw = self._read_json(table_name)

        live = []
        dead = 0
        for record in raw:
            xmax = record.get('__xmax__', 0)
            if xmax != 0:
                dead += 1   # its TOAST tids become garbage in _rewrite_table
            else:
                live.append(record)

        if dead > 0:
            if self._page_cache is not None:
                self._page_cache.invalidate_table(table_name)
            self._rewrite_table(table_name, live)
            self._dead_tuple_count[table_name] = 0
        self._toast_compact(table_name)

        return {'dead_removed': dead, 'live_remaining': len(live)}

    def get_dead_tuple_count(self, table_name: str) -> int:
        """Return approximate number of dead tuples in a table."""
        return self._dead_tuple_count.get(table_name, 0)

    # ==================================================================
    # Zone maps (per-page min/max with null tracking and block skipping)
    # ==================================================================

    def _update_zone_map(self, table_name: str, page_id: int,
                         record: Dict[str, Any]) -> None:
        """Update zone map with values from a new record.

        Tracks min, max, null_count, and row_count per column per page
        for all comparable columns. This enables block skipping during
        filtered scans.
        """
        if table_name not in self._zone_maps:
            self._zone_maps[table_name] = {}
        if page_id not in self._zone_maps[table_name]:
            self._zone_maps[table_name][page_id] = {}

        zm = self._zone_maps[table_name][page_id]
        for col, val in record.items():
            if col.startswith('__'):
                continue
            if col not in zm:
                zm[col] = (val, val, 0 if val is not None else 1, 1)
            elif val is None:
                cur_min, cur_max, null_cnt, row_cnt = zm[col]
                zm[col] = (cur_min, cur_max, null_cnt + 1, row_cnt + 1)
            else:
                cur_min, cur_max, null_cnt, row_cnt = zm[col]
                try:
                    if cur_min is None or val < cur_min:
                        cur_min = val
                    if cur_max is None or val > cur_max:
                        cur_max = val
                except TypeError:
                    pass
                zm[col] = (cur_min, cur_max, null_cnt, row_cnt + 1)

    def _build_zone_map_for_page(self, table_name: str, page_id: int,
                                 records: List[Dict[str, Any]]) -> None:
        """Build zone map from a set of page records.

        Computes per-column min, max, null_count, and row_count for the
        block, enabling block-level predicate evaluation and data skipping.
        """
        if table_name not in self._zone_maps:
            self._zone_maps[table_name] = {}
        zm: Dict[str, Tuple] = {}

        for record in records:
            for col, val in record.items():
                if col.startswith('__'):
                    continue
                if col not in zm:
                    zm[col] = (val, val, 0 if val is not None else 1, 1)
                elif val is None:
                    cur_min, cur_max, null_cnt, row_cnt = zm[col]
                    zm[col] = (cur_min, cur_max, null_cnt + 1, row_cnt + 1)
                else:
                    cur_min, cur_max, null_cnt, row_cnt = zm[col]
                    try:
                        if cur_min is None or val < cur_min:
                            cur_min = val
                        if cur_max is None or val > cur_max:
                            cur_max = val
                    except TypeError:
                        pass
                    zm[col] = (cur_min, cur_max, null_cnt, row_cnt + 1)

        self._zone_maps[table_name][page_id] = zm

    def get_zone_map(self, table_name: str,
                     page_id: int) -> Optional[Dict[str, Tuple]]:
        """Get zone map (min/max/null_count/row_count per column) for a page.

        Returns:
            Dict of {column: (min_val, max_val, null_count, row_count)} or None.
        """
        return self._zone_maps.get(table_name, {}).get(page_id)

    def get_zone_maps(self, table_name: str) -> Dict[int, Dict[str, Tuple]]:
        """Get all zone maps for a table.

        Returns:
            Dict of {page_id: {column: (min_val, max_val, null_count, row_count)}}.
        """
        return dict(self._zone_maps.get(table_name, {}))

    def scan_with_zone_maps(self, table_name: str, column: str,
                            min_val: Any, max_val: Any) -> List[Dict[str, Any]]:
        """Scan table using zone maps to skip non-matching pages.

        Only reads pages whose zone map range overlaps [min_val, max_val].
        Falls back to full scan for JSON format or missing zone maps.
        """
        self._require_table(table_name)

        if not self._use_binary_pages:
            records = self.read(table_name)
            return [
                r for r in records
                if min_val <= r.get(column, min_val) <= max_val
            ]

        table_zm = self._zone_maps.get(table_name, {})
        page_count = self._tables[table_name]['metadata'].get('page_count', 0)

        if not table_zm:
            all_records = self.read(table_name)
            return [
                r for r in all_records
                if min_val <= r.get(column, min_val) <= max_val
            ]

        results = []
        for pid in range(page_count):
            zm = table_zm.get(pid, {})
            col_range = zm.get(column)
            if col_range is not None:
                zm_min, zm_max = col_range[0], col_range[1]
                if zm_min is not None and zm_max is not None:
                    if zm_max < min_val or zm_min > max_val:
                        continue

            page_records = self.read_page(table_name, pid)
            for r in page_records:
                r = self._strip_mvcc(r)
                val = r.get(column)
                if val is not None and min_val <= val <= max_val:
                    results.append(r)

        return results

    def scan_with_predicates(self, table_name: str,
                             predicates: List[Dict[str, Any]],
                             columns: Optional[List[str]] = None
                             ) -> List[Dict[str, Any]]:
        """Scan with multi-column predicate pushdown and block skipping.

        Each predicate is a dict with keys: column, op, value.
        Supported ops: '=', '!=', '>', '<', '>=', '<=', 'in', 'not_in',
                       'is_null', 'is_not_null', 'between'.

        Zone maps are used to skip entire pages when predicates cannot
        match any row in the block. Only matching pages are read and
        per-row filtering is applied.

        Args:
            table_name: Table to scan.
            predicates: List of predicate dicts.
            columns: Optional column projection list.

        Returns:
            List of matching records (projected if columns specified).
        """
        self._require_table(table_name)

        if not self._use_binary_pages:
            records = self._scan_cached(table_name, predicates)
            if records is None:
                records = self.read(table_name)
            return self._apply_predicates_and_project(records, predicates, columns)

        table_zm = self._zone_maps.get(table_name, {})
        page_count = self._tables[table_name]['metadata'].get('page_count', 0)

        if not table_zm:
            records = self.read(table_name)
            return self._apply_predicates_and_project(records, predicates, columns)

        results = []
        for pid in range(page_count):
            zm = table_zm.get(pid, {})
            if self._zone_map_can_skip(zm, predicates):
                continue
            page_records = self.read_page(table_name, pid)
            for r in page_records:
                r = self._strip_mvcc(r)
                if self._row_matches_predicates(r, predicates):
                    if columns:
                        results.append({c: r.get(c) for c in columns})
                    else:
                        results.append(r)

        return results

    def _zone_map_can_skip(self, zm: Dict[str, Tuple],
                           predicates: List[Dict[str, Any]]) -> bool:
        """Check if a page can be skipped based on zone map stats.

        Returns True if ALL rows in the page are guaranteed to NOT
        match at least one predicate.
        """
        for pred in predicates:
            col = pred.get('column')
            op = pred.get('op', '=')
            val = pred.get('value')

            col_stats = zm.get(col)
            if col_stats is None:
                continue

            zm_min, zm_max = col_stats[0], col_stats[1]
            null_count = col_stats[2] if len(col_stats) > 2 else 0
            row_count = col_stats[3] if len(col_stats) > 3 else 1

            if zm_min is None and zm_max is None:
                if op not in ('is_null', 'is_not_null'):
                    if null_count == row_count:
                        return True
                continue

            try:
                if op == '=' and val is not None:
                    if zm_max < val or zm_min > val:
                        return True
                elif op == '!=' and val is not None:
                    if zm_min == zm_max == val and null_count == 0:
                        return True
                elif op == '>' and val is not None:
                    if zm_max <= val:
                        return True
                elif op == '>=' and val is not None:
                    if zm_max < val:
                        return True
                elif op == '<' and val is not None:
                    if zm_min >= val:
                        return True
                elif op == '<=' and val is not None:
                    if zm_min > val:
                        return True
                elif op == 'between':
                    lo, hi = val
                    if zm_max < lo or zm_min > hi:
                        return True
                elif op == 'is_not_null':
                    if null_count == row_count:
                        return True
                elif op == 'is_null':
                    if null_count == 0:
                        return True
            except TypeError:
                pass

        return False

    @staticmethod
    def _row_matches_predicates(row: Dict[str, Any],
                                predicates: List[Dict[str, Any]]) -> bool:
        """Evaluate all predicates against a single row (AND semantics).

        AUD31-COL-11: a NULL (missing or None) value matches no comparison
        (``!=``, ranges, ``between``, ``in``, ``not_in``), and a NaN value
        matches no range comparison or ``between``. Exception: ``=`` with
        value None matches NULLs (and ``!=`` None non-NULLs), because the
        facade's ``select(t, {'c': None})`` dict query is pushed down as
        ``=`` None and must give the same rows as the memory engine; use
        ``is_null`` / ``is_not_null`` for explicit NULL tests. Incomparable
        types do not match.
        """
        for pred in predicates:
            col = pred.get('column')
            op = pred.get('op', '=')
            val = pred.get('value')
            row_val = row.get(col)

            if op == 'is_null':
                if row_val is not None:
                    return False
                continue
            if op == 'is_not_null':
                if row_val is None:
                    return False
                continue
            if val is None and op in ('=', '!='):
                if (row_val is None) != (op == '='):
                    return False
                continue
            if row_val is None:
                return False
            try:
                if op == '=':
                    if not row_val == val:
                        return False
                elif op == '!=':
                    if not row_val != val:
                        return False
                elif op in ('>', '>=', '<', '<='):
                    # Positive form: NaN compares False either way.
                    if op == '>':
                        ok = row_val > val
                    elif op == '>=':
                        ok = row_val >= val
                    elif op == '<':
                        ok = row_val < val
                    else:
                        ok = row_val <= val
                    if not ok:
                        return False
                elif op == 'in':
                    if row_val not in val:
                        return False
                elif op == 'not_in':
                    if row_val in val:
                        return False
                elif op == 'between':
                    lo, hi = val
                    if not (lo <= row_val <= hi):
                        return False
            except TypeError:
                return False

        return True

    def _scan_cached(self, table_name: str,
                     predicates: List[Dict[str, Any]]) -> Optional[List[Dict[str, Any]]]:
        """TOOLSTORE-G2-SCAN step 2: candidate rows for a JSON-mode
        :meth:`scan_with_predicates` from a current eq cache (no table read),
        as :meth:`read` would return them (hidden fields stripped, fresh
        copies, storage order). A single ``=`` predicate narrows to the eq
        bucket; anything else returns every cached row and the caller
        filters. None when the cache cannot answer (MVCC, binary, stale)."""
        c = self._eq_current(table_name)
        if c is None or not self._ovl_ok(table_name, c):
            return None
        rows = c['rows']
        if (predicates and len(predicates) == 1
                and predicates[0].get('op') == '='
                and isinstance(predicates[0].get('column'), str)):
            h = self._eq_hits(table_name, predicates[0]['column'],
                              predicates[0].get('value'))
            if h is not None and h[0] is c:
                return [self._eq_copy(self._strip_mvcc(rows[rid])) for rid in h[1]]
            c = self._eq_current(table_name)
            if c is None:
                return None
            rows = c['rows']
        return [self._eq_copy(self._strip_mvcc(r)) for r in rows.values()]

    def _apply_predicates_and_project(
        self, records: List[Dict[str, Any]],
        predicates: List[Dict[str, Any]],
        columns: Optional[List[str]] = None
    ) -> List[Dict[str, Any]]:
        """Apply predicate filters and optional column projection."""
        results = []
        for r in records:
            if self._row_matches_predicates(r, predicates):
                if columns:
                    results.append({c: r.get(c) for c in columns})
                else:
                    results.append(r)
        return results

    # ==================================================================
    # TOAST (oversized value storage)
    # ==================================================================

    def _toast_alloc_id(self) -> str:
        """Allocate a new TOAST entry ID."""
        self._toast_counter += 1
        return f"toast_{self._toast_counter}"

    def _toast_externalize(self, table_name: str,
                           record: Dict[str, Any]) -> Dict[str, Any]:
        """If record is large, externalize big values to TOAST store."""
        # Quick size estimate
        estimated = sum(
            len(v.encode('utf-8')) if isinstance(v, str)
            else (len(v) * 4 // 3 + 16) if isinstance(v, (bytes, bytearray))
            else 8
            for v in record.values()
        )
        if estimated < self._TOAST_THRESHOLD:
            return record

        # Find large string fields and externalize them
        toasted = dict(record)
        toast_map = {}
        for key, val in record.items():
            if key.startswith('__'):
                continue
            if isinstance(val, (str, bytes, bytearray)) and len(val) > 256:
                tid = self._toast_take_id(table_name, key, val)
                toast_map[key] = tid
                toasted[key] = None  # Placeholder

        if toast_map:
            toasted[self._TOAST_MARKER] = toast_map
            self._toast_flush(table_name)   # one fsync, before the stub

        return toasted

    def _toast_resolve(self, table_name: str,
                       record: Dict[str, Any]) -> Dict[str, Any]:
        """Resolve TOAST pointers in a record."""
        toast_map = record.get(self._TOAST_MARKER)
        if toast_map is None:
            return record

        if isinstance(toast_map, str):
            # Whole record was toasted
            resolved = self._toast_get(table_name, toast_map)
            if resolved is not None and isinstance(resolved, dict):
                # Preserve MVCC fields from stub
                for f in self._MVCC_FIELDS | {'__lsn__', _RID}:
                    if f in record:
                        resolved[f] = record[f]
                return resolved
            return record

        resolved = dict(record)
        for key, tid in toast_map.items():
            val = self._toast_get(table_name, tid)
            if val is not None:
                resolved[key] = val
        del resolved[self._TOAST_MARKER]
        return resolved

    def _toast_resolve_strict(self, table_name: str,
                              record: Dict[str, Any]) -> Dict[str, Any]:
        """:meth:`_toast_resolve` for streaming scans (AUD15-8-F1 round 2).

        A concurrent rewrite can garbage-collect a chunk the scan's page still
        references; rather than return the column as None (or a record stub)
        this raises ``ScanConcurrentModificationError`` so the caller retries.
        """
        toast_map = record.get(self._TOAST_MARKER)
        if toast_map is None:
            return record
        store = self._toast_store.get(table_name, {})
        tids = [toast_map] if isinstance(toast_map, str) else list(toast_map.values())
        if any(t not in store for t in tids):
            raise ScanConcurrentModificationError(
                f"TOAST value of a row in table '{table_name}' was removed by a "
                f"concurrent rewrite during the scan; retry the scan")
        return self._toast_resolve(table_name, record)

    # --- TOAST persistence: append-only <t>.toastlog -------------------
    # Records: ['put', tid, <_dumps_row(value)>] and ['del', tid]. Puts are
    # fsynced before the stub that references them reaches the .dat file;
    # dels are written only after the new .dat is durable, so a crash
    # leaves at most orphans, which GC on open drops.

    def _toast_log_path(self, table_name: str) -> Path:
        return self._table_file(table_name, '.toastlog')

    def _toast_log(self, table_name: str):
        f = self._toast_logs.get(table_name)
        if f is None:
            if not self._toast_log_path(table_name).exists():
                self._toast_new_log.add(table_name)
            f, recs, _ = _open_log_truncated(
                str(self._toast_log_path(table_name)),
                sync=self._sync_mode != 'none')
            self._toast_logs[table_name] = f
            self._toast_seq[table_name] = recs[-1][0] if recs else 0
        return f

    def _toast_close_log(self, table_name: str) -> None:
        f = self._toast_logs.pop(table_name, None)
        if f is not None:
            try:
                f.close()
            except OSError:
                pass
        self._toast_seq.pop(table_name, None)
        self._toast_garbage.pop(table_name, None)

    def _toast_append(self, table_name: str, objs: List[Any]) -> None:
        """Append records with one write and one fsync."""
        if not objs:
            return
        f = self._toast_log(table_name)
        seq = self._toast_seq[table_name]
        recs = []
        for o in objs:
            seq += 1
            recs.append((seq, o))
        _append_records(f, recs, sync=False)
        self._toast_seq[table_name] = seq
        self._sync_file(f)
        if table_name in self._toast_new_log:   # new file: make its name durable
            self._toast_new_log.discard(table_name)
            self._sync_dir(self._data_dir)

    def _toast_take_id(self, table_name: str, key: Any, value: Any) -> str:
        """Return a tid holding ``value``: reused during a rewrite, else new."""
        enc = _dumps_row(value)
        tid = None
        if self._toast_reuse is not None:
            tid = self._toast_reuse.get((key, enc))
        if tid is None:
            tid = self._toast_alloc_id()
            self._toast_store.setdefault(table_name, {})[tid] = value
            if self._toast_pending is None:
                self._toast_pending = []
            self._toast_pending.append(['put', tid, enc])
        if self._toast_used is not None:
            self._toast_used.add(tid)
        return tid

    def _toast_flush(self, table_name: str, end_batch: bool = False) -> None:
        """Write pending puts (one fsync). Inside a rewrite, defer to the end."""
        if self._toast_used is not None and not end_batch:
            return
        pending, self._toast_pending = self._toast_pending, None
        if pending:
            self._toast_append(table_name, pending)

    def _toast_begin_rewrite(self, table_name: str, records) -> None:
        # (key, encoded value) -> old tid; key is the column for per-field
        # entries and None for whole-record overflow entries.
        store = self._toast_store.get(table_name, {})
        reuse: Dict[Tuple[Any, str], str] = {}
        path = self._tables[table_name]['table_path']
        if store and path.exists() and path.stat().st_size:
            for r in self._read_binary(table_name):
                m = r.get(self._TOAST_MARKER)
                items = ([(None, m)] if isinstance(m, str) else
                         list(m.items()) if isinstance(m, dict) else [])
                for k, tid in items:
                    if tid in store:
                        reuse.setdefault((k, _dumps_row(store[tid])), tid)
        self._toast_reuse = reuse
        self._toast_used = set()
        # stubs passed through unresolved (vacuum) keep their tids
        for r in records:
            self._toast_used.update(self._toast_refs(r))

    def _toast_refs(self, record: Dict[str, Any]) -> List[str]:
        m = record.get(self._TOAST_MARKER) if isinstance(record, dict) else None
        if isinstance(m, str):
            return [m]
        if isinstance(m, dict):
            return [t for t in m.values() if isinstance(t, str)]
        return []

    def _toast_set(self, table_name: str, toast_id: str,
                   value: Any) -> None:
        """Store a value in the TOAST store (durable)."""
        self._toast_store.setdefault(table_name, {})[toast_id] = value
        self._toast_append(table_name, [['put', toast_id, _dumps_row(value)]])

    def _toast_get(self, table_name: str,
                   toast_id: str) -> Optional[Any]:
        """Retrieve a value from the TOAST store."""
        return self._toast_store.get(table_name, {}).get(toast_id)

    def _toast_remove(self, table_name: str, toast_id: str) -> None:
        """Remove a toast entry."""
        self._toast_delete_many(table_name, [toast_id])

    def _toast_delete_many(self, table_name: str, tids) -> None:
        store = self._toast_store.get(table_name, {})
        dels = []
        for t in tids:
            if t in store:
                del store[t]
                dels.append(['del', t])
        if dels:
            self._toast_append(table_name, dels)
            self._toast_garbage[table_name] = (
                self._toast_garbage.get(table_name, 0) + 2 * len(dels))
            if self._toast_garbage[table_name] > len(store):
                self._toast_compact(table_name)

    def _save_toast(self, table_name: str) -> None:
        """Compatibility: make every live entry durable (compacts the log)."""
        self._toast_compact(table_name)

    def _toast_compact(self, table_name: str) -> None:
        """Atomically rewrite the log with only live puts."""
        store = self._toast_store.get(table_name)
        path = self._toast_log_path(table_name)
        if store is None and not path.exists():
            return
        self._toast_close_log(table_name)
        data = b''.join(
            _encode_record(i, ['put', tid, _dumps_row(v)])
            for i, (tid, v) in enumerate((store or {}).items(), 1))
        _atomic_write_bytes(str(path), data, sync=self._sync_mode != 'none')
        self._toast_garbage[table_name] = 0

    def _read_legacy_toast(self, legacy: Path) -> Optional[Dict[str, Any]]:
        """Parse a legacy JSON .toast; None if unparseable."""
        try:
            with open(legacy, 'r') as f:
                d = _loads_row(f.read())
        except (ValueError, IOError, OSError, UnicodeDecodeError):
            return None
        return d if isinstance(d, dict) else None

    def _quarantine_legacy_toast(self, table_name: str, legacy: Path) -> None:
        """Never delete an unparseable legacy file: rename it aside."""
        dst = legacy.with_name(legacy.name + '.corrupt')
        os.replace(str(legacy), str(dst))
        self._sync_dir(self._data_dir)
        _logger.warning("TOAST %s: unparseable legacy .toast quarantined "
                        "as %s", table_name, dst)

    def _load_toast(self, table_name: str) -> None:
        """Load the TOAST store (log, durably merging a legacy JSON .toast).

        Nothing is deleted here: legacy cleanup and orphan GC run in
        ``finalize_toast_after_recovery`` once WAL replay (and, under the
        engine, txn-journal recovery) has produced the final row set.
        """
        log_path = self._toast_log_path(table_name)
        legacy = self._table_file(table_name, '.toast')
        store: Dict[str, Any] = {}
        garbage = 0
        had_log = log_path.exists()
        if had_log:
            f, recs, _ = _open_log_truncated(
                str(log_path), sync=self._sync_mode != 'none')
            self._toast_logs[table_name] = f
            self._toast_seq[table_name] = recs[-1][0] if recs else 0
            for _seq, o in recs:
                if o[0] == 'put':
                    if o[1] in store:
                        garbage += 1
                    store[o[1]] = _loads_row(o[2])
                elif o[0] == 'del':
                    if store.pop(o[1], None) is not None:
                        garbage += 2
                    else:
                        garbage += 1
        self._toast_store[table_name] = store
        if legacy.exists():
            old = self._read_legacy_toast(legacy)
            if old is None:
                self._quarantine_legacy_toast(table_name, legacy)
            else:
                # Durably merge every legacy entry the log lacks (log wins);
                # unreferenced ones are GC'd at finalize.
                puts = [['put', t, _dumps_row(v)] for t, v in old.items()
                        if t not in store]
                for t, v in old.items():
                    store.setdefault(t, v)
                if not had_log:
                    self._toast_compact(table_name)   # write + fsync the log
                elif puts:
                    self._toast_append(table_name, puts)
                    _logger.warning(
                        "TOAST %s: merged %d entries from stale legacy "
                        ".toast into .toastlog", table_name, len(puts))
                self._toast_legacy_pending.add(table_name)
        # INVARIANT (TOAST-TID-REUSE, 2026-11-15): the counter is rebuilt from
        # the highest *live* tid, so tids GC'd before a restart are reissued.
        # That is safe only because TOAST stubs never leave the table's .dat
        # (journal/WAL/overlay/backup hold resolved values). A new holder that
        # persists stubs must first add a durable high-water mark here.
        for tid in store:
            if tid.startswith('toast_'):
                try:
                    self._toast_counter = max(self._toast_counter,
                                              int(tid.split('_', 1)[1]))
                except (ValueError, IndexError):
                    pass
        self._toast_garbage[table_name] = garbage

    def _journal_toast_refs(self) -> Set[str]:
        """Tids mentioned anywhere in txn_undo.jsonl (conservative)."""
        try:
            data = (self._data_dir / 'txn_undo.jsonl').read_bytes()
        except OSError:
            return set()
        return {m.decode() for m in re.findall(rb'toast_[0-9]+', data)}

    def finalize_toast_after_recovery(self) -> None:
        """Remove stale legacy .toast files and GC orphan TOAST entries.

        Call only after WAL replay and txn-journal recovery: refs come from
        the recovered table files plus txn_undo.jsonl. Idempotent.
        """
        self._toast_finalize_deferred = False
        jrefs = self._journal_toast_refs()
        for table_name in list(self._toast_store):
            if (table_name not in self._tables
                    or table_name in self._load_errors):
                continue          # AUD8-9-OPEN: never GC a quarantined table
            store = self._toast_store[table_name]
            path = self._tables[table_name]['table_path']
            if path.exists() and path.stat().st_size:
                try:
                    raw = (self._read_binary(table_name)
                           if self._use_binary_pages
                           else self._read_json(table_name))
                except PageCorruptionError:
                    self._quarantine(table_name)
                    continue
            else:
                raw = []
            row_refs: Set[str] = set()
            for r in raw:
                row_refs.update(self._toast_refs(r))
            legacy = self._table_file(table_name, '.toast')
            if table_name in self._toast_legacy_pending:
                missing = row_refs - set(store)
                if missing:
                    _logger.warning(
                        "TOAST %s: %d referenced entries unresolved; keeping "
                        "%s", table_name, len(missing), legacy)
                else:
                    self._toast_legacy_pending.discard(table_name)
                    if legacy.exists():
                        legacy.unlink()
                        self._sync_dir(self._data_dir)
            refs = row_refs | jrefs
            dead = [t for t in store if t not in refs]
            if dead:
                self._toast_delete_many(table_name, dead)

    def _load_all_toast(self) -> None:
        """Load TOAST stores for all loaded tables."""
        for table_name in self._tables:
            if (self._toast_log_path(table_name).exists()
                    or (self._table_file(table_name, '.toast')).exists()):
                self._load_toast(table_name)

    # ==================================================================
    # Checkpoint
    # ==================================================================

    def sync_all(self) -> None:
        """fsync every table/metadata/WAL file and their directories."""
        if self._sync_mode == 'none':
            return
        defer, self._sync_defer = self._sync_defer, 0
        try:
            self._sync_all_inner()
        finally:
            self._sync_defer = defer

    def _sync_all_inner(self) -> None:
        for info in self._tables.values():
            for key in ('table_path', 'metadata_path'):
                if info.get(key) is not None:
                    self._sync_path(info[key])
        self._sync_path(self._wal_dir / "wal.log")
        self._sync_dir(self._wal_dir)
        self._sync_dir(self._data_dir)

    def checkpoint(self) -> Dict[str, int]:
        """Force all dirty data to disk.

        Flushes buffer pool dirty pages and truncates WAL.

        Returns:
            Dict with 'pages_flushed' and 'wal_truncated' status.
        """
        pages_flushed = 0
        if self._page_cache is not None:
            pages_flushed = self._page_cache.flush_all(
                self._flush_page_to_disk)

        # Data must be durable before the WAL that could rebuild it is dropped.
        self.sync_all()
        self.checkpoint_wal()

        return {'pages_flushed': pages_flushed, 'wal_truncated': True}

    def checkpoint_wal(self) -> None:
        """Checkpoint WAL by truncating the log file.

        AUD8-9-JSON-F1: ``durable_size`` is read (``_note_durable_size``)
        after ``sync_all()`` with no gap a writer could use: this method is
        ``_locked`` (``_io_lock``, an RLock held for the whole call), and
        every data-file append (``insert``, ``insert_batch``, ``update``,
        ``delete``, ``eq_update``/``eq_delete`` overlays, ``rid_*``,
        ``compact``, ``clear_table``) is ``_locked`` too, so the size read
        is exactly the size that was fsynced (``test_aud8_9_json``
        ``test_checkpoint_size_capture_is_locked``).
        """
        self._check_poison()             # TS-1-F3-F2 r3: never truncate
        wal_file = self._wal_dir / "wal.log"
        if wal_file.exists():
            self.sync_all()              # never drop WAL ahead of the data
            # Persist watermarks + LSN high-water durably before truncating,
            # so LSNs stay monotonic and replay gating survives the truncate.
            for t in self._tables:
                if t in self._load_errors:
                    continue      # AUD8-9-OPEN: leave its hints untouched
                self._tables[t]['metadata']['applied_lsn'] = max(
                    self._applied_lsn.get(t, 0),
                    int(self._tables[t]['metadata'].get('applied_lsn', 0) or 0))
                self._note_durable_size(t)
                self._save_metadata(t, durable=self._sync_mode != 'none')
            self._atomic_write_text(self._hwm_path(), str(self._next_lsn - 1),
                                    durable=self._sync_mode != 'none')
            self._preserve_legacy_wal(wal_file)
            if self._load_errors:
                # AUD8-9-OPEN: keep every entry of a quarantined table (in
                # order) so a later repair can replay it; drop the rest.
                kept = []
                with open(wal_file, 'r') as f:
                    for line in f:
                        try:
                            e = _loads_row(line.strip())
                        except (ValueError, TypeError):
                            continue
                        if (isinstance(e, dict)
                                and e.get('table') in self._load_errors):
                            kept.append(line.rstrip('\n') + '\n')
                self._atomic_write_text(wal_file, ''.join(kept),
                                        durable=self._sync_mode != 'none')
                return
            with open(wal_file, 'w') as f:
                f.write('')
                self._sync_file(f)

    def _preserve_legacy_wal(self, wal_file: Path) -> None:
        """UPG-DUP-ROW: copy lsn-less (legacy) WAL lines to the sidecar.

        Called before ``checkpoint_wal`` truncates ``wal.log``. The sidecar
        ``wal/legacy_wal.log`` is never auto-replayed; lines already in it
        (as one block) are not appended twice. The log is scanned only while it may still
        hold legacy lines (``_wal_has_legacy`` unknown or True): new code
        always writes an lsn, so after one truncate there are none.
        """
        if getattr(self, '_wal_has_legacy', None) is False:
            return
        legacy: List[str] = []
        with open(wal_file, 'r') as f:
            for line in f:
                raw = line.strip()
                if not raw:
                    continue
                try:
                    e = _loads_row(raw)
                except (ValueError, TypeError):
                    continue
                if isinstance(e, dict) and e.get('lsn') is None:
                    legacy.append(raw)
        if legacy:
            side = self._wal_dir / "legacy_wal.log"
            have: List[str] = []
            if side.exists():
                with open(side, 'r') as f:
                    have = [ln.rstrip('\n') for ln in f if ln.strip()]
            # Compare as a block, never per line: identical lines (keyless
            # tables) are distinct writes and must all be kept.
            add = [] if have[-len(legacy):] == legacy else legacy
            if add:
                # Always durable: these lines may be the only copy of a write.
                self._atomic_write_text(
                    side, ''.join(ln + '\n' for ln in have + add), durable=True)
        self._wal_has_legacy = False

    def _flush_page_to_disk(self, table_name: str, page_id: int,
                            data: bytes) -> None:
        """Write a buffer pool page back to its data file."""
        self._check_poison()                 # TS-1-F3-F3: no write on a poisoned store
        if table_name not in self._tables:
            return
        # TS-1-F4: the page bytes are already what readers (and the point
        # index) see, so writing them back keeps a current index current.
        c = self._eq_current(table_name)
        self._eq_bump(table_name)
        table_path = self._tables[table_name]['table_path']
        page_dir = self._page_directory.get(table_name, {})
        offset = page_dir.get(page_id, page_id * self.PAGE_SIZE)

        with open(table_path, 'r+b') as f:
            f.seek(offset)
            f.write(data)
            self._sync_file(f)
        if c is not None:
            c['ver'] = self._eq_mut.get(table_name, 0)
            c['stat'] = self._eq_stat(table_name)

    # ==================================================================
    # Background writer
    # ==================================================================

    def _start_background_writer(self) -> None:
        """Start the background writer thread."""
        if self._bg_writer_running:
            return
        self._bg_writer_running = True
        self._bg_writer_thread = threading.Thread(
            target=self._bg_writer_loop,
            daemon=True,
            name='bg-writer',
        )
        self._bg_writer_thread.start()

    def _stop_background_writer(self) -> None:
        """Stop the background writer thread."""
        self._bg_writer_running = False
        if self._bg_writer_thread is not None:
            self._bg_writer_thread.join(timeout=5.0)
            self._bg_writer_thread = None

    def _bg_writer_loop(self) -> None:
        """Background writer main loop: periodically flush dirty pages."""
        while self._bg_writer_running:
            time.sleep(self._bg_writer_interval)
            if self.__dict__.get('_store_poison') is not None:
                continue                 # TS-1-F3-F3: poisoned, write nothing
            if self._page_cache is not None and self._bg_writer_running:
                try:
                    with self._io_lock:
                        self._page_cache.flush_all(self._flush_page_to_disk)
                except Exception:
                    pass  # Don't crash the background thread

    def get_background_writer_stats(self) -> Dict[str, Any]:
        """Get background writer status."""
        return {
            'running': self._bg_writer_running,
            'interval': self._bg_writer_interval,
        }

    # ==================================================================
    # Catalog & metadata
    # ==================================================================

    def _load_catalog(self) -> None:
        """Load existing tables from metadata files."""
        if not self._data_dir.exists():
            return

        for meta_file in self._data_dir.glob("*.meta"):
            with open(meta_file, 'r') as f:
                metadata = json.load(f)
            stem = meta_file.stem
            # New metas carry the real name; marked-but-nameless stems were
            # encoded; legacy metas (pre-AUD8-6) used the raw name verbatim.
            if metadata.get('table_name'):
                table_name = metadata['table_name']
            elif metadata.get('name_encoding') == 1:
                table_name = path_safety.decode_name(stem)
            else:
                table_name = stem

            _safe_types = _safe_eval.SAFE_TYPES
            schema = {}
            for field_name, type_name in metadata['schema'].items():
                resolved = _safe_types.get(type_name)
                if resolved is None:
                    raise ValueError(
                        f"Unknown type '{type_name}' for field "
                        f"'{field_name}'. Allowed: {', '.join(_safe_types)}"
                    )
                schema[field_name] = resolved

            self._tables[table_name] = {
                'schema': schema,
                'metadata': metadata,
                'table_path': meta_file.with_suffix('.dat'),
                'metadata_path': meta_file,
                'file_stem': stem,
            }

            if self._use_binary_pages:
                self._build_page_directory(table_name)

    def _save_metadata(self, table_name: str, durable: Optional[bool] = None) -> None:
        """Save table metadata to disk (atomically).

        Durable by default in binary-page mode, where `page_count` decides the
        offset of the next page (a stale value would overwrite live data). In
        JSON mode metadata only holds stats (`row_count`), so per-insert saves
        skip fsync; the record itself is durable via the data file + WAL.
        """
        self._check_poison()             # TS-1-F3-F2 r3: never persist hints
        if durable is None:
            durable = self._use_binary_pages
        metadata_path = self._tables[table_name]['metadata_path']
        self._atomic_write_text(
            metadata_path,
            json.dumps(self._tables[table_name]['metadata'], indent=2),
            durable=durable)

    def _table_file(self, table_name: str, suffix: str) -> Path:
        """Path of a per-table file, confined to ``data_dir`` (AUD8-6).

        Plain names (``[A-Za-z0-9_.-]``) keep their legacy ``<name><suffix>``
        spelling; anything else is percent-encoded by ``path_safety``. A
        loaded/created table uses its actual on-disk stem, so legacy raw
        names keep reaching their .dat/.toast/.toastlog files.

        Raises:
            ValueError: if the name is empty or would escape ``data_dir``.
        """
        info = self._tables.get(table_name)
        if info is not None and info.get('file_stem'):
            return self._data_dir / (info['file_stem'] + suffix)
        return Path(path_safety.safe_join(str(self._data_dir), table_name,
                                          suffix))

    def _require_table(self, table_name: str) -> None:
        """Check the table exists and is not quarantined (AUD8-9-OPEN).

        Raises:
            KeyError: unknown table.
            PageCorruptionError: the table failed page verification on open.
        """
        if table_name not in self._tables:
            raise KeyError(f"Unknown table: {table_name}")
        if table_name in self._load_errors:
            raise PageCorruptionError(
                f"Table {table_name!r} is quarantined: "
                f"{self._load_errors[table_name]}")

    _QUARANTINE_MSG = ("a data page failed checksum verification on open; "
                       "reads and writes are refused, WAL entries are kept "
                       "(AUD8-9-OPEN)")

    def _quarantine(self, table_name: str) -> None:
        """Mark a table unusable after an open-time PageCorruptionError."""
        _logger.error("table %r quarantined: %s", table_name,
                      self._QUARANTINE_MSG)
        self._load_errors[table_name] = self._QUARANTINE_MSG
        self._eq_bump(table_name)
        self._eq_cache.pop(table_name, None)
        if self._page_cache is not None:
            self._page_cache.invalidate_table(table_name)

    @property
    def load_errors(self) -> 'MappingProxyType[str, str]':
        """Read-only view: quarantined table -> fixed error message."""
        return MappingProxyType(self._load_errors)

    # ==================================================================
    # Statistics
    # ==================================================================

    def get_stats(self, table_name: str) -> Dict[str, Any]:
        """Get table statistics."""
        self._require_table(table_name)
        metadata = self._tables[table_name]['metadata']
        table_path = self._tables[table_name]['table_path']

        file_size = table_path.stat().st_size if table_path.exists() else 0

        stats = {
            'row_count': metadata['row_count'],
            'file_size_bytes': file_size,
            'file_size_kb': file_size / 1024,
        }

        if self._enable_mvcc:
            stats['dead_tuples'] = self._dead_tuple_count.get(table_name, 0)

        return stats

    def get_buffer_pool_stats(self) -> Optional[Dict[str, Any]]:
        """Get buffer pool statistics. Returns None if pool disabled."""
        if self._page_cache is None:
            return None
        return self._page_cache.get_stats()

    def compact(self, table_name: str) -> None:
        """Compact table by rewriting all records."""
        self._require_table(table_name)
        records = self._rows_with_rid(table_name)
        self._rewrite_table(table_name, records)

    def list_tables(self) -> List[str]:
        """List all tables."""
        return list(self._tables.keys())

    def get_schema(self, table_name: str) -> Optional[Dict[str, type]]:
        """Get schema for a table."""
        if table_name in self._tables:
            return self._tables[table_name]['schema']
        return None

    # ==================================================================
    # Shutdown
    # ==================================================================

    # ==================================================================
    # Priority 3: Extended Storage Interface
    # ==================================================================

    def get_table_stats(self, table_name: str) -> Dict[str, Any]:
        """Return statistics for the query planner."""
        self._require_table(table_name)
        metadata = self._tables[table_name]['metadata']
        table_path = self._tables[table_name]['table_path']
        file_size = table_path.stat().st_size if table_path.exists() else 0
        row_count = metadata['row_count']
        page_count = metadata.get('page_count', 0)
        avg_row_size = file_size / row_count if row_count else 0
        schema = self._tables[table_name]['schema']
        return {
            'row_count': row_count,
            'avg_row_size': round(avg_row_size, 2),
            'page_count': page_count,
            'total_size_bytes': file_size,
            'schema': dict(schema),
        }

    def insert_batch(self, table_name: str,
                     records: List[Dict[str, Any]]) -> int:
        """Bulk-insert multiple records efficiently."""
        self._require_table(table_name)
        for r in records:                    # AUD8-8-FB: all-or-nothing size check
            self._reject_reserved(r)
            self._check_size(r)
        self._begin_deferred_sync()          # one fsync per file, not per row
        try:
            if (self._use_binary_pages or not self._wal_enabled
                    or len(records) < 2):
                for r in records:
                    self.insert(table_name, r)
            else:
                self._insert_batch_json(table_name, records)
        finally:
            self._end_deferred_sync()
        return len(records)

    def _insert_batch_json(self, table_name: str,
                           records: List[Dict[str, Any]]) -> None:
        """PERF-FILE-BULK: JSON-mode bulk append (sizes already checked).

        Same on-disk result as N ``insert()`` calls: rids are taken in row
        order (so pre-journalled G1-ATOM rids match), all WAL lines go out in
        one write BEFORE any data frame, then all CRC frames in one .dat
        append, then one metadata save. A torn tail of either write is cut /
        replayed exactly as a crash between per-row inserts would be.
        """
        self._check_poison()
        rows: List[Dict[str, Any]] = []
        lines: List[str] = []
        lsn0 = self._next_lsn
        for i, r in enumerate(records):
            if self._enable_mvcc:
                r = dict(r)
                r['__xmin__'] = self._current_txn_id
                r['__xmax__'] = 0
            rid = rid_mod.take(table_name)
            entry = {'lsn': lsn0 + i, 'operation': 'INSERT',
                     'table': table_name, 'data': self._strip_mvcc(r),
                     'rid': rid}
            lines.append(_dumps_row(entry) + '\n')   # raises before any write
            row = dict(r)
            row[_RID] = rid
            row['__lsn__'] = lsn0 + i
            rows.append(row)
        crc = self._ensure_frame_format(table_name)
        bufs = [self._frame(_dumps_row(row).encode('utf-8'), crc)
                for row in rows]
        last = lsn0 + len(rows) - 1
        # WAL first: one open, one write.
        self._next_lsn = last + 1
        with open(self._wal_dir / "wal.log", 'a') as f:
            f.write(''.join(lines))
            self._sync_file(f)
            wal_size = f.tell()
        if (self._wal_max_bytes and self._sync_mode != 'none'
                and wal_size > self._wal_max_bytes):
            self._wal_checkpoint_pending = True    # we are inside a batch
        self._note_applied(table_name, last)
        # Data: one .dat open.
        eq_before = self._eq_mut.get(table_name, 0)
        self._eq_bump(table_name)
        with open(self._tables[table_name]['table_path'], 'ab') as f:
            f.write(b''.join(bufs))
            self._sync_file(f)
        for row in rows:
            self._eq_note_insert(table_name, eq_before, row)
            eq_before = self._eq_mut.get(table_name, 0)
        self._tables[table_name]['metadata']['row_count'] += len(rows)
        self._save_metadata(table_name)

    #: frames (JSON mode) / pages (binary mode) read per begin_scan batch
    _SCAN_BATCH_FRAMES = 1024
    _SCAN_BATCH_PAGES = 16

    def begin_scan(self, table_name: str,
                   columns=None, predicate=None) -> ScanCursor:
        """Begin a streaming scan over a table (AUD15-8-F1).

        Rows are pulled from the data file in bounded batches; ``_io_lock``
        is held for each batch only, never between batches. Rows are copies
        with hidden fields (rid, ``__lsn__``, MVCC, TOAST) stripped, the same
        as :meth:`read`.

        Semantics: the data file is opened when the scan begins and only the
        bytes present then are read. A rewrite (update/delete/vacuum) replaces
        the file with ``os.replace``, so the open handle keeps reading the file
        as of the scan start. JSON-frame mode is therefore a snapshot as of
        ``begin_scan``. Binary-page mode is weakly consistent: an insert that
        lands in a page not yet read may be seen, and a TOASTed value whose
        chunk was garbage-collected by a concurrent rewrite raises
        ``ScanConcurrentModificationError`` (never None); each stored row is returned at most once. Dropping (or
        dropping and re-creating) the table mid-scan raises ``KeyError``.
        """
        self._require_table(table_name)
        from services.data_plane.core.storage.interface import BatchedScanCursor
        tbl = self._tables[table_name]
        table_path = tbl['table_path']
        try:
            f = open(table_path, 'rb')
        except FileNotFoundError:
            return BatchedScanCursor(lambda: None, columns, predicate)
        end = os.fstat(f.fileno()).st_size
        state = {'pos': 0, 'page_id': 0, 'first': True,
                 'mode': 'binary' if self._use_binary_pages else 'json',
                 'table': table_name, 'crc_from': self._crc_from(table_name)}
        if state['mode'] == 'json' and self._ovl_count.get(table_name, 1):
            # TS-1-F3: overlay frames supersede earlier frames, so a
            # streaming pass cannot emit rows early; serve a snapshot taken
            # now (same snapshot-at-begin semantics as the file handle).
            f.close()
            snap = [self._strip_mvcc(r) for r in self._read_visible(table_name)]
            it = {'i': 0}

            def fetch_snap() -> Optional[List[Dict[str, Any]]]:
                i = it['i']
                if i >= len(snap):
                    return None
                it['i'] = i + self._SCAN_BATCH_FRAMES
                return snap[i:i + self._SCAN_BATCH_FRAMES]
            return BatchedScanCursor(fetch_snap, columns, predicate)
        if self._use_binary_pages and end:
            head = f.read(self._PAGE_HEADER_SIZE)
            f.seek(0)
            if (len(head) < self._PAGE_HEADER_SIZE or struct.unpack(
                    self._PAGE_HEADER_FMT, head)[0] != self._PAGE_MAGIC):
                state['mode'] = 'json'   # legacy JSON file in binary mode
            elif end >= self.PAGE_SIZE:
                # Round 2 end bound: inserts only append into the last page
                # (in place) or new pages past ``end``; cap the last page at
                # its record count now so rows inserted mid-scan are unseen.
                with self._io_lock:
                    last = (end // self.PAGE_SIZE - 1) * self.PAGE_SIZE
                    f.seek(last)
                    lh = f.read(self._PAGE_HEADER_SIZE)
                    f.seek(0)
                if len(lh) == self._PAGE_HEADER_SIZE:
                    lp = struct.unpack(self._PAGE_HEADER_FMT, lh)
                    if lp[0] == self._PAGE_MAGIC:
                        state['caps'] = {last: lp[3]}

        epoch = self.__dict__.get('_scan_epoch', 0)
        self.__dict__.setdefault('_scan_files', weakref.WeakSet()).add(f)

        def fetch() -> Optional[List[Dict[str, Any]]]:
            with self._io_lock:
                if self.__dict__.get('_scan_epoch', 0) != epoch:
                    if not f.closed:
                        f.close()
                    raise RuntimeError("storage was closed during the scan")
                if f.closed:
                    return None
                if self._tables.get(table_name) is not tbl:
                    raise KeyError(f"Table '{table_name}' was dropped during the scan")
                if state['pos'] >= end:
                    f.close()
                    return None
                if state['mode'] == 'json':
                    raw = self._scan_json_batch(f, state, end)
                else:
                    raw = self._scan_binary_batch(table_name, f, state, end)
                out = []
                for r in raw:
                    r = self._toast_resolve_strict(table_name, r)
                    if self._enable_mvcc and r.get('__xmax__', 0) != 0:
                        continue
                    out.append(self._strip_mvcc(r))
                return out

        return BatchedScanCursor(fetch, columns, predicate, on_close=f.close)

    def _scan_json_batch(self, f, state: Dict[str, Any],
                         end: int) -> List[Dict[str, Any]]:
        """Up to ``_SCAN_BATCH_FRAMES`` JSON frames from ``state['pos']``.

        No side effects on table state (the applied-LSN header frame is
        skipped, not recorded). Stops at ``end`` or a short frame.
        """
        out: List[Dict[str, Any]] = []
        f.seek(state['pos'])
        for _ in range(self._SCAN_BATCH_FRAMES):
            if state['pos'] + 4 > end:
                state['pos'] = end
                break
            size_data = f.read(4)
            raw = struct.unpack('I', size_data)[0]
            n = (raw & ~self._FRAME_CRC_BIT) + (
                4 if raw & self._FRAME_CRC_BIT else 0)
            if state['pos'] + 4 + n > end:
                state['pos'] = end
                break
            data = f.read(n)
            if len(data) < n:
                state['pos'] = end
                break
            data = self._check_frame(state['table'], state['pos'], raw, data,
                                     state.get('crc_from'))
            state['pos'] += 4 + n
            rec = _loads_row(data.decode('utf-8'))
            is_first, state['first'] = state['first'], False
            if is_first and len(rec) == 1 and '__applied_lsn__' in rec:
                continue
            out.append(rec)
        return out

    def _scan_binary_batch(self, table_name: str, f, state: Dict[str, Any],
                           end: int) -> List[Dict[str, Any]]:
        """Up to ``_SCAN_BATCH_PAGES`` pages from ``state['pos']``, parsed the
        same way as :meth:`_read_binary` (checksums verified), from disk (the
        buffer pool is write-through). No side effects on table state."""
        out: List[Dict[str, Any]] = []
        hs = self._PAGE_HEADER_SIZE
        for _ in range(self._SCAN_BATCH_PAGES):
            pos = state['pos']
            if pos >= end:
                break
            f.seek(pos)
            full_page = f.read(self.PAGE_SIZE)
            if len(full_page) < hs:
                state['pos'] = end
                break
            parsed = struct.unpack(self._PAGE_HEADER_FMT, full_page[:hs])
            magic, _ptype, flags, rec_count = parsed[:4]
            free_off, _pid, _nxt, compressed_size, checksum = parsed[4:]
            if magic != self._PAGE_MAGIC:
                # Same JSON fallback as _read_binary.
                state['mode'] = 'json'
                state['first'] = False
                out.extend(self._scan_json_batch(f, state, end))
                break
            if flags & self._FLAG_COMPRESSED and compressed_size > 0:
                region = full_page[hs:hs + compressed_size]
            else:
                region = full_page[hs:hs + (free_off - hs)]
            self._verify_page(table_name, state['page_id'], full_page,
                              flags, checksum, region)
            if flags & self._FLAG_COMPRESSED and compressed_size > 0:
                region = self._decompress_data(region)
            recs = self._read_page_records(region, rec_count)
            cap = state.get('caps', {}).get(pos)
            if cap is not None:
                recs = recs[:cap]
            if (state['page_id'] == 0 and recs and len(recs[0]) == 1
                    and '__applied_lsn__' in recs[0]):
                recs = recs[1:]
            out.extend(recs)
            state['pos'] = pos + self.PAGE_SIZE
            state['page_id'] += 1
        return out

    def create_snapshot(self, snapshot_id=None) -> StorageSnapshot:
        """Create a point-in-time snapshot of all tables."""
        import uuid as _uuid
        sid = snapshot_id or str(_uuid.uuid4())
        tables: Dict[str, List[Dict[str, Any]]] = {}
        for tname in self._tables:
            tables[tname] = self.read(tname)
        return StorageSnapshot(sid, tables)

    # ==================================================================
    # Shutdown
    # ==================================================================

    def close(self) -> None:
        """Graceful shutdown: stop background writer, flush, checkpoint."""
        self._stop_background_writer()  # before locking: it joins the writer thread
        with self._io_lock:
            # TS-1-F3-F2 r3: a poisoned store writes nothing more; reopen replays.
            if self.__dict__.get('_store_poison') is None:
                if self._page_cache is not None:
                    self._page_cache.flush_all(self._flush_page_to_disk)
                self.sync_all()
            for t in list(self._toast_logs):
                self._toast_close_log(t)
            # AUD15-8-F1 r3: open scan cursors raise on their next batch;
            # their file handles are closed now.
            self._scan_epoch = self.__dict__.get('_scan_epoch', 0) + 1
            for sf in list(self.__dict__.get('_scan_files', ())):
                try:
                    sf.close()
                except Exception:  # noqa: BLE001
                    pass

    def __del__(self) -> None:
        try:
            self._bg_writer_running = False
        except Exception:
            pass


def _locked(method: Callable) -> Callable:
    """Wrap a FileBackedStorageService method so it runs under ``_io_lock``."""
    import functools

    @functools.wraps(method)
    def wrapper(self, *args, **kwargs):
        with self._io_lock:
            return method(self, *args, **kwargs)
    return wrapper


for _name in ('create_table', 'insert', 'insert_batch', 'read', 'update', 'delete',
              'read_page', 'read_snapshot', 'mark_deleted', 'vacuum', 'scan_with_zone_maps',
              'scan_with_predicates', 'sync_all', 'checkpoint', 'checkpoint_wal', 'compact',
              'begin_scan', 'create_snapshot', 'drop_table', 'clear_table',
              'rid_backfill', 'rid_rows', 'rid_get', 'rid_remove', 'rid_put',
              'rid_put_many', 'eq_lookup', 'eq_update', 'eq_delete'):
    if _name in FileBackedStorageService.__dict__:
        setattr(FileBackedStorageService, _name, _locked(FileBackedStorageService.__dict__[_name]))


def _refuse_if_poisoned(method: Callable) -> Callable:
    """TS-1-F3-F2 r3: refuse a write-path method on a poisoned store."""
    import functools

    @functools.wraps(method)
    def wrapper(self, *args, **kwargs):
        self._check_poison()
        return method(self, *args, **kwargs)
    return wrapper


for _name in ('create_table', 'drop_table', 'insert', 'insert_batch', 'update',
              'delete', 'clear_table', 'rid_backfill', 'rid_remove', 'rid_put',
              'rid_put_many', 'eq_update', 'eq_delete', 'mark_deleted', 'vacuum',
              'compact', 'checkpoint', 'checkpoint_wal', 'begin_batch'):
    if _name in FileBackedStorageService.__dict__:
        setattr(FileBackedStorageService, _name,
                _refuse_if_poisoned(FileBackedStorageService.__dict__[_name]))
