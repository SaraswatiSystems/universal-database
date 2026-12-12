"""LSM Store Engine - Write-optimized Log-Structured Merge Tree with Bloom filters."""

import hashlib
import json
import logging
import math
import functools
import os
import re
import threading
import time
import zlib
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Set, Tuple
from collections import OrderedDict

_log = logging.getLogger(__name__)

# Quarantine size above which open() logs a warning (files are never deleted).
QUARANTINE_WARN_FILES = 100
DEFAULT_MAX_QUARANTINE_FILES = 1000
# LSM2-5: memtable byte trigger (approximate; sum of live WAL frame lengths).
DEFAULT_MEMTABLE_BYTES_LIMIT = 64 * 1024 * 1024
FORMAT_MARKER = "LSM_FORMAT"

from services.data_plane.core.storage.engines.column_store.durable_io import (
    FrameTooLargeError, encode_record, tag_value, untag_value, fsync_dir, open_log_truncated, truncate_log,
)
from services.data_plane.core.storage import size_caps


def _locked(method):
    """Run an LSMEngine method under the engine's re-entrant lock.

    A flush (memtable snapshot, SSTable append, memtable clear, WAL truncate)
    must be atomic with respect to put/delete, or a write landing in between
    ends up in neither SSTable nor memtable and its WAL record is deleted.
    """
    @functools.wraps(method)
    def wrapper(self, *args, **kwargs):
        with self._lock:
            return method(self, *args, **kwargs)
    return wrapper


class BloomFilter:
    """Probabilistic data structure for fast set membership testing.

    Uses multiple hash functions to map elements to a bit array.
    False positives are possible, but false negatives are not.

    Uses hashlib (md5, sha1) for hash generation via the formula:
        hash_i = (md5_hash + i * sha1_hash) % size
    """

    def __init__(self, expected_items: int = 1000, fp_rate: float = 0.01):
        """Initialize Bloom filter with optimal parameters.

        Args:
            expected_items: Expected number of items to be inserted.
            fp_rate: Desired false positive rate (0 < fp_rate < 1).
        """
        if expected_items <= 0:
            raise ValueError("expected_items must be positive")
        if not (0 < fp_rate < 1):
            raise ValueError("fp_rate must be between 0 and 1 (exclusive)")

        self._expected_items = expected_items
        self._target_fp_rate = fp_rate

        # Calculate optimal bit array size: m = -(n * ln(p)) / (ln(2)^2)
        self._size = max(1, int(math.ceil(
            -(expected_items * math.log(fp_rate)) / (math.log(2) ** 2)
        )))

        # Calculate optimal number of hash functions: k = (m/n) * ln(2)
        self._num_hashes = max(1, int(round(
            (self._size / expected_items) * math.log(2)
        )))

        # Bit array stored as bytearray
        self._bit_array = bytearray((self._size + 7) // 8)

        # Track number of items added
        self._items_added = 0

    def _get_hashes(self, key: str) -> List[int]:
        """Compute hash positions for a key using double hashing.

        Uses md5 and sha1 to generate multiple hash positions:
            hash_i = (md5_hash + i * sha1_hash) % size

        Args:
            key: The key to hash.

        Returns:
            List of bit positions in the bit array.
        """
        key_bytes = key.encode('utf-8')
        md5_hash = int(hashlib.md5(key_bytes).hexdigest(), 16)
        sha1_hash = int(hashlib.sha1(key_bytes).hexdigest(), 16)

        positions = []
        for i in range(self._num_hashes):
            position = (md5_hash + i * sha1_hash) % self._size
            positions.append(position)

        return positions

    def _set_bit(self, position: int) -> None:
        """Set a bit at the given position.

        Args:
            position: Bit position to set.
        """
        byte_index = position // 8
        bit_offset = position % 8
        self._bit_array[byte_index] |= (1 << bit_offset)

    def _get_bit(self, position: int) -> bool:
        """Check if a bit is set at the given position.

        Args:
            position: Bit position to check.

        Returns:
            True if the bit is set, False otherwise.
        """
        byte_index = position // 8
        bit_offset = position % 8
        return bool(self._bit_array[byte_index] & (1 << bit_offset))

    def add(self, key: str) -> None:
        """Add a key to the Bloom filter.

        Args:
            key: The key to add.
        """
        for position in self._get_hashes(key):
            self._set_bit(position)
        self._items_added += 1

    def might_contain(self, key: str) -> bool:
        """Check if a key might be in the set.

        Returns True if the key is possibly in the set (may be a false positive).
        Returns False if the key is definitely not in the set.

        Args:
            key: The key to check.

        Returns:
            True if the key might be present, False if definitely absent.
        """
        for position in self._get_hashes(key):
            if not self._get_bit(position):
                return False
        return True

    def false_positive_rate(self) -> float:
        """Estimate the current false positive rate based on items added.

        Uses the formula: (1 - e^(-k*n/m))^k
        where k = num_hashes, n = items_added, m = size.

        Returns:
            Estimated false positive rate.
        """
        if self._items_added == 0:
            return 0.0

        exponent = -self._num_hashes * self._items_added / self._size
        return (1.0 - math.exp(exponent)) ** self._num_hashes

    def get_stats(self) -> Dict[str, Any]:
        """Get Bloom filter statistics.

        Returns:
            Dict with filter parameters and usage statistics.
        """
        bits_set = sum(
            bin(byte).count('1') for byte in self._bit_array
        )
        fill_ratio = bits_set / self._size if self._size > 0 else 0.0

        return {
            'size_bits': self._size,
            'size_bytes': len(self._bit_array),
            'num_hashes': self._num_hashes,
            'items_added': self._items_added,
            'expected_items': self._expected_items,
            'target_fp_rate': self._target_fp_rate,
            'estimated_fp_rate': self.false_positive_rate(),
            'bits_set': bits_set,
            'fill_ratio': fill_ratio,
        }


class SSTable:
    """Sorted String Table - immutable on-disk storage segment.

    Each SSTable holds sorted key-value pairs flushed from the memtable,
    along with a Bloom filter for fast negative lookups. Includes fence
    pointers (min/max key) for range-based skipping.
    """

    def __init__(self, data: Dict[str, Any], level: int = 0,
                 bloom_fp_rate: float = 0.01):
        """Initialize an SSTable from a dict of key-value pairs.

        Args:
            data: Dict of key-value pairs to store (will be sorted).
            level: Compaction level of this SSTable.
            bloom_fp_rate: False positive rate for the Bloom filter.
        """
        self._level = level
        self._created_at = time.time()
        self._file: Optional[str] = None   # on-disk name once persisted

        # Store data sorted by key
        self._data = OrderedDict(sorted(data.items()))

        # Fence pointers: min/max key for range-based skipping
        keys = list(self._data.keys())
        self._min_key = keys[0] if keys else None
        self._max_key = keys[-1] if keys else None

        # Build Bloom filter for this SSTable with configurable FP rate
        # Lower levels (more recent) get tighter FP rates since they're
        # checked first and more frequently
        adjusted_fp_rate = bloom_fp_rate * (0.5 ** max(0, 2 - level))
        adjusted_fp_rate = max(adjusted_fp_rate, 0.001)
        expected = max(len(data), 1)
        self._bloom_filter = BloomFilter(
            expected_items=expected,
            fp_rate=adjusted_fp_rate
        )
        for key in self._data:
            self._bloom_filter.add(key)

        self._stats = {
            'bloom_checks': 0,
            'bloom_hits': 0,
            'bloom_true_negatives': 0,
            'bloom_false_positives': 0,
        }

    def key_in_range(self, key: str) -> bool:
        """Check if a key falls within this SSTable's key range.

        Uses fence pointers (min/max key) for O(1) range check.
        """
        if self._min_key is None or self._max_key is None:
            return False
        return self._min_key <= key <= self._max_key

    def get(self, key: str) -> Optional[Any]:
        """Look up a key in this SSTable.

        Uses fence pointers and Bloom filter to skip SSTables that
        cannot contain the key.

        Args:
            key: The key to look up.

        Returns:
            The value if found, None otherwise.
        """
        # Fence pointer check: skip if key is outside range
        self._stats['bloom_checks'] += 1
        if not self.key_in_range(key):
            self._stats['bloom_true_negatives'] += 1
            return None

        # Check bloom filter
        if not self._bloom_filter.might_contain(key):
            self._stats['bloom_true_negatives'] += 1
            return None

        # Bloom says maybe -- check actual data
        self._stats['bloom_hits'] += 1
        value = self._data.get(key)

        if value is None and key not in self._data:
            self._stats['bloom_false_positives'] += 1

        return value

    def contains(self, key: str) -> bool:
        """Check if a key exists in this SSTable.

        Args:
            key: The key to check.

        Returns:
            True if the key exists, False otherwise.
        """
        if not self._bloom_filter.might_contain(key):
            return False
        return key in self._data

    def scan(self, start_key: Optional[str] = None,
             end_key: Optional[str] = None) -> List[Tuple[str, Any]]:
        """Scan a range of keys.

        Args:
            start_key: Start of range (inclusive, None for beginning).
            end_key: End of range (exclusive, None for end).

        Returns:
            List of (key, value) tuples in sorted order.
        """
        results = []
        for key, value in self._data.items():
            if start_key is not None and key < start_key:
                continue
            if end_key is not None and key >= end_key:
                break
            results.append((key, value))
        return results

    @property
    def level(self) -> int:
        """Get the compaction level."""
        return self._level

    @property
    def size(self) -> int:
        """Get the number of entries."""
        return len(self._data)

    @property
    def keys(self) -> List[str]:
        """Get all keys in sorted order."""
        return list(self._data.keys())

    def get_stats(self) -> Dict[str, Any]:
        """Get SSTable statistics including bloom filter stats.

        Returns:
            Dict with SSTable and Bloom filter statistics.
        """
        return {
            'level': self._level,
            'entries': len(self._data),
            'created_at': self._created_at,
            'bloom_filter': self._bloom_filter.get_stats(),
            **self._stats,
        }

    def save_to_file(self, file_path: str,
                     sync_fd: Optional[Callable[[int], None]] = None) -> None:
        """Persist this SSTable atomically in the v2 JSON-lines format (AUD8-4).

        Layout: a header line ``{"sst":2}``, one data line per entry
        (``{"k": key, "v": value}``; tombstones ``{"k": key, "v": null,
        "_t": true}``), then a footer ``{"_end":N,"crc":C}`` where ``N`` is
        the entry count and ``C`` the CRC32 of every byte before the footer.
        The bytes go to ``<file_path>.tmp``, which is fsynced through
        ``sync_fd`` (when given) and then ``os.replace``d onto ``file_path``.
        The caller fsyncs the directory before publishing the name.

        Args:
            file_path: Final path of the SSTable file.
            sync_fd: fsync helper applied to the tmp file's descriptor
                (None skips the fsync, e.g. ``sync_mode='none'``).
        """
        parts = [b'{"sst":2}\n']
        for key, value in self._data.items():
            if value is LSMEngine._TOMBSTONE:
                rec = {"k": key, "v": None, "_t": True}
            else:
                rec = {"k": key, "v": tag_value(value), "tv": 1}
            parts.append(json.dumps(rec).encode('utf-8') + b'\n')
        body = b''.join(parts)
        footer = json.dumps({"_end": len(self._data),
                             "crc": zlib.crc32(body)}).encode('utf-8') + b'\n'
        tmp = file_path + '.tmp'
        with open(tmp, 'wb') as f:
            f.write(body)
            f.write(footer)
            f.flush()
            if sync_fd is not None:
                sync_fd(f.fileno())
        os.replace(tmp, file_path)

    @classmethod
    def load_from_file(cls, file_path: str, level: int = 0,
                       bloom_fp_rate: float = 0.01) -> 'SSTable':
        """Load an SSTable file, verifying the v2 footer.

        A v2 file (header ``{"sst":2}``) must end with a footer whose count
        and CRC match. A legacy file (no header) is read line by line as
        before. Any defect raises ``LSMCorruptionError`` naming the file.

        Args:
            file_path: Path to the SSTable file.
            level: Compaction level to assign.
            bloom_fp_rate: False positive rate for the Bloom filter.

        Returns:
            Reconstructed SSTable instance.

        Raises:
            LSMCorruptionError: the file is truncated, corrupt or unparsable.
            OSError: the file cannot be read.
        """
        with open(file_path, 'rb') as f:
            raw = f.read()

        def bad(reason: str) -> 'LSMCorruptionError':
            return LSMCorruptionError(f"LSM SSTable {file_path} is corrupt: {reason}")

        if not raw.strip():
            # A manifest-named SST is never legitimately empty: flush and
            # compaction never write an empty table, and a v2 file always has
            # a header and footer. Zero bytes means a lost/torn write.
            raise bad("zero-length file")

        data: Dict[str, Any] = {}

        def add(entry: Any) -> None:
            if not isinstance(entry, dict) or 'k' not in entry:
                raise bad("malformed entry")
            if entry.get('_t'):
                data[entry['k']] = LSMEngine._TOMBSTONE
            else:
                if 'v' not in entry:
                    raise bad("entry without a value")
                data[entry['k']] = (untag_value(entry['v']) if 'tv' in entry
                                    else entry['v'])

        if raw.startswith(b'{"sst":2}\n'):
            if not raw.endswith(b'\n'):
                raise bad("missing footer (truncated)")
            cut = raw.rfind(b'\n', 0, len(raw) - 1)
            body, footer_raw = raw[:cut + 1], raw[cut + 1:]
            try:
                footer = json.loads(footer_raw.decode('utf-8'))
            except (ValueError, UnicodeDecodeError):
                raise bad("missing or unparsable footer (truncated)") from None
            if not isinstance(footer, dict) or '_end' not in footer \
                    or 'crc' not in footer:
                raise bad("missing footer (truncated)")
            if zlib.crc32(body) != footer['crc']:
                raise bad("checksum mismatch")
            lines = body.split(b'\n')[1:-1]
            if len(lines) != footer['_end']:
                raise bad(f"entry count {len(lines)} != footer {footer['_end']}")
            try:
                for line in lines:
                    if len(line) > size_caps.MAX_FRAME_BYTES:   # AUD8-8
                        raise bad(f"entry of {len(line)} bytes is over the "
                                  f"{size_caps.MAX_FRAME_BYTES}-byte cap")
                    add(json.loads(line.decode('utf-8')))
            except (ValueError, UnicodeDecodeError, TypeError) as exc:
                if isinstance(exc, LSMCorruptionError):
                    raise
                raise bad(f"unparsable entry ({exc})") from None
        else:
            try:
                for line in raw.decode('utf-8').splitlines():
                    line = line.strip()
                    if line:
                        add(json.loads(line))
            except (ValueError, KeyError, TypeError) as exc:
                if isinstance(exc, LSMCorruptionError):
                    raise
                raise bad(f"unparsable legacy entry ({exc})") from None
        return cls(data=data, level=level, bloom_fp_rate=bloom_fp_rate)


class LSMCorruptionError(ValueError):
    """The on-disk LSM state is inconsistent (e.g. a manifest-named file is missing)."""


class LSMEnginePoisonedError(RuntimeError):
    """Writes are refused: too many consecutive automatic flushes failed.

    Every write is durable in ``memtable.wal`` before it is acknowledged, so
    a failed automatic flush loses nothing, but the WAL and memtable keep
    growing. After ``max_auto_flush_failures`` consecutive failures the engine
    refuses further writes until an explicit ``flush()`` succeeds (or the
    engine is reopened), which keeps the WAL bounded.
    """


def _approx_size(obj: Any) -> int:
    """Cheap upper-bound byte estimate for an in-memory engine (no WAL frame)."""
    if isinstance(obj, str):
        return len(obj) + 2
    if isinstance(obj, (bytes, bytearray, memoryview)):
        return (len(obj) * 4) // 3 + 16
    try:
        return size_caps._bound(obj, 1 << 62)
    except Exception:
        return 64


class _Memtable(dict):
    """Memtable dict that also tracks an approximate byte size (LSM2-5).

    ``set_sized`` records the per-key size (the WAL frame length on the
    write path); overwriting a key subtracts its old size. A plain
    ``__setitem__`` counts 0 bytes. ``clear`` resets the total.
    """

    __slots__ = ('_sizes', 'nbytes')

    def __init__(self) -> None:
        super().__init__()
        self._sizes: Dict[str, int] = {}
        self.nbytes = 0

    def set_sized(self, key: str, value: Any, nbytes: int) -> None:
        """Store ``value`` under ``key`` and account ``nbytes`` for it."""
        dict.__setitem__(self, key, value)
        self.nbytes += nbytes - self._sizes.get(key, 0)
        self._sizes[key] = nbytes

    def __setitem__(self, key: str, value: Any) -> None:
        self.set_sized(key, value, 0)

    def clear(self) -> None:
        dict.clear(self)
        self._sizes.clear()
        self.nbytes = 0


class LSMEngine:
    """Log-Structured Merge Tree storage engine.

    Provides fast writes by buffering in a memtable and periodically
    flushing to immutable SSTables. Bloom filters on each SSTable
    enable fast negative lookups during reads.

    Architecture:
        Write path: memtable (in-memory) -> flush -> SSTable (immutable)
        Read path:  memtable -> SSTable L0 -> SSTable L1 -> ...
                    (Bloom filter checked before each SSTable scan)
    """

    # Sentinel value to mark deleted keys (tombstone)
    _TOMBSTONE = object()

    def __init__(self, memtable_size_limit: int = 1000,
                 bloom_fp_rate: float = 0.01,
                 max_levels: int = 4,
                 level_size_multiplier: int = 10,
                 data_dir: Optional[str] = None,
                 sync_mode: str = 'fsync',
                 recover: bool = False,
                 max_auto_flush_failures: int = 16,
                 max_quarantine_files: int = DEFAULT_MAX_QUARANTINE_FILES,
                 memtable_bytes_limit: int = DEFAULT_MEMTABLE_BYTES_LIMIT):
        """Initialize the LSM engine.

        Args:
            memtable_size_limit: Max entries in memtable before flush.
            memtable_bytes_limit: approximate memtable byte size (sum of WAL
                frame lengths of the live entries) at which it flushes; the
                memtable flushes when either limit is reached (LSM2-5).
            bloom_fp_rate: False positive rate for SSTable Bloom filters.
            max_levels: Maximum number of compaction levels.
            level_size_multiplier: Size multiplier between levels.
            data_dir: Directory for persisting SSTables. None for in-memory only.
            sync_mode: 'fsync' (default) | 'fdatasync' | 'none'. With a data_dir,
                every put/delete is appended to ``memtable.wal`` (and synced unless
                'none') before it touches the memtable; the WAL is replayed on open
                and truncated only after the memtable is durably flushed.
            recover: explicit opt-in repair. When MANIFEST is missing (and no
                valid MANIFEST.tmp exists) but ``*.sst`` files are present, the
                default is to refuse to open (``LSMCorruptionError``); with
                ``recover=True`` a manifest is rebuilt from the files found
                (level and order from their ``L{level}_{seq}[_o{order}].sst``
                names; the lazy level-0 merge output carries an explicit
                order key ``_o`` so it sorts before the level-0 files written
                after its inputs and never shadows them with stale values).
                Unparseable files are moved to ``quarantine/``. Files that a
                newer file at the same or next deeper level supersedes (left
                by a compaction that crashed before unlinking) are quarantined
                too, but ONLY when the superseding file was written by this
                (v2) engine: the ``LSM_FORMAT`` marker records the highest seq
                that predates v2, and a file at or below it never supersedes
                anything (v1's rebuild renumbered files, so seq is not age
                there). Without the marker (a v1 or unknown dir) or for a v1
                MANIFEST every parseable file is adopted. The rebuild is still
                LOSSY and MAY RESURRECT DATA: files that
                predate a ``clear()`` can come back. ``recover=True`` also
                skips (with a logged warning) MANIFEST entries whose file is
                missing instead of refusing to open. Use it only as a last
                resort and check the data afterwards. A legacy (v1) MANIFEST
                with missing entries refuses to open by default; with
                ``recover=True`` the unnamed ``*.sst`` files are adopted
                (never quarantined) and the manifest is republished only after
                every adopted file loaded. Data removed by ``clear()`` or by
                a compaction whose output was empty (all keys deleted) can
                be RESURRECTED: the old input files are adopted again when
                they are still on disk or in a crash window before unlink.
            max_auto_flush_failures: consecutive automatic (put/delete
                triggered) flush failures tolerated before the engine is
                poisoned and refuses writes (``LSMEnginePoisonedError``).
                Automatic flush/compaction failures are logged and counted
                (``auto_flush_failures`` / ``auto_compaction_failures`` in
                ``get_stats()``), never raised from ``put``/``delete``: the
                write is already durable in the WAL. Explicit ``flush()`` and
                ``compact()`` still raise.
            max_quarantine_files: bound on ``quarantine/``; when a quarantine
                pushes it past the bound the oldest files (by mtime) are
                deleted, with a logged warning.
        """
        if sync_mode not in ('none', 'fsync', 'fdatasync'):
            raise ValueError(f"Unsupported sync_mode: {sync_mode}")
        self._sync_mode = sync_mode
        self._lock = threading.RLock()
        # TOOLSTORE-G1-LSM: set by LSMStorageService; see _wal_append.
        self._batch_hook: Optional[Callable[['LSMEngine'], bool]] = None
        self._wal_fh = None
        # LSM2-2: set when a failed WAL append could not be truncated; only a
        # reopen (a new engine) clears it, flush() does not.
        self._wal_poisoned: Optional[BaseException] = None
        self._wal_seq: int = 0  # last sequence number written to memtable.wal
        self._memtable_size_limit = memtable_size_limit
        if memtable_bytes_limit < 1:
            raise ValueError("memtable_bytes_limit must be >= 1")
        self._memtable_bytes_limit = memtable_bytes_limit
        self._bloom_fp_rate = bloom_fp_rate
        self._max_levels = max_levels
        self._level_size_multiplier = level_size_multiplier
        self._data_dir: Optional[Path] = Path(data_dir) if data_dir else None
        self._sstable_sequence: int = 0  # monotonic counter for SSTable filenames
        self._recover = recover
        self._manifest_committed = False   # set once the MANIFEST rename happened
        self._pending_clear = False        # a WAL clear marker was replayed
        # Files a committed change (clear) dropped but that the on-disk
        # MANIFEST may still name; unlinked after the next successful publish.
        self._obsolete_files: set = set()
        if max_auto_flush_failures < 1:
            raise ValueError("max_auto_flush_failures must be >= 1")
        self._max_auto_flush_failures = max_auto_flush_failures
        self._consecutive_flush_failures = 0
        self._poisoned: Optional[BaseException] = None
        # Count of outstanding poison holds (see hold_poison()).
        self._poison_holds = 0
        if max_quarantine_files < 1:
            raise ValueError("max_quarantine_files must be >= 1")
        self._max_quarantine_files = max_quarantine_files
        # Highest SSTable seq written before this dir became v2 (None = no
        # LSM_FORMAT marker yet). Only files above it may supersede others.
        self._v2_since: Optional[int] = None
        # True once the last manifest publish finished every step (rename and
        # dir fsync); only then may obsolete files go and poison be cleared.
        self._publish_clean = False

        # Active memtable (mutable, in-memory write buffer)
        self._memtable: _Memtable = _Memtable()

        # SSTables organized by level (level 0 is newest)
        self._sstables: List[List[SSTable]] = [[] for _ in range(max_levels)]

        # Engine statistics
        self._stats = {
            'writes': 0,
            'reads': 0,
            'deletes': 0,
            'flushes': 0,
            'compactions': 0,
            'bloom_filter_checks': 0,
            'bloom_filter_hits': 0,
            'bloom_filter_true_negatives': 0,
            'bloom_filter_false_positives': 0,
            'sstables_searched': 0,
            'memtable_hits': 0,
            'auto_flush_failures': 0,
            'auto_compaction_failures': 0,
        }

        # Load persisted SSTables from disk
        if self._data_dir is not None:
            self._data_dir.mkdir(parents=True, exist_ok=True)
            self._load_from_disk()
            self._open_wal()
            if self._memtable_full():
                self._flush_memtable()

    # ------------------------------------------------------------------
    # Memtable write-ahead log
    # ------------------------------------------------------------------

    def _fsync_fd(self, fd: int) -> None:
        if self._sync_mode == 'fdatasync' and hasattr(os, 'fdatasync'):
            os.fdatasync(fd)
        else:
            os.fsync(fd)

    def _sync_path(self, path) -> None:
        if self._sync_mode == 'none':
            return
        fd = os.open(str(path), os.O_RDONLY)
        try:
            self._fsync_fd(fd)
        finally:
            os.close(fd)

    def _sync_dir(self, strict: bool = False) -> None:
        """fsync the data directory.

        With ``strict`` a failure propagates (flush/publish paths: the WAL
        must not be truncated after a directory fsync that failed); otherwise
        it is best effort (cleanup paths).
        """
        if self._sync_mode == 'none' or self._data_dir is None:
            return
        try:
            fd = os.open(str(self._data_dir), os.O_RDONLY | getattr(os, 'O_DIRECTORY', 0))
        except OSError:
            if strict:
                raise
            return
        try:
            os.fsync(fd)
        except OSError:
            if strict:
                raise
        finally:
            os.close(fd)

    def _wal_sync(self) -> bool:
        return self._sync_mode != 'none'

    def _open_wal(self) -> None:
        """Replay ``memtable.wal`` and open it for CRC-framed appends.

        Frames come from ``durable_io``: a torn or corrupt frame ends replay
        and everything from it on is truncated before the first append, so new
        writes never land behind garbage. A legacy JSON-lines WAL is replayed
        once, flushed to an SSTable and then truncated.
        """
        path = self._data_dir / "memtable.wal"
        existed = path.exists()
        legacy = self._read_legacy_wal(path) if existed else None
        if legacy is not None:
            for e in legacy:
                self._apply_wal_entry(e)
            self._wal_fh = open(path, 'ab')
            if self._memtable:
                self._flush_memtable()        # persists, then truncates the WAL
            else:
                self._wal_truncate()
            return
        try:
            fh, records, _ = open_log_truncated(
                str(path), sync=self._wal_sync(),
                max_frame=size_caps.MAX_FRAME_BYTES)
        except FrameTooLargeError as exc:
            raise LSMCorruptionError(f"LSM memtable WAL {path} is corrupt: {exc}") from None
        self._wal_fh = fh
        if not existed and self._wal_sync():
            fsync_dir(str(self._data_dir))   # make the new WAL's dirent durable
        for seq, e in records:
            self._apply_wal_entry(e)
            self._wal_seq = max(self._wal_seq, seq)
        if self._pending_clear:
            # A clear() was durable (its WAL marker) but may not have reached
            # the manifest: finish it. The marker stays in the WAL until the
            # next flush truncates it, so re-running this is idempotent.
            self._pending_clear = False
            if any(self._sstables):
                self._install_levels([[] for _ in range(self._max_levels)], [])

    @staticmethod
    def _read_legacy_wal(path: Path) -> Optional[List[Dict[str, Any]]]:
        """Return entries of a pre-framing JSON-lines WAL, or None if not legacy."""
        with open(path, 'rb') as f:
            data = f.read()
        if not data.startswith(b'{'):
            return None
        entries: List[Dict[str, Any]] = []
        for line in data.split(b'\n'):
            try:
                e = json.loads(line.decode('utf-8'))
            except (ValueError, UnicodeDecodeError):
                break
            if not isinstance(e, dict) or 'k' not in e:
                break
            entries.append(e)
        if not entries:
            return None        # a framed WAL whose first byte happens to be '{'
        return entries

    def _apply_wal_entry(self, e: Dict[str, Any]) -> None:
        if e.get('_clear'):
            # clear() marker: everything before it (memtable and SSTables) is gone.
            self._memtable.clear()
            self._pending_clear = True
            return
        # LSM2-5: replay has no frame length at hand; the entry's JSON size
        # (once per entry, at open only) stands in for it.
        n = size_caps.encoded_size(e) + 16
        if e.get('_t'):
            self._memtable.set_sized(e['k'], self._TOMBSTONE, n)
        else:
            self._memtable.set_sized(e['k'], (untag_value(e['v']) if 'tv' in e
                                              else e['v']), n)

    def _check_open(self) -> None:
        if getattr(self, '_closed', False):
            raise RuntimeError("LSMEngine is closed")

    def _memtable_full(self) -> bool:
        """True when the memtable reached its entry or byte limit (LSM2-5)."""
        return (len(self._memtable) >= self._memtable_size_limit
                or self._memtable.nbytes >= self._memtable_bytes_limit)

    def _wal_append(self, entry: Dict[str, Any]) -> int:
        """Append ``entry`` to the WAL; return the frame length (0 without a WAL)."""
        self._check_open()
        # TOOLSTORE-G1-LSM: the owning storage's hook raises on a poisoned
        # store (every thread) and returns True when the calling thread is in
        # a batch; then the frame is written and flushed but its fsync is
        # left to the storage's batch sync (sync_batch_pending / end_batch).
        hook = self._batch_hook
        deferred = hook(self) if hook is not None else False
        if self._wal_fh is None:
            return 0
        frame = encode_record(self._wal_seq + 1, entry)
        if len(frame) - 16 > size_caps.MAX_FRAME_BYTES:      # AUD8-8: refuse, write nothing
            raise ValueError(f"LSM WAL record is {len(frame) - 16} bytes; the cap is "
                             f"{size_caps.MAX_FRAME_BYTES} (AUD8-8)")
        # LSM2-2: write the frame unbuffered at a known offset; on any write
        # or fsync failure cut the WAL back to that offset so a later acked
        # frame never follows a torn one. A failed cut poisons the engine.
        fh = self._wal_fh
        fh.flush()
        fd = fh.fileno()
        off = os.lseek(fd, 0, os.SEEK_END)
        try:
            view = memoryview(frame)
            while view:
                n = os.write(fd, view)
                view = view[n:]
            if not deferred:
                if self._sync_mode == 'fdatasync':
                    self._fsync_fd(fd)
                elif self._wal_sync():
                    os.fsync(fd)
        except BaseException as exc:
            try:
                truncate_log(fh, off, sync=True)
            except BaseException as texc:
                self._wal_poisoned = texc
                raise LSMEnginePoisonedError(
                    f"LSM WAL append failed ({exc!r}) and the torn frame could "
                    f"not be cut back ({texc!r}); the engine refuses writes "
                    f"until it is reopened (LSM2-2)") from exc
            raise
        self._wal_seq += 1
        return len(frame)

    def _wal_truncate(self) -> None:
        if self._wal_fh is None:
            return
        truncate_log(self._wal_fh, 0, sync=self._wal_sync())

    def _replay_wal(self) -> int:
        """Return the number of valid framed records in ``memtable.wal`` (diagnostic)."""
        from services.data_plane.core.storage.engines.column_store.durable_io import scan_log
        return len(scan_log(str(self._data_dir / "memtable.wal"))[0])

    @_locked
    def close(self, flush: bool = True) -> None:
        """Flush the memtable and close the WAL. Idempotent.

        ``flush=False`` (LSM-BATCH-ENGINES; used by a poisoned
        LSMStorageService): write no SSTable or manifest and leave
        ``memtable.wal`` untouched, so reopen replays exactly the WAL. The
        WAL is only ever appended to, never truncated, between flushes, so
        it still holds every acknowledged write (a deferred tail whose fsync
        failed may or may not survive; it was never acknowledged).
        """
        if getattr(self, '_closed', False):
            return
        if not flush:
            self._closed = True
            if self._wal_fh is not None:
                try:
                    self._wal_fh.close()
                finally:
                    self._wal_fh = None
            return
        had_data = bool(self._memtable)
        try:
            self._flush_memtable()
        except BaseException:
            # A failed flush keeps the WAL (acknowledged puts replay on
            # reopen); still release the handle and refuse further writes
            # (AUD8-4/5 r8).
            self._closed = True
            if self._wal_fh is not None:
                try:
                    self._wal_fh.close()
                finally:
                    self._wal_fh = None
            raise
        if (not had_data and self._data_dir is not None
                and (self._obsolete_files or not self._publish_clean)
                and self._poisoned is None):
            # Nothing to flush, but an earlier publish left work behind (a
            # failed clear() publish, or a failure after the rename): publish
            # the current set again and, only if that fully succeeded, unlink
            # the files it no longer names.
            try:
                self._save_manifest()
                if self._publish_clean:
                    self._unlink_obsolete(self._sstables)
            except Exception as exc:
                _log.warning("LSM close(): could not republish the manifest "
                             "(%s); obsolete files left for the next open", exc)
        self._closed = True
        if self._wal_fh is not None:
            self._wal_fh.close()
            self._wal_fh = None

    @_locked
    def put(self, key: str, value: Any) -> None:
        """Insert or update a key-value pair.

        Writes go to the memtable first. When the memtable exceeds
        the size limit, it is flushed to a new SSTable at level 0.

        Args:
            key: The key to insert/update.
            value: The value to associate with the key.
        """
        self._check_writable()
        size_caps.check_key(key)                 # AUD8-8: before any write
        size_caps.check_value(value)
        # Logical-mutation counter (KV-INDEX): bumped before the write so a
        # failed write still invalidates any derived index (conservative).
        self.mutations = getattr(self, 'mutations', 0) + 1
        nbytes = self._wal_append({"k": key, "v": tag_value(value), "tv": 1})
        if not nbytes:
            # In-memory engine (no WAL frame): cheap upper-bound estimate.
            nbytes = _approx_size(key) + _approx_size(value)
        self._memtable.set_sized(key, value, nbytes)
        self._stats['writes'] += 1

        # Flush memtable if it reached the entry or byte limit (never raises:
        # the write above is already durable in the WAL).
        if self._memtable_full():
            self._auto_flush()

    @_locked
    def get(self, key: str) -> Optional[Any]:
        """Look up a value by key.

        Search order:
        1. Memtable (most recent writes)
        2. SSTables from newest to oldest, level 0 first
           (Bloom filter checked before scanning each SSTable)

        Args:
            key: The key to look up.

        Returns:
            The value if found, None if not found or deleted.
        """
        self._stats['reads'] += 1

        # 1. Check memtable first (most recent data)
        if key in self._memtable:
            value = self._memtable[key]
            self._stats['memtable_hits'] += 1
            if value is self._TOMBSTONE:
                return None
            return value

        # 2. Search SSTables from newest to oldest.  Bloom statistics are
        #    counted once per lookup (not per probe): a hit if any table
        #    holds the key or a tombstone, else a false positive if any
        #    filter said "maybe", else a true negative.
        stats = self._stats
        probed = False
        maybe = False
        for level in range(self._max_levels):
            # Search SSTables in reverse order (newest first) within each level
            for sstable in reversed(self._sstables[level]):
                probed = True
                stats['sstables_searched'] += 1
                ss_stats = sstable._stats
                hits_before = ss_stats['bloom_hits']

                value = sstable.get(key)

                if value is not None:
                    stats['bloom_filter_checks'] += 1
                    stats['bloom_filter_hits'] += 1
                    if value is self._TOMBSTONE:
                        return None
                    return value
                if ss_stats['bloom_hits'] != hits_before:
                    maybe = True

        if probed:
            stats['bloom_filter_checks'] += 1
            if maybe:
                stats['bloom_filter_false_positives'] += 1
            else:
                stats['bloom_filter_true_negatives'] += 1
        return None

    @_locked
    def delete(self, key: str) -> bool:
        """Delete a key by writing a tombstone.

        In LSM trees, deletes are writes -- a tombstone marker is inserted
        that shadows any previous value during reads. The actual data is
        removed during compaction.

        Args:
            key: The key to delete.

        Returns:
            True if the key existed, False otherwise.
        """
        self._check_writable()
        self.mutations = getattr(self, 'mutations', 0) + 1
        exists = self.get(key) is not None
        nbytes = self._wal_append({"k": key, "_t": True})
        if not nbytes:
            nbytes = _approx_size(key) + 16
        self._memtable.set_sized(key, self._TOMBSTONE, nbytes)
        self._stats['deletes'] += 1

        if self._memtable_full():
            self._auto_flush()

        return exists

    @_locked
    def scan(self, start_key: Optional[str] = None,
             end_key: Optional[str] = None) -> List[Tuple[str, Any]]:
        """Scan a range of keys across all levels.

        Merges results from memtable and all SSTables, with newer
        values taking precedence over older ones.

        Args:
            start_key: Start of range (inclusive, None for beginning).
            end_key: End of range (exclusive, None for end).

        Returns:
            List of (key, value) tuples in sorted order (excludes tombstones).
        """
        # Collect all key-value pairs, newest first
        merged: Dict[str, Any] = {}

        # SSTables from oldest to newest (so newer overwrites older)
        for level in reversed(range(self._max_levels)):
            for sstable in self._sstables[level]:
                for key, value in sstable.scan(start_key, end_key):
                    merged[key] = value

        # Memtable is newest, overwrites everything
        for key, value in self._memtable.items():
            if start_key is not None and key < start_key:
                continue
            if end_key is not None and key >= end_key:
                continue
            merged[key] = value

        # Filter tombstones and sort
        results = [
            (key, value) for key, value in sorted(merged.items())
            if value is not self._TOMBSTONE
        ]

        return results

    @_locked
    def scan_batch(self, state: Dict[str, Any],
                   limit: int) -> List[Tuple[str, Any]]:
        """Next ``limit`` live (key, value) pairs after ``state['after']``.

        Streaming counterpart of :meth:`scan` (AUD15-8-F1): SSTables are
        merged lazily with ``heapq.merge`` (newest table wins on equal keys)
        and the merge iterator is kept in ``state`` between calls. It is
        rebuilt (skipping keys <= ``after``) when the SSTable set changed
        (flush or compaction). The memtable, which is bounded, is re-read
        on every call. Values are the stored objects; callers copy them.

        With ``state['numeric']`` true (LSM2-3) keys are ordered by
        ``(len(key), key)``, i.e. numeric order for ``str(int)`` row ids, and
        ``after`` is compared in that order; the on-disk keys are unchanged.
        """
        import heapq
        self._check_open()
        after = state.get('after')
        import bisect
        numeric = bool(state.get('numeric'))
        okey = (lambda k: (len(k), k)) if numeric else (lambda k: k)
        oafter = None if after is None else okey(after)
        # Round 2: the signature holds the SSTable objects themselves (compared
        # by identity), so a freed table's id() can never be mistaken for a
        # live one; SSTables are immutable, so identity is a structure version.
        sig = tuple(tuple(self._sstables[lv]) for lv in range(self._max_levels))
        old_sig = state.get('sig')
        if (state.get('it') is None or old_sig is None or len(old_sig) != len(sig)
                or any(len(a) != len(b) or any(x is not y for x, y in zip(a, b))
                       for a, b in zip(old_sig, sig))):
            gens = []
            rank = 0
            for level in reversed(range(self._max_levels)):
                for sst in self._sstables[level]:
                    rank += 1
                    # Start position by bisect on a cached key list (built once
                    # per immutable SSTable) instead of an O(N) dropwhile.
                    attr = '_scan_keys_num' if numeric else '_scan_keys'
                    keys = getattr(sst, attr, None)
                    if keys is None:
                        # SSTable keys are already lexicographic, so a stable
                        # sort by length yields (len, key) order without
                        # building a tuple per key (memory bound, AUD15-8).
                        keys = (sorted(sst._data.keys(), key=len) if numeric
                                else list(sst._data.keys()))
                        setattr(sst, attr, keys)
                    if after is None:
                        start = 0
                    elif numeric:
                        start = bisect.bisect_right(keys, oafter, key=okey)
                    else:
                        start = bisect.bisect_right(keys, after)
                    gens.append(self._scan_gen(keys, sst._data, start, -rank))
            state['it'] = heapq.merge(*gens, key=lambda e: (okey(e[0]), e[1]))
            state['sig'] = sig
            state['peek'] = None
        mem = sorted(((k, v) for k, v in self._memtable.items()
                      if after is None or okey(k) > oafter),
                     key=lambda kv: okey(kv[0])) if self._memtable else []
        mem_i = 0
        out: List[Tuple[str, Any]] = []

        def peek():
            p = state.get('peek')
            while p is None or (after_box[0] is not None
                                and okey(p[0]) <= okey(after_box[0])):
                p = next(state['it'], None)
                if p is None:
                    break
            state['peek'] = p
            return p

        after_box = [after]
        while len(out) < limit:
            s_item = peek()
            m_item = mem[mem_i] if mem_i < len(mem) else None
            if s_item is None and m_item is None:
                break
            if m_item is not None and (s_item is None
                                       or okey(m_item[0]) <= okey(s_item[0])):
                key, value = m_item
                mem_i += 1
            else:
                key, value = s_item[0], s_item[2]
                state['peek'] = None
            after_box[0] = key
            if value is self._TOMBSTONE:
                continue
            out.append((key, value))
        state['after'] = after_box[0]
        return out

    @staticmethod
    def _scan_gen(keys: List[str], data: Dict[str, Any], start: int, rank: int):
        """(key, rank, value) from ``keys[start:]`` of one SSTable."""
        for i in range(start, len(keys)):
            k = keys[i]
            yield (k, rank, data[k])

    def _check_writable(self) -> None:
        self._check_open()
        if getattr(self, '_wal_poisoned', None) is not None:
            raise LSMEnginePoisonedError(
                f"LSM engine refuses writes: a failed WAL append could not be "
                f"truncated ({self._wal_poisoned!r}); reopen the engine (LSM2-2)")
        if self._poisoned is not None:
            raise LSMEnginePoisonedError(
                f"LSM engine refuses writes after "
                f"{self._consecutive_flush_failures} consecutive automatic "
                f"flush failures (last: {self._poisoned!r}); the WAL holds "
                f"every acknowledged write. Call flush() once the cause is "
                f"fixed, or reopen the engine.")

    def _auto_flush(self) -> None:
        """Flush (then compact) triggered by put/delete; never raises.

        The triggering write is already durable in the WAL, so a failure is
        logged and counted instead of being reported as a failed write.
        Consecutive flush failures past ``max_auto_flush_failures`` poison
        the engine so the WAL cannot grow without bound.
        """
        try:
            self._flush_memtable(compact=False)
        except Exception as exc:
            self._stats['auto_flush_failures'] += 1
            self._consecutive_flush_failures += 1
            _log.warning("LSM automatic flush failed (%d consecutive): %s",
                         self._consecutive_flush_failures, exc)
            if self._consecutive_flush_failures >= self._max_auto_flush_failures:
                self._poisoned = exc
                _log.error("LSM engine poisoned after %d consecutive automatic "
                           "flush failures; writes are refused",
                           self._consecutive_flush_failures)
            return
        self._consecutive_flush_failures = 0
        self._auto_compact()

    def _auto_compact(self) -> None:
        """Automatic compaction (after a flush or a read); never raises."""
        try:
            self._maybe_compact()
        except Exception as exc:
            self._stats['auto_compaction_failures'] += 1
            _log.warning("LSM automatic compaction failed: %s", exc)

    def _flush_memtable(self, compact: bool = True) -> None:
        """Flush the current memtable to a new SSTable at level 0.

        Creates a new SSTable from the memtable contents and adds it
        to level 0. The memtable is then cleared for new writes.
        If a data_dir is configured, the SSTable is also persisted to disk.
        Raises on failure (explicit callers); ``_auto_flush`` wraps it.
        """
        if not self._memtable:
            return

        # Create new SSTable from memtable
        sstable = SSTable(
            data=dict(self._memtable),
            level=0,
            bloom_fp_rate=self._bloom_fp_rate
        )

        if self._data_dir is not None:
            # New file first, then the manifest naming it (commit point),
            # and only then truncate the WAL that still holds these writes.
            # Reset before any I/O: a stale True from an earlier publish must
            # never make a pre-publish failure look committed.
            self._manifest_committed = False
            new_levels = [list(lv) for lv in self._sstables]
            new_levels[0].append(sstable)
            try:
                self._persist_sstable(sstable, level=0)
                self._sync_dir(strict=True)
                self._save_manifest(new_levels)
            except BaseException as exc:
                if not self._manifest_committed:
                    self._discard_unpublished([sstable])
                    raise
                # Past the rename: the new set is live on disk. Adopt it and
                # report success, but keep the WAL (replaying it is
                # idempotent) and leave obsolete files for the next publish.
                _log.warning("LSM flush: failure after the MANIFEST commit "
                             "(%s); adopted, WAL kept until the next flush", exc)
                self._sstables = new_levels
                self._memtable.clear()
                self._stats['flushes'] += 1
                return
            self._sstables = new_levels
            self._memtable.clear()
            self._wal_truncate()
            self._unlink_obsolete(new_levels)
        else:
            self._sstables[0].append(sstable)
            self._memtable.clear()
        self._stats['flushes'] += 1

        # Check if level 0 needs compaction
        if compact:
            self._maybe_compact()

    def _maybe_compact(self) -> None:
        """Check if any level needs compaction and trigger it.

        Level i is compacted into level i+1 when the number of SSTables
        at level i exceeds the threshold (level_size_multiplier^(i+1)).
        """
        for level in range(self._max_levels - 1):
            threshold = self._level_size_multiplier ** (level + 1)
            if len(self._sstables[level]) > threshold:
                self._compact_level(level)

    def _compact_level(self, level: int) -> None:
        """Compact all SSTables at a level into the next level.

        Merges all SSTables at the given level into a single SSTable
        at level + 1, removing tombstones where possible.

        Args:
            level: The level to compact.
        """
        if level >= self._max_levels - 1:
            return

        sstables_to_compact = self._sstables[level]
        if not sstables_to_compact:
            return

        # Merge all SSTables at this level (later tables are newer)
        merged: Dict[str, Any] = {}
        for sstable in sstables_to_compact:
            for key, value in sstable.scan():
                merged[key] = value

        # Also merge with existing SSTables at next level (older data)
        for sstable in self._sstables[level + 1]:
            for key, value in sstable.scan():
                if key not in merged:
                    merged[key] = value

        # Tombstones may be dropped only at the deepest level: nothing older
        # lies below it. Elsewhere they must keep shadowing deeper values.
        if level + 1 == self._max_levels - 1:
            merged = {k: v for k, v in merged.items() if v is not self._TOMBSTONE}

        # Level+1 is always replaced by the merge result, even when it is
        # empty (AUD8-2: keeping the old table resurrected deleted keys).
        new_tables: List[SSTable] = []
        if merged:
            new_tables.append(SSTable(
                data=merged,
                level=level + 1,
                bloom_fp_rate=self._bloom_fp_rate
            ))
        new_levels = [list(lv) for lv in self._sstables]
        new_levels[level] = []
        new_levels[level + 1] = new_tables
        self._install_levels(new_levels, new_tables)
        self._stats['compactions'] += 1

    @_locked
    def flush(self) -> None:
        """Force flush the memtable to an SSTable.

        Useful for ensuring all data is persisted before shutdown. Raises
        on failure. A successful explicit flush clears a poisoned state
        (``LSMEnginePoisonedError``): the WAL is bounded again.
        """
        self._check_open()
        if self._memtable or self._data_dir is None:
            self._flush_memtable()
        else:
            # Nothing to flush: republish the manifest so a poisoned engine is
            # cleared only by I/O that actually succeeded.
            self._save_manifest()
            if self._publish_clean:
                self._unlink_obsolete(self._sstables)
        if (self._data_dir is None or self._publish_clean) and self._poison_holds == 0:
            self._poisoned = None
            self._consecutive_flush_failures = 0

    @_locked
    def hold_poison(self) -> None:
        """Keep a poisoned state from clearing until ``release_poison_hold()``.

        For the facade (ROLLBACK-POISON): call it when an undo write failed on
        this engine and the undo is still pending (journal not yet repaired).
        While at least one hold is outstanding, a successful ``flush()``
        persists data as usual but does NOT clear ``LSMEnginePoisonedError``,
        so writes stay refused. Holds nest (counter); each needs one release.
        """
        self._poison_holds += 1

    @_locked
    def release_poison_hold(self) -> None:
        """Release one ``hold_poison()``; the next successful ``flush()`` may clear poison.

        Raises:
            RuntimeError: if no hold is outstanding.
        """
        if self._poison_holds <= 0:
            raise RuntimeError("release_poison_hold() without a matching hold_poison()")
        self._poison_holds -= 1

    def poison_holds(self) -> int:
        """Return the number of outstanding poison holds."""
        return self._poison_holds

    @_locked
    def compact(self) -> int:
        """Force compaction of all levels.

        Returns:
            Number of levels compacted.
        """
        levels_compacted = 0
        for level in range(self._max_levels - 1):
            if self._sstables[level]:
                self._compact_level(level)
                levels_compacted += 1
        return levels_compacted

    @_locked
    def get_stats(self) -> Dict[str, Any]:
        """Get engine statistics.

        Returns:
            Dict with engine performance and state statistics.
        """
        total_sstable_entries = sum(
            sstable.size
            for level in self._sstables
            for sstable in level
        )
        total_sstables = sum(len(level) for level in self._sstables)

        return {
            **self._stats,
            'memtable_size': len(self._memtable),
            'memtable_size_limit': self._memtable_size_limit,
            'memtable_bytes': self._memtable.nbytes,
            'memtable_bytes_limit': self._memtable_bytes_limit,
            'total_sstables': total_sstables,
            'total_sstable_entries': total_sstable_entries,
            'sstables_per_level': [len(level) for level in self._sstables],
            'bloom_fp_rate_setting': self._bloom_fp_rate,
            'max_levels': self._max_levels,
        }

    @_locked
    def get_bloom_filter_stats(self) -> Dict[str, Any]:
        """Get aggregated Bloom filter statistics across all SSTables.

        Returns:
            Dict with Bloom filter performance statistics.
        """
        filters = []
        for level_idx, level in enumerate(self._sstables):
            for ss_idx, sstable in enumerate(level):
                ss_stats = sstable.get_stats()
                filters.append({
                    'level': level_idx,
                    'index': ss_idx,
                    'entries': ss_stats['entries'],
                    'checks': ss_stats['bloom_checks'],
                    'hits': ss_stats['bloom_hits'],
                    'true_negatives': ss_stats['bloom_true_negatives'],
                    'false_positives': ss_stats['bloom_false_positives'],
                    'bloom_stats': ss_stats['bloom_filter'],
                })

        # Totals are per lookup (each lookup that reached the SSTables
        # counts once), so true_negatives <= checks and effectiveness
        # is in [0, 1].
        stats = self._stats
        total_checks = stats['bloom_filter_checks']
        total_true_negatives = stats['bloom_filter_true_negatives']
        return {
            'total_checks': total_checks,
            'total_hits': stats['bloom_filter_hits'],
            'total_true_negatives': total_true_negatives,
            'total_false_positives': stats['bloom_filter_false_positives'],
            'effectiveness': (
                total_true_negatives / total_checks
                if total_checks > 0 else 0.0
            ),
            'filters': filters,
        }

    def count(self) -> int:
        """Count the total number of live (non-deleted) key-value pairs.

        Returns:
            Number of live entries.
        """
        return len(self.scan())

    @_locked
    def clear(self) -> None:
        """Clear all data from the engine.

        With a data_dir a ``_clear`` marker is appended to the WAL first; it
        is the commit point. If appending the marker fails, ``clear()`` raises
        and nothing changed. Once the marker is durable the clear has happened:
        memory is emptied and ``clear()`` returns success even if publishing
        the empty MANIFEST (or truncating the WAL) then fails. The file work
        is finished lazily: the marker stays in the WAL until a later flush
        publishes a manifest without the old files (then they are unlinked),
        and a reopen replays the marker and completes the clear.
        """
        self._check_writable()                   # poisoned: refuse (R5)
        self.mutations = getattr(self, 'mutations', 0) + 1
        if self._data_dir is None:
            self._sstables = [[] for _ in range(self._max_levels)]
            self._memtable.clear()
            return
        self._wal_append({"_clear": True})       # commit point (raises = no-op)
        old_files = {getattr(t, '_file', None)
                     for lv in self._sstables for t in lv} - {None}
        empty = [[] for _ in range(self._max_levels)]
        try:
            self._install_levels(empty, [])
        except Exception as exc:
            _log.warning("LSM clear(): committed by its WAL marker but the "
                         "manifest publish failed (%s); finishing lazily", exc)
            self._sstables = empty
            self._obsolete_files |= old_files
            self._memtable.clear()
            return                                # keep the marker in the WAL
        self._memtable.clear()
        try:
            self._wal_truncate()
        except Exception as exc:
            # The marker and the empty manifest agree; replaying is idempotent.
            _log.warning("LSM clear(): WAL truncate failed after commit (%s)", exc)

    def list_keys(self) -> List[str]:
        """List all live keys in sorted order.

        Returns:
            Sorted list of keys.
        """
        return [key for key, _ in self.scan()]

    # ------------------------------------------------------------------
    # Disk persistence
    # ------------------------------------------------------------------

    def _persist_sstable(self, sstable: SSTable, level: int) -> str:
        """Write an SSTable to a new, unique file (fsynced) and return its name.

        The file is not live until a manifest naming it is published. The
        name is remembered on the SSTable (``_file``) so later manifests can
        reference it without rewriting it. A table carrying ``_order`` (the
        lazy level-0 merge output) gets the name ``L0_{seq}_o{order}.sst``:
        ``order`` is its position among level-0 files for a manifest rebuild
        (see ``_order_of``), while ``seq`` stays unique and monotonic.
        """
        order = getattr(sstable, '_order', None)
        suffix = f"_o{order:06d}" if order is not None else ""
        self._sstable_sequence += 1
        filename = f"L{level}_{self._sstable_sequence:06d}{suffix}.sst"
        filepath = self._data_dir / filename
        tmppath = self._data_dir / (filename + ".tmp")
        # Never overwrite an existing file, nor a leftover tmp (AUD8-4).
        while filepath.exists() or tmppath.exists():
            self._sstable_sequence += 1
            filename = f"L{level}_{self._sstable_sequence:06d}{suffix}.sst"
            filepath = self._data_dir / filename
            tmppath = self._data_dir / (filename + ".tmp")
        try:
            # tmp + fsync + rename; callers fsync the dir (strict) before
            # the manifest names the file.
            sstable.save_to_file(
                str(filepath),
                sync_fd=self._fsync_fd if self._sync_mode != 'none' else None)
        except BaseException:
            for path in (filepath, tmppath):   # never leave a partial file
                try:
                    path.unlink()
                except OSError:
                    pass
            raise
        sstable._file = filename
        return filename

    def _install_levels(self, new_levels: List[List[SSTable]],
                        new_tables: List[SSTable]) -> None:
        """Atomically replace the SSTable set (AUD8-1).

        Order: write ``new_tables`` to new unique files (fsync + dir fsync),
        publish a MANIFEST naming exactly ``new_levels`` (the commit point),
        swap the in-memory levels, then unlink files no longer referenced.
        A failure before the manifest leaves the old state live on disk and
        in memory; a crash after it leaves only unreferenced files, which
        the next open deletes.
        """
        if self._data_dir is None:
            self._sstables = new_levels
            return
        # Reset before any I/O (see _flush_memtable).
        self._manifest_committed = False
        old_files = {getattr(t, '_file', None)
                     for lv in self._sstables for t in lv} - {None}
        written: List[SSTable] = []
        try:
            for t in new_tables:
                self._persist_sstable(t, t.level)
                written.append(t)
            self._sync_dir(strict=True)
            self._save_manifest(new_levels)
        except BaseException as exc:
            if not self._manifest_committed:
                self._discard_unpublished(written)
                raise
            # Point of no return passed (e.g. the dir fsync after the rename
            # failed): the change is committed. Adopt it, keep the old files
            # as obsolete (unlinked after the next successful publish, never
            # now, since their dirent removal may not be durable) and do not
            # report failure for a change that was applied (C7).
            _log.warning("LSM: failure after the MANIFEST commit (%s); new "
                         "levels adopted, old files left for the next publish",
                         exc)
            self._sstables = new_levels
            self._obsolete_files |= old_files
            return
        self._sstables = new_levels
        self._obsolete_files |= old_files
        self._unlink_obsolete(new_levels)

    def _unlink_obsolete(self, published: List[List[SSTable]]) -> None:
        """After a successful publish, unlink obsolete files it no longer names."""
        if not self._obsolete_files:
            return
        live = {getattr(t, '_file', None) for lv in published for t in lv}
        names = sorted(self._obsolete_files - live)
        self._obsolete_files = set()
        self._unlink_files(names)

    def _discard_unpublished(self, tables: List[SSTable]) -> None:
        """Best-effort removal of files written for a change never published."""
        for t in tables:
            name = getattr(t, '_file', None)
            if name:
                try:
                    (self._data_dir / name).unlink()
                except OSError:
                    pass
                t._file = None

    def _unlink_files(self, names: List[str]) -> None:
        """Unlink obsolete SSTable files (after the manifest dropped them).

        Runs after the commit point, so it never raises: an unlink error is
        logged and the file is left as a stray (quarantined on next open).
        """
        for name in names:
            try:
                (self._data_dir / name).unlink()
            except FileNotFoundError:
                pass
            except OSError as exc:
                _log.warning("LSM: could not unlink obsolete %s (%s); left "
                             "for quarantine on next open", name, exc)
        if names:
            self._sync_dir()

    def _save_manifest(self, levels: Optional[List[List[SSTable]]] = None) -> None:
        """Atomically publish a MANIFEST naming exactly the given SSTable set.

        Entries come from the in-memory levels (in read order), never from a
        directory listing, so unpublished or obsolete files are never named.
        tmp write + fsync + rename + dir fsync: the rename is the commit point.
        """
        if self._data_dir is None:
            return
        if levels is None:
            levels = self._sstables

        entries = []
        for level_idx, level_tables in enumerate(levels):
            for t in level_tables:
                name = getattr(t, '_file', None)
                if name is None:
                    raise RuntimeError("LSM manifest would name an unpersisted SSTable")
                entries.append({'file': name, 'level': level_idx})

        manifest = {
            'version': 2,
            'sstable_sequence': self._sstable_sequence,
            'wal_seq': self._wal_seq,
            'max_levels': self._max_levels,
            'entries': entries,
        }

        self._publish_manifest_dict(manifest)

    def _publish_manifest_dict(self, manifest: Dict[str, Any]) -> None:
        """tmp + fsync, then rename (point of no return), then strict dir fsync.

        ``_manifest_committed`` is True once the rename has happened, so a
        caller's error handler knows it must not discard the new files.
        """
        self._manifest_committed = False
        self._publish_clean = False
        self._ensure_format_marker()
        manifest_path = self._data_dir / "MANIFEST"
        tmp_path = self._data_dir / "MANIFEST.tmp"
        with open(tmp_path, 'w') as f:
            json.dump(manifest, f, indent=2)
            f.flush()
            if self._sync_mode != 'none':
                self._fsync_fd(f.fileno())
        tmp_path.replace(manifest_path)
        self._manifest_committed = True
        self._sync_dir(strict=True)
        self._publish_clean = True

    def _read_format_marker(self) -> Optional[int]:
        """Return ``v2_since`` from ``LSM_FORMAT`` (None if absent/invalid)."""
        data = self._read_manifest_file(self._data_dir / FORMAT_MARKER) \
            if (self._data_dir / FORMAT_MARKER).exists() else None
        try:
            return int(data['v2_since']) if data is not None else None
        except (KeyError, TypeError, ValueError):
            return None

    def _ensure_format_marker(self) -> None:
        """Write ``LSM_FORMAT`` once, before the first v2 manifest publish.

        ``v2_since`` is the highest seq of any file that may predate v2 (the
        current counter and every ``*.sst`` on disk): files at or below it
        were possibly renumbered by the v1 rebuild and never supersede
        anything in a ``recover=True`` rebuild.
        """
        if self._v2_since is not None:
            return
        since = max([self._sstable_sequence, 0] + [
            self._seq_of(p.name) for p in self._data_dir.glob("*.sst")])
        path = self._data_dir / FORMAT_MARKER
        tmp = self._data_dir / (FORMAT_MARKER + ".tmp")
        with open(tmp, 'w') as f:
            json.dump({'version': 2, 'v2_since': since, 'entries': []}, f)
            f.flush()
            if self._sync_mode != 'none':
                self._fsync_fd(f.fileno())
        tmp.replace(path)
        self._sync_dir(strict=True)
        self._v2_since = since

    @staticmethod
    def _read_manifest_file(path: Path) -> Optional[Dict[str, Any]]:
        """Return the parsed manifest at ``path``, or None if missing/invalid."""
        try:
            with open(path, 'r') as f:
                data = json.load(f)
        except (OSError, ValueError):
            return None
        if not isinstance(data, dict) or not isinstance(data.get('entries', []), list):
            return None
        return data

    def _recover_manifest(self) -> Optional[Dict[str, Any]]:
        """Pick the manifest to load and clean stale ``*.tmp`` files.

        A valid MANIFEST wins; stale tmp files are deleted only then. If
        MANIFEST is missing or corrupt, a valid MANIFEST.tmp (left by a crash
        before the atomic replace) is promoted. Otherwise the tmp is kept.

        Raises:
            ValueError: MANIFEST exists but is corrupt and no valid tmp exists.
        """
        manifest_path = self._data_dir / "MANIFEST"
        tmp_path = self._data_dir / "MANIFEST.tmp"
        manifest = self._read_manifest_file(manifest_path)
        if manifest is not None:
            for stale in self._data_dir.glob("*.tmp"):
                if stale.name.endswith(".sst.tmp"):
                    continue              # quarantined by _load_from_disk
                try:
                    stale.unlink()
                except OSError:
                    pass
            return manifest
        tmp_manifest = self._read_manifest_file(tmp_path) if tmp_path.exists() else None
        if tmp_manifest is not None:
            tmp_path.replace(manifest_path)
            self._sync_dir()
            return tmp_manifest
        if manifest_path.exists():
            raise ValueError(f"LSM MANIFEST at {manifest_path} is corrupt")
        return None

    def _load_from_disk(self) -> None:
        """Load the SSTables named by the manifest.

        A file the manifest names but which is missing (or unreadable) is
        corruption and raises ``LSMCorruptionError``. ``*.sst`` files the
        manifest does not name (left by a crash before or after a manifest
        swap) are deleted.

        Raises:
            LSMCorruptionError: a manifest-named SSTable is missing or bad.
        """
        if self._data_dir is None:
            return

        self._v2_since = self._read_format_marker()
        manifest = self._recover_manifest()
        if manifest is None:
            found = sorted(p.name for p in self._data_dir.glob("*.sst"))
            if found and not self._recover:
                raise LSMCorruptionError(
                    f"LSM data_dir {self._data_dir} has {len(found)} SSTable "
                    f"file(s) but no MANIFEST; refusing to open (nothing was "
                    f"deleted). Open with recover=True to rebuild the manifest "
                    f"from the files found.")
            if found:
                # Unknown format without the marker: adopt everything.
                manifest = self._rebuild_manifest_from_files(
                    found, supersede_since=self._v2_since)
            else:
                # Fresh data_dir: publish an empty manifest now, so an SSTable
                # without a manifest can only mean corruption (a crash during
                # the first flush leaves a stray, not a manifest-less dir).
                manifest = {'version': 2, 'sstable_sequence': 0, 'wal_seq': 0,
                            'max_levels': self._max_levels, 'entries': []}
                self._publish_manifest_dict(manifest)
        named = set()
        skipped: List[str] = []
        corrupt: List[str] = []
        # Stray SST tmp files (crash before the rename): quarantine, never
        # delete (AUD8-4).
        self._quarantine_files(sorted(
            p.name for p in self._data_dir.glob("L*_*.sst.tmp")))
        if manifest is not None:
            self._sstable_sequence = manifest.get('sstable_sequence', 0)
            # Resume WAL numbering after the highest seq ever flushed so seqs
            # stay monotonic across truncate + reopen.
            self._wal_seq = int(manifest.get('wal_seq', 0))
            legacy = int(manifest.get('version', 1) or 1) < 2
            entries = list(manifest.get('entries', []))
            if legacy:
                # v1 listed files in lexicographic name order, which is wrong
                # once seq passes 999999: order each level by numeric seq.
                entries.sort(key=lambda e: (e.get('level', 0),
                                            self._order_of(e.get('file', '')),
                                            self._seq_of(e.get('file', ''))))
            for entry in entries:
                name = entry['file']
                level = entry['level']
                filepath = self._data_dir / name
                if not isinstance(level, int) or not 0 <= level < self._max_levels:
                    raise LSMCorruptionError(
                        f"LSM MANIFEST names {name} at level {level}, outside "
                        f"0..{self._max_levels - 1}")
                if not filepath.is_file():
                    if legacy and not self._recover:
                        # C6: a v1 manifest with a missing entry may be a
                        # crash mid-rewrite whose data sits in files it does
                        # not name. Never quarantine them: refuse instead.
                        raise LSMCorruptionError(
                            f"LSM MANIFEST (v1) names {name} but the file is "
                            f"missing; unnamed SSTables may hold its data. "
                            f"Refusing to open (nothing was moved or "
                            f"deleted). Open with recover=True to adopt the "
                            f"unnamed files.")
                    if self._recover:
                        # recover=True is lossy repair.
                        _log.warning("LSM MANIFEST (v%s) names missing %s; "
                                     "skipping it", manifest.get('version', 1), name)
                        skipped.append(name)
                        continue
                    raise LSMCorruptionError(
                        f"LSM MANIFEST names {name} but the file is missing. "
                        f"Open with recover=True to skip it (lossy).")
                try:
                    sstable = SSTable.load_from_file(
                        str(filepath), level=level,
                        bloom_fp_rate=self._bloom_fp_rate)
                except (OSError, ValueError, KeyError) as exc:
                    if not self._recover:
                        raise LSMCorruptionError(
                            f"LSM SSTable {name} is unreadable: {exc}. "
                            f"Open with recover=True to quarantine it "
                            f"(lossy).") from exc
                    # recover=True: lossy repair. Quarantine (never delete)
                    # and republish without it (AUD8-4).
                    _log.warning("LSM recover: SSTable %s is corrupt (%s); "
                                 "quarantining it", name, exc)
                    self._quarantine_files([name], corrupt=True)
                    corrupt.append(name)
                    continue
                sstable._file = name
                self._sstables[level].append(sstable)
                named.add(name)
            if (skipped or corrupt) and legacy:
                # C6 under recover=True: adopt every *.sst on disk (named or
                # not) instead of quarantining the unnamed ones, and publish
                # the new manifest only after all of them loaded.
                self._sstables = [[] for _ in range(self._max_levels)]
                found = sorted(p.name for p in self._data_dir.glob("*.sst"))
                # v1 files: seq is not age (v1 renumbered), never supersede.
                rebuilt = self._rebuild_manifest_from_files(
                    found, publish=False, supersede_since=None)
                named = set()
                for entry in rebuilt['entries']:
                    name = entry['file']
                    try:
                        sstable = SSTable.load_from_file(
                            str(self._data_dir / name), level=entry['level'],
                            bloom_fp_rate=self._bloom_fp_rate)
                    except (OSError, ValueError, KeyError) as exc:
                        raise LSMCorruptionError(
                            f"LSM SSTable {name} is unreadable: {exc}") from exc
                    sstable._file = name
                    self._sstables[entry['level']].append(sstable)
                    named.add(name)
                self._sstable_sequence = max(
                    [self._sstable_sequence, rebuilt['sstable_sequence']]
                    + [self._seq_of(n) for n in named])
                rebuilt['sstable_sequence'] = self._sstable_sequence
                rebuilt['wal_seq'] = self._wal_seq
                _log.warning("LSM recover: v1 MANIFEST had missing entries %s; "
                             "adopted %d file(s) found on disk", skipped, len(named))
                self._publish_manifest_dict(rebuilt)
            elif skipped or corrupt:
                # Republish so the missing entries are gone for good.
                self._sstable_sequence = max(
                    [self._sstable_sequence]
                    + [self._seq_of(n) for n in named | set(corrupt)])
                self._save_manifest()

        # Quarantine strays: unreferenced files from an interrupted change.
        strays = [p.name for p in self._data_dir.glob("*.sst") if p.name not in named]
        self._quarantine_files(strays)
        q = self.quarantine_stats()
        if q['files'] > QUARANTINE_WARN_FILES:
            _log.warning("LSM quarantine %s holds %d files (%d bytes); inspect "
                         "and remove them by hand", q['path'], q['files'], q['bytes'])

    @staticmethod
    def _seq_of(name: str) -> int:
        """Numeric seq of ``L{level}_{seq}[_o{order}].sst`` (-1 if unparsable)."""
        try:
            return int(name[:-4].split('_')[1]) if name.endswith('.sst') else -1
        except (IndexError, ValueError):
            return -1

    @classmethod
    def _order_of(cls, name: str) -> int:
        """Read-order key of a file: ``order`` from ``_o{order}`` else its seq.

        Only the lazy level-0 merge writes ``_o``; its output is newer by seq
        than the files it precedes but older by content.
        """
        if name.endswith('.sst'):
            parts = name[:-4].split('_')
            if len(parts) >= 3 and parts[2].startswith('o'):
                try:
                    return int(parts[2][1:])
                except ValueError:
                    pass
        return cls._seq_of(name)

    @_locked
    def quarantine_stats(self) -> Dict[str, Any]:
        """Report the ``quarantine/`` directory (oldest pruned past the cap).

        Returns:
            Dict with ``path``, ``files`` (count) and ``bytes`` (total size).
        """
        if self._data_dir is None:
            return {'path': None, 'files': 0, 'bytes': 0}
        qdir = self._data_dir / "quarantine"
        files = 0
        size = 0
        if qdir.is_dir():
            for p in qdir.iterdir():
                try:
                    if p.is_file():
                        files += 1
                        size += p.stat().st_size
                except OSError:
                    continue
        return {'path': str(qdir), 'files': files, 'bytes': size}

    _QSTAMP_RE = re.compile(r"\.q(\d+)$")
    _CORRUPT_RE = re.compile(r"\.corrupt\.q\d+$")
    _qstamp_lock = threading.Lock()
    _qstamp_last = 0

    @classmethod
    def _next_qstamp(cls) -> int:
        """Return a strictly increasing nanosecond quarantine stamp."""
        with cls._qstamp_lock:
            ns = max(time.time_ns(), cls._qstamp_last + 1)
            cls._qstamp_last = ns
            return ns

    def _seed_qstamp(self, qdir: Path) -> None:
        """Raise the stamp floor above every ``.q<ns>`` already in ``qdir``.

        Runs once per engine, so a wall clock that stepped backwards between
        sessions cannot give newer strays smaller (pruned-first) stamps.
        """
        if getattr(self, '_qstamp_seeded', False):
            return
        top = 0
        try:
            for p in qdir.iterdir():
                m = self._QSTAMP_RE.search(p.name)
                if m:
                    top = max(top, int(m.group(1)))
        except OSError as exc:
            _log.warning("LSM quarantine: could not scan %s for stamps (%s)", qdir, exc)
            return
        cls = type(self)
        with cls._qstamp_lock:
            if top > cls._qstamp_last:
                cls._qstamp_last = top
        self._qstamp_seeded = True

    def _sync_qdir(self, qdir: Path) -> None:
        """Best-effort fsync of the quarantine directory."""
        if self._sync_mode == 'none':
            return
        try:
            fd = os.open(str(qdir), os.O_RDONLY | getattr(os, 'O_DIRECTORY', 0))
        except OSError as exc:
            _log.warning("LSM quarantine: cannot open %s for fsync (%s)", qdir, exc)
            return
        try:
            os.fsync(fd)
        except OSError as exc:
            _log.warning("LSM quarantine: directory fsync failed (%s)", exc)
        finally:
            os.close(fd)

    def _quarantine_files(self, names: List[str], corrupt: bool = False) -> None:
        """Move unreferenced ``*.sst`` files into ``quarantine/`` (never delete).

        ``corrupt=True`` (a manifest-named SST that failed to load under
        ``recover=True``) names the destination ``<name>.corrupt.q<ns>``; such
        files may hold the only copy of acknowledged data and are never
        pruned (AUD8-4 round 2); remove them by hand after inspection.

        The quarantine time is part of the rename itself: the destination is
        ``<name>.q<ns>`` with a strictly increasing nanosecond stamp, so a
        crash cannot separate the move from its age (LSM-QUAR-STAMP).
        """
        if not names:
            return
        qdir = self._data_dir / "quarantine"
        qdir.mkdir(exist_ok=True)
        self._seed_qstamp(qdir)
        fresh = set()
        for name in names:
            tag = f"{name}.corrupt" if corrupt else name
            dest = qdir / f"{tag}.q{self._next_qstamp()}"
            while dest.exists():
                dest = qdir / f"{tag}.q{self._next_qstamp()}"
            try:
                (self._data_dir / name).replace(dest)
            except FileNotFoundError:
                continue
            fresh.add(dest.name)
        self._sync_qdir(qdir)
        self._sync_dir()
        self._prune_quarantine(protect=fresh)

    def _prune_quarantine(self, protect: Optional[Set[str]] = None) -> None:
        """Delete the oldest quarantined files beyond ``max_quarantine_files``.

        Age is the ``.q<ns>`` stamp in the file name (set atomically by the
        quarantine rename); legacy files without a stamp fall back to mtime.
        Files in ``protect`` (just quarantined) are never pruned by this call.
        Corrupt quarantined SSTs (``*.corrupt.q<ns>``) are never pruned and do
        not count toward the cap (AUD8-4 round 2).
        """
        protect = protect or set()
        qdir = self._data_dir / "quarantine"
        if not qdir.is_dir():
            return
        files = []
        for p in qdir.iterdir():
            try:
                if p.is_file() and p.name not in protect \
                        and not self._CORRUPT_RE.search(p.name):
                    m = self._QSTAMP_RE.search(p.name)
                    age = int(m.group(1)) if m else p.stat().st_mtime_ns
                    files.append((age, p.name, p))
            except OSError:
                continue
        protect = {n for n in protect if not self._CORRUPT_RE.search(n)}
        excess = len(files) + len(protect) - self._max_quarantine_files
        excess = min(excess, len(files))
        if excess <= 0:
            return
        files.sort()
        for _, name, p in files[:excess]:
            try:
                p.unlink()
            except OSError as exc:
                _log.warning("LSM quarantine prune: could not remove %s (%s)", name, exc)
        self._sync_qdir(qdir)
        _log.warning("LSM quarantine over its cap (%d): pruned the %d oldest file(s)",
                     self._max_quarantine_files, excess)

    def _rebuild_manifest_from_files(self, names: List[str],
                                     publish: bool = True,
                                     supersede_since: Optional[int] = None
                                     ) -> Dict[str, Any]:
        """``recover=True``: publish a manifest naming every parseable SSTable.

        Level and order come from ``L{level}_{seq}[_o{order}].sst`` (order
        key ascending = oldest first, matching read order; see ``_order_of``).
        With ``publish=False`` the manifest is only returned (the caller
        publishes it after loading every file). Files whose name does not parse,
        whose level is out of range, or whose content is unreadable are left
        out (and so quarantined by the caller).

        ``supersede_since``: the ``LSM_FORMAT`` marker's ``v2_since``. Only a
        file with seq above it (written by a v2 compaction, which consumes
        every live file of its two levels) may supersede another. None (v1
        manifest, or no marker) disables the filter and adopts everything:
        the v1 rebuild renumbered files, so seq order is not data age there.
        """
        parsed = []
        for name in names:
            stem = name[:-4]
            parts = stem.split('_')
            try:
                level = int(parts[0][1:]) if parts[0].startswith('L') else -1
                seq = int(parts[1])
            except (IndexError, ValueError):
                continue
            if len(parts) > 3 or (len(parts) == 3 and (
                    not parts[2].startswith('o') or not parts[2][1:].isdigit())):
                continue
            if not 0 <= level < self._max_levels:
                continue
            try:
                SSTable.load_from_file(str(self._data_dir / name), level=level)
            except (OSError, ValueError, KeyError) as exc:
                # Unreadable: never prunable (AUD8-4 round 2).
                _log.warning("LSM recover: %s is unreadable (%s); quarantining "
                             "it as corrupt", name, exc)
                self._quarantine_files([name], corrupt=True)
                continue
            parsed.append((level, seq, name))  # seq = creation order
        # Exclude files a compaction superseded: a compaction into level D
        # (D >= 1) replaces every level-D and level-(D-1) file older than its
        # output, so any such file with a lower seq than the newest level-D
        # file is obsolete (a crash between the manifest and the unlink).
        newest = {}
        if supersede_since is not None:
            for level, seq, _ in parsed:
                if seq > supersede_since:
                    newest[level] = max(newest.get(level, -1), seq)
        kept = []
        for level, seq, name in parsed:
            for d in (level, level + 1):
                if d >= 1 and newest.get(d, -1) > seq:
                    _log.warning("LSM recover: %s is superseded by a newer "
                                 "L%d file; quarantining it", name, d)
                    break
            else:
                kept.append((level, seq, name))
        # Read order within a level: the order key (C1: a lazy-merge output
        # sorts before the level-0 files written after its inputs), then seq.
        parsed = sorted(kept, key=lambda x: (x[0], self._order_of(x[2]), x[1]))
        manifest = {
            'version': 2,
            'sstable_sequence': max([q for _, q, _ in parsed] + [0]),
            'wal_seq': 0,
            'max_levels': self._max_levels,
            'entries': [{'file': n, 'level': lv} for lv, _, n in parsed],
            'recovered': True,
        }
        if publish:
            self._publish_manifest_dict(manifest)
        return manifest

    # ------------------------------------------------------------------
    # Merge-on-read (Priority 11b)
    # ------------------------------------------------------------------

    @_locked
    def get_merge_on_read(self, key: str) -> Optional[Any]:
        """Lookup with merge-on-read: lazily merge overlapping SSTables.

        Instead of eagerly compacting, when we detect overlapping SSTables
        during a read, we merge them in the background after returning
        the result. This reduces write amplification.

        Args:
            key: The key to look up.

        Returns:
            The value if found, None if not found or deleted.
        """
        self._stats['reads'] += 1

        # 1. Check memtable first
        if key in self._memtable:
            value = self._memtable[key]
            self._stats['memtable_hits'] += 1
            if value is self._TOMBSTONE:
                return None
            return value

        # 2. Search SSTables, tracking which ones we touch
        result = None
        touched_level = None

        stats = self._stats
        probed = False
        maybe = False
        for level in range(self._max_levels):
            for sstable in reversed(self._sstables[level]):
                probed = True
                stats['sstables_searched'] += 1
                ss_stats = sstable._stats
                hits_before = ss_stats['bloom_hits']

                value = sstable.get(key)

                if value is not None:
                    stats['bloom_filter_checks'] += 1
                    stats['bloom_filter_hits'] += 1
                    if value is self._TOMBSTONE:
                        return None
                    result = value
                    touched_level = level
                    break
                if ss_stats['bloom_hits'] != hits_before:
                    maybe = True

            if result is not None:
                break

        if probed and result is None:
            stats['bloom_filter_checks'] += 1
            if maybe:
                stats['bloom_filter_false_positives'] += 1
            else:
                stats['bloom_filter_true_negatives'] += 1

        # 3. If we had to search multiple SSTables at level 0,
        #    trigger lazy merge to reduce future lookups
        if len(self._sstables[0]) > 3:
            try:
                self._lazy_merge_level0()
            except Exception as exc:     # an optimisation: never fail a read
                self._stats['auto_compaction_failures'] += 1
                _log.warning("LSM lazy level-0 merge failed: %s", exc)

        return result

    def _lazy_merge_level0(self) -> None:
        """Lazily merge overlapping SSTables at level 0.

        Level 0 SSTables can have overlapping key ranges (unlike
        higher levels). When there are too many, merge the oldest
        two into one to reduce read amplification.
        """
        if len(self._sstables[0]) <= 2:
            return

        # Merge the two oldest (first) SSTables at level 0
        oldest = self._sstables[0][:2]
        merged_data: Dict[str, Any] = {}
        for sst in oldest:
            for key, value in sst.scan():
                merged_data[key] = value

        if merged_data:
            new_sst = SSTable(
                data=merged_data,
                level=0,
                bloom_fp_rate=self._bloom_fp_rate
            )
            # C1: the output must sort before the level-0 files it precedes
            # in a recover=True rebuild. Its seq is the newest (unique), so
            # it carries an explicit order key: the newest input's order.
            # Every remaining level-0 file was written after both inputs, so
            # its order is higher; a leftover input (crash before unlink)
            # sorts at or before the output, which already holds its data.
            new_sst._order = max(self._order_of(getattr(t, '_file', None) or '')
                                 for t in oldest)
            new_levels = [list(lv) for lv in self._sstables]
            new_levels[0] = [new_sst] + self._sstables[0][2:]
            self._install_levels(new_levels, [new_sst])

    @_locked
    def prefix_scan(self, prefix: str) -> List[Tuple[str, Any]]:
        """Scan all keys with the given prefix.

        Uses fence pointers to skip SSTables whose key ranges don't
        overlap with the prefix range.

        Args:
            prefix: Key prefix to search for.

        Returns:
            List of (key, value) tuples for matching keys.
        """
        # The end key for prefix scan is the prefix with the last char incremented
        if not prefix:
            return self.scan()

        end_key = prefix[:-1] + chr(ord(prefix[-1]) + 1)
        return self.scan(start_key=prefix, end_key=end_key)
