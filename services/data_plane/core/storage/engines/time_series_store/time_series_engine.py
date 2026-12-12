"""Time-Series Storage Engine - Optimized for timestamped data with retention and downsampling."""

import json
import math
import os
import re
import sys
import threading
import time
import struct
from typing import Any, Dict, List, Optional, Tuple
import bisect
import copy
from fractions import Fraction
from services.data_plane.core.storage.path_safety import safe_join, stem_to_name
from services.data_plane.core.storage.engines.column_store import durable_io as _dio
from services.data_plane.core.storage.engines.column_store.durable_io import atomic_write_bytes


def _ts_key(x):
    """Extract timestamp from a data point tuple for bisect key functions."""
    return x[0]


class TimeSeriesCompressor:
    """Compress time-series data using delta-of-delta for timestamps
    and XOR-based encoding for float values (Gorilla-style)."""

    # Variable-length encoding markers for delta-of-delta
    _MARKER_1BYTE = 0x00   # delta-of-delta fits in 1 signed byte (-128..127)
    _MARKER_2BYTE = 0x01   # delta-of-delta fits in 2 signed bytes (-32768..32767)
    _MARKER_4BYTE = 0x02   # delta-of-delta fits in 4 signed bytes

    # Format v2 (2026-11-09): MAGIC_V2 + mode byte. The legacy (v1) format
    # starts with a '>I' point count; MAGIC_V2 read as a count would be
    # ~1.4e9 points, which a v1 blob can never hold in practice.
    # v1 rounded fractional dods to int and overflowed int32 (struct.error).
    MAGIC_V2 = b'TSC\x02'
    _MODE_DOD = 0x00   # integral timestamps, dod as 1/2/4/8-byte ints
    _MODE_RAW = 0x01   # raw float64 timestamps (non-integral or huge)
    _MARKER_8BYTE = 0x03
    _MAX_EXACT = 2 ** 53

    def compress(self, points: List[Tuple[float, float]]) -> bytes:
        """Compress time-series points (lossless, format v2).

        Integral timestamps (|ts| < 2**53) use delta-of-delta encoding with
        up to int64 dods; otherwise timestamps are stored raw as float64.
        Values use XOR encoding.

        Args:
            points: List of (timestamp, value) tuples, ordered by timestamp.

        Returns:
            Compressed bytes.

        Raises:
            InvalidPointError: a timestamp or value is not a finite int/float
                (checked before encoding, so no raw ``struct.error``).
        """
        for ts, val in points:
            for what, x in (("Timestamp", ts), ("Value", val)):
                if isinstance(x, bool) or not isinstance(x, (int, float)):
                    raise InvalidPointError(
                        f"{what} must be int or float, got {type(x).__name__}")
                try:
                    finite = math.isfinite(x)
                except OverflowError:
                    finite = False
                if not finite:
                    raise InvalidPointError(f"{what} must be finite, got {x!r}")
        buf = bytearray(self.MAGIC_V2)
        ints = []
        mode = self._MODE_DOD
        for ts, _v in points:
            # -0.0 is integral but int() drops its sign, so store it raw.
            if (float(ts).is_integer() and abs(ts) < self._MAX_EXACT
                    and math.copysign(1.0, ts) > 0):
                ints.append(int(ts))
            else:
                mode = self._MODE_RAW
                break
        buf.append(mode)
        buf.extend(struct.pack('>I', len(points)))
        if not points:
            return bytes(buf)
        val0 = points[0][1]
        buf.extend(struct.pack('>d', val0))
        if mode == self._MODE_RAW:
            for ts, _v in points:
                buf.extend(struct.pack('>d', ts))
        else:
            buf.extend(struct.pack('>q', ints[0]))
            prev_delta = 0
            for i in range(1, len(ints)):
                delta = ints[i] - ints[i - 1]
                self._encode_dod(buf, delta - prev_delta)
                prev_delta = delta
        prev_val = val0
        for _ts, val in points[1:]:
            self._encode_xor_value(buf, prev_val, val)
            prev_val = val
        return bytes(buf)

    def decompress(self, data: bytes) -> List[Tuple[float, float]]:
        """Decompress bytes from compress() (v2) or the legacy v1 format.

        Raises:
            struct.error, IndexError: truncated/corrupt data.
            ValueError: unknown v2 mode byte.
        """
        if bytes(data[:4]) == self.MAGIC_V2:
            return self._decompress_v2(data)
        return self._decompress_v1(data)

    def _decompress_v2(self, data: bytes) -> List[Tuple[float, float]]:
        mode = data[4]
        count, = struct.unpack_from('>I', data, 5)
        offset = 9
        if count == 0:
            return []
        if mode not in (self._MODE_DOD, self._MODE_RAW):
            raise ValueError(f"Unknown compression mode {mode}")
        val0, = struct.unpack_from('>d', data, offset)
        offset += 8
        if mode == self._MODE_RAW:
            tss = list(struct.unpack_from(f'>{count}d', data, offset))
            offset += 8 * count
        else:
            ts, = struct.unpack_from('>q', data, offset)
            offset += 8
            tss = [float(ts)]
            delta = 0
            for _ in range(1, count):
                dod, offset = self._decode_dod(data, offset)
                delta += dod
                ts += delta
                tss.append(float(ts))
        vals = [val0]
        for _ in range(1, count):
            v, offset = self._decode_xor_value(data, offset, vals[-1])
            vals.append(v)
        return list(zip(tss, vals))

    def _decompress_v1(self, data: bytes) -> List[Tuple[float, float]]:
        """Decode the legacy v1 format (kept for old blobs)."""
        offset = 0

        # Read number of points
        count, = struct.unpack_from('>I', data, offset)
        offset += 4

        if count == 0:
            return []

        # First point
        ts0, = struct.unpack_from('>d', data, offset)
        offset += 8
        val0, = struct.unpack_from('>d', data, offset)
        offset += 8

        points = [(ts0, val0)]

        if count == 1:
            return points

        # Second point: read delta and XOR value
        prev_delta, = struct.unpack_from('>d', data, offset)
        offset += 8
        ts1 = ts0 + prev_delta
        val1, offset = self._decode_xor_value(data, offset, val0)
        points.append((ts1, val1))

        # Remaining points
        prev_ts = ts1
        prev_val = val1
        for _ in range(2, count):
            dod, offset = self._decode_dod(data, offset)
            delta = prev_delta + dod
            ts = prev_ts + delta
            val, offset = self._decode_xor_value(data, offset, prev_val)

            points.append((ts, val))

            prev_delta = delta
            prev_ts = ts
            prev_val = val

        return points

    def get_compression_ratio(self, points: List[Tuple[float, float]]) -> float:
        """Calculate compression ratio for the given points.

        Args:
            points: List of (timestamp, value) tuples.

        Returns:
            Compression ratio (original_size / compressed_size).
            Returns 1.0 if no points are provided.
        """
        if not points:
            return 1.0

        original_size = len(points) * 16  # 8 bytes timestamp + 8 bytes value
        compressed = self.compress(points)
        compressed_size = len(compressed)

        if compressed_size == 0:
            return 1.0

        return original_size / compressed_size

    def _encode_dod(self, buf: bytearray, dod: float) -> None:
        """Encode a delta-of-delta value with variable-length encoding.

        Args:
            buf: Buffer to append to.
            dod: Delta-of-delta value.
        """
        dod_int = int(dod)  # v2 callers pass exact ints

        if -128 <= dod_int <= 127:
            buf.append(self._MARKER_1BYTE)
            buf.extend(struct.pack('>b', dod_int))
        elif -32768 <= dod_int <= 32767:
            buf.append(self._MARKER_2BYTE)
            buf.extend(struct.pack('>h', dod_int))
        elif -2 ** 31 <= dod_int < 2 ** 31:
            buf.append(self._MARKER_4BYTE)
            buf.extend(struct.pack('>i', dod_int))
        else:
            buf.append(self._MARKER_8BYTE)
            buf.extend(struct.pack('>q', dod_int))

    def _decode_dod(self, data: bytes, offset: int) -> Tuple[int, int]:
        """Decode a delta-of-delta value.

        Args:
            data: Compressed data buffer.
            offset: Current read offset.

        Returns:
            Tuple of (dod_value, new_offset).
        """
        marker = data[offset]
        offset += 1

        if marker == self._MARKER_1BYTE:
            dod, = struct.unpack_from('>b', data, offset)
            return dod, offset + 1
        elif marker == self._MARKER_2BYTE:
            dod, = struct.unpack_from('>h', data, offset)
            return dod, offset + 2
        elif marker == self._MARKER_4BYTE:
            dod, = struct.unpack_from('>i', data, offset)
            return dod, offset + 4
        elif marker == self._MARKER_8BYTE:
            dod, = struct.unpack_from('>q', data, offset)
            return dod, offset + 8
        raise ValueError(f"Unknown delta-of-delta marker {marker}")

    def _encode_xor_value(self, buf: bytearray, prev_val: float, cur_val: float) -> None:
        """Encode a float value using XOR with the previous value.

        Args:
            buf: Buffer to append to.
            prev_val: Previous float value.
            cur_val: Current float value.
        """
        prev_bits = struct.pack('>d', prev_val)
        cur_bits = struct.pack('>d', cur_val)

        # XOR the raw bytes
        xor_bytes = bytes(a ^ b for a, b in zip(prev_bits, cur_bits))

        # Check if XOR is zero (values are identical)
        if all(b == 0 for b in xor_bytes):
            buf.append(0x00)  # Flag: same value
        else:
            buf.append(0x01)  # Flag: different value
            buf.extend(xor_bytes)

    def _decode_xor_value(self, data: bytes, offset: int, prev_val: float) -> Tuple[float, int]:
        """Decode an XOR-encoded float value.

        Args:
            data: Compressed data buffer.
            offset: Current read offset.
            prev_val: Previous float value for XOR reconstruction.

        Returns:
            Tuple of (decoded_value, new_offset).
        """
        flag = data[offset]
        offset += 1

        if flag == 0x00:
            # Same value as previous
            return prev_val, offset
        else:
            # XOR with previous to reconstruct
            prev_bits = struct.pack('>d', prev_val)
            xor_bytes = data[offset:offset + 8]
            offset += 8

            reconstructed = bytes(a ^ b for a, b in zip(prev_bits, xor_bytes))
            val, = struct.unpack('>d', reconstructed)
            return val, offset


_RESOLUTION_RE = re.compile(r'[0-9]+[smhd]', re.ASCII)
MAX_RESOLUTION_SECONDS = 366 * 86400

_AGGREGATIONS = ('avg', 'sum', 'min', 'max', 'count')


MAX_METRIC_NAME_LEN = 255
MAX_TAGS = 64
MAX_TAG_KEY_LEN = 256
MAX_TAG_VALUE_LEN = 4096
# Default cap on raw points held per metric (TSA-8); None = unlimited.
DEFAULT_MAX_POINTS = 10_000_000
_MAX_FLOAT_INT = int(sys.float_info.max)  # ints beyond this overflow float()


def _validate_metric(metric: Any, strict: bool = True) -> None:
    """Raise unless ``metric`` is a non-empty str.

    With ``strict`` (new writes, TSA-10) the name must also be at most
    ``MAX_METRIC_NAME_LEN`` chars with no NUL/control characters. Loading
    stored data uses ``strict=False`` so existing metrics stay readable.
    """
    if not isinstance(metric, str):
        raise TypeError(f"Metric name must be a str, got {type(metric).__name__}")
    if not metric:
        raise ValueError("Metric name must be non-empty")
    if strict:
        if len(metric) > MAX_METRIC_NAME_LEN:
            raise ValueError(f"Metric name longer than {MAX_METRIC_NAME_LEN} characters")
        if any(ord(c) < 0x20 or 0x7f <= ord(c) <= 0x9f for c in metric):
            raise ValueError("Metric name must not contain NUL or control characters")


def _check_number(name: str, x: Any) -> None:
    """Raise InvalidPointError unless ``x`` is a finite real in float range."""
    if isinstance(x, bool) or not isinstance(x, (int, float)):
        raise InvalidPointError(f"{name} must be int or float, got {type(x).__name__}")
    if isinstance(x, int):
        if abs(x) > _MAX_FLOAT_INT:
            raise InvalidPointError(f"{name} is outside the float range")
    elif not math.isfinite(x):
        raise InvalidPointError(f"{name} must be finite, got {x!r}")


def _validate_tags(tags: Any) -> Dict:
    """Return a copy of ``tags`` after TSA-3 checks (str keys, JSON scalar values)."""
    if tags is None:
        return {}
    if not isinstance(tags, dict):
        raise InvalidPointError(f"Tags must be a dict or None, got {type(tags).__name__}")
    if len(tags) > MAX_TAGS:
        raise InvalidPointError(f"At most {MAX_TAGS} tags per point")
    for k, v in tags.items():
        if not isinstance(k, str):
            raise InvalidPointError(f"Tag keys must be str, got {type(k).__name__}")
        if len(k) > MAX_TAG_KEY_LEN:
            raise InvalidPointError(f"Tag key longer than {MAX_TAG_KEY_LEN} characters")
        if v is None or isinstance(v, bool):
            continue
        if isinstance(v, str):
            if len(v) > MAX_TAG_VALUE_LEN:
                raise InvalidPointError(f"Tag value longer than {MAX_TAG_VALUE_LEN} characters")
        elif isinstance(v, (int, float)):
            _check_number("Tag value", v)
        else:
            raise InvalidPointError(
                f"Tag values must be str, int, float, bool or None, got {type(v).__name__}")
    return dict(tags)


class InvalidPointError(ValueError, TypeError):
    """Invalid timestamp/value (non-numeric, bool, NaN, inf).

    A ValueError (fail-closed contract) that is also a TypeError so older
    callers catching TypeError keep working.
    """


def _validate_point(timestamp: Any, value: Any, tags: Any,
                    strict_tags: bool = True) -> Tuple[float, float, Dict]:
    """Validate one point and return the normalised ``(ts, value, tags)`` tuple.

    ``strict_tags=False`` (used when loading stored data) only requires
    tags to be a dict, so points written before TSA-3 still load.

    Raises:
        InvalidPointError: any invalid timestamp, value or tags.
    """
    _check_number("Timestamp", timestamp)
    _check_number("Value", value)
    if strict_tags:
        return (timestamp, value, _validate_tags(tags))
    if tags is not None and not isinstance(tags, dict):
        raise InvalidPointError(f"Tags must be a dict or None, got {type(tags).__name__}")
    return (timestamp, value, dict(tags) if tags else {})


def _check_bound(name: str, x: Any) -> None:
    """Raise ValueError unless a read bound is a real number (TSA-5).

    NaN is refused; -inf/+inf are allowed as open bounds (existing callers
    use ``read_range(m, -inf, inf)`` for the whole series).
    """
    if isinstance(x, bool) or not isinstance(x, (int, float)):
        raise ValueError(f"{name} must be int or float, got {type(x).__name__}")
    if isinstance(x, float) and math.isnan(x):
        raise ValueError(f"{name} must not be NaN")


def _copy_points(points) -> List[Tuple[float, float, Dict]]:
    """Copy each point's tags so callers cannot mutate stored state (TSA-2).

    Validated tags hold only scalars (one-level copy). Legacy snapshots
    loaded leniently may hold list/dict values, which are deep-copied
    (TSA-2-F1).
    """
    out = []
    for ts, val, tags in points:
        if any(isinstance(v, (list, dict)) for v in tags.values()):
            out.append((ts, val, copy.deepcopy(tags)))
        else:
            out.append((ts, val, dict(tags)))
    return out


def _bucket_start(timestamp: Any, resolution_seconds: int) -> int:
    """Floor ``timestamp`` to its bucket start (TSA-7).

    Buckets are ``[k*res, (k+1)*res)`` aligned to the Unix epoch (UTC):
    floor-based, so negative and fractional timestamps land in the bucket
    that contains them. Int timestamps use exact int floor division (no
    float rounding, so 10**18 stays exact); floats use float floor
    division, which is correctly rounded at bucket boundaries.
    """
    if isinstance(timestamp, int):
        return (timestamp // resolution_seconds) * resolution_seconds
    return int(timestamp // resolution_seconds) * resolution_seconds


class MaxPointsExceededError(InvalidPointError):
    """A write would push a metric past ``max_points`` (TSA-8); nothing written."""


def _exact_sum(values: List[float]) -> Fraction:
    """Exact sum of finite floats as a Fraction (TSA-4-F2).

    Each float is ``mantissa * 2**exp`` with an integer 53-bit mantissa;
    mantissas are summed per exponent in small ints and combined once, so
    the cost is a few hundred ns per point instead of one Fraction add.
    The value equals ``sum(Fraction(v) for v in values)`` exactly.
    """
    frexp, ldexp = math.frexp, math.ldexp
    by_exp: Dict[int, int] = {}
    get = by_exp.get
    exact_int = 0
    for v in values:
        if type(v) is int:
            # Ints wider than 53 bits would be rounded by frexp; add exactly.
            exact_int += v
            continue
        m, e = frexp(v)
        if not math.isfinite(m):
            Fraction(v)  # raises like the old rational path
        by_exp[e] = get(e, 0) + int(ldexp(m, 53))
    if not by_exp:
        return Fraction(exact_int)
    emin = min(by_exp)
    total = 0
    for e, m in by_exp.items():
        total += m << (e - emin)
    emin -= 53
    if emin >= 0:
        return Fraction((total << emin) + exact_int)
    return Fraction(total + (exact_int << -emin), 1 << -emin)


class TimeSeriesStorageEngine:
    """Time-series optimized storage with retention policies and downsampling.

    Thread safety: every mutate+persist step for a metric runs under that
    metric's ``RLock``.

    Durability: with ``data_dir`` each metric has a snapshot ``<metric>.ts``
    (JSON, carries ``applied_seq``) and an append-only log ``<metric>.tslog``
    (CRC-framed records, see ``durable_io``). Each write appends one record
    per call/batch (O(batch), one fsync with ``sync_mode='fsync'``); once the
    log passes ``COMPACT_RECORDS`` records or ``COMPACT_BYTES`` bytes it is
    compacted into a new snapshot (atomic replace) and truncated. Replay
    skips records with ``seq <= applied_seq``, so a crash between snapshot
    and truncate is idempotent. ``write_batch`` is the high-throughput path
    under fsync (one fsync per batch instead of per point).

    Load errors are per metric: a corrupt metric is reported in
    ``self.load_errors`` (and ``get_stats()['load_errors']``), refuses
    writes, and does not block other metrics.
    """

    # Compaction thresholds (chosen by benchmark, see README): a snapshot
    # rewrite costs O(points in the metric), so these bound log replay time
    # while keeping the rewrite cost amortised.
    # 100k single writes (sync none): N=1024 2.75s, 4096 0.90s, 16384 0.56s,
    # 65536 0.43s; reopen 0.10-0.25s. 16384 keeps replay short.
    COMPACT_RECORDS = 16384
    COMPACT_BYTES = 8 * 1024 * 1024

    def __init__(self, retention_seconds: int = 7 * 24 * 3600,
                 segment_duration: int = 3600,
                 enable_downsampling: bool = True,
                 data_dir: Optional[str] = None,
                 sync_mode: str = 'fsync',
                 max_points: Optional[int] = DEFAULT_MAX_POINTS):
        """Initialize time-series storage engine.

        Args:
            retention_seconds: Data retention period in seconds (default: 7 days)
            segment_duration: Duration of each segment in seconds (default: 1 hour);
                only used for the ``total_segments`` statistic.
            enable_downsampling: Enable automatic downsampling (default: True)
            data_dir: Optional directory for disk persistence. When None, stays
                      fully in-memory (default: None)
            sync_mode: 'fsync' (default) or 'none' (skip fsyncs; rename stays atomic)
            max_points: Maximum raw points per metric (default 10,000,000;
                None = unlimited). A write that would exceed it raises
                ``MaxPointsExceededError`` and writes nothing. Not enforced
                when loading existing files. All points live in RAM and
                compaction/retention/downsample rewrite the full snapshot,
                so this also bounds that rewrite.

        Raises:
        Corrupt metric files never raise here; see ``load_errors``.
        """
        if sync_mode not in ('fsync', 'none'):
            raise ValueError(f"sync_mode must be 'fsync' or 'none', got {sync_mode!r}")
        if max_points is not None and (isinstance(max_points, bool)
                                       or not isinstance(max_points, int) or max_points < 1):
            raise ValueError(f"max_points must be a positive int or None, got {max_points!r}")
        self._max_points = max_points
        self._retention_seconds = retention_seconds
        self._segment_duration = segment_duration
        self._enable_downsampling = enable_downsampling
        self._data_dir = data_dir
        self._sync = sync_mode == 'fsync'

        # Data structure: metric_name -> [(timestamp, value, tags), ...] sorted by timestamp
        self._data: Dict[str, List[Tuple[float, float, Dict]]] = {}

        # Downsampled data: (metric_name, resolution) -> [(bucket_start, aggregated_value), ...]
        self._downsampled: Dict[Tuple[str, str], List[Tuple[float, float]]] = {}
        # Aggregation used for each downsampled series, and which are stale
        self._ds_agg: Dict[Tuple[str, str], str] = {}
        self._ds_stale: set = set()
        # Per-metric write generation, bumped on every raw-data change so
        # downsample() can aggregate a snapshot outside the lock (TSA-4-F2).
        self._data_gen: Dict[str, int] = {}

        self._locks: Dict[str, threading.RLock] = {}
        self._locks_guard = threading.Lock()

        self._stats_lock = threading.Lock()
        # Per-metric append log state (guarded by the metric lock)
        self._logs: Dict[str, Any] = {}
        self._poisoned: Dict[str, str] = {}
        self._seq: Dict[str, int] = {}
        self._log_records: Dict[str, int] = {}
        self._log_bytes: Dict[str, int] = {}
        self.load_errors: Dict[str, str] = {}
        self._stats = {
            'compactions': 0,
            'compaction_errors': 0,
            'points_written': 0,
            'points_read': 0,
            'retention_runs': 0,
            'points_deleted': 0,
            'downsampling_runs': 0,
        }

        # If data_dir is set, create it and load persisted metrics
        # metric -> on-disk file stem it was loaded from (AUD8-6 r3)
        self._stems: Dict[str, str] = {}
        if self._data_dir is not None:
            os.makedirs(self._data_dir, exist_ok=True)
            self._load_metrics()

    def _lock(self, metric: str) -> threading.RLock:
        """Return the RLock guarding ``metric``."""
        with self._locks_guard:
            lock = self._locks.get(metric)
            if lock is None:
                lock = self._locks[metric] = threading.RLock()
            return lock

    def _bump(self, key: str, n: int = 1) -> None:
        """Thread-safe stats increment."""
        with self._stats_lock:
            self._stats[key] = self._stats.get(key, 0) + n

    def close(self) -> None:
        """Close cached log handles (the engine stays usable; handles reopen lazily)."""
        for metric in list(self._logs):
            with self._lock(metric):
                f = self._logs.pop(metric, None)
                if f is not None:
                    f.close()

    def _metric_path(self, metric: str, suffix: str) -> str:
        """``<stem><suffix>`` for ``metric``: the stem it was loaded from (a
        legacy ``~`` or raw spelling keeps its file, AUD8-6 r3), else the
        current encoding."""
        stem = self._stems.get(metric)
        if stem is not None:
            return os.path.join(self._data_dir, stem + suffix)
        return safe_join(self._data_dir, metric, suffix)

    def _log_path(self, metric: str) -> str:
        return self._metric_path(metric, ".tslog")

    def _log_handle(self, metric: str):
        """Return the open append handle of ``metric``'s log (caller holds the lock)."""
        if metric in self._poisoned:
            raise RuntimeError(
                f"Metric {metric!r} is read-only until reopen: {self._poisoned[metric]}")
        f = self._logs.get(metric)
        if f is None:
            f, records, good_end = _dio.open_log_truncated(self._log_path(metric), self._sync)
            if any(seq > self._seq.get(metric, 0) for seq, _ in records):
                # Only reachable if the file appeared after load; never drop it.
                f.close()
                raise RuntimeError(f"Unexpected records in log of metric {metric!r}")
            self._logs[metric] = f
            self._log_records[metric] = 0
            self._log_bytes[metric] = good_end
            self._seq.setdefault(metric, 0)
        return f

    def write_point(self, metric: str, timestamp: float, value: float,
                    tags: Optional[Dict[str, str]] = None) -> None:
        """Write a single data point.

        Args:
            metric: Metric name (non-empty str)
            timestamp: Unix timestamp (int/float, finite)
            value: Numeric value (int/float, not bool)
            tags: Optional tags for categorization

        Raises:
            TypeError, ValueError: invalid input; the engine is left unchanged.
        """
        _validate_metric(metric, strict=not isinstance(metric, str) or metric not in self._stems)
        point = _validate_point(timestamp, value, tags)
        self._write_points(metric, [point])

    def write_batch(self, metric: str, points: List[Tuple[float, float, Optional[Dict]]]) -> None:
        """Write multiple points, all-or-nothing.

        Args:
            metric: Metric name
            points: List of (timestamp, value, tags) or (timestamp, value) tuples

        Raises:
            TypeError, ValueError: any invalid point; nothing is written.
        """
        _validate_metric(metric, strict=not isinstance(metric, str) or metric not in self._stems)
        validated = []
        for i, p in enumerate(points):
            if not isinstance(p, (tuple, list)) or len(p) not in (2, 3):
                raise TypeError(f"Point #{i} must be a (timestamp, value[, tags]) tuple, got {p!r}")
            validated.append(_validate_point(p[0], p[1], p[2] if len(p) == 3 else None))
        if validated:
            self._write_points(metric, validated)

    def _write_points(self, metric: str, points: List[Tuple[float, float, Dict]]) -> None:
        """Insert validated points and append one log record.

        On a failed append the log is truncated back to its previous size and
        the inserted points are removed from memory.
        """
        with self._lock(metric):
            if metric in self.load_errors:
                raise RuntimeError(
                    f"Metric {metric!r} failed to load and is read-only: {self.load_errors[metric]}")
            if (self._max_points is not None
                    and len(self._data.get(metric, ())) + len(points) > self._max_points):
                raise MaxPointsExceededError(
                    f"Metric {metric!r} would exceed max_points={self._max_points}")
            existed = metric in self._data
            data = self._data.setdefault(metric, [])
            for point in points:
                bisect.insort(data, point, key=_ts_key)
            self._invalidate_downsampled(metric)
            if self._data_dir is not None:
                prev_size = None
                try:
                    f = self._log_handle(metric)
                    prev_size = self._log_bytes[metric]
                    seq = self._seq[metric] + 1
                    rec = {"m": metric, "p": [[ts, val, tags] for ts, val, tags in points]}
                    n = _dio.append_records(f, [(seq, rec)], self._sync)
                except BaseException:
                    if prev_size is not None:
                        try:
                            _dio.truncate_log(self._logs[metric], prev_size, self._sync)
                        except Exception as te:
                            # Unrepaired tail: never append after it. Read-only
                            # until the engine is reopened (load truncates it).
                            self._poisoned[metric] = f"log tail truncate failed: {te!r}"
                            bad = self._logs.pop(metric, None)
                            try:
                                bad.close()
                            except Exception:
                                pass
                    self._remove_points(metric, points, existed)
                    raise
                self._seq[metric] = seq
                self._log_records[metric] += 1
                self._log_bytes[metric] += n
                if (self._log_records[metric] >= self.COMPACT_RECORDS
                        or self._log_bytes[metric] >= self.COMPACT_BYTES):
                    try:
                        self._compact(metric)
                    except Exception:
                        # The write is already durable in the log; retry later.
                        self._bump('compaction_errors')
        self._bump('points_written', len(points))

    def _remove_points(self, metric: str, points: List[Tuple[float, float, Dict]],
                       existed: bool) -> None:
        """Undo an in-memory insert of ``points`` (matched by identity)."""
        data = self._data.get(metric, [])
        for point in points:
            lo = bisect.bisect_left(data, point[0], key=_ts_key)
            hi = bisect.bisect_right(data, point[0], key=_ts_key)
            for i in range(lo, hi):
                if data[i] is point:
                    del data[i]
                    break
        if not existed and not data:
            self._data.pop(metric, None)
        self._invalidate_downsampled(metric)

    def _invalidate_downsampled(self, metric: str) -> None:
        """Mark every downsampled series of ``metric`` stale."""
        self._data_gen[metric] = self._data_gen.get(metric, 0) + 1
        for key in self._downsampled:
            if key[0] == metric:
                self._ds_stale.add(key)

    def _refresh_downsampled(self, metric: str) -> None:
        """Recompute stale downsampled series of ``metric`` from raw data."""
        for key in [k for k in self._ds_stale if k[0] == metric]:
            self._downsampled[key] = self._compute_downsample(
                metric, key[1], self._ds_agg.get(key, 'avg'))
            self._ds_stale.discard(key)

    def read_range(self, metric: str, start_time: float, end_time: float,
                   tags_filter: Optional[Dict[str, str]] = None,
                   downsample_resolution: Optional[str] = None) -> List[Tuple[float, float, Dict]]:
        """Read data points within a time range.

        Both bounds are inclusive: ``start_time <= ts <= end_time``. With
        ``downsample_resolution`` the bounds apply to bucket start times.

        Args:
            metric: Metric name
            start_time: Start timestamp (inclusive)
            end_time: End timestamp (inclusive)
            tags_filter: Optional tag filters (exact match); not supported
                together with ``downsample_resolution``
            downsample_resolution: Optional resolution ('1m', '5m', '1h', '1d')

        Returns:
            List of (timestamp, value, tags) tuples
        """
        _check_bound("start_time", start_time)
        _check_bound("end_time", end_time)
        if downsample_resolution:
            if tags_filter:
                raise ValueError("tags_filter is not supported on downsampled reads")
            return self._read_downsampled(metric, start_time, end_time, downsample_resolution)

        with self._lock(metric):
            data = self._data.get(metric, [])
            if not data:
                return []
            start_idx = bisect.bisect_left(data, start_time, key=_ts_key)
            end_idx = bisect.bisect_right(data, end_time, key=_ts_key)
            result = data[start_idx:end_idx]

        if tags_filter:
            result = [
                point for point in result
                if all(point[2].get(k) == v for k, v in tags_filter.items())
            ]

        result = _copy_points(result)
        self._bump('points_read', len(result))
        return result

    def read_latest(self, metric: str, n: int = 1,
                    tags_filter: Optional[Dict[str, str]] = None) -> List[Tuple[float, float, Dict]]:
        """Read the latest N points.

        Args:
            metric: Metric name
            n: Number of points to return
            tags_filter: Optional tag filters

        Returns:
            List of (timestamp, value, tags) tuples
        """
        if isinstance(n, bool) or not isinstance(n, int) or n <= 0:
            raise ValueError(f"n must be a positive int, got {n!r}")
        with self._lock(metric):
            data = self._data.get(metric, [])
            if not tags_filter:
                result = _copy_points(data[-n:])
            else:
                picked = []
                for point in reversed(data):
                    if all(point[2].get(k) == v for k, v in tags_filter.items()):
                        picked.append(point)
                        if len(picked) >= n:
                            break
                picked.reverse()
                result = _copy_points(picked)
        if not result:
            return []
        self._bump('points_read', len(result))
        return result

    def aggregate(self, metric: str, start_time: float, end_time: float,
                  aggregation: str = 'avg',
                  tags_filter: Optional[Dict[str, str]] = None) -> Optional[float]:
        """Aggregate data points within an inclusive time range.

        Args:
            metric: Metric name
            start_time: Start timestamp (inclusive)
            end_time: End timestamp (inclusive)
            aggregation: Aggregation function ('avg', 'sum', 'min', 'max', 'count')
            tags_filter: Optional tag filters

        Returns:
            Aggregated value or None if no data
        """
        points = self.read_range(metric, start_time, end_time, tags_filter)
        if not points:
            return None
        return self._apply_agg([p[1] for p in points], aggregation)

    @staticmethod
    def _apply_agg(values: List[float], aggregation: str) -> float:
        """Apply a named aggregation to a non-empty list."""
        if aggregation in ('avg', 'sum'):
            try:
                total = math.fsum(values)
                result = total / len(values) if aggregation == 'avg' else total
            except OverflowError:
                result = math.inf
            if not math.isfinite(result):
                # fsum may overflow even when the true avg fits; retry scaled.
                if aggregation == 'avg':
                    result = math.fsum(v / len(values) for v in values)
                if not math.isfinite(result):
                    # Exact rational fallback (TSA-4-F1): intermediate
                    # overflow must not fail when the true result fits.
                    exact = _exact_sum(values)
                    if aggregation == 'avg':
                        exact /= len(values)
                    try:
                        result = float(exact)
                    except OverflowError:
                        result = math.inf
                if not math.isfinite(result):
                    raise OverflowError(f"{aggregation} result is outside the float range")
            return result
        elif aggregation == 'min':
            return min(values)
        elif aggregation == 'max':
            return max(values)
        elif aggregation == 'count':
            return len(values)
        raise ValueError(f"Unknown aggregation: {aggregation}")

    def apply_retention(self) -> int:
        """Delete raw points older than the retention period.

        Downsampled series of affected metrics are recomputed from the
        remaining raw points, so pruned data disappears from them too.

        Returns:
            Number of points deleted
        """
        cutoff_time = time.time() - self._retention_seconds
        deleted_count = 0

        for metric in list(self._data.keys()):
            with self._lock(metric):
                data = self._data.get(metric)
                if not data:
                    continue
                cutoff_idx = bisect.bisect_left(data, cutoff_time, key=_ts_key)
                if cutoff_idx > 0:
                    self._data[metric] = data[cutoff_idx:]
                    self._invalidate_downsampled(metric)
                    try:
                        self._compact(metric)
                    except BaseException:
                        self._data[metric] = data
                        self._invalidate_downsampled(metric)
                        raise
                    self._refresh_downsampled(metric)
                    deleted_count += cutoff_idx

        self._bump('retention_runs')
        self._bump('points_deleted', deleted_count)
        return deleted_count

    def _compute_downsample(self, metric: str, resolution: str,
                            aggregation: str,
                            points: Optional[List[Tuple[float, float, Dict]]] = None
                            ) -> List[Tuple[float, float]]:
        """Bucket raw points of ``metric`` (or ``points``) and aggregate each bucket."""
        resolution_seconds = self._parse_resolution(resolution)
        buckets: Dict[int, List[float]] = {}
        if points is None:
            points = self._data.get(metric, [])
        for timestamp, value, _tags in points:
            bucket_start = _bucket_start(timestamp, resolution_seconds)
            buckets.setdefault(bucket_start, []).append(value)
        return [(b, self._apply_agg(buckets[b], aggregation)) for b in sorted(buckets)]

    def downsample(self, metric: str, resolution: str, aggregation: str = 'avg') -> int:
        """Downsample data to a lower resolution.

        Buckets are floor-aligned to the Unix epoch (UTC): a point at ``ts``
        goes to bucket ``floor(ts / res) * res`` (half-open
        ``[start, start+res)``), also for negative and float timestamps.
        ``1d`` buckets start at 00:00 UTC, not local midnight.

        The result is cached per (metric, resolution) and recomputed after
        later writes or retention, so downsampled reads never go stale.

        Args:
            metric: Metric name
            resolution: Target resolution ('1m', '5m', '1h', '1d')
            aggregation: Aggregation function ('avg', 'sum', 'min', 'max', 'count')

        Returns:
            Number of downsampled points created
        """
        if not self._enable_downsampling:
            return 0
        if aggregation not in _AGGREGATIONS:
            raise ValueError(f"Unknown aggregation: {aggregation}")
        self._parse_resolution(resolution)

        key = (metric, resolution)
        lock = self._lock(metric)
        # TSA-4-F2: aggregate a snapshot outside the metric lock so a slow
        # bucket (exact overflow fallback) does not stall writers; re-take
        # the lock only to install the result. If a write lands meanwhile,
        # retry; after a few tries compute under the lock as before.
        computed = None
        for _attempt in range(3):
            with lock:
                data = self._data.get(metric)
                if not data:
                    return 0
                gen = self._data_gen.get(metric, 0)
                snap = list(data)
            result = self._compute_downsample(metric, resolution, aggregation, snap)
            with lock:
                cur = self._data.get(metric)
                if self._data_gen.get(metric, 0) == gen and cur is data and len(cur) == len(snap):
                    computed = result
                    break
        with lock:
            if not self._data.get(metric):
                return 0
            if (computed is None or self._data_gen.get(metric, 0) != gen
                    or self._data.get(metric) is not data or len(data) != len(snap)):
                computed = self._compute_downsample(metric, resolution, aggregation)
            old = (self._downsampled.get(key), self._ds_agg.get(key), key in self._ds_stale)
            self._downsampled[key] = computed
            self._ds_agg[key] = aggregation
            self._ds_stale.discard(key)
            try:
                self._compact(metric)
            except BaseException:
                if old[0] is None:
                    self._downsampled.pop(key, None)
                    self._ds_agg.pop(key, None)
                else:
                    self._downsampled[key], self._ds_agg[key] = old[0], old[1]
                    if old[2]:
                        self._ds_stale.add(key)
                raise
            self._bump('downsampling_runs')
            return len(self._downsampled[key])

    def _read_downsampled(self, metric: str, start_time: float, end_time: float,
                          resolution: str) -> List[Tuple[float, float, Dict]]:
        """Read downsampled data; bucket start in [start_time, end_time] (inclusive)."""
        key = (metric, resolution)
        with self._lock(metric):
            self._refresh_downsampled(metric)
            data = self._downsampled.get(key, [])
            start_idx = bisect.bisect_left(data, start_time, key=_ts_key)
            end_idx = bisect.bisect_right(data, end_time, key=_ts_key)
            result = [(ts, val, {}) for ts, val in data[start_idx:end_idx]]
        self._bump('points_read', len(result))
        return result

    def _compact(self, metric_name: str) -> None:
        """Snapshot ``metric_name`` into ``<metric>.ts`` and truncate its log.

        Caller holds the metric lock. Order: atomic snapshot (with
        ``applied_seq`` = last logged seq) -> truncate + fsync the log. A crash
        between the two is harmless: replay skips ``seq <= applied_seq``.
        No-op without data_dir.
        """
        if self._data_dir is None:
            return
        if metric_name in self.load_errors:
            raise RuntimeError(f"Metric {metric_name!r} failed to load and is read-only")
        self._refresh_downsampled(metric_name)

        points = [[ts, val, tags] for ts, val, tags in self._data.get(metric_name, [])]
        downsampled = {}
        ds_agg = {}
        for (m, resolution), ds_data in list(self._downsampled.items()):
            if m == metric_name:
                downsampled[resolution] = [[ts, val] for ts, val in ds_data]
                ds_agg[resolution] = self._ds_agg.get((m, resolution), 'avg')

        f = self._log_handle(metric_name)
        payload = {
            "metric": metric_name,
            "points": points,
            "downsampled": downsampled,
            "downsampled_agg": ds_agg,
            "applied_seq": self._seq.get(metric_name, 0),
        }

        file_path = self._metric_path(metric_name, ".ts")
        atomic_write_bytes(file_path, _dio.encode_checked_json(payload), sync=self._sync)
        try:
            _dio.truncate_log(f, 0, self._sync)
        except Exception:
            # Snapshot is durable; leftover records have seq <= applied_seq
            # and are skipped on replay. Drop the handle so it is re-scanned.
            bad = self._logs.pop(metric_name, None)
            try:
                bad.close()
            except Exception:
                pass
            self._bump('compaction_errors')
            return
        self._log_records[metric_name] = 0
        self._log_bytes[metric_name] = 0
        self._bump('compactions')

    def _load_metrics(self) -> None:
        """Load every metric: snapshot, then validated log replay.

        Per metric: read ``<m>.ts`` (if any), cut the torn tail of
        ``<m>.tslog``, and replay records with ``seq > applied_seq``. A
        failure is recorded in ``self.load_errors`` and does not stop other
        metrics; leftover tmp files are removed first.
        """
        if self._data_dir is None or not os.path.isdir(self._data_dir):
            return
        _dio.cleanup_tmp(self._data_dir, self._sync)

        stems: Dict[str, Dict[str, str]] = {}
        for filename in os.listdir(self._data_dir):
            if filename.endswith('.tslog'):
                stems.setdefault(filename[:-6], {})['log'] = filename
            elif filename.endswith('.ts'):
                stems.setdefault(filename[:-3], {})['ts'] = filename

        for stem in sorted(stems):
            files = stems[stem]
            current = os.path.join(self._data_dir, files.get('ts') or files['log'])
            metric_name = stem_to_name(stem)
            try:
                restored: List[Tuple[float, float, Dict]] = []
                downsampled: Dict[str, List[Tuple[float, float]]] = {}
                ds_agg: Dict[str, str] = {}
                applied_seq = 0
                if 'ts' in files:
                    with open(current, 'rb') as fh:
                        payload, _legacy = _dio.decode_checked_json(current, fh.read())
                    metric_name = payload["metric"]
                    _validate_metric(metric_name, strict=False)
                    for entry in payload.get("points", []):
                        tags = entry[2] if len(entry) > 2 else {}
                        restored.append(_validate_point(entry[0], entry[1], tags, strict_tags=False))
                    restored.sort(key=_ts_key)
                    for resolution, ds_points in payload.get("downsampled", {}).items():
                        downsampled[resolution] = [(ts, val) for ts, val in ds_points]
                    ds_agg = payload.get("downsampled_agg", {})
                    applied_seq = int(payload.get("applied_seq", 0))
                current = os.path.join(self._data_dir, stem + '.tslog')
                f, records, good_end = _dio.open_log_truncated(current, self._sync)
                replayed = 0
                last_seq = applied_seq
                try:
                    for seq, rec in records:
                        if seq <= applied_seq:
                            continue
                        if 'ts' not in files and rec.get("m"):
                            metric_name = rec["m"]
                        for entry in rec["p"]:
                            tags = entry[2] if len(entry) > 2 else {}
                            bisect.insort(restored, _validate_point(entry[0], entry[1], tags, strict_tags=False),
                                          key=_ts_key)
                            replayed += 1
                        last_seq = seq
                except BaseException:
                    f.close()
                    raise
            except (OSError, ValueError, TypeError, KeyError, IndexError, AttributeError,
                    _dio.LogCorruptError) as e:
                self.load_errors[metric_name] = (
                    f"Corrupt time-series file {current!r}: {type(e).__name__}: {e}")
                continue

            if metric_name in self._stems:
                # Two stems claim one metric: keep the first, leave the other
                # on disk untouched.
                f.close()
                self.load_errors[os.path.join(self._data_dir, stem)] = (
                    f"Duplicate time-series files for metric {metric_name!r} "
                    f"(stem {stem!r}); not loaded, left on disk")
                continue
            self._stems[metric_name] = stem
            self._data[metric_name] = restored
            self._logs[metric_name] = f
            self._seq[metric_name] = max(applied_seq, last_seq)
            self._log_records[metric_name] = len(records)
            self._log_bytes[metric_name] = good_end
            for resolution, ds_points in downsampled.items():
                key = (metric_name, resolution)
                self._downsampled[key] = ds_points
                self._ds_agg[key] = ds_agg.get(resolution, 'avg')
            if replayed:
                self._invalidate_downsampled(metric_name)

    def _get_segment_start(self, timestamp: float) -> int:
        """Get segment start time for a timestamp."""
        return int(timestamp // self._segment_duration) * self._segment_duration

    def _parse_resolution(self, resolution: str) -> int:
        """Parse resolution string to seconds."""
        units = {'s': 1, 'm': 60, 'h': 3600, 'd': 86400}

        if not isinstance(resolution, str) or not _RESOLUTION_RE.fullmatch(resolution):
            raise ValueError(f"Invalid resolution: {resolution!r}")
        if len(resolution) > 12:
            raise ValueError(f"Invalid resolution: {resolution!r}")
        seconds = int(resolution[:-1]) * units[resolution[-1]]
        if seconds <= 0 or seconds > MAX_RESOLUTION_SECONDS:
            raise ValueError(f"Invalid resolution: {resolution!r}")
        return seconds

    def get_stats(self) -> Dict[str, Any]:
        """Get storage engine statistics.

        ``total_segments`` is the number of distinct (metric, segment) pairs,
        computed from the data.
        """
        with self._stats_lock:
            stats = dict(self._stats)
        data_items = list(self._data.items())
        total_points = sum(len(data) for _, data in data_items)
        total_segments = sum(
            len({self._get_segment_start(p[0]) for p in data}) for _, data in data_items)
        total_downsampled = sum(len(data) for data in list(self._downsampled.values()))

        return {
            **stats,
            'load_errors': dict(self.load_errors),
            'segments_created': total_segments,
            'total_points': total_points,
            'total_segments': total_segments,
            'total_downsampled_points': total_downsampled,
            'metrics_count': len(data_items),
            'retention_seconds': self._retention_seconds,
            'segment_duration': self._segment_duration,
        }

    def compress_metric(self, metric_name: str) -> Optional[bytes]:
        """Compress all data points for a metric using Gorilla-style compression.

        Args:
            metric_name: Name of the metric to compress.

        Returns:
            Compressed bytes, or None if metric not found or has no data.
        """
        data = self._data.get(metric_name)
        if not data:
            return None

        points = [(ts, val) for ts, val, _tags in data]
        compressor = TimeSeriesCompressor()
        return compressor.compress(points)

    def decompress_metric(self, metric_name: str, compressed_data: bytes) -> List[Tuple[float, float]]:
        """Decompress metric data from compressed bytes.

        Args:
            metric_name: Name of the metric (for context/logging).
            compressed_data: Bytes produced by compress_metric().

        Returns:
            List of (timestamp, value) tuples.
        """
        compressor = TimeSeriesCompressor()
        return compressor.decompress(compressed_data)

    def list_metrics(self) -> List[str]:
        """List all metric names."""
        return list(self._data.keys())
