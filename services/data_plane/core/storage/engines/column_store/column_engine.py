"""Column-Store Engine - Optimized for OLAP analytical queries."""

from typing import Any, Dict, List, Optional, Tuple, Set
# defaultdict replaced with regular dict for AOT compilation compatibility
import array
import bisect
from collections import Counter
import itertools
import operator
import json
import logging
import math
import os
import shutil
import struct
import threading
import time
import re
import uuid
import zlib

from services.data_plane.core.storage.engines.column_store import simd_ops
from services.data_plane.core.storage.path_safety import (
    safe_join, decode_name, resolve_existing, is_canonical_component,
    legacy_components,
)
from services.data_plane.core.storage.engines.column_store import durable_io as _dio
from services.data_plane.core.storage.engines.column_store.durable_io import atomic_write_bytes

_MANIFEST = 'manifest.json'
# Uncatalogued (marker-less) table directories are moved here, never deleted.
ORPHAN_DIR = '~col_orphans'
# Dropped tables are parked in ~col_orphans/dropping/ until deleted.
_DROPPING = 'dropping'
# Directory names no table may map to under any spelling (AUD8-6 r4): the
# column-store and LSM quarantine roots and the hashed-long-name prefix.
_RESERVED_DIRS = ('~col_orphans', '~lsm_orphans')
_RESERVED_PREFIX = '~sha256-'


def _check_reserved_name(table_name: str) -> None:
    """Raise ValueError if any on-disk spelling of ``table_name`` is reserved."""
    if not isinstance(table_name, str) or table_name == '':
        return
    for comp in legacy_components(table_name):
        if comp in _RESERVED_DIRS or comp.startswith(_RESERVED_PREFIX):
            raise ValueError(
                f"Table name {table_name!r} is a reserved name "
                f"(collides with the storage directory {comp!r})")
_log = logging.getLogger(__name__)
_GEN_RE = re.compile(r'\.g(\d+)\.(?:colb|dict)$')
_DELTA_LOG = 'delta.log'
_LOGGABLE = (type(None), bool, int, float, str)


def _rid_ranges(rids: List[int]) -> List[List[int]]:
    """Compress ascending row ids to ``[[start, length], ...]`` runs."""
    if isinstance(rids, _RidRuns):
        return rids.ranges()
    out: List[List[int]] = []
    for r in rids:
        if out and out[-1][0] + out[-1][1] == r:
            out[-1][1] += 1
        else:
            out.append([r, 1])
    return out


def _rid_unranges(ranges: List[List[int]]) -> List[int]:
    """Inverse of ``_rid_ranges``."""
    out: List[int] = []
    for start, length in ranges:
        out.extend(range(int(start), int(start) + int(length)))
    return out


class DictionaryEncoder:
    """Dictionary encoding for column compression.

    Maps distinct column values to compact integer codes, reducing storage
    for low-cardinality columns (e.g., status fields, categories).

    The dictionary is built incrementally as new values are encountered.
    Encoding replaces repeated values with small integer codes, and
    decoding restores the original values transparently.
    """

    def __init__(self):
        """Initialize an empty dictionary encoder."""
        self._dictionary: Dict[Any, int] = {}  # value -> code
        self._reverse_dict: Dict[int, Any] = {}  # code -> value
        self._next_code: int = 0
        self._total_encoded: int = 0
        self._total_decoded: int = 0

    def encode(self, values: List[Any]) -> Tuple[List[int], Dict[Any, int]]:
        """Encode a list of values using dictionary encoding.

        New values are automatically added to the dictionary. Previously
        seen values reuse their existing codes.

        Args:
            values: List of values to encode.

        Returns:
            Tuple of (list of integer codes, dictionary mapping value->code).
        """
        codes = []
        for value in values:
            if value not in self._dictionary:
                self._dictionary[value] = self._next_code
                self._reverse_dict[self._next_code] = value
                self._next_code += 1
            codes.append(self._dictionary[value])

        self._total_encoded += len(values)
        return codes, dict(self._dictionary)

    def encode_value(self, value: Any) -> int:
        """Encode a single value.

        Args:
            value: The value to encode.

        Returns:
            The integer code for the value.
        """
        if value not in self._dictionary:
            self._dictionary[value] = self._next_code
            self._reverse_dict[self._next_code] = value
            self._next_code += 1
        self._total_encoded += 1
        return self._dictionary[value]

    def decode(self, codes: List[int]) -> List[Any]:
        """Decode a list of integer codes back to original values.

        Args:
            codes: List of integer codes to decode.

        Returns:
            List of original values.

        Raises:
            KeyError: If a code is not found in the reverse dictionary.
        """
        decoded = []
        for code in codes:
            if code not in self._reverse_dict:
                raise KeyError(f"Unknown code: {code}")
            decoded.append(self._reverse_dict[code])
        self._total_decoded += len(codes)
        return decoded

    def decode_value(self, code: int) -> Any:
        """Decode a single integer code back to the original value.

        Args:
            code: The integer code to decode.

        Returns:
            The original value.

        Raises:
            KeyError: If the code is not found in the reverse dictionary.
        """
        if code not in self._reverse_dict:
            raise KeyError(f"Unknown code: {code}")
        self._total_decoded += 1
        return self._reverse_dict[code]

    @property
    def dictionary_size(self) -> int:
        """Get the number of distinct values in the dictionary."""
        return len(self._dictionary)

    def get_stats(self) -> Dict[str, Any]:
        """Get dictionary encoder statistics.

        Returns:
            Dict with encoding statistics and compression info.
        """
        return {
            'dictionary_size': len(self._dictionary),
            'total_encoded': self._total_encoded,
            'total_decoded': self._total_decoded,
            'dictionary': dict(self._dictionary),
        }


class RLEEncoder:
    """Run-Length Encoding for sorted/low-cardinality columns."""

    @staticmethod
    def encode(values: list) -> list:
        """Encode values as [(value, count), ...]."""
        if not values:
            return []
        encoded = []
        current = values[0]
        count = 1
        for v in values[1:]:
            if v == current:
                count += 1
            else:
                encoded.append((current, count))
                current = v
                count = 1
        encoded.append((current, count))
        return encoded

    @staticmethod
    def decode(encoded: list) -> list:
        """Decode RLE-encoded data back to values."""
        result = []
        for value, count in encoded:
            result.extend([value] * count)
        return result

    @staticmethod
    def encoded_size(encoded: list) -> int:
        """Return the number of runs (measure of compression)."""
        return len(encoded)


class DeltaEncoder:
    """Delta encoding for sorted integer/float columns.

    Stores differences between consecutive values instead of absolute values.
    Combined with varint-style encoding for compact representation.
    Achieves 3-10x compression on sorted integer/timestamp columns.
    """

    @staticmethod
    def encode(values: list) -> Tuple[Any, List]:
        """Encode sorted values as base + deltas.

        Args:
            values: List of numeric values (should be sorted for best compression).

        Returns:
            Tuple of (base_value, list_of_deltas).
        """
        if not values:
            return (0, [])
        base = values[0]
        deltas = []
        prev = base
        for v in values[1:]:
            if v is None or prev is None:
                deltas.append(None)
                prev = v
            else:
                deltas.append(v - prev)
                prev = v
        return (base, deltas)

    @staticmethod
    def decode(base: Any, deltas: list) -> list:
        """Decode delta-encoded values back to originals.

        Args:
            base: The first value.
            deltas: List of delta values.

        Returns:
            List of reconstructed original values.
        """
        if base is None and not deltas:
            return []
        result = [base]
        current = base
        for d in deltas:
            if d is None or current is None:
                result.append(None)
                current = None
            else:
                current = current + d
                result.append(current)
        return result

    @staticmethod
    def compression_ratio(values: list) -> float:
        """Estimate compression ratio for delta encoding.

        Args:
            values: List of numeric values.

        Returns:
            Estimated compression ratio (higher is better).
        """
        if len(values) <= 1:
            return 1.0
        base, deltas = DeltaEncoder.encode(values)
        non_none_deltas = [d for d in deltas if d is not None]
        if not non_none_deltas:
            return 1.0
        avg_abs_delta = sum(abs(d) for d in non_none_deltas) / len(non_none_deltas)
        non_none_vals = [v for v in values if v is not None]
        if not non_none_vals:
            return 1.0
        avg_abs_val = sum(abs(v) for v in non_none_vals) / len(non_none_vals)
        if avg_abs_delta == 0:
            return float(len(values))
        return avg_abs_val / avg_abs_delta if avg_abs_delta > 0 else 1.0


# AUD31-COL-6: NaN rules shared by every aggregate path.
# - Group keys: every NaN (any float NaN object) maps to the single object
#   ``_NAN_KEY``, so all NaN rows form one group, live and after reopen.
#   Other keys keep Python dict equality (1 / True / 1.0 and 0.0 / -0.0 are
#   one group, as before).
# - min/max skip NaN; a column whose non-NULL values are all NaN gives NaN.
#   The result does not depend on row order. sum/avg propagate NaN.
_NAN_KEY = float('nan')
_NO_VALUE = object()


def _canon_nan_keys(groups: Dict[Any, Any], merge) -> Dict[Any, Any]:
    """Fold every NaN key of ``groups`` into ``_NAN_KEY`` with ``merge(a, b)``."""
    nan_keys = [k for k in groups if type(k) is float and k != k and k is not _NAN_KEY]
    for k in nan_keys:
        v = groups.pop(k)
        if _NAN_KEY in groups:
            groups[_NAN_KEY] = merge(groups[_NAN_KEY], v)
        else:
            groups[_NAN_KEY] = v
    return groups


def _minmax_chunks(chunks, func: str) -> Any:
    """min/max over value chunks (no NULLs), NaN skipped (see ``_NAN_KEY``).

    Returns None for no values, NaN when every value is NaN.
    """
    f = min if func == 'min' else max
    best = _NO_VALUE
    saw_nan = False
    for c in chunks:
        if float in set(map(type, c)):
            k = [v for v in c if v == v]
            if len(k) != len(c):
                saw_nan = True
            c = k
        if not c:
            continue
        m = f(c)
        best = m if best is _NO_VALUE else f(best, m)
    if best is _NO_VALUE:
        return _NAN_KEY if saw_nan else None
    return best


class ColumnarBatch:
    """Arrow-like columnar batch for cache-friendly processing.

    Stores data in column-major format with type metadata.
    Supports efficient aggregation and filtering without row materialization.
    """

    def __init__(self, columns: Dict[str, list], row_count: int):
        self._columns = columns
        self._row_count = row_count

    @property
    def num_rows(self) -> int:
        return self._row_count

    @property
    def num_columns(self) -> int:
        return len(self._columns)

    @property
    def column_names(self) -> list:
        return list(self._columns.keys())

    def column(self, name: str) -> list:
        """Get a column as a list of values."""
        if name not in self._columns:
            raise KeyError(f"Column '{name}' not found")
        return self._columns[name]

    def slice(self, offset: int, length: int) -> 'ColumnarBatch':
        """Return a zero-copy slice of this batch."""
        cols = {k: v[offset:offset+length] for k, v in self._columns.items()}
        return ColumnarBatch(cols, min(length, self._row_count - offset))

    def filter(self, mask: list) -> 'ColumnarBatch':
        """Filter rows using a boolean mask."""
        cols = {}
        for name, values in self._columns.items():
            cols[name] = [v for v, m in zip(values, mask) if m]
        return ColumnarBatch(cols, sum(1 for m in mask if m))

    def select_columns(self, names: list) -> 'ColumnarBatch':
        """Project to a subset of columns."""
        cols = {n: self._columns[n] for n in names if n in self._columns}
        return ColumnarBatch(cols, self._row_count)

    def to_rows(self) -> list:
        """Materialize to row format."""
        names = list(self._columns.keys())
        rows = []
        for i in range(self._row_count):
            rows.append({n: self._columns[n][i] for n in names})
        return rows

    def aggregate(self, column: str, func: str) -> Any:
        """Aggregate one column, with the engine's ``aggregate`` rules.

        NULLs are skipped; ``count`` of no values is 0, every other
        function gives None; min/max skip NaN (AUD31-COL-6/7/8).
        """
        if func not in ('sum', 'avg', 'min', 'max', 'count'):
            raise ValueError(f"Unknown aggregate function: {func}")
        values = self._columns.get(column, [])
        non_null = [v for v in values if v is not None]
        return ColumnStoreEngine._agg_chunks([non_null] if non_null else [], func)


class VectorizedExecutor:
    """Batch-oriented column processor using typed arrays.

    Uses Python's ``array.array`` for cache-friendly, contiguous memory
    layout and ``operator``/``itertools`` for batch operations instead
    of per-element Python loops.
    """

    # Operator lookup for batch_filter
    _OPS = {
        '>': operator.gt, '<': operator.lt, '>=': operator.ge,
        '<=': operator.le, '=': operator.eq, '==': operator.eq,
        '!=': operator.ne,
    }

    @staticmethod
    def to_typed_array(values: list, dtype: type = None) -> array.array:
        """Convert a Python list to a typed ``array.array``.

        Args:
            values: List of numeric values (int or float).
            dtype: Hint for element type.  Inferred from first non-None
                   element when not provided.

        Returns:
            An ``array.array`` with type code ``'l'`` (signed long) for
            ints or ``'d'`` (double) for floats.
        """
        if dtype is None:
            code = simd_ops.detect_type_code(values)
        else:
            code = 'd' if dtype is float else 'l'
        data, _nulls = simd_ops.list_to_typed_array(values, code)
        return data

    @classmethod
    def batch_filter(cls, column: array.array, op: str,
                     value: Any) -> List[bool]:
        """Produce a boolean mask by comparing every element to *value*.

        Uses SIMD-friendly tight loops via ``simd_ops`` for typed arrays,
        falling back to ``map(operator, ...)`` for unsupported types.

        Args:
            column: Typed array to filter.
            op: Comparison operator string (``'>'``, ``'<'``, ``'>='``,
                ``'<='``, ``'='``/``'=='``, ``'!='``).
            value: Scalar comparison value.

        Returns:
            List of booleans (one per element).
        """
        n = len(column)
        # SIMD fast path for typed arrays
        if isinstance(column, array.array) and op in simd_ops._FILTER_DISPATCH:
            byte_mask = simd_ops.simd_filter(column, op, value, n)
            return [bool(byte_mask[i]) for i in range(n)]
        # Fallback
        fn = cls._OPS.get(op)
        if fn is None:
            raise ValueError(f"Unsupported operator: {op}")
        result = []
        for v in column:
            result.append(fn(v, value))
        return result

    @staticmethod
    def batch_aggregate(column: array.array, func: str) -> Any:
        """Aggregate a typed array in a single pass.

        Uses SIMD-friendly tight loops via ``simd_ops``.

        Args:
            column: Typed array of numeric values.
            func: One of ``'sum'``, ``'avg'``, ``'min'``, ``'max'``,
                  ``'count'``.

        Returns:
            The aggregate result.
        """
        n = len(column)
        if n == 0:
            if func in ('sum', 'avg', 'min', 'max'):
                return None
            if func == 'count':
                return 0
            raise ValueError(f"Unknown aggregate function: {func}")
        mask = simd_ops.ones_mask(n)
        if func == 'sum':
            return simd_ops.vec_sum(column, mask, n)
        elif func == 'avg':
            return simd_ops.vec_avg(column, mask, n)
        elif func == 'min':
            return simd_ops.vec_min(column, mask, n)
        elif func == 'max':
            return simd_ops.vec_max(column, mask, n)
        elif func == 'count':
            return n
        raise ValueError(f"Unknown aggregate function: {func}")

    @staticmethod
    def batch_arithmetic(col_a: array.array, col_b: array.array,
                         op: str) -> array.array:
        """Element-wise arithmetic on two typed arrays.

        Uses SIMD-friendly tight loops via ``simd_ops`` for +, -, *.

        Args:
            col_a: Left operand array.
            col_b: Right operand array (same length as *col_a*).
            op: One of ``'+'``, ``'-'``, ``'*'``, ``'/'``.

        Returns:
            New ``array.array`` with the results.
        """
        n = len(col_a)
        # SIMD fast path
        if op == '+':
            return simd_ops.vec_add(col_a, col_b, n)
        elif op == '-':
            return simd_ops.vec_sub(col_a, col_b, n)
        elif op == '*':
            return simd_ops.vec_mul(col_a, col_b, n)
        elif op == '/':
            # Division needs float output — keep existing path
            result_code = 'd'
            return array.array(result_code, map(operator.truediv, col_a, col_b))
        raise ValueError(f"Unsupported arithmetic operator: {op}")

    @staticmethod
    def apply_mask(column: list, mask: List[bool]) -> list:
        """Extract values where *mask* is ``True``.

        Uses SIMD-friendly ``compact()`` for typed arrays, falls back
        to ``itertools.compress`` for generic lists.
        """
        if isinstance(column, array.array) and isinstance(mask, array.array):
            return simd_ops.compact(column, mask, len(column))
        return list(itertools.compress(column, mask))

    @classmethod
    def vectorized_scan(cls, engine: 'ColumnStoreEngine', table_name: str,
                        columns: Optional[List[str]] = None,
                        filter_column: str = None, op: str = None,
                        value: Any = None) -> 'ColumnarBatch':
        """Vectorized scan; delegates to ``ColumnStoreEngine.vectorized_scan``.

        Args:
            engine: ColumnStoreEngine instance.
            table_name: Table to scan.
            columns: Columns to project (None = all).
            filter_column: Column to filter on (optional).
            op: Comparison operator for filter.
            value: Comparison value for filter.

        Returns:
            A ``ColumnarBatch`` containing the result.
        """
        # AUD31-COL-8: one implementation, the engine's (NULLs never match a
        # comparison, str and dictionary-encoded columns compare decoded
        # values, lazy columns stream block by block).
        return engine.vectorized_scan(table_name, columns, filter_column, op, value)


# =====================================================================
# Columnar Block Format — binary persistence with block-level metadata
# =====================================================================

_COLB_MAGIC = b'COLF'
_COLB_VERSION = 1
_COLB_FLAG_COMPRESSED = 0x01

_DTYPE_INT = 0
_DTYPE_FLOAT = 1
_DTYPE_STR = 2
_DTYPE_BOOL = 3

_DTYPE_MAP = {int: _DTYPE_INT, float: _DTYPE_FLOAT,
              str: _DTYPE_STR, bool: _DTYPE_BOOL}
_DTYPE_RMAP = {v: k for k, v in _DTYPE_MAP.items()}

_ENCODING_NONE = 0
_ENCODING_DICT = 1
_ENCODING_RLE = 2

# struct formats
_FILE_HEADER_FMT = '<4sIIIIIII'   # 32 bytes
_FILE_HEADER_SIZE = struct.calcsize(_FILE_HEADER_FMT)

_BLOCK_INDEX_FMT = '<IIIQ'        # 16 bytes per entry
_BLOCK_INDEX_SIZE = struct.calcsize(_BLOCK_INDEX_FMT)

_BLOCK_META_FMT = '<IIIIddII'     # 40 bytes
_BLOCK_META_SIZE = struct.calcsize(_BLOCK_META_FMT)


class ColumnarBlockWriter:
    """Writes column data as a blocked binary file (``.colb``).

    File layout::

        [FileHeader 32B][BlockIndex 16B*N][Block0][Block1]...[BlockN]

    Each block contains a 40-byte metadata header followed by
    zlib-compressed value data.
    """

    def __init__(self, block_size: int = 8192):
        """Args:
            block_size: Maximum number of rows per block.
        """
        self._block_size = block_size

    def write_column(self, filepath: str, values: list,
                     dtype: type, encoding: int = _ENCODING_NONE,
                     sync: bool = True) -> dict:
        """Write a full column to a ``.colb`` file.

        Args:
            filepath: Destination file path.
            values: Column values as a Python list.
            dtype: Python type (int, float, str, bool).
            encoding: Encoding hint (_ENCODING_NONE/DICT/RLE).

        Returns:
            Dict with file-level statistics (total_rows, num_blocks,
            null_count).
        """
        total_rows = len(values)
        total_nulls = sum(1 for v in values if v is None)
        dtype_code = _DTYPE_MAP.get(dtype, _DTYPE_STR)

        # Split into blocks
        blocks_data: List[list] = []
        for i in range(0, total_rows, self._block_size):
            blocks_data.append(values[i:i + self._block_size])
        if not blocks_data:
            blocks_data = [[]]
        num_blocks = len(blocks_data)

        # Serialize each block to get sizes
        serialized_blocks: List[Tuple[bytes, dict]] = []
        for block_vals in blocks_data:
            meta, compressed = self._serialize_block(block_vals, dtype_code,
                                                     encoding)
            serialized_blocks.append((compressed, meta))

        # Compute offsets: header + index + blocks
        data_start = _FILE_HEADER_SIZE + _BLOCK_INDEX_SIZE * num_blocks
        offset = data_start
        for compressed, meta in serialized_blocks:
            meta['offset'] = offset
            offset += _BLOCK_META_SIZE + len(compressed)

        flags = _COLB_FLAG_COMPRESSED

        out = bytearray()
        # File header
        out.extend(struct.pack(
            _FILE_HEADER_FMT,
            _COLB_MAGIC, _COLB_VERSION, num_blocks, total_rows,
            dtype_code, total_nulls, flags, 0
        ))
        # Block index
        for compressed, meta in serialized_blocks:
            out.extend(struct.pack(
                _BLOCK_INDEX_FMT,
                meta['row_count'], len(compressed),
                meta['null_count'], meta['offset']
            ))
        # Blocks (metadata + compressed data)
        for compressed, meta in serialized_blocks:
            out.extend(struct.pack(
                _BLOCK_META_FMT,
                meta['row_count'], meta['raw_size'],
                len(compressed), encoding,
                meta['min_val'], meta['max_val'],
                meta['null_count'], meta['checksum']
            ))
            out.extend(compressed)
        # Crash-safe replace: uuid tmp + fsync + os.replace + dir fsync
        atomic_write_bytes(filepath, bytes(out), sync=sync)

        return {'total_rows': total_rows, 'num_blocks': num_blocks,
                'null_count': total_nulls}

    def _serialize_block(self, values: list, dtype_code: int,
                         encoding: int) -> Tuple[dict, bytes]:
        """Serialize and compress a single block of values.

        Returns:
            (metadata_dict, compressed_bytes)
        """
        row_count = len(values)
        null_count = sum(1 for v in values if v is None)

        # Compute min/max for numeric types
        min_val = 0.0
        max_val = 0.0
        if dtype_code in (_DTYPE_INT, _DTYPE_FLOAT) and values:
            non_null = [v for v in values if v is not None]
            if non_null:
                min_val = float(min(non_null))
                max_val = float(max(non_null))

        raw = json.dumps(values).encode('utf-8')
        raw_size = len(raw)
        compressed = zlib.compress(raw)
        checksum = zlib.crc32(compressed) & 0xFFFFFFFF

        meta = {
            'row_count': row_count,
            'raw_size': raw_size,
            'null_count': null_count,
            'min_val': min_val,
            'max_val': max_val,
            'checksum': checksum,
        }
        return meta, compressed


_SHARE_MEMO_CAP = 1 << 16


_SHARE_FAST_TYPES = (str, int, float, bool)
_NONE_T = type(None)


def _share_values(vals: list, memo: Dict[Any, Any], start: int = 0,
                  cap: int = _SHARE_MEMO_CAP) -> None:
    """Replace each value in ``vals[start:]`` by an equal one already seen
    (same type and value), so repeated values share one object (CS-RSS).

    PERF-COL-SHARE: a chunk holding one scalar type (plus None) is shared in
    one C-level ``map(dict.setdefault)`` pass over a per-type sub-memo, so
    ``True``/``1``/``1.0`` never meet in one dict. Float chunks that contain
    a zero take the per-cell path (``-0.0 == 0.0``). An int/float column
    chunk that samples mostly unique is skipped (decided per chunk). Mixed
    chunks use the per-cell ``(type, value)`` path.
    """
    seg = vals if start == 0 else vals[start:]
    if not seg:
        return
    types = set(map(type, seg))
    types.discard(_NONE_T)
    if len(types) == 1:
        t = next(iter(types))
        if t in _SHARE_FAST_TYPES and not (t is float and 0.0 in seg):
            # Per-chunk, stateless: a big int/float chunk whose first 64
            # values are (nearly) all distinct is mostly unique -> skip it.
            # A later repeating chunk is still shared (round 2 review).
            if (t is int or t is float) and len(seg) >= 1024 and \
                    len(set(seg[:64])) >= 60:
                return
            sub = memo.get(('__t', t))
            if sub is None:
                sub = memo[('__t', t)] = {}
            before = len(sub)
            if before >= cap:
                g = sub.get
                out = [g(v, v) for v in seg]
            else:
                out = list(map(sub.setdefault, seg, seg))
            if start == 0:
                vals[:] = out
            else:
                vals[start:] = out
            return
        if not types:
            return
    for i in range(start, len(vals)):
        v = vals[i]
        if v is None or isinstance(v, (list, dict)):
            continue
        tv = type(v)
        if tv is float and v == 0.0:
            continue                     # keep -0.0 and 0.0 apart
        k = (tv, v)
        hit = memo.get(k)
        if hit is not None:
            vals[i] = hit
        elif len(memo) < cap:
            memo[k] = v


class ColumnarBlockReader:
    """Reads ``.colb`` binary column files."""

    @staticmethod
    def read_column(filepath: str,
                    memo: Optional[Dict[Any, Any]] = None) -> Tuple[list, dict]:
        """Read a full column from a ``.colb`` file.

        ``memo`` (optional) is the value-sharing table to use and fill.

        Returns:
            (values_list, file_metadata_dict)
        """
        with open(filepath, 'rb') as f:
            data = f.read()

        header = ColumnarBlockReader._parse_header(data)
        num_blocks = header['num_blocks']

        # Read block index
        idx_start = _FILE_HEADER_SIZE
        block_index = []
        for i in range(num_blocks):
            entry_offset = idx_start + i * _BLOCK_INDEX_SIZE
            row_count, comp_size, null_count, blk_offset = struct.unpack_from(
                _BLOCK_INDEX_FMT, data, entry_offset)
            block_index.append({
                'row_count': row_count, 'compressed_size': comp_size,
                'null_count': null_count, 'offset': blk_offset
            })

        # Read each block
        all_values: list = []
        # CS-RSS (2026-11-14): json.loads makes a new object per value, so a
        # repeated string/int cost ~50 B per row. Share equal values (keyed by
        # type too, so 1 / 1.0 / True stay distinct); the memo is bounded.
        if memo is None:
            memo = {}
        memo_cap = _SHARE_MEMO_CAP
        for entry in block_index:
            blk_off = entry['offset']
            # Skip block metadata (40 bytes)
            data_off = blk_off + _BLOCK_META_SIZE
            comp_data = data[data_off:data_off + entry['compressed_size']]
            if len(comp_data) != entry['compressed_size']:
                raise ValueError("Truncated column block")
            stored_crc = struct.unpack_from(_BLOCK_META_FMT, data, blk_off)[7]
            if zlib.crc32(comp_data) & 0xFFFFFFFF != stored_crc:
                raise ValueError("Column block checksum mismatch")
            raw = zlib.decompress(comp_data)
            vals = json.loads(raw.decode('utf-8'))
            _share_values(vals, memo, 0, memo_cap)
            all_values.extend(vals)

        return all_values, header

    @staticmethod
    def read_block(filepath: str, block_idx: int) -> Tuple[list, dict]:
        """Read a single block by index.

        Returns:
            (values_list, block_metadata_dict)
        """
        with open(filepath, 'rb') as f:
            data = f.read()

        header = ColumnarBlockReader._parse_header(data)
        if block_idx >= header['num_blocks']:
            raise IndexError(f"Block {block_idx} out of range "
                             f"(file has {header['num_blocks']} blocks)")

        # Read the target block index entry
        entry_off = _FILE_HEADER_SIZE + block_idx * _BLOCK_INDEX_SIZE
        row_count, comp_size, null_count, blk_offset = struct.unpack_from(
            _BLOCK_INDEX_FMT, data, entry_off)

        # Read block metadata
        meta_fields = struct.unpack_from(_BLOCK_META_FMT, data, blk_offset)
        meta = {
            'row_count': meta_fields[0], 'raw_size': meta_fields[1],
            'compressed_size': meta_fields[2], 'encoding': meta_fields[3],
            'min_val': meta_fields[4], 'max_val': meta_fields[5],
            'null_count': meta_fields[6], 'checksum': meta_fields[7],
        }

        # Read compressed data
        data_off = blk_offset + _BLOCK_META_SIZE
        comp_data = data[data_off:data_off + comp_size]

        # Verify checksum
        actual_crc = zlib.crc32(comp_data) & 0xFFFFFFFF
        if actual_crc != meta['checksum']:
            raise ValueError(f"Block {block_idx} checksum mismatch: "
                             f"expected {meta['checksum']:#x}, "
                             f"got {actual_crc:#x}")

        raw = zlib.decompress(comp_data)
        values = json.loads(raw.decode('utf-8'))
        return values, meta

    @staticmethod
    def read_metadata(filepath: str) -> dict:
        """Read file header and block index without loading data.

        Returns:
            Dict with ``header`` and ``blocks`` (list of per-block
            metadata including min/max/null_count/encoding).
        """
        with open(filepath, 'rb') as f:
            data = f.read()

        header = ColumnarBlockReader._parse_header(data)
        num_blocks = header['num_blocks']

        blocks: List[dict] = []
        for i in range(num_blocks):
            # Block index entry
            entry_off = _FILE_HEADER_SIZE + i * _BLOCK_INDEX_SIZE
            row_count, comp_size, null_count, blk_offset = struct.unpack_from(
                _BLOCK_INDEX_FMT, data, entry_off)
            # Block metadata
            meta_fields = struct.unpack_from(_BLOCK_META_FMT, data, blk_offset)
            blocks.append({
                'row_count': meta_fields[0], 'raw_size': meta_fields[1],
                'compressed_size': meta_fields[2], 'encoding': meta_fields[3],
                'min_val': meta_fields[4], 'max_val': meta_fields[5],
                'null_count': meta_fields[6], 'checksum': meta_fields[7],
            })

        return {'header': header, 'blocks': blocks}

    @staticmethod
    def _parse_header(data: bytes) -> dict:
        """Parse the 32-byte file header."""
        if len(data) < _FILE_HEADER_SIZE:
            raise ValueError("File too small for columnar block format")
        magic, version, num_blocks, total_rows, dtype, null_count, flags, _ = \
            struct.unpack_from(_FILE_HEADER_FMT, data, 0)
        if magic != _COLB_MAGIC:
            raise ValueError(f"Invalid magic: {magic!r}, expected {_COLB_MAGIC!r}")
        return {
            'version': version, 'num_blocks': num_blocks,
            'total_rows': total_rows, 'dtype': dtype,
            'null_count': null_count, 'flags': flags,
        }


# =====================================================================
# CS-LAZY (2026-11-15): segment files, lazy columns, streaming writer
# =====================================================================

# Rows per chunk when a plain in-memory list is streamed.
_CHUNK_ROWS = 8192


class _Segment:
    """One committed ``.colb`` file: its block index, read without the data.

    ``starts[b]`` is the first row of block ``b`` within the segment;
    ``offs[b]`` the block's metadata offset; ``sizes[b]`` its compressed size.
    """
    __slots__ = ('path', 'rows', 'starts', 'counts', 'offs', 'sizes')

    def __init__(self, path: str, rows: int, counts: List[int],
                 offs: List[int], sizes: List[int]):
        self.path = path
        self.rows = rows
        self.counts = counts
        self.offs = offs
        self.sizes = sizes
        starts = []
        s = 0
        for c in counts:
            starts.append(s)
            s += c
        self.starts = starts

    @classmethod
    def open(cls, path: str, verify: bool = True) -> '_Segment':
        """Read header + block index; with ``verify`` check every block's CRC.

        Only one block's compressed bytes are held at a time.

        Raises:
            ValueError: bad magic, truncated file, row-count or CRC mismatch.
        """
        with open(path, 'rb') as f:
            head = f.read(_FILE_HEADER_SIZE)
            hdr = ColumnarBlockReader._parse_header(head)
            nb = hdr['num_blocks']
            idx = f.read(_BLOCK_INDEX_SIZE * nb)
            if len(idx) != _BLOCK_INDEX_SIZE * nb:
                raise ValueError("Truncated column block index")
            counts, offs, sizes = [], [], []
            for i in range(nb):
                rc, cs, _nc, off = struct.unpack_from(_BLOCK_INDEX_FMT, idx, i * _BLOCK_INDEX_SIZE)
                counts.append(rc)
                offs.append(off)
                sizes.append(cs)
            if sum(counts) != hdr['total_rows']:
                raise ValueError("Column block index does not match the header row count")
            if verify:
                for off, cs in zip(offs, sizes):
                    f.seek(off)
                    blk = f.read(_BLOCK_META_SIZE + cs)
                    if len(blk) != _BLOCK_META_SIZE + cs:
                        raise ValueError("Truncated column block")
                    crc = struct.unpack_from(_BLOCK_META_FMT, blk, 0)[7]
                    if zlib.crc32(memoryview(blk)[_BLOCK_META_SIZE:]) & 0xFFFFFFFF != crc:
                        raise ValueError("Column block checksum mismatch")
        return cls(path, hdr['total_rows'], counts, offs, sizes)

    def read_block(self, b: int, f=None) -> list:
        """Decode block ``b`` (``f``: an open handle of this file, optional)."""
        own = f is None
        if own:
            f = open(self.path, 'rb')
        try:
            f.seek(self.offs[b])
            blk = f.read(_BLOCK_META_SIZE + self.sizes[b])
        finally:
            if own:
                f.close()
        if len(blk) != _BLOCK_META_SIZE + self.sizes[b]:
            raise ValueError(f"Truncated column block in {self.path!r}")
        crc = struct.unpack_from(_BLOCK_META_FMT, blk, 0)[7]
        comp = memoryview(blk)[_BLOCK_META_SIZE:]
        if zlib.crc32(comp) & 0xFFFFFFFF != crc:
            raise ValueError(f"Column block checksum mismatch in {self.path!r}")
        vals = json.loads(zlib.decompress(comp))
        if len(vals) != self.counts[b]:
            raise ValueError(f"Column block row count mismatch in {self.path!r}")
        return vals

    def iter_blocks(self):
        """Yield every block's values in order (one block in memory at a time)."""
        if not self.counts or self.rows == 0:
            return
        with open(self.path, 'rb') as f:
            for b in range(len(self.counts)):
                if self.counts[b]:
                    yield self.read_block(b, f)


class _LazyColumn:
    """A column whose committed rows stay on disk (CS-LAZY).

    Committed rows live in ``segs`` (block-indexed ``.colb`` files, read a
    block at a time); rows appended since the last commit are in ``tail``.
    Supports the list protocol the engine uses: ``len``, indexing, slices,
    iteration, ``append``/``extend``/``insert`` at the end. Any other
    mutation first materialises the whole column into a plain list (the
    engine materialises a table before such writes, see
    ``_materialize_table``), after which every call goes to that list.
    """
    __slots__ = ('segs', 'base', 'tail', '_mat', '_seg_starts', '_cache')

    def __init__(self, segs: List[_Segment], tail: Optional[list] = None):
        self.segs = list(segs)
        starts = []
        s = 0
        for sg in self.segs:
            starts.append(s)
            s += sg.rows
        self._seg_starts = starts
        self.base = s
        self.tail = tail if tail is not None else []
        self._mat: Optional[list] = None
        self._cache = (-1, -1, None)

    # -- state -----------------------------------------------------------
    @property
    def is_lazy(self) -> bool:
        return self._mat is None

    def materialized(self) -> list:
        """Return (and from now on use) a plain list of every value."""
        if self._mat is None:
            m: list = []
            memo: Dict[Any, Any] = {}
            for vals in self._iter_base():
                _share_values(vals, memo)
                m.extend(vals)
            m.extend(self.tail)
            self._mat = m
            self.segs, self._seg_starts, self.base, self.tail = [], [], 0, []
            self._cache = (-1, -1, None)
        return self._mat

    def _iter_base(self):
        for sg in self.segs:
            yield from sg.iter_blocks()

    def iter_chunks(self, size: int = _CHUNK_ROWS):
        """Yield the values as consecutive non-empty lists (bounded memory)."""
        if self._mat is not None:
            m = self._mat
            for i in range(0, len(m), size):
                yield m[i:i + size]
            return
        yield from self._iter_base()
        t = self.tail
        for i in range(0, len(t), size):
            yield t[i:i + size]

    # -- read protocol ---------------------------------------------------
    def __len__(self) -> int:
        if self._mat is not None:
            return len(self._mat)
        return self.base + len(self.tail)

    def __iter__(self):
        for ch in self.iter_chunks():
            yield from ch

    def _get(self, i: int) -> Any:
        if i >= self.base:
            return self.tail[i - self.base]
        j = bisect.bisect_right(self._seg_starts, i) - 1
        sg = self.segs[j]
        r = i - self._seg_starts[j]
        b = bisect.bisect_right(sg.starts, r) - 1
        cj, cb, vals = self._cache
        if cj != j or cb != b:
            vals = sg.read_block(b)
            self._cache = (j, b, vals)
        return vals[r - sg.starts[b]]

    def __getitem__(self, i):
        if self._mat is not None:
            return self._mat[i]
        n = len(self)
        if isinstance(i, slice):
            start, stop, step = i.indices(n)
            if step != 1:
                return list(self)[i]
            if stop <= start:
                return []
            out: list = []
            pos = 0
            for ch in self.iter_chunks():
                end = pos + len(ch)
                if end > start:
                    out.extend(ch[max(0, start - pos):stop - pos])
                pos = end
                if pos >= stop:
                    break
            return out
        i = operator.index(i)
        if i < 0:
            i += n
        if not 0 <= i < n:
            raise IndexError("column index out of range")
        return self._get(i)

    def __eq__(self, other) -> bool:
        try:
            return len(self) == len(other) and all(a == b for a, b in zip(self, other))
        except TypeError:
            return NotImplemented

    __hash__ = None  # type: ignore[assignment]

    def __repr__(self) -> str:
        return f"<_LazyColumn rows={len(self)} segs={len(self.segs)} lazy={self.is_lazy}>"

    def count(self, v: Any) -> int:
        return sum(ch.count(v) for ch in self.iter_chunks())

    def index(self, v: Any) -> int:
        for k, x in enumerate(self):
            if x == v:
                return k
        raise ValueError(f"{v!r} is not in column")

    def copy(self) -> list:
        return list(self)

    # -- write protocol --------------------------------------------------
    def append(self, v: Any) -> None:
        (self._mat if self._mat is not None else self.tail).append(v)

    def extend(self, vs) -> None:
        (self._mat if self._mat is not None else self.tail).extend(vs)

    def insert(self, pos: int, v: Any) -> None:
        if self._mat is None and pos >= len(self):
            self.tail.append(v)
        else:
            self.materialized().insert(pos, v)

    def __setitem__(self, i, v) -> None:
        self.materialized()[i] = v

    def __delitem__(self, i) -> None:
        del self.materialized()[i]

    def pop(self, *a):
        return self.materialized().pop(*a)


class _RidRuns:
    """Ascending row ids stored as ``[first, length]`` runs (CS-LAZY).

    A 5M-row table with no deletes is one run instead of 5M ints. Supports
    the sequence protocol, ``find``/``bisect_left``, appends of ids above the
    last one; any other mutation materialises a plain list.
    """
    __slots__ = ('_firsts', '_lens', '_pos', '_n', '_mat')

    def __init__(self, ranges: List[List[int]]):
        self._firsts: List[int] = []
        self._lens: List[int] = []
        self._pos: List[int] = []
        self._n = 0
        self._mat: Optional[List[int]] = None
        for f, ln in ranges:
            self._push_run(int(f), int(ln))

    def _push_run(self, f: int, ln: int) -> None:
        if ln <= 0:
            return
        if self._firsts and self._firsts[-1] + self._lens[-1] == f:
            self._lens[-1] += ln
        else:
            self._firsts.append(f)
            self._lens.append(ln)
            self._pos.append(self._n)
        self._n += ln

    def ranges(self) -> List[List[int]]:
        if self._mat is not None:
            return _rid_ranges(self._mat)
        return [[f, ln] for f, ln in zip(self._firsts, self._lens)]

    def materialized(self) -> List[int]:
        if self._mat is None:
            self._mat = list(self)
            self._firsts, self._lens, self._pos = [], [], []
        return self._mat

    def __len__(self) -> int:
        return len(self._mat) if self._mat is not None else self._n

    def __iter__(self):
        if self._mat is not None:
            yield from self._mat
            return
        for f, ln in zip(self._firsts, self._lens):
            yield from range(f, f + ln)

    def __getitem__(self, i):
        if self._mat is not None:
            return self._mat[i]
        if isinstance(i, slice):
            return list(self)[i]
        i = operator.index(i)
        if i < 0:
            i += self._n
        if not 0 <= i < self._n:
            raise IndexError("row id index out of range")
        j = bisect.bisect_right(self._pos, i) - 1
        return self._firsts[j] + (i - self._pos[j])

    def bisect_left(self, rid: int) -> int:
        if self._mat is not None:
            return bisect.bisect_left(self._mat, rid)
        j = bisect.bisect_right(self._firsts, rid) - 1
        if j < 0:
            return 0
        off = rid - self._firsts[j]
        return self._pos[j] + min(off, self._lens[j])

    def find(self, rid: int) -> Optional[int]:
        p = self.bisect_left(rid)
        if p < len(self) and self[p] == rid:
            return p
        return None

    def append(self, rid: int) -> None:
        if self._mat is not None:
            self._mat.append(rid)
        elif self._n and rid <= self._firsts[-1] + self._lens[-1] - 1:
            self.materialized().append(rid)
        else:
            self._push_run(int(rid), 1)

    def insert(self, pos: int, rid: int) -> None:
        if self._mat is None and pos >= self._n and (
                not self._n or rid > self._firsts[-1] + self._lens[-1] - 1):
            self._push_run(int(rid), 1)
        else:
            self.materialized().insert(pos, rid)

    def __setitem__(self, i, v) -> None:
        self.materialized()[i] = v

    def __delitem__(self, i) -> None:
        del self.materialized()[i]

    def __eq__(self, other) -> bool:
        try:
            return list(self) == list(other)
        except TypeError:
            return NotImplemented

    __hash__ = None  # type: ignore[assignment]


def _rid_bisect(rids, rid: int) -> int:
    """``bisect_left`` over a list or ``_RidRuns``."""
    if isinstance(rids, _RidRuns):
        return rids.bisect_left(rid)
    return bisect.bisect_left(rids, rid)


def _col_chunks(col, size: int = _CHUNK_ROWS):
    """Chunks of any column representation (list or ``_LazyColumn``)."""
    if isinstance(col, _LazyColumn):
        yield from col.iter_chunks(size)
        return
    for i in range(0, len(col), size):
        yield col[i:i + size]


def _zip_chunks(gens: List[Any]):
    """Align several chunk streams of equal total length; yield tuples."""
    k = len(gens)
    if k == 1:
        for ch in gens[0]:
            yield (ch,)
        return
    bufs: List[list] = [[] for _ in range(k)]
    offs = [0] * k
    while True:
        for j in range(k):
            while offs[j] >= len(bufs[j]):
                nxt = next(gens[j], None)
                if nxt is None:
                    return
                bufs[j], offs[j] = nxt, 0
        m = min(len(bufs[j]) - offs[j] for j in range(k))
        out = []
        for j in range(k):
            b, o = bufs[j], offs[j]
            out.append(b if (o == 0 and m == len(b)) else b[o:o + m])
            offs[j] = o + m
        yield tuple(out)


def _rechunk(chunks, size: int):
    """Re-cut a stream of lists into lists of exactly ``size`` (last shorter)."""
    buf: list = []
    for ch in chunks:
        if not buf and len(ch) == size:
            yield ch
            continue
        buf.extend(ch)
        while len(buf) >= size:
            yield buf[:size]
            del buf[:size]
    if buf:
        yield buf


def _write_colb_stream(filepath: str, chunks, total_rows: int, dtype: type,
                       encoding: int, sync: bool, block_size: int,
                       want_minmax: bool,
                       raw_segs: Tuple[_Segment, ...] = ()) -> Tuple[_Segment, Dict[str, Any]]:
    """Write a ``.colb`` file from a chunk stream, one block in memory at a time.

    Same format as ``ColumnarBlockWriter.write_column``. The blocks of
    ``raw_segs`` (same column, same dtype/encoding) come first and are copied
    as stored, CRC-checked but not decoded, so a segment merge costs a file
    copy; ``chunks`` (``total_rows`` minus their rows) follow. Blocks may
    then hold fewer than ``block_size`` rows; readers use the block index.
    ``want_minmax`` is ignored for raw blocks. Crash-safe: a
    uniquely named ``*.tmp`` (removed on open by ``cleanup_tmp``) is
    fsynced, ``os.replace``d and the directory fsynced.

    Returns:
        (segment index of the new file, ``{'null_count', 'min', 'max'}``)
    """
    writer = ColumnarBlockWriter(block_size)
    dtype_code = _DTYPE_MAP.get(dtype, _DTYPE_STR)
    raw_rows = sum(sg.rows for sg in raw_segs)
    raw_blocks = sum(1 for sg in raw_segs for c in sg.counts if c)
    rest = total_rows - raw_rows
    nb = raw_blocks + (-(-rest // block_size) if rest > 0 else 0)
    if nb == 0:
        nb = 1
    data_start = _FILE_HEADER_SIZE + _BLOCK_INDEX_SIZE * nb
    tmp = f"{filepath}.{uuid.uuid4().hex}.tmp"
    counts: List[int] = []
    offs: List[int] = []
    sizes: List[int] = []
    nulls = 0
    lo = hi = None
    written = 0
    try:
        with open(tmp, 'wb') as f:
            f.write(bytes(data_start))
            off = data_start
            index = bytearray()
            for sg in raw_segs:
                with open(sg.path, 'rb') as rf:
                    for b, cnt in enumerate(sg.counts):
                        if not cnt:
                            continue
                        rf.seek(sg.offs[b])
                        blk = rf.read(_BLOCK_META_SIZE + sg.sizes[b])
                        if len(blk) != _BLOCK_META_SIZE + sg.sizes[b]:
                            raise ValueError(f"Truncated column block in {sg.path!r}")
                        meta_f = struct.unpack_from(_BLOCK_META_FMT, blk, 0)
                        if zlib.crc32(memoryview(blk)[_BLOCK_META_SIZE:]) & 0xFFFFFFFF != meta_f[7]:
                            raise ValueError(f"Column block checksum mismatch in {sg.path!r}")
                        f.write(blk)
                        index.extend(struct.pack(_BLOCK_INDEX_FMT, cnt, sg.sizes[b],
                                                 meta_f[6], off))
                        counts.append(cnt)
                        offs.append(off)
                        sizes.append(sg.sizes[b])
                        off += len(blk)
                        nulls += meta_f[6]
                        written += cnt
            if rest > 0:
                blocks = _rechunk(chunks, block_size)
            elif nb > raw_blocks:
                blocks = iter([[]])
            else:
                blocks = iter(())
            for vals in blocks:
                meta, comp = writer._serialize_block(vals, dtype_code, encoding)
                f.write(struct.pack(_BLOCK_META_FMT, meta['row_count'], meta['raw_size'],
                                    len(comp), encoding, meta['min_val'], meta['max_val'],
                                    meta['null_count'], meta['checksum']))
                f.write(comp)
                index.extend(struct.pack(_BLOCK_INDEX_FMT, meta['row_count'], len(comp),
                                         meta['null_count'], off))
                counts.append(meta['row_count'])
                offs.append(off)
                sizes.append(len(comp))
                off += _BLOCK_META_SIZE + len(comp)
                nulls += meta['null_count']
                written += meta['row_count']
                if want_minmax:
                    nn = [v for v in vals if v is not None]
                    if nn:
                        a, b = min(nn), max(nn)
                        lo = a if lo is None or a < lo else lo
                        hi = b if hi is None or b > hi else hi
            if written != total_rows or len(counts) != nb:
                raise ValueError(f"column stream gave {written} rows, expected {total_rows}")
            f.seek(0)
            f.write(struct.pack(_FILE_HEADER_FMT, _COLB_MAGIC, _COLB_VERSION, nb,
                                total_rows, dtype_code, nulls, _COLB_FLAG_COMPRESSED, 0))
            f.write(bytes(index))
            if sync:
                f.flush()
                os.fsync(f.fileno())
        os.replace(tmp, filepath)
    except BaseException:
        try:
            os.remove(tmp)
        except OSError:
            pass
        raise
    if sync:
        _dio.fsync_dir(os.path.dirname(filepath) or '.')
    seg = _Segment(filepath, total_rows, counts, offs, sizes)
    stats: Dict[str, Any] = {'null_count': nulls}
    if lo is not None:
        stats['min'], stats['max'] = lo, hi
    return seg, stats


class ColumnStoreEngine:
    """Column-oriented storage engine optimized for analytical (OLAP) queries.

    On-disk layout per table directory (with ``data_dir``):

    * ``manifest.json`` -- ``{gen, row_count, schema, files, applied_seq}``:
      the single commit point. ``files`` names this generation's
      ``{col}.g{gen}.colb`` / ``{col}.g{gen}.dict``; files of any other
      generation are uncommitted or obsolete and are unlinked on open.
    * ``delta.log`` -- append-only CRC-framed records of raw validated rows
      inserted since the manifest (``seq > applied_seq`` are replayed).

    Inserts append one record (O(batch)); update, delete_rows and compaction
    (log past ``COMPACT_ROWS`` rows or ``COMPACT_BYTES`` and at least
    ``COMPACT_RATIO`` of the base rows, see ``_compact_due``) write a new
    generation, swap the manifest, truncate the log and unlink the old
    generation. Tables without a manifest (legacy ``schema.json`` layout)
    load as before and are migrated on their next commit. Per-table load
    failures go to ``self.load_errors`` and never block other tables.
    """

    # Compaction thresholds for delta.log (see README for the benchmark).
    COMPACT_ROWS = 16384
    COMPACT_BYTES = 8 * 1024 * 1024
    # CS-INGEST (2026-11-14): the log must also reach this fraction of the
    # last generation's rows before a compaction. With a fixed
    # threshold every ~16k rows rewrote the whole table, so ingest was
    # quadratic (5M rows: 233 s); a proportional one makes the total rewrite
    # work a geometric series, O(final size), i.e. amortised linear ingest.
    COMPACT_RATIO = 0.5
    # CS-DELTA (2026-11-15): COMPACT_RATIO now applies only when a compaction
    # must rewrite the whole table (after in-place updates/deletes). The
    # usual append-only case writes the log as a new segment, so delta.log
    # is bounded by COMPACT_ROWS / COMPACT_BYTES whatever the table size.
    # Segments merge in tiers of MERGE_FANOUT (see ``_merge_start``).
    MERGE_FANOUT = 8
    # Row ids reserved per durable high-water-mark record.
    RID_HW_CHUNK = 1024

    # Mapping from Python type objects to serializable strings and back.
    _TYPE_TO_STR = {int: 'int', float: 'float', str: 'str', bool: 'bool'}
    _STR_TO_TYPE = {v: k for k, v in _TYPE_TO_STR.items()}

    def __init__(self, compression: bool = True, data_dir: Optional[str] = None,
                 sync_mode: str = 'fsync'):
        """Initialize column-store engine.

        Args:
            compression: Enable simple run-length encoding compression (default: True)
            data_dir: Optional directory path for disk persistence. When None
                the engine is fully in-memory (backward compatible).
            sync_mode: 'fsync' (default) or 'none' (skip fsyncs; renames stay atomic).

        A corrupt table never makes the constructor raise: it is reported in
        ``self.load_errors[table]`` and that table is not loaded.
        """
        if sync_mode not in ('fsync', 'none'):
            raise ValueError(f"sync_mode must be 'fsync' or 'none', got {sync_mode!r}")
        self._sync = sync_mode == 'fsync'
        self._locks: Dict[str, "_TableLock"] = {}
        self._locks_guard = threading.Lock()
        # Engine-wide directory-claim lock (AUD8-6 r4). create_table and
        # drop_table hold it across resolving the directory, freeing an
        # orphan and the first commit, so one create can never quarantine a
        # directory another table is claiming (``a%7Eb`` raw == encoded
        # ``a~b``). Lock order: ``_claim_lock`` first, then the per-name lock.
        self._claim_lock = threading.RLock()
        self._compression = compression
        self._data_dir = data_dir

        # Column-oriented storage: table -> column -> [values]
        self._columns = {}

        # Schema: table -> {column_name: type}
        self._schemas = {}

        # Row count per table
        self._row_counts = {}

        # Dictionary encoding: (table, column) -> DictionaryEncoder
        self._dict_encoders: Dict[Tuple[str, str], DictionaryEncoder] = {}

        # Track which columns have dictionary encoding enabled
        self._dict_encoded_columns: Dict[str, Set[str]] = {}

        # RLE metadata per column
        self._rle_metadata: Dict[Tuple[str, str], dict] = {}

        # Delta encoding: (table, column) -> (base, deltas)
        self._delta_encoded_columns: Dict[str, Set[str]] = {}
        self._delta_data: Dict[Tuple[str, str], Tuple[Any, List]] = {}

        self._stats_lock = threading.Lock()
        self.load_errors: Dict[str, str] = {}
        # Per-table durability state (guarded by the table lock)
        self._gen: Dict[str, int] = {}
        self._poisoned: Dict[str, str] = {}
        self._seq: Dict[str, int] = {}
        self._logs: Dict[str, Any] = {}
        self._log_rows: Dict[str, int] = {}
        self._log_bytes: Dict[str, int] = {}
        # Stable per-row identity: table -> ascending row ids parallel to the
        # columns, and the next id to issue (see README "Row ids and undo").
        self._rids: Dict[str, List[int]] = {}
        self._next_rid: Dict[str, int] = {}
        # Durable reservation high-water mark: no id below it is ever reissued.
        self._rid_hw: Dict[str, int] = {}
        self._unsynced: Set[str] = set()
        # table -> actual on-disk directory (AUD8-6 r3): a table loaded from a
        # legacy raw-name directory keeps using it (no data move).
        self._dirs: Dict[str, str] = {}
        # table -> other directories that also claim it (dropped with it)
        self._extra_dirs: Dict[str, List[str]] = {}
        # table -> manifest ``columns`` stats of the current generation, so
        # an append commit (CS-DELTA) need not rescan committed segments.
        self._col_meta: Dict[str, Dict[str, dict]] = {}
        self._stats = {
            'compactions': 0,
            'compaction_errors': 0,
            'rows_inserted': 0,
            'columns_scanned': 0,
            'scans_performed': 0,
            'aggregations_performed': 0,
            'dict_encoding_enabled': 0,
        }

        # Binary columnar format for disk persistence
        self._block_writer = ColumnarBlockWriter()
        self._block_reader = ColumnarBlockReader()
        self._use_binary_format = (self._data_dir is not None)

        # If a data directory is configured, create it and load existing data.
        if self._data_dir is not None:
            os.makedirs(self._data_dir, exist_ok=True)
            self._load_tables()

    # ------------------------------------------------------------------
    # Persistence helpers
    # ------------------------------------------------------------------

    def _lock(self, table_name: str) -> "_TableLock":
        """Return the writer-preferring re-entrant lock for ``table_name``.

        ``with self._lock(t):`` acquires it as a writer; readers use
        ``self._lock(t).read()`` (see ``_TableLock``).
        """
        with self._locks_guard:
            lock = self._locks.get(table_name)
            if lock is None:
                lock = self._locks[table_name] = _TableLock()
            return lock

    def _bump(self, key: str, n: int = 1) -> None:
        """Thread-safe stats increment."""
        with self._stats_lock:
            self._stats[key] = self._stats.get(key, 0) + n

    def _write_json(self, path: str, payload: Any) -> None:
        """Atomically replace ``path`` with ``payload`` as JSON."""
        atomic_write_bytes(path, json.dumps(payload).encode('utf-8'), sync=self._sync)

    def _table_dir(self, table_name: str) -> str:
        """Return the on-disk directory for a given table.

        The directory a table was loaded from (or first committed to) is
        remembered; otherwise the current encoding is used, falling back to
        an existing legacy spelling (``path_safety.resolve_existing``).
        """
        d = self._dirs.get(table_name)
        if d is not None:
            return d
        return resolve_existing(self._data_dir, table_name)

    def _column_meta(self, table_name: str) -> Dict[str, dict]:
        """Per-column statistics/encoding info stored in the manifest."""
        col_meta: Dict[str, dict] = {}
        for col, tp in self._schemas[table_name].items():
            vals = self._columns[table_name].get(col, [])
            is_dict = col in self._dict_encoded_columns.get(table_name, set())
            null_count = sum(1 for v in vals if v is None)
            col_info: Dict[str, Any] = {'encoding': 'dict' if is_dict else 'none',
                                        'null_count': null_count}
            if tp in (int, float) and not is_dict:
                non_null = [v for v in vals if v is not None]
                if non_null:
                    col_info['min'] = min(non_null)
                    col_info['max'] = max(non_null)
            col_meta[col] = col_info
        return col_meta

    @classmethod
    def _seg_level(cls, rows: int) -> int:
        """Size tier of a segment for merging: -1 empty, 0 below COMPACT_ROWS*F, ..."""
        if rows <= 0:
            return -1
        lvl, unit = 0, max(1, cls.COMPACT_ROWS) * cls.MERGE_FANOUT
        while rows >= unit:
            lvl += 1
            unit *= cls.MERGE_FANOUT
        return lvl

    def _append_layout(self, table_name: str) -> Optional[List[int]]:
        """Segment row counts if the table is "committed segments + tail", else None.

        True when every column is an un-materialised ``_LazyColumn`` with the
        same segment layout and tail length (no in-place change since the
        last commit), so a commit only has to write the tail (CS-DELTA).
        """
        if self._data_dir is None or not self._gen.get(table_name):
            return None
        layout = None
        tail_n = None
        for col in self._schemas[table_name]:
            c = self._columns[table_name].get(col)
            if not isinstance(c, _LazyColumn) or not c.is_lazy:
                return None
            rows = [sg.rows for sg in c.segs]
            if layout is None:
                layout, tail_n = rows, len(c.tail)
            elif rows != layout or len(c.tail) != tail_n:
                return None
        if layout is None or table_name not in self._col_meta:
            return None
        return layout

    def _merge_start(self, layout: List[int], tail_n: int) -> int:
        """Index of the first old segment to fold into the new one.

        Keeps the layout tiered: levels never increase along the list and at
        most ``MERGE_FANOUT - 1`` segments share a level, so a table has
        O(F * log_F(rows / COMPACT_ROWS)) segments and each row is rewritten
        O(log_F) times (amortised linear ingest).
        """
        k = len(layout)
        while True:
            cur = sum(layout[k:]) + tail_n
            lvl = self._seg_level(cur)
            j = k
            while j > 0 and self._seg_level(layout[j - 1]) < lvl:
                j -= 1          # smaller (or empty) segments are always absorbed
            i = j
            while i > 0 and self._seg_level(layout[i - 1]) == lvl:
                i -= 1
            if (j - i) + 1 >= self.MERGE_FANOUT:
                k = i
                continue
            if j < k:
                k = j
                continue
            return k

    def _commit(self, table_name: str, full: bool = False) -> None:
        """Write a new generation of ``table_name`` and make it current.

        Caller holds the table lock. A column is a list of segment files
        (``{col}.g{N}.colb``, each from the generation that wrote it). When the
        table is "committed segments + appended tail" (``_append_layout``)
        and ``full`` is False, only the tail is written, as one new segment
        that may absorb the newest old segments (``_merge_start``): O(tail)
        amortised. Otherwise (in-place updates/deletes, encoding changes,
        ``full``) every column is rewritten as a single segment, streamed a
        block at a time.

        Steps: (1) new segment files (+ ``.dict``) atomically; (2) atomic
        ``manifest.json`` -- the single commit point; (3) truncate delta.log;
        (4) unlink every file the manifest does not reference. A crash before
        (2) leaves the old generation current; after (2) the new one.
        Afterwards the columns are lazy views of the committed files.
        No-op without data_dir.
        """
        if self._data_dir is None:
            return
        tdir = self._table_dir(table_name)
        os.makedirs(tdir, exist_ok=True)
        self._dirs[table_name] = tdir
        # Never reuse a generation number that may still be referenced on disk.
        gen = max(self._gen.get(table_name, 0), self._max_disk_gen(tdir)) + 1
        schema = self._schemas[table_name]
        dict_cols = self._dict_encoded_columns.get(table_name, set())
        cols = self._columns[table_name]
        layout = None if full else self._append_layout(table_name)
        files: Dict[str, Dict[str, Any]] = {}
        new_segs: Dict[str, List[_Segment]] = {}
        col_meta: Dict[str, dict] = {}
        written: List[str] = []
        manifest: Dict[str, Any] = {}
        try:
            for col in schema:
                dtype = schema.get(col, str)
                is_dict = col in dict_cols
                enc = _ENCODING_DICT if is_dict else _ENCODING_NONE
                numeric = dtype in (int, float) and not is_dict
                c = cols[col]
                if layout is not None:
                    tail = c.tail
                    k = self._merge_start(layout, len(tail))
                    old = self._col_meta[table_name].get(col) or {}
                    meta: Dict[str, Any] = {'encoding': 'dict' if is_dict else 'none',
                                            'null_count': int(old.get('null_count', 0))
                                            + sum(1 for v in tail if v is None)}
                    if numeric:
                        nn = [v for v in tail if v is not None]
                        lo, hi = old.get('min'), old.get('max')
                        if nn:
                            a, b = min(nn), max(nn)
                            lo = a if lo is None or a < lo else lo
                            hi = b if hi is None or b > hi else hi
                        if lo is not None:
                            meta['min'], meta['max'] = lo, hi
                    keep = c.segs[:k]
                    if k == len(layout) and not tail:
                        segs = list(keep)
                    else:
                        colb = safe_join(tdir, col, f'.g{gen}.colb')
                        written.append(colb)
                        seg, _ = _write_colb_stream(
                            colb, _col_chunks(tail), sum(layout[k:]) + len(tail), dtype, enc,
                            self._sync, self._block_writer._block_size, False,
                            raw_segs=tuple(c.segs[k:]))
                        segs = list(keep) + [seg]
                else:
                    colb = safe_join(tdir, col, f'.g{gen}.colb')
                    written.append(colb)
                    seg, st = _write_colb_stream(
                        colb, _col_chunks(c), len(c), dtype, enc, self._sync,
                        self._block_writer._block_size, numeric)
                    segs = [seg]
                    meta = {'encoding': 'dict' if is_dict else 'none',
                            'null_count': st['null_count']}
                    if numeric and 'min' in st:
                        meta['min'], meta['max'] = st['min'], st['max']
                new_segs[col] = segs
                col_meta[col] = meta
                names = [os.path.basename(sg.path) for sg in segs]
                entry: Dict[str, Any] = {'colb': names[0] if names else None,
                                         'dict': None, 'segs': names}
                if is_dict:
                    encoder = self._dict_encoders[(table_name, col)]
                    dpath = safe_join(tdir, col, f'.g{gen}.dict')
                    written.append(dpath)
                    self._write_json(dpath, {
                        'dictionary': {str(k2): v for k2, v in encoder._dictionary.items()},
                        'reverse_dict': {str(k2): v for k2, v in encoder._reverse_dict.items()},
                    })
                    entry['dict'] = os.path.basename(dpath)
                files[col] = entry
            first = next(iter(new_segs.values()), [])
            manifest = {
                'gen': gen,
                'row_count': self._row_counts[table_name],
                'schema': {c: self._TYPE_TO_STR.get(tp, 'str') for c, tp in schema.items()},
                'files': files,
                'seg_rows': [sg.rows for sg in first],
                'applied_seq': self._seq.get(table_name, 0),
                'format': 'colb',
                # Real name: hashed long-name dirs are not reversible (AUD8-6).
                'table': table_name,
                'columns': col_meta,
                'rowids': _rid_ranges(self._rids[table_name]),
                'next_rid': max(self._next_rid[table_name],
                                self._rid_hw.get(table_name, 0)),
            }
            self._write_json(os.path.join(tdir, _MANIFEST), manifest)
        except BaseException:
            if manifest and self._manifest_gen(tdir) == gen:
                # The replace happened (e.g. the directory fsync failed after
                # it): the new generation is live. Keep its files.
                self._gen[table_name] = gen
                self._install_generation(table_name, new_segs, col_meta, manifest)
                self._after_manifest(table_name, tdir, manifest)
                return
            for path in written:
                try:
                    os.remove(path)
                except OSError:
                    pass
            raise
        # manifest.json now names this generation: the commit is durable.
        # Nothing below may raise or roll back memory.
        self._gen[table_name] = gen
        self._install_generation(table_name, new_segs, col_meta, manifest)
        self._after_manifest(table_name, tdir, manifest)

    def _install_generation(self, table_name: str, new_segs: Dict[str, List[_Segment]],
                            col_meta: Dict[str, dict], manifest: dict) -> None:
        """Point the in-memory columns at the committed segments (frees RAM)."""
        for col, segs in new_segs.items():
            cur = self._columns[table_name].get(col)
            if isinstance(cur, _LazyColumn):
                # Re-point the existing object in place: it holds exactly the
                # committed values, and any reference still held elsewhere
                # (e.g. a caller's ``_columns[t][c]``) must not keep pointing
                # at segment files that are unlinked below (CS-LAZY-F1).
                cur.__init__(segs)
            else:
                self._columns[table_name][col] = _LazyColumn(segs)
        self._rids[table_name] = _RidRuns(manifest['rowids'])
        self._col_meta[table_name] = col_meta

    def _snapshot_columns(self, table_name: str) -> Dict[str, Any]:
        """Undo copy of the columns for ``_commit_or_restore``.

        A lazy column is copied as a new ``_LazyColumn`` over the same
        segment files plus a copy of its tail: O(tail), not O(table). The
        files stay on disk until a later manifest replaces them, and a
        failed commit never gets that far.
        """
        out: Dict[str, Any] = {}
        for c, v in self._columns[table_name].items():
            if isinstance(v, _LazyColumn) and v.is_lazy:
                out[c] = _LazyColumn(v.segs, list(v.tail))
            else:
                out[c] = list(v)
        return out

    def _snapshot_rids(self, table_name: str):
        r = self._rids[table_name]
        if isinstance(r, _RidRuns) and r._mat is None:
            return _RidRuns(r.ranges())
        return list(r)

    def _materialize_table(self, table_name: str) -> None:
        """Turn lazy columns/row ids into plain lists before in-place writes."""
        cols = self._columns.get(table_name, {})
        for col, c in list(cols.items()):
            if isinstance(c, _LazyColumn):
                cols[col] = c.materialized()
        r = self._rids.get(table_name)
        if isinstance(r, _RidRuns):
            self._rids[table_name] = r.materialized()

    def _after_manifest(self, table_name: str, tdir: str, manifest: dict) -> None:
        """Post-commit cleanup: truncate delta.log, unlink old files. Never raises.

        Records left in delta.log have ``seq <= applied_seq`` and are skipped
        on replay, so a failed truncate is harmless; the handle is dropped so
        the next append reopens (and re-scans) the log. Clears any poison.
        """
        try:
            f = self._logs.get(table_name)
            if f is not None:
                _dio.truncate_log(f, 0, self._sync)
            elif os.path.exists(os.path.join(tdir, _DELTA_LOG)):
                with open(os.path.join(tdir, _DELTA_LOG), 'r+b') as lf:
                    _dio.truncate_log(lf, 0, self._sync)
            self._log_rows[table_name] = 0
            self._log_bytes[table_name] = 0
            self._poisoned.pop(table_name, None)
            # The manifest now holds every logged change durably.
            self._unsynced.discard(table_name)
        except Exception:
            self._close_log(table_name)
            self._bump('compaction_errors')
        try:
            self._unlink_unreferenced(tdir, manifest)
        except Exception:
            self._bump('compaction_errors')
        self._bump('compactions')

    @staticmethod
    def _manifest_gen(tdir: str) -> Optional[int]:
        """Return the gen recorded in ``tdir``'s manifest.json, or None."""
        try:
            with open(os.path.join(tdir, _MANIFEST), 'r') as mf:
                return int(json.load(mf)['gen'])
        except Exception:
            return None

    @staticmethod
    def _max_disk_gen(tdir: str) -> int:
        """Highest ``.g<N>.`` generation among files in ``tdir`` (0 if none)."""
        best = 0
        try:
            names = os.listdir(tdir)
        except OSError:
            return 0
        for name in names:
            m = _GEN_RE.search(name)
            if m:
                best = max(best, int(m.group(1)))
        mg = ColumnStoreEngine._manifest_gen(tdir)
        return max(best, mg or 0)

    def _unlink_unreferenced(self, tdir: str, manifest: dict) -> None:
        """Remove files of other generations and legacy files from ``tdir``."""
        keep = {_MANIFEST, _DELTA_LOG}
        for entry in manifest.get('files', {}).values():
            for v in entry.values():
                if isinstance(v, list):
                    keep.update(x for x in v if isinstance(x, str))
                elif v:
                    keep.add(v)
        removed = False
        for name in os.listdir(tdir):
            if name in keep:
                continue
            path = os.path.join(tdir, name)
            if os.path.isfile(path):
                try:
                    os.remove(path)
                    removed = True
                except OSError:
                    pass
        if removed and self._sync:
            _dio.fsync_dir(tdir)

    def _log_handle(self, table_name: str):
        """Return the open delta.log handle of ``table_name`` (caller holds the lock)."""
        if table_name in self._poisoned:
            raise RuntimeError(
                f"Table {table_name!r} is read-only until reopen or compaction: "
                f"{self._poisoned[table_name]}")
        f = self._logs.get(table_name)
        if f is None:
            path = os.path.join(self._table_dir(table_name), _DELTA_LOG)
            f, records, good_end = _dio.open_log_truncated(path, self._sync)
            if any(seq > self._seq.get(table_name, 0) for seq, _ in records):
                f.close()
                raise RuntimeError(f"Unexpected unreplayed records in {path!r}")
            self._logs[table_name] = f
            self._log_rows[table_name] = 0
            self._log_bytes[table_name] = good_end
        return f

    def _close_log(self, table_name: str) -> None:
        f = self._logs.pop(table_name, None)
        if f is not None:
            try:
                f.close()
            except OSError:
                pass

    def close(self) -> None:
        """Close cached delta.log handles (they reopen lazily on the next write)."""
        for table_name in list(self._logs):
            with self._lock(table_name):
                self._close_log(table_name)

    def _forget_table(self, table_name: str) -> None:
        """Drop all in-memory state of a table (after a failed load or a drop)."""
        for d in (self._schemas, self._columns, self._row_counts, self._gen,
                  self._seq, self._log_rows, self._log_bytes, self._poisoned,
                  self._dict_encoded_columns, self._delta_encoded_columns,
                  self._rids, self._next_rid, self._rid_hw, self._col_meta):
            d.pop(table_name, None)
        for k in [k for k in self._dict_encoders if k[0] == table_name]:
            del self._dict_encoders[k]
        for k in [k for k in self._delta_data if k[0] == table_name]:
            del self._delta_data[k]
        self._close_log(table_name)

    def _load_tables(self) -> None:
        """Load every table directory under data_dir; failures are per table."""
        if self._data_dir is None or not os.path.isdir(self._data_dir):
            return
        _dio.cleanup_tmp(self._data_dir, self._sync)
        park = os.path.join(self._data_dir, ORPHAN_DIR, _DROPPING)
        if os.path.isdir(park):  # DDL-CRASH-3: finish drops cut off by a crash
            shutil.rmtree(park, ignore_errors=True)
            try:
                os.rmdir(os.path.dirname(park))
            except OSError:
                pass
        # name -> directory entries claiming it; the canonical encoding wins
        # over a legacy raw-name spelling of the same name (AUD8-6 r3).
        claims: Dict[str, List[str]] = {}
        for entry in sorted(os.listdir(self._data_dir)):
            table_path = os.path.join(self._data_dir, entry)
            if not os.path.isdir(table_path) or os.path.islink(table_path):
                continue
            if not any(os.path.isfile(os.path.join(table_path, n))
                       for n in (_MANIFEST, 'schema.json')):
                continue
            table_name = self._dir_table_name(entry, table_path)
            if table_name is None:
                self.load_errors[entry] = (
                    f"Column-store directory {entry!r} has a hashed name and no "
                    f"recorded table name; not loaded (left on disk)")
                continue
            claims.setdefault(table_name, []).append(entry)
        for table_name, entries in claims.items():
            entries.sort(key=lambda e: (os.path.join(self._data_dir, e) !=
                                        safe_join(self._data_dir, table_name), e))
            entry = entries[0]
            if len(entries) > 1:
                self._extra_dirs[table_name] = [
                    os.path.join(self._data_dir, e) for e in entries[1:]]
            for other in entries[1:]:
                _log.warning("column store: directory %r also claims table %r "
                             "(loaded from %r); left on disk, not loaded",
                             other, table_name, entry)
            table_path = os.path.join(self._data_dir, entry)
            try:
                self._load_table_dir(entry, table_path, table_name)
                self._dirs[table_name] = table_path
            except RuntimeError as e:
                self._forget_table(table_name)
                self.load_errors[table_name] = str(e)
                continue
            # CS-DELTA: fold a large replayed log (e.g. left by older code)
            # into a segment now, so the next open replays little. A failure
            # is counted and retried on a later write; the log stays valid.
            with self._lock(table_name):
                self._maybe_compact(table_name)

    @staticmethod
    def _dir_table_name(entry: str, table_path: str) -> Optional[str]:
        """Real table name of directory ``entry`` (AUD8-6 r3).

        The manifest's ``table`` field wins. Unmarked directories are never
        reinterpreted: a canonical ``encode_name`` spelling decodes, anything
        else (pre path_safety raw names, e.g. ``a b``, ``a~b``, ``x%41``) is
        the name itself. Hashed long names without a marker return None.
        """
        try:
            with open(os.path.join(table_path, _MANIFEST), 'r') as f:
                recorded = json.load(f).get('table')
            if isinstance(recorded, str) and recorded:
                return recorded
        except (OSError, ValueError, AttributeError):
            pass
        if entry.startswith('~sha256-'):
            return None
        if is_canonical_component(entry):
            return decode_name(entry)
        return entry

    def _load_table_dir(self, entry: str, table_path: str,
                        table_name: Optional[str] = None) -> None:
        """Load one table directory: manifest (or legacy layout), then delta.log.

        Raises:
            RuntimeError: a manifest/column/dict/log file is unreadable,
                corrupt or has the wrong row count; the message names the file.
        """
        _dio.cleanup_tmp(table_path, self._sync)
        manifest_path = os.path.join(table_path, _MANIFEST)
        if table_name is None:
            table_name = self._dir_table_name(entry, table_path) or entry
        current = manifest_path
        memos: Dict[str, Dict[Any, Any]] = {}   # per-column value sharing (CS-RSS)
        try:
            self._columns[table_name] = {}
            self._dict_encoded_columns[table_name] = set()
            self._delta_encoded_columns[table_name] = set()
            if os.path.isfile(manifest_path):
                with open(manifest_path, 'r') as f:
                    manifest = json.load(f)
                schema = {c: self._STR_TO_TYPE.get(tp, str) for c, tp in manifest['schema'].items()}
                row_count = int(manifest['row_count'])
                self._schemas[table_name] = schema
                self._row_counts[table_name] = row_count
                self._gen[table_name] = int(manifest['gen'])
                applied_seq = int(manifest.get('applied_seq', 0))
                seg_rows = manifest.get('seg_rows')
                for col in schema:
                    entry_files = manifest['files'][col]
                    names = entry_files.get('segs') or [entry_files['colb']]
                    # CS-LAZY: read block indexes (and verify block CRCs)
                    # only; values are decoded block-wise when scanned.
                    segs = []
                    for name in names:
                        current = os.path.join(table_path, name)
                        segs.append(_Segment.open(current))
                    rows_here = [sg.rows for sg in segs]
                    if sum(rows_here) != row_count or (
                            seg_rows is not None and rows_here != list(seg_rows)):
                        raise ValueError(
                            f"column {col!r} has {sum(rows_here)} values, manifest says {row_count} rows")
                    self._columns[table_name][col] = _LazyColumn(segs)
                    if entry_files.get('dict'):
                        current = os.path.join(table_path, entry_files['dict'])
                        with open(current, 'r') as f:
                            dict_data = json.load(f)
                        merged = {'dict_encoded': True}
                        merged.update(dict_data)
                        self._load_dict_encoder_legacy(table_name, col, merged)
                if isinstance(manifest.get('columns'), dict):
                    self._col_meta[table_name] = manifest['columns']
                if 'rowids' in manifest:
                    runs = [[int(a), int(b)] for a, b in manifest['rowids']]
                    prev_end = None
                    for a, b in runs:
                        if b <= 0 or (prev_end is not None and a < prev_end):
                            raise ValueError("manifest rowids are not ascending")
                        prev_end = a + b
                    rids = _RidRuns(runs)
                    if len(rids) != row_count:
                        raise ValueError("manifest rowids do not match row_count")
                    self._rids[table_name] = rids
                    self._next_rid[table_name] = max(
                        int(manifest.get('next_rid', 1)), (rids[-1] + 1) if len(rids) else 1)
                # Files of other generations are uncommitted (crash mid-commit)
                # or obsolete: roll back to exactly what the manifest names.
                self._unlink_unreferenced(table_path, manifest)
            else:
                current = os.path.join(table_path, 'schema.json')
                self._load_legacy_table(table_name, table_path)
                self._gen[table_name] = 0
                applied_seq = 0
            self._seq[table_name] = applied_seq
            if table_name not in self._rids:
                # Pre-rowid layout: number the rows 1..n.
                n = self._row_counts[table_name]
                self._rids[table_name] = _RidRuns([[1, n]])
                self._next_rid[table_name] = n + 1

            current = os.path.join(table_path, _DELTA_LOG)
            if os.path.exists(current):
                base_len = self._row_counts[table_name]
                f, records, good_end = _dio.open_log_truncated(current, self._sync)
                self._logs[table_name] = f
                self._log_bytes[table_name] = good_end
                rows = 0
                for seq, rec in records:
                    if seq <= applied_seq:
                        continue
                    rows += self._replay_record(table_name, rec)
                    self._seq[table_name] = seq
                self._log_rows[table_name] = rows
                del records
                if rows:
                    # Replayed rows are fresh JSON objects: share repeats.
                    for col, vals in self._columns[table_name].items():
                        if isinstance(vals, _LazyColumn) and vals.is_lazy:
                            _share_values(vals.tail, {}, 0)
                        elif not isinstance(vals, _LazyColumn):
                            _share_values(vals, memos.get(col, {}),
                                          min(base_len, len(vals)))
        except (OSError, ValueError, TypeError, KeyError, IndexError,
                AttributeError, struct.error, zlib.error) as e:
            raise RuntimeError(
                f"Corrupt column-store file {current!r}: {type(e).__name__}: {e}") from e

    def _load_legacy_table(self, table_name: str, table_path: str) -> None:
        """Load a pre-manifest table (``schema.json`` + ``{col}.colb``/``.col``).

        Migrated to the manifest layout on its next commit.
        """
        schema_path = os.path.join(table_path, 'schema.json')
        with open(schema_path, 'r') as f:
            meta = json.load(f)
        schema = {col: self._STR_TO_TYPE.get(tp, str) for col, tp in meta['schema'].items()}
        row_count = meta.get('row_count', 0)
        self._schemas[table_name] = schema
        self._row_counts[table_name] = row_count
        for column_name in schema:
            colb_path = resolve_existing(table_path, column_name, '.colb')
            col_path = resolve_existing(table_path, column_name, '.col')
            if os.path.isfile(colb_path):
                values, _ = self._block_reader.read_column(colb_path)
                self._columns[table_name][column_name] = values
            elif os.path.isfile(col_path):
                with open(col_path, 'r') as f:
                    col_data = json.load(f)
                self._columns[table_name][column_name] = col_data['values']
                if col_data.get('dict_encoded', False):
                    self._load_dict_encoder_legacy(table_name, column_name, col_data)
                    continue
            else:
                self._columns[table_name][column_name] = []
                continue
            dict_path = resolve_existing(table_path, column_name, '.dict')
            if os.path.isfile(dict_path):
                with open(dict_path, 'r') as f:
                    dict_data = json.load(f)
                merged = {'dict_encoded': True}
                merged.update(dict_data)
                self._load_dict_encoder_legacy(table_name, column_name, merged)
        # Legacy rule: schema.json was written last, so extra trailing values
        # are an interrupted insert; fewer values is corruption.
        for column_name in schema:
            n = len(self._columns[table_name][column_name])
            if n > row_count:
                del self._columns[table_name][column_name][row_count:]
            elif n < row_count:
                raise ValueError(
                    f"column {column_name!r} has {n} values, schema says {row_count} rows")

    def _load_dict_encoder_legacy(self, table_name: str, column_name: str,
                                  col_data: dict) -> None:
        """Restore a DictionaryEncoder from persisted JSON data."""
        encoder = DictionaryEncoder()
        raw_dict = col_data.get('dictionary', {})
        raw_reverse = col_data.get('reverse_dict', {})
        for str_key, code in raw_dict.items():
            key = self._deserialize_dict_key(str_key)
            encoder._dictionary[key] = code
        for str_code, val in raw_reverse.items():
            encoder._reverse_dict[int(str_code)] = val
        encoder._next_code = (max(encoder._reverse_dict.keys()) + 1
                              if encoder._reverse_dict else 0)
        self._dict_encoders[(table_name, column_name)] = encoder
        if table_name not in self._dict_encoded_columns:
            self._dict_encoded_columns[table_name] = set()
        self._dict_encoded_columns[table_name].add(column_name)

    @staticmethod
    def _deserialize_dict_key(s: str):
        """Best-effort conversion of a stringified dict key back to its original type."""
        # Try int first, then float, then keep as str
        try:
            return int(s)
        except (ValueError, TypeError):
            pass
        try:
            return float(s)
        except (ValueError, TypeError):
            pass
        if s == 'None':
            return None
        if s == 'True':
            return True
        if s == 'False':
            return False
        return s

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def create_table(self, table_name: str, schema: Dict[str, type]) -> None:
        """Create a new table with column-oriented storage (see ``_create_table_locked``)."""
        _check_reserved_name(table_name)
        with self._claim_lock, self._lock(table_name):
            self._create_table_locked(table_name, schema)

    def _create_table_locked(self, table_name: str, schema: Dict[str, type]) -> None:
        """Create a new table with column-oriented storage.

        Args:
            table_name: Table name
            schema: Schema dict (column_name -> type)
        """
        if table_name in self._schemas:
            raise ValueError(f"Table {table_name} already exists")
        if table_name in self.load_errors:
            raise ValueError(
                f"Table {table_name} exists on disk but failed to load: {self.load_errors[table_name]}")
        if self._data_dir:
            self._free_orphan_dir(table_name)

        self._schemas[table_name] = schema

        # Initialize empty columns
        if table_name not in self._columns:
            self._columns[table_name] = {}
        for column_name in schema.keys():
            self._columns[table_name][column_name] = []
        if table_name not in self._row_counts:
            self._row_counts[table_name] = 0
        if table_name not in self._dict_encoded_columns:
            self._dict_encoded_columns[table_name] = set()
        if table_name not in self._delta_encoded_columns:
            self._delta_encoded_columns[table_name] = set()
        self._rids[table_name] = []
        self._next_rid[table_name] = 1

        # Persist schema (generation 1, empty columns) to disk
        try:
            self._commit(table_name)
        except BaseException:
            self._forget_table(table_name)
            raise

    @staticmethod
    def _coerce_value(table_name: str, column: str, value: Any, col_type: Any) -> Any:
        """Convert ``value`` to ``col_type`` when that is lossless, else raise.

        ``None`` is always allowed. int: int, integral float, or a str holding
        an int ('7'). float: int/float or a numeric str. bool: bool only.
        str: str only. Other schema types are stored unchanged.

        Raises:
            TypeError: the value cannot be converted without loss.
        """
        if value is None:
            return None
        # PERF-SCAN: exact-type fast path (type() is exact, so bool never
        # passes for int and int never passes for float here).
        if type(value) is col_type and col_type in (int, float, str, bool):
            return value

        def bad() -> TypeError:
            return TypeError(
                f"Column '{column}' of table '{table_name}' expects "
                f"{getattr(col_type, '__name__', col_type)}, got {type(value).__name__} {value!r}")

        if col_type is bool:
            if isinstance(value, bool):
                return value
            raise bad()
        if col_type is int:
            if isinstance(value, bool):
                raise bad()
            if isinstance(value, int):
                return value
            if isinstance(value, float) and value.is_integer():
                return int(value)
            if isinstance(value, str):
                try:
                    return int(value.strip())
                except ValueError:
                    raise bad() from None
            raise bad()
        if col_type is float:
            if isinstance(value, bool):
                raise bad()
            if isinstance(value, float):
                return value
            if isinstance(value, int):
                f = float(value)
                if int(f) != value:
                    raise bad()
                return f
            if isinstance(value, str):
                try:
                    return float(value.strip())
                except ValueError:
                    raise bad() from None
            raise bad()
        if col_type is str:
            if isinstance(value, str):
                return value
            raise bad()
        return value

    def _validate_row(self, table_name: str, row: Dict[str, Any]) -> Dict[str, Any]:
        """Return ``row`` checked against the schema with missing columns as None.

        Raises:
            ValueError: unknown table or column.
            TypeError: a value does not fit its column type.
        """
        if table_name not in self._schemas:
            raise ValueError(f"Table {table_name} does not exist")
        if not isinstance(row, dict):
            raise TypeError(f"Row must be a dict, got {type(row).__name__}")
        schema = self._schemas[table_name]
        unknown = [c for c in row if c not in schema]
        if unknown:
            raise ValueError(f"Unknown column: {unknown[0]} (table '{table_name}')")
        return {col: self._coerce_value(table_name, col, row.get(col), tp)
                for col, tp in schema.items()}

    def _apply_rows_memory(self, table_name: str, rows: List[Dict[str, Any]],
                           rids: Optional[List[int]] = None) -> List[int]:
        """Add validated rows to the in-memory columns (dictionary-encoding them).

        ``rids`` (one unused id per row) defaults to fresh ids. Rows whose id
        sorts after every existing id are appended; others are placed at their
        sorted position so ``self._rids`` stays ascending. Returns the ids.
        """
        schema = self._schemas[table_name]
        dict_encoded = self._dict_encoded_columns.get(table_name, set())
        cols = self._columns[table_name]
        all_rids = self._rids[table_name]
        if rids is None:
            start = self._next_rid[table_name]
            rids = list(range(start, start + len(rows)))
        n = len(rids)
        if n and (not len(all_rids) or rids[0] > all_rids[-1]) and \
                rids[-1] - rids[0] == n - 1 and all(b > a for a, b in zip(rids, rids[1:])):
            # Contiguous ids past the end (every plain insert): bulk append.
            if isinstance(all_rids, _RidRuns):
                all_rids._push_run(int(rids[0]), n) if all_rids._mat is None \
                    else all_rids._mat.extend(rids)
            else:
                all_rids.extend(rids)
            for column_name in schema:
                if column_name in dict_encoded:
                    ev = self._dict_encoders[(table_name, column_name)].encode_value
                    cols[column_name].extend([ev(row[column_name]) for row in rows])
                else:
                    cols[column_name].extend([row[column_name] for row in rows])
            if rids[-1] >= self._next_rid[table_name]:
                self._next_rid[table_name] = rids[-1] + 1
            self._row_counts[table_name] += len(rows)
            return rids
        for row, rid in zip(rows, rids):
            pos = len(all_rids)
            if len(all_rids) and rid <= all_rids[-1]:
                pos = _rid_bisect(all_rids, rid)
            all_rids.insert(pos, rid)
            for column_name in schema:
                value = row[column_name]
                if column_name in dict_encoded:
                    value = self._dict_encoders[(table_name, column_name)].encode_value(value)
                cols[column_name].insert(pos, value)
            if rid >= self._next_rid[table_name]:
                self._next_rid[table_name] = rid + 1
        self._row_counts[table_name] += len(rows)
        return rids

    def _remove_rids_memory(self, table_name: str, rids: List[int]) -> int:
        """Remove the rows with these ids from memory; absent ids are skipped."""
        self._materialize_table(table_name)
        all_rids = self._rids[table_name]
        cols = self._columns[table_name]
        positions = sorted({p for p in (self._rid_pos(table_name, r) for r in rids)
                            if p is not None}, reverse=True)
        if len(positions) > 64:
            drop = set(positions)
            keep = [i for i in range(len(all_rids)) if i not in drop]
            self._rids[table_name] = [all_rids[i] for i in keep]
            for c in list(cols):
                old = cols[c]
                cols[c] = [old[i] for i in keep]
        else:
            for p in positions:
                del all_rids[p]
                for c in cols:
                    del cols[c][p]
        self._row_counts[table_name] -= len(positions)
        return len(positions)

    def _put_rows_memory(self, table_name: str, pairs: List[Tuple[int, Dict[str, Any]]]) -> int:
        """Upsert validated ``(rid, row)`` pairs in memory; returns rows changed."""
        self._materialize_table(table_name)
        schema = self._schemas[table_name]
        dict_encoded = self._dict_encoded_columns.get(table_name, set())
        cols = self._columns[table_name]
        for rid, row in pairs:
            pos = self._rid_pos(table_name, rid)
            if pos is None:
                self._apply_rows_memory(table_name, [row], [rid])
                continue
            for column_name in schema:
                value = row[column_name]
                if column_name in dict_encoded:
                    value = self._dict_encoders[(table_name, column_name)].encode_value(value)
                cols[column_name][pos] = value
        return len(pairs)

    def _rid_pos(self, table_name: str, rid: int) -> Optional[int]:
        """Position of row id ``rid`` in the columns, or None if absent."""
        all_rids = self._rids[table_name]
        pos = _rid_bisect(all_rids, rid)
        if pos < len(all_rids) and all_rids[pos] == rid:
            return pos
        return None

    def _replay_record(self, table_name: str, rec: dict) -> int:
        """Apply one delta.log record on open. Idempotent for ``del``/``put``."""
        if 'hw' in rec:
            hw = int(rec['hw'])
            self._rid_hw[table_name] = max(self._rid_hw.get(table_name, 0), hw)
            self._next_rid[table_name] = max(self._next_rid[table_name], hw)
            return 0
        if 'rows' in rec:
            validated = [self._validate_row(table_name, r) for r in rec['rows']]
            rids = rec.get('rids')
            if rids is not None:
                rids = [int(r) for r in rids]
                if len(rids) != len(validated):
                    raise ValueError("delta.log record: rids/rows length mismatch")
                fresh = [(i, r) for r, i in zip(validated, rids)
                         if self._rid_pos(table_name, i) is None]
                self._apply_rows_memory(table_name, [r for _, r in fresh],
                                        [i for i, _ in fresh])
            else:
                self._apply_rows_memory(table_name, validated)
            return len(validated)
        if 'del' in rec:
            ids = [int(r) for r in rec['del']]
            if ids:
                self._next_rid[table_name] = max(self._next_rid[table_name], max(ids) + 1)
            self._remove_rids_memory(table_name, ids)
            return len(ids)
        if 'put' in rec:
            pairs = [(int(i), self._validate_row(table_name, r)) for i, r in rec['put']]
            return self._put_rows_memory(table_name, pairs)
        raise ValueError(f"delta.log record of unknown kind: {sorted(rec)}")

    def _append_rows(self, table_name: str, rows: List[Dict[str, Any]],
                     rids: Optional[List[int]] = None, sync: bool = True) -> List[int]:
        """Append validated rows in memory and to delta.log; undo on failure.

        The log record holds the raw validated rows (pre-dictionary-encoding).
        Rows with values JSON cannot round-trip exactly are committed as a new
        generation instead. Compacts once the log passes the thresholds.
        """
        schema = self._schemas[table_name]
        cols = self._columns[table_name]
        if rids is not None:
            if len(rids) != len(rows) or len(set(rids)) != len(rids):
                raise ValueError("row_ids must be distinct, one per row")
            taken = [r for r in rids if self._rid_pos(table_name, r) is not None]
            if taken:
                raise ValueError(f"Row id {taken[0]} already exists in {table_name!r}")
        if rids is None and not sync and self._data_dir is not None:
            # Deferred rows may be lost in a crash: take their ids under the
            # durable high-water mark so they are never reissued.
            rids = self._reserve_locked(table_name, len(rows))
        saved = self._snapshot_light(table_name)
        rids = self._apply_rows_memory(table_name, rows, rids)
        if self._data_dir is None:
            self._bump('rows_inserted', len(rows))
            return rids
        loggable = all(type(v) in _LOGGABLE for row in rows for v in row.values())
        prev_size = None
        try:
            if loggable:
                f = self._log_handle(table_name)
                prev_size = self._log_bytes[table_name]
                seq = self._seq.get(table_name, 0) + 1
                n = _dio.append_records(f, [(seq, {'rows': rows, 'rids': rids})],
                                        self._sync and sync)
                if self._sync and not sync:
                    self._unsynced.add(table_name)
                else:
                    # This fsync also made earlier sync=False records durable.
                    self._unsynced.discard(table_name)
                self._seq[table_name] = seq
                self._log_rows[table_name] += len(rows)
                self._log_bytes[table_name] += n
            else:
                self._commit(table_name)
        except BaseException:
            if prev_size is not None:
                try:
                    _dio.truncate_log(self._logs[table_name], prev_size, self._sync)
                except Exception as te:
                    # The tail is unrepaired: never append after it.
                    self._poisoned[table_name] = f"delta.log tail truncate failed: {te!r}"
                    self._close_log(table_name)
            self._remove_rids_memory(table_name, rids)
            self._next_rid[table_name] = saved
            raise
        self._bump('rows_inserted', len(rows))
        if self._compact_due(table_name):
            try:
                self._commit(table_name)
            except Exception:
                # Rows are already durable in delta.log; retry on a later write.
                self._bump('compaction_errors')
        return rids

    def _snapshot_light(self, table_name: str) -> int:
        """State needed to undo a failed append: the next row id."""
        return self._next_rid[table_name]

    def _commit_or_restore(self, table_name: str, saved: Tuple) -> None:
        """Commit a whole-table change; on failure restore the saved state.

        ``saved`` is ``(columns, row_count)`` or ``(columns, row_count, rids)``.
        """
        try:
            self._commit(table_name)
        except BaseException:
            self._columns[table_name], self._row_counts[table_name] = saved[0], saved[1]
            if len(saved) > 2:
                self._rids[table_name] = saved[2]
            raise

    def insert(self, table_name: str, row: Dict[str, Any],
               row_id: Optional[int] = None, sync: bool = True) -> int:
        """Insert a row (decomposed into columns).

        Values are checked against the schema (lossless conversion only, see
        ``_coerce_value``); missing columns become None.

        Args:
            table_name: Table name
            row: Row data dict
            row_id: Optional unused id (e.g. from ``reserve_row_ids``).
            sync: False writes the delta.log record without fsync; it is
                durable only after ``sync_log`` (or the table's next fsynced
                write/commit). The caller must ``sync_log`` before relying on it.

        Returns:
            The row's stable id.

        Raises:
            ValueError: unknown table or column, or ``row_id`` already in use.
            TypeError: a value does not fit its column type.
        """
        validated = self._validate_row(table_name, row)
        with self._lock(table_name):
            if table_name not in self._schemas:
                raise ValueError(f"Table {table_name} does not exist")
            ids = None if row_id is None else [int(row_id)]
            return self._append_rows(table_name, [validated], ids, sync)[0]

    def insert_batch(self, table_name: str, rows: List[Dict[str, Any]],
                     row_ids: Optional[List[int]] = None, sync: bool = True) -> List[int]:
        """Insert multiple rows, all-or-nothing, with one persist at the end.

        Args:
            table_name: Table name
            rows: List of row dicts
            row_ids: Optional unused ids, one per row (see ``reserve_row_ids``).
            sync: as for ``insert``; False defers the fsync to ``sync_log``.

        Returns:
            The rows' stable ids, in input order.

        Raises:
            ValueError, TypeError: any invalid row or id; nothing is inserted.
        """
        validated = [self._validate_row(table_name, row) for row in rows]
        if not validated:
            return []
        with self._lock(table_name):
            if table_name not in self._schemas:
                raise ValueError(f"Table {table_name} does not exist")
            ids = None if row_ids is None else [int(r) for r in row_ids]
            return self._append_rows(table_name, validated, ids, sync)

    # ------------------------------------------------------------------
    # Row ids and per-row undo (see README "Row ids and undo")
    # ------------------------------------------------------------------

    def _require_table(self, table_name: str) -> None:
        if table_name not in self._schemas:
            raise ValueError(f"Table {table_name} does not exist")

    def _decode_at(self, table_name: str, pos: int) -> Dict[str, Any]:
        """Materialise the row at column position ``pos``."""
        dict_encoded = self._dict_encoded_columns.get(table_name, set())
        cols = self._columns[table_name]
        row = {}
        for col in self._schemas[table_name]:
            v = cols[col][pos]
            if col in dict_encoded and v is not None:
                v = self._dict_encoders[(table_name, col)].decode_value(v)
            row[col] = v
        return row

    def _log_mutation(self, table_name: str, obj: dict, nrows: int,
                      sync: bool = True) -> None:
        """Durably append one ``del``/``put`` record before memory changes.

        On failure the torn tail is cut (or the table poisoned) and the
        exception propagates; memory has not been touched yet.
        """
        if self._data_dir is None:
            return
        f = self._log_handle(table_name)
        prev_size = self._log_bytes[table_name]
        seq = self._seq.get(table_name, 0) + 1
        try:
            n = _dio.append_records(f, [(seq, obj)], self._sync and sync)
        except BaseException:
            try:
                _dio.truncate_log(f, prev_size, self._sync)
            except Exception as te:
                self._poisoned[table_name] = f"delta.log tail truncate failed: {te!r}"
                self._close_log(table_name)
            raise
        self._seq[table_name] = seq
        self._log_rows[table_name] += nrows
        self._log_bytes[table_name] += n
        if self._sync and not sync:
            self._unsynced.add(table_name)
        else:
            # An fsync of the file also covers every earlier unsynced record.
            self._unsynced.discard(table_name)

    def sync_log(self, table_name: str) -> None:
        """fsync records written with ``sync=False`` (no-op if none are pending).

        Any later fsynced write to the same table (an insert, a commit) also
        makes them durable.
        """
        with self._lock(table_name):
            if table_name not in self._unsynced:
                return
            f = self._logs.get(table_name)
            if f is not None:
                f.flush()
                os.fsync(f.fileno())
            self._unsynced.discard(table_name)

    def has_unsynced(self, table_name: str) -> bool:
        """True while ``sync=False`` records of ``table_name`` await an fsync."""
        return table_name in self._unsynced

    def _compact_due(self, table_name: str) -> bool:
        """True once delta.log is big enough to fold into a new generation.

        Due when the log holds ``max(COMPACT_ROWS, COMPACT_RATIO * base)``
        rows, or ``COMPACT_BYTES`` bytes and at least ``COMPACT_RATIO * base``
        rows (``base`` = rows in the last generation). The byte bound is not
        compared with the generation's file size: those files are zlib
        compressed (~10x smaller than the JSON log), which made compactions
        far more frequent than the row bound intends.
        """
        log_rows = self._log_rows.get(table_name, 0)
        log_bytes = self._log_bytes.get(table_name, 0)
        if log_rows < self.COMPACT_ROWS and log_bytes < self.COMPACT_BYTES:
            return False
        if self._append_layout(table_name) is not None:
            return True     # CS-DELTA: O(log) segment append, always worth it
        base_rows = max(0, self._row_counts.get(table_name, 0) - log_rows)
        if log_rows < self.COMPACT_RATIO * base_rows:
            return False
        return log_rows >= self.COMPACT_ROWS or log_bytes >= self.COMPACT_BYTES

    def _maybe_compact(self, table_name: str) -> None:
        if self._data_dir is None:
            return
        if self._compact_due(table_name):
            try:
                self._commit(table_name)
            except Exception:
                self._bump('compaction_errors')

    def reserve_row_ids(self, table_name: str, n: int = 1) -> List[int]:
        """Reserve ``n`` fresh row ids for a later insert.

        Lets a caller journal the ids BEFORE inserting. With a ``data_dir``,
        reservations are durable via a high-water mark: when a reservation
        passes the current mark, a ``{'hw': ...}`` record (``RID_HW_CHUNK``
        ids ahead) is logged, and replay on reopen advances ``next_rid`` past
        it, so no reserved id is ever reissued. In-memory engines keep the
        reservation in memory only.
        """
        with self._lock(table_name):
            self._require_table(table_name)
            return self._reserve_locked(table_name, n)

    def _reserve_locked(self, table_name: str, n: int) -> List[int]:
        """``reserve_row_ids`` body; caller holds the table lock."""
        start = self._next_rid[table_name]
        end = start + int(n)
        if self._data_dir is not None and end > self._rid_hw.get(table_name, 0):
            # Durably raise the high-water mark in chunks so most
            # reservations cost no I/O; replay advances next_rid past it.
            hw = end + self.RID_HW_CHUNK
            self._log_mutation(table_name, {'hw': hw}, 0)
            self._rid_hw[table_name] = hw
        self._next_rid[table_name] = end
        return list(range(start, end))

    def row_ids_for(self, table_name: str, predicate=None) -> List[int]:
        """Ids of rows matching ``predicate(row_dict)`` (all rows when None), ascending."""
        with self._lock(table_name):
            self._require_table(table_name)
            rids = self._rids[table_name]
            if predicate is None:
                return list(rids)
            return [rid for pos, rid in enumerate(rids)
                    if predicate(self._decode_at(table_name, pos))]

    def read_rows(self, table_name: str, ids: List[int]) -> Dict[int, Dict[str, Any]]:
        """Return ``{id: row}`` for each id that exists (missing ids are omitted)."""
        with self._lock(table_name):
            self._require_table(table_name)
            out: Dict[int, Dict[str, Any]] = {}
            for rid in ids:
                pos = self._rid_pos(table_name, int(rid))
                if pos is not None:
                    out[int(rid)] = self._decode_at(table_name, pos)
            return out

    def delete_by_ids(self, table_name: str, ids: List[int], sync: bool = True) -> int:
        """Delete exactly the rows with these ids. Absent ids are ignored.

        Durable as one delta.log ``{'del': ids}`` record (O(len(ids)) bytes,
        no generation rewrite). ``sync=False`` skips the fsync: the record is
        durable only after ``sync_log`` or the table's next fsynced write, so
        the caller must keep its undo journal entry until then. Idempotent: calling it again, or replaying the
        record twice, changes nothing more. Returns the number removed now.
        """
        ids = [int(r) for r in ids]
        with self._lock(table_name):
            self._require_table(table_name)
            present = [r for r in ids if self._rid_pos(table_name, r) is not None]
            if not present:
                return 0
            self._log_mutation(table_name, {'del': present}, len(present), sync)
            n = self._remove_rids_memory(table_name, present)
            self._maybe_compact(table_name)
            return n

    def undo_insert(self, table_name: str, ids: List[int], sync: bool = True) -> int:
        """Reverse an insert by row id (alias of ``delete_by_ids``)."""
        return self.delete_by_ids(table_name, ids, sync)

    def restore_rows(self, table_name: str, pairs: List[Tuple[int, Dict[str, Any]]],
                     sync: bool = True) -> int:
        """Make each row id hold exactly ``row`` (upsert by id).

        Reverses a delete (id absent -> row re-inserted at its id's sorted
        position) or an update (id present -> overwritten in place). Durable
        as one delta.log ``{'put': [[id, row], ...]}`` record; idempotent, so
        a crash mid-restore is fixed by calling it again. Rows are validated
        like inserts. Returns the number of pairs applied.
        """
        validated: Dict[int, Dict[str, Any]] = {}
        for rid, row in pairs:
            validated[int(rid)] = self._validate_row(table_name, row)
        if not validated:
            return 0
        items = sorted(validated.items())
        with self._lock(table_name):
            self._require_table(table_name)
            loggable = all(type(v) in _LOGGABLE for _, r in items for v in r.values())
            if self._data_dir is None or loggable:
                self._log_mutation(table_name, {'put': [[i, r] for i, r in items]},
                                   len(items), sync)
                n = self._put_rows_memory(table_name, items)
                self._maybe_compact(table_name)
                return n
            saved = (self._snapshot_columns(table_name),
                     self._row_counts[table_name], self._snapshot_rids(table_name))
            n = self._put_rows_memory(table_name, items)
            self._commit_or_restore(table_name, saved)
            return n

    def enable_dictionary_encoding(self, table_name: str, column: str) -> Dict[str, Any]:
        """Enable dictionary encoding for a column.

        If the column already contains data, existing values are re-encoded
        in place. Future inserts will automatically be dictionary-encoded.

        Args:
            table_name: Table name.
            column: Column name to enable dictionary encoding for.

        Returns:
            Dict with encoding results (dictionary size, values encoded).

        Raises:
            ValueError: If the table or column does not exist.
        """
        with self._lock(table_name):
            result = self._enable_dictionary_encoding_locked(table_name, column)
            if self._data_dir is not None:
                self._commit(table_name)
            return result

    def _enable_dictionary_encoding_locked(self, table_name: str, column: str) -> Dict[str, Any]:
        """Body of ``enable_dictionary_encoding`` (caller holds the table lock)."""
        if table_name not in self._schemas:
            raise ValueError(f"Table {table_name} does not exist")

        schema = self._schemas[table_name]
        if column not in schema:
            raise ValueError(f"Column '{column}' does not exist in table '{table_name}'")

        key = (table_name, column)

        # Create encoder if not already present
        if key not in self._dict_encoders:
            self._dict_encoders[key] = DictionaryEncoder()

        encoder = self._dict_encoders[key]

        # Re-encode existing data in place
        existing_data = self._columns[table_name][column]
        if existing_data:
            encoded_values, dictionary = encoder.encode(existing_data)
            self._columns[table_name][column] = encoded_values

        # Mark column as dictionary-encoded
        if table_name not in self._dict_encoded_columns:
            self._dict_encoded_columns[table_name] = set()
        self._dict_encoded_columns[table_name].add(column)
        self._bump('dict_encoding_enabled')

        return {
            'table': table_name,
            'column': column,
            'dictionary_size': encoder.dictionary_size,
            'values_encoded': len(existing_data) if existing_data else 0,
        }

    def disable_dictionary_encoding(self, table_name: str, column: str) -> Dict[str, Any]:
        """Disable dictionary encoding for a column and decode stored values.

        Args:
            table_name: Table name.
            column: Column name to disable dictionary encoding for.

        Returns:
            Dict with decoding results.

        Raises:
            ValueError: If the table does not exist or encoding is not enabled.
        """
        with self._lock(table_name):
            result = self._disable_dictionary_encoding_locked(table_name, column)
            if self._data_dir is not None:
                self._commit(table_name)
            return result

    def _disable_dictionary_encoding_locked(self, table_name: str, column: str) -> Dict[str, Any]:
        """Body of ``disable_dictionary_encoding`` (caller holds the table lock)."""
        if table_name not in self._schemas:
            raise ValueError(f"Table {table_name} does not exist")

        key = (table_name, column)
        if key not in self._dict_encoders:
            raise ValueError(f"Dictionary encoding not enabled for {table_name}.{column}")

        encoder = self._dict_encoders[key]

        # Decode existing data in place
        encoded_data = self._columns[table_name][column]
        if encoded_data:
            decoded_values = encoder.decode(encoded_data)
            self._columns[table_name][column] = decoded_values

        # Clean up
        del self._dict_encoders[key]
        self._dict_encoded_columns[table_name].discard(column)

        return {
            'table': table_name,
            'column': column,
            'values_decoded': len(encoded_data) if encoded_data else 0,
        }

    def get_dictionary_encoding_stats(self, table_name: str, column: str) -> Optional[Dict[str, Any]]:
        """Get dictionary encoding statistics for a column.

        Args:
            table_name: Table name.
            column: Column name.

        Returns:
            Dict with encoding statistics, or None if encoding is not enabled.
        """
        key = (table_name, column)
        encoder = self._dict_encoders.get(key)
        if encoder is None:
            return None
        return encoder.get_stats()

    def scan(self, table_name: str, columns: Optional[List[str]] = None,
             filter_expr: Optional[Dict[str, Any]] = None) -> List[Dict[str, Any]]:
        """Scan table with optional column projection and filtering.

        Args:
            table_name: Table name
            columns: Columns to project (None = all columns)
            filter_expr: Filter expression dict (e.g., {'age': ('>', 30)});
                ``{'col': None}`` matches NULLs, like the row engine.

        Returns:
            List of row dicts

        Raises:
            ValueError: unknown table/column, or an unsupported condition
                (dict operators such as ``{'$gt': 1}`` or ``'$or'`` keys).
        """
        with self._lock(table_name):
            return self._scan_locked(table_name, columns, filter_expr)

    def _scan_locked(self, table_name: str, columns: Optional[List[str]],
                     filter_expr: Optional[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """Body of ``scan``; caller holds the table lock. Streams blocks."""
        if table_name not in self._schemas:
            raise ValueError(f"Table {table_name} does not exist")

        schema = self._schemas[table_name]
        row_count = self._row_counts[table_name]

        # Determine which columns to scan
        if columns is None:
            columns = list(schema.keys())
        conds = self._parse_filter(table_name, filter_expr) if filter_expr else []
        proj = [c for c in columns if c in self._columns[table_name]]
        needed = list(dict.fromkeys(proj + [c for c, _, _ in conds]))

        results: List[Dict[str, Any]] = []
        if not needed:
            results = [{} for _ in range(row_count)]
        else:
            # Equal values in the result share one object (CS-RSS).
            memos = {c: {} for c in proj if self._decoder(table_name, c) is None}
            for _pos, chunks in self._iter_decoded(table_name, needed):
                m = dict(zip(needed, chunks))
                idxs = self._match_chunk(conds, m) if conds else None
                if idxs == []:
                    continue
                pcs = []
                for c in proj:
                    pc = m[c]
                    if c in memos:
                        if idxs is not None:
                            pc = [pc[i] for i in idxs]
                        else:
                            pc = list(pc)
                        _share_values(pc, memos[c])
                    elif idxs is not None:
                        pc = [pc[i] for i in idxs]
                    pcs.append(pc)
                n = len(chunks[0]) if idxs is None else len(idxs)
                if len(proj) == 1:
                    c0 = proj[0]
                    results.extend({c0: v} for v in pcs[0])
                else:
                    results.extend(dict(zip(proj, vals)) for vals in zip(*pcs)) \
                        if proj else results.extend({} for _ in range(n))

        self._bump('scans_performed', 1)
        self._bump('columns_scanned', len(columns))

        return results

    # ------------------------------------------------------------------
    # CS-LAZY streaming read path: aligned chunks, no full-column copies
    # ------------------------------------------------------------------

    def _decoder(self, table_name: str, col: str):
        """``decode_value`` of a dictionary-encoded column, else None."""
        if col in self._dict_encoded_columns.get(table_name, ()):
            return self._dict_encoders.get((table_name, col)).decode_value \
                if (table_name, col) in self._dict_encoders else None
        return None

    def _iter_decoded(self, table_name: str, cols: List[str]):
        """Yield ``(first_row, [decoded chunk per col])`` over aligned chunks.

        Lazy columns are read a block at a time, so memory is bounded by one
        block per column whatever the table size.
        """
        decs = [self._decoder(table_name, c) for c in cols]
        gens = [_col_chunks(self._columns[table_name][c]) for c in cols]
        pos = 0
        for chunks in _zip_chunks(gens):
            out = []
            for ch, dec in zip(chunks, decs):
                if dec is not None:
                    ch = [None if v is None else dec(v) for v in ch]
                out.append(ch)
            yield pos, out
            pos += len(chunks[0])

    _CMP_OPS = {'>': operator.gt, '<': operator.lt, '>=': operator.ge, '<=': operator.le}

    def _select(self, vals: list, idxs: Optional[List[int]], op: Any, value: Any) -> List[int]:
        """Positions (of ``idxs``, or all of ``vals`` when None) matching one condition.

        Same truth table as ``_evaluate_condition`` (fast paths for the
        common operators, the generic call otherwise).
        """
        def pairs():
            return enumerate(vals) if idxs is None else ((i, vals[i]) for i in idxs)
        if op == '==':
            op = '='
        if value is None and op in ('=', '!='):
            if op == '=':
                return [i for i, v in pairs() if v is None]
            return [i for i, v in pairs() if v is not None]
        if op == '=':
            return [i for i, v in pairs() if v is not None and v == value]
        if op == '!=':
            return [i for i, v in pairs() if v is not None and v != value]
        if op == 'in':
            return [i for i, v in pairs() if v is not None and v in value]
        if op == 'not in':
            return [i for i, v in pairs() if v is not None and v not in value]
        f = self._CMP_OPS.get(op) if isinstance(op, str) else None
        if f is not None:
            try:
                return [i for i, v in pairs() if v is not None and f(v, value)]
            except TypeError:
                pass
        ev = self._evaluate_condition
        return [i for i, v in pairs() if ev(v, op, value)]

    def _match_chunk(self, conds: List[Tuple[str, Any, Any]],
                     chunk: Dict[str, list]) -> Optional[List[int]]:
        """AND of ``conds`` over one chunk; None means every row matches."""
        idxs: Optional[List[int]] = None
        for col, op, value in conds:
            idxs = self._select(chunk[col], idxs, op, value)
            if not idxs:
                return []
        return idxs

    def _parse_filter(self, table_name: str, filter_expr: Dict[str, Any]) -> List[Tuple[str, Any, Any]]:
        """Validate a scan/aggregate filter and return ``[(col, op, value)]``.

        Raises:
            ValueError: unknown column, dict operator, or bad (op, value) tuple.
        """
        schema = self._schemas.get(table_name, {})
        conds = []
        for column, condition in filter_expr.items():
            if column not in schema:
                raise ValueError(f"Unknown column: {column}")
            if isinstance(condition, dict):
                raise ValueError(
                    f"Unsupported filter condition for column '{column}': {condition!r}; "
                    f"use (op, value) tuples or a plain value for equality")
            if isinstance(condition, tuple):
                if len(condition) != 2 or condition[0] not in self._FILTER_OPS:
                    raise ValueError(f"Invalid filter condition for column '{column}': {condition!r}")
                conds.append((column, condition[0], condition[1]))
            else:
                conds.append((column, '=', condition))
        return conds

    @staticmethod
    def _agg_chunks(chunks, agg_func: str) -> Any:
        """Aggregate a stream of non-empty value lists, in row order.

        Equal to ``_apply_aggregation`` over the concatenation (``sum`` sees
        the same sequence, so float results match bit for bit). An empty
        stream gives 0 for ``count`` and None otherwise (AUD31-COL-7);
        min/max skip NaN (AUD31-COL-6, ``_minmax_chunks``).
        """
        if agg_func not in _STREAM_AGGS:
            raise ValueError(f"Unknown aggregation function: {agg_func}")
        it = iter(chunks)
        first = next(it, None)
        if first is None:
            return 0 if agg_func == 'count' else None
        allc = itertools.chain((first,), it)
        if agg_func == 'count':
            return sum(len(c) for c in allc)
        if agg_func == 'sum':
            return sum(itertools.chain.from_iterable(allc))
        if agg_func in ('min', 'max'):
            return _minmax_chunks(allc, agg_func)
        if agg_func == 'avg':
            n = [0]

            def counted():
                for c in allc:
                    n[0] += len(c)
                    yield c
            total = sum(itertools.chain.from_iterable(counted()))
            return total / n[0]
        raise ValueError(f"Unknown aggregation function: {agg_func}")

    def _stream_aggregate(self, table_name: str, column: str, agg_func: str,
                          conds: List[Tuple[str, Any, Any]],
                          group_by: Optional[str]) -> Any:
        """Fused filter + aggregate over aligned chunks (bounded memory).

        Grouped ``count``/``min``/``max`` keep one value per group; grouped
        ``sum``/``avg`` keep the matching values per group (exact float sums).
        """
        needed = list(dict.fromkeys([column] + ([group_by] if group_by else [])
                                    + [c for c, _, _ in conds]))
        stream = self._iter_decoded(table_name, needed)
        if group_by is None:
            def values():
                for _pos, chunks in stream:
                    m = dict(zip(needed, chunks))
                    idxs = self._match_chunk(conds, m) if conds else None
                    av = m[column]
                    if idxs is None:
                        vs = [v for v in av if v is not None]
                    else:
                        vs = [v for v in (av[i] for i in idxs) if v is not None]
                    if vs:
                        yield vs
            result = self._agg_chunks(values(), agg_func)
            if result is not None:
                self._bump('aggregations_performed', 1)
            return result
        # Group keys: one NaN key for all NaN values (AUD31-COL-6).
        # Every matching row creates its group; NULL values only skip the
        # accumulation (all-NULL group -> None, count 0; AUD31-TESTS-F1).
        counts: Dict[Any, Any] = {}
        is_count = agg_func == 'count'
        for _pos, chunks in stream:
            m = dict(zip(needed, chunks))
            idxs = self._match_chunk(conds, m) if conds else None
            if idxs == []:
                continue
            av, gv = m[column], m[group_by]
            if is_count:
                # AUD31-PERF-COUNT: C-level Counter per chunk; NULL values
                # still create their group with count 0, NaN keys folded.
                if idxs is None:
                    gsel, asel = gv, av
                else:
                    gsel = [gv[i] for i in idxs]
                    asel = [av[i] for i in idxs]
                c = Counter(gsel)
                if None in asel:
                    for g, a in zip(gsel, asel):
                        if a is None:
                            c[g] -= 1
                # fold NaN here, not via _canon_nan_keys, to keep first-seen
                # group order identical to the per-row path
                for g, n in c.items():
                    if type(g) is float and g != g:
                        g = _NAN_KEY
                    counts[g] = counts.get(g, 0) + n
                continue
            for i in (range(len(av)) if idxs is None else idxs):
                g = gv[i]
                if type(g) is float and g != g:
                    g = _NAN_KEY
                a = av[i]
                if is_count:
                    counts[g] = counts.get(g, 0) + (a is not None)
                else:
                    lst = counts.get(g)
                    if lst is None:
                        lst = counts[g] = []
                    if a is not None:
                        lst.append(a)
        if is_count:
            results = _canon_nan_keys(counts, operator.add)
        else:
            results = {g: (self._apply_aggregation(vals, agg_func) if vals else None)
                       for g, vals in counts.items()}
        self._bump('aggregations_performed', len(results))
        return results

    def aggregate(self, table_name: str, column: str, agg_func: str,
                  filter_expr: Optional[Dict[str, Any]] = None,
                  group_by: Optional[str] = None) -> Any:
        """Perform aggregation on a column.

        Streams the needed columns block by block (CS-LAZY); NULLs (also
        dictionary-encoded NULLs) are skipped.

        Args:
            table_name: Table name
            column: Column to aggregate
            agg_func: Aggregation function ('sum', 'avg', 'min', 'max', 'count')
            filter_expr: Optional filter expression
            group_by: Optional column to group by

        Returns:
            Aggregated value or dict of {group_value: aggregated_value}
        """
        if table_name not in self._schemas:
            raise ValueError(f"Table {table_name} does not exist")
        with self._lock(table_name):
            conds = self._parse_filter(table_name, filter_expr) if filter_expr else []
            self._columns[table_name][column]          # KeyError for unknown columns
            if group_by:
                self._columns[table_name][group_by]
            return self._stream_aggregate(table_name, column, agg_func, conds,
                                          group_by or None)

    def pushdown_aggregate(
        self,
        table_name: str,
        column: str,
        agg_func: str,
        predicate_column: Optional[str] = None,
        predicate_op: Optional[str] = None,
        predicate_value: Any = None,
        group_by: Optional[str] = None,
    ) -> Any:
        """Perform aggregation with predicate pushdown directly on column arrays.

        Unlike the regular ``aggregate`` method which first computes a full set
        of matching row indices and then iterates through the target column,
        this method fuses the predicate evaluation and the aggregation into a
        single pass over the raw column arrays.  No intermediate row
        materialisation takes place -- only the predicate column and the
        target column are touched (plus the optional group-by column).

        Args:
            table_name: Name of the table to aggregate.
            column: The column whose values will be aggregated.
            agg_func: Aggregation function: ``'sum'``, ``'avg'``,
                ``'min'``, ``'max'``, or ``'count'``.
            predicate_column: Column on which the predicate is evaluated.
                If ``None``, no predicate filtering is applied.
            predicate_op: Comparison operator for the predicate:
                ``'='``, ``'!='``, ``'>'``, ``'<'``, ``'>='``, ``'<='``,
                ``'in'``, ``'not in'``.
            predicate_value: The value to compare against.
            group_by: Optional column name for grouped aggregation.

        Returns:
            If *group_by* is ``None``, a single aggregated scalar (or ``None``
            when no rows match).  If *group_by* is specified, a dict mapping
            each distinct group value to its aggregated result.

        Raises:
            ValueError: If the table does not exist or the aggregation
                function is unknown.
        """
        if table_name not in self._schemas:
            raise ValueError(f"Table {table_name} does not exist")

        with self._lock(table_name):
            row_count = self._row_counts[table_name]
            if row_count == 0:
                if group_by:
                    return {}
                return self._agg_chunks((), agg_func)   # count -> 0 (AUD31-COL-7)
            self._columns[table_name][column]          # KeyError for unknown columns
            conds: List[Tuple[str, Any, Any]] = []
            if predicate_column is not None:
                self._columns[table_name][predicate_column]
                conds = [(predicate_column, predicate_op, predicate_value)]
            if group_by is not None:
                self._columns[table_name][group_by]
            # Single fused pass over aligned blocks (CS-LAZY).
            return self._stream_aggregate(table_name, column, agg_func, conds, group_by)

    def _apply_aggregation(self, values: List[Any], agg_func: str) -> Any:
        """Apply aggregation function to values (non-empty, no NULLs)."""
        if agg_func == 'sum':
            return sum(values)
        elif agg_func == 'avg':
            return sum(values) / len(values)
        elif agg_func in ('min', 'max'):
            return _minmax_chunks([values], agg_func)
        elif agg_func == 'count':
            return len(values)
        else:
            raise ValueError(f"Unknown aggregation function: {agg_func}")

    def _apply_filter(self, table_name: str, filter_expr: Dict[str, Any], row_count: int) -> Set[int]:
        """Apply filter expression and return matching row indices.

        Streams the filter columns block by block (CS-LAZY) with the exact
        per-row semantics of ``_evaluate_condition``.

        Filter format: {column: (operator, value)} or {column: value} for equality
        Operators: '=', '!=', '>', '<', '>=', '<=', 'in', 'not in'
        """
        conds = self._parse_filter(table_name, filter_expr)
        result: Set[int] = set()
        if not conds or row_count <= 0:
            return set(range(max(row_count, 0))) if not conds else result
        cols = list(dict.fromkeys(c for c, _, _ in conds))
        for pos, chunks in self._iter_decoded(table_name, cols):
            idxs = self._match_chunk(conds, dict(zip(cols, chunks)))
            if idxs is None:
                result.update(range(pos, pos + len(chunks[0])))
            else:
                result.update(pos + i for i in idxs)
        return result

    def _row_filter(self, table_name: str, filter_expr: Dict[str, Any], row_count: int,
                    dict_encoded: Set[str]) -> Set[int]:
        """Exact per-row filter evaluation."""
        matching_indices = set(range(row_count))

        for column, condition in filter_expr.items():
            column_data = self._columns[table_name][column]

            if isinstance(condition, tuple):
                op, value = condition
            else:
                op, value = '=', condition

            is_encoded = column in dict_encoded
            encoder = self._dict_encoders.get((table_name, column)) if is_encoded else None

            column_matches = set()

            for idx in matching_indices:
                col_value = column_data[idx]

                if is_encoded and col_value is not None and encoder:
                    col_value = encoder.decode_value(col_value)

                if self._evaluate_condition(col_value, op, value):
                    column_matches.add(idx)

            matching_indices &= column_matches

        return matching_indices

    _FILTER_OPS = ('=', '==', '!=', '>', '<', '>=', '<=', 'in', 'not in')

    def _evaluate_condition(self, col_value: Any, op: str, value: Any) -> bool:
        """Evaluate a single filter condition.

        ``= None`` matches NULLs and ``!= None`` matches non-NULLs; any other
        comparison with a NULL is false. Incomparable types do not match.
        """
        if op == '==':
            op = '='
        if value is None and op in ('=', '!='):
            return (col_value is None) == (op == '=')
        if col_value is None:
            return False
        if op not in self._FILTER_OPS:
            raise ValueError(f"Unknown operator: {op}")
        if op in ('>', '<', '>=', '<='):
            try:
                return {'>': operator.gt, '<': operator.lt,
                        '>=': operator.ge, '<=': operator.le}[op](col_value, value)
            except TypeError:
                return False

        ops = {
            '=': operator.eq,
            '!=': operator.ne,
            '>': operator.gt,
            '<': operator.lt,
            '>=': operator.ge,
            '<=': operator.le,
        }

        if op in ops:
            return ops[op](col_value, value)
        elif op == 'in':
            return col_value in value
        elif op == 'not in':
            return col_value not in value
        else:
            raise ValueError(f"Unknown operator: {op}")

    def update(self, table_name: str, predicate, updates: Dict[str, Any]) -> int:
        """Update rows matching a predicate (see ``_update_locked``).

        Raises:
            ValueError: unknown table or column in ``updates``.
            TypeError: an update value does not fit its column type.
        """
        schema = self._schemas.get(table_name)
        if schema is None:
            raise ValueError(f"Table {table_name} does not exist")
        for col in updates:
            if col not in schema:
                raise ValueError(f"Unknown column: {col} (table '{table_name}')")
        updates = {col: self._coerce_value(table_name, col, v, schema[col])
                   for col, v in updates.items()}
        with self._lock(table_name):
            return self._update_locked(table_name, predicate, updates)

    def _update_locked(self, table_name: str, predicate, updates: Dict[str, Any]) -> int:
        """Update rows matching a predicate.

        Args:
            table_name: Table name.
            predicate: Callable that takes a row dict and returns bool.
            updates: Dict of column -> new value to apply.

        Returns:
            Number of rows updated.
        """
        if table_name not in self._schemas:
            raise ValueError(f"Table {table_name} does not exist")

        row_count = self._row_counts[table_name]
        saved = None
        if self._data_dir is not None:
            saved = (self._snapshot_columns(table_name), row_count)
        self._materialize_table(table_name)
        schema = self._schemas[table_name]
        dict_encoded = self._dict_encoded_columns.get(table_name, set())
        count = 0

        for idx in range(row_count):
            # Materialise row for predicate evaluation
            row = {}
            for col in schema:
                raw_val = self._columns[table_name][col][idx]
                if col in dict_encoded and raw_val is not None:
                    encoder = self._dict_encoders[(table_name, col)]
                    row[col] = encoder.decode_value(raw_val)
                else:
                    row[col] = raw_val

            if predicate(row):
                for col, value in updates.items():
                    if col in schema:
                        if col in dict_encoded:
                            encoder = self._dict_encoders[(table_name, col)]
                            self._columns[table_name][col][idx] = encoder.encode_value(value)
                        else:
                            self._columns[table_name][col][idx] = value
                count += 1

        if count > 0 and saved is not None:
            self._commit_or_restore(table_name, saved)

        return count

    def delete_rows(self, table_name: str, predicate) -> int:
        """Delete rows matching a predicate (see ``_delete_rows_locked``)."""
        with self._lock(table_name):
            return self._delete_rows_locked(table_name, predicate)

    def _delete_rows_locked(self, table_name: str, predicate) -> int:
        """Delete rows matching a predicate.

        Args:
            table_name: Table name.
            predicate: Callable that takes a row dict and returns bool.

        Returns:
            Number of rows deleted.
        """
        if table_name not in self._schemas:
            raise ValueError(f"Table {table_name} does not exist")

        self._materialize_table(table_name)
        row_count = self._row_counts[table_name]
        schema = self._schemas[table_name]
        dict_encoded = self._dict_encoded_columns.get(table_name, set())

        indices_to_keep = []
        count = 0

        for idx in range(row_count):
            row = {}
            for col in schema:
                raw_val = self._columns[table_name][col][idx]
                if col in dict_encoded and raw_val is not None:
                    encoder = self._dict_encoders[(table_name, col)]
                    row[col] = encoder.decode_value(raw_val)
                else:
                    row[col] = raw_val

            if predicate(row):
                count += 1
            else:
                indices_to_keep.append(idx)

        if count > 0:
            saved = (dict(self._columns[table_name]), row_count, self._rids[table_name])
            new_cols = dict(self._columns[table_name])
            for col in schema:
                old_data = new_cols[col]
                new_cols[col] = [old_data[i] for i in indices_to_keep]
            self._columns[table_name] = new_cols
            old_rids = self._rids[table_name]
            self._rids[table_name] = [old_rids[i] for i in indices_to_keep]
            self._row_counts[table_name] -= count

            if self._data_dir is not None:
                self._commit_or_restore(table_name, saved)

        return count

    def get_column_stats(self, table_name: str, column: str) -> Dict[str, Any]:
        """Get statistics for a specific column.

        Args:
            table_name: Table name
            column: Column name

        Returns:
            Stats dict with min, max, avg, null_count, etc.
        """
        if table_name not in self._schemas:
            raise ValueError(f"Table {table_name} does not exist")

        raw_column_data = self._columns[table_name][column]

        # Decode dictionary-encoded columns for stats computation
        dict_encoded = self._dict_encoded_columns.get(table_name, set())
        if column in dict_encoded:
            encoder = self._dict_encoders[(table_name, column)]
            column_data = [
                encoder.decode_value(v) if v is not None else None
                for v in raw_column_data
            ]
        else:
            column_data = raw_column_data

        non_null_values = [v for v in column_data if v is not None]

        if not non_null_values:
            return {
                'column': column,
                'count': 0,
                'null_count': len(column_data),
            }

        # Calculate stats based on type
        stats = {
            'column': column,
            'count': len(non_null_values),
            'null_count': len(column_data) - len(non_null_values),
        }

        # Numeric stats
        if isinstance(non_null_values[0], (int, float)):
            stats.update({
                'min': _minmax_chunks([non_null_values], 'min'),   # NaN skipped
                'max': _minmax_chunks([non_null_values], 'max'),
                'avg': sum(non_null_values) / len(non_null_values),
                'sum': sum(non_null_values),
            })

        # Cardinality
        unique_values = set(non_null_values)
        stats['unique_count'] = len(unique_values)
        stats['cardinality_ratio'] = len(unique_values) / len(non_null_values)

        return stats

    def get_stats(self) -> Dict[str, Any]:
        """Get storage engine statistics."""
        total_columns = sum(len(cols) for cols in self._columns.values())
        total_values = sum(
            len(col_data)
            for table_cols in self._columns.values()
            for col_data in table_cols.values()
        )

        result = {}
        with self._stats_lock:
            result.update(self._stats)
        result['load_errors'] = dict(self.load_errors)
        result['tables_count'] = len(self._schemas)
        result['total_columns'] = total_columns
        result['total_values'] = total_values
        result['total_rows'] = sum(self._row_counts.values())
        result['compression_enabled'] = self._compression
        return result

    def list_tables(self) -> List[str]:
        """List all table names."""
        return list(self._schemas.keys())

    def _free_orphan_dir(self, table_name: str) -> None:
        """Make sure no stray directory blocks creating ``table_name``.

        A directory at the table's path (current or legacy spelling) that
        belongs to a loaded table (e.g. a case-insensitive clash), holds a
        manifest/schema.json or any foreign file refuses the create. An empty
        directory, or one with only uncommitted column-store files (a crash
        after ``mkdir``), is an orphan: it is moved to ``~col_orphans/`` and
        never deleted (AUD8-6 r3).

        Raises:
            ValueError: the directory is owned by a table or holds table data.
            OSError: the orphan could not be moved aside.
        """
        path = self._table_dir(table_name)
        if not os.path.lexists(path):
            return
        for other in list(self._dirs.values()) + [
                d for ds in self._extra_dirs.values() for d in ds]:
            try:
                if os.path.samefile(path, other):
                    raise ValueError(
                        f"Storage for table {table_name!r} already exists on disk")
            except OSError:
                continue
        if os.path.islink(path) or not os.path.isdir(path):
            raise ValueError(
                f"Storage for table {table_name!r} already exists on disk")
        # Only an empty directory, or one holding nothing but uncommitted
        # column-store files (no manifest/schema.json), is an orphan.
        inner = os.listdir(path)
        if any(n in (_MANIFEST, 'schema.json') or not (
                n == _DELTA_LOG or n.endswith(('.colb', '.dict', '.tmp')))
                for n in inner):
            raise ValueError(
                f"Storage for table {table_name!r} already exists on disk")
        dest = self._quarantine_dir(path)
        _log.warning("column store: orphan directory %s for table %r moved to "
                     "%s (nothing deleted)", path, table_name, dest)

    def _quarantine_dir(self, path: str) -> str:
        """Move ``path`` to ``<data_dir>/~col_orphans/<base>.q<ns>``; never delete."""
        qroot = os.path.join(self._data_dir, ORPHAN_DIR)
        os.makedirs(qroot, exist_ok=True)
        base = os.path.basename(path)
        dest = os.path.join(qroot, f"{base}.q{time.time_ns()}")
        while os.path.exists(dest):
            dest = os.path.join(qroot, f"{base}.q{time.time_ns()}")
        os.replace(path, dest)
        if self._sync:
            _dio.fsync_dir(qroot)
            _dio.fsync_dir(self._data_dir)
        return dest

    def alter_rename_column(self, table_name: str, old: str, new: str) -> None:
        """RENAME COLUMN (campaign_db_column_alter S1): metadata only.

        Under the table lock: rekey every in-memory per-column map (column
        order kept), then one ``_commit`` that folds delta.log (whose records
        name the old column) and writes the manifest with the new schema. The
        manifest replace is the point of no return: a crash before it leaves
        the old manifest + old log (old schema, all rows); after it the new
        schema, with ``applied_seq`` covering the log. The new key points at
        the old segment basenames; only the un-folded tail is written.
        ``_commit`` returns normally once the manifest is live, so any raise
        means the old generation is current and memory is restored.
        """
        if not isinstance(new, str) or not new:
            raise ValueError(f"Invalid column name {new!r}")
        with self._lock(table_name):
            self._require_table(table_name)
            if table_name in self._poisoned:
                raise RuntimeError(f"Table {table_name!r} is read-only: "
                                   f"{self._poisoned[table_name]}")
            schema = self._schemas[table_name]
            if old not in schema:
                raise KeyError(f"Column '{old}' not in table '{table_name}'")
            if new in schema:
                raise ValueError(f"Column '{new}' already exists in table '{table_name}'")
            if self._data_dir is not None:
                safe_join(self._table_dir(table_name), new, '.g0.colb')  # name check
            ren = lambda d: {(new if k == old else k): v for k, v in d.items()}  # noqa: E731
            cols = self._columns[table_name]
            dsets = (set(self._dict_encoded_columns.get(table_name, set())),
                     set(self._delta_encoded_columns.get(table_name, set())))
            meta = self._col_meta.get(table_name)
            rle = getattr(self, '_rle_metadata', {}).get(table_name)

            def move(a: str, b: str) -> None:
                for store in (self._dict_encoders, self._delta_data):
                    if (table_name, a) in store:
                        store[(table_name, b)] = store.pop((table_name, a))
                if isinstance(rle, dict) and a in rle:
                    rle[b] = rle.pop(a)
            self._schemas[table_name] = ren(schema)
            self._columns[table_name] = ren(cols)
            self._dict_encoded_columns[table_name] = {new if c == old else c for c in dsets[0]}
            self._delta_encoded_columns[table_name] = {new if c == old else c for c in dsets[1]}
            if meta is not None:
                self._col_meta[table_name] = ren(meta)
            move(old, new)
            try:
                self._commit(table_name)
            except BaseException:
                self._schemas[table_name] = schema
                self._columns[table_name] = cols
                self._dict_encoded_columns[table_name], self._delta_encoded_columns[table_name] = dsets
                if meta is not None:
                    self._col_meta[table_name] = meta
                move(new, old)
                raise

    def alter_drop_column(self, table_name: str, column: str) -> None:
        """DROP COLUMN (campaign_db_column_alter c4): metadata only.

        Same shape as :meth:`alter_rename_column`: under the table lock drop the
        column from every in-memory per-column map, then one ``_commit`` that folds
        delta.log (whose records still carry the column; ``_commit`` writes only
        schema columns) and writes the manifest without it. The manifest replace is
        the point of no return; the column's files become unreferenced and are
        unlinked (now or by ``_unlink_unreferenced`` on reopen). Any raise means the
        old generation is current and memory is restored.
        """
        with self._lock(table_name):
            self._require_table(table_name)
            if table_name in self._poisoned:
                raise RuntimeError(f"Table {table_name!r} is read-only: "
                                   f"{self._poisoned[table_name]}")
            schema = self._schemas[table_name]
            if column not in schema:
                raise KeyError(f"Column '{column}' not in table '{table_name}'")
            if len(schema) == 1:
                raise ValueError(f"Cannot drop the only column of table '{table_name}'")
            rm = lambda d: {k: v for k, v in d.items() if k != column}  # noqa: E731
            cols = self._columns[table_name]
            dsets = (set(self._dict_encoded_columns.get(table_name, set())),
                     set(self._delta_encoded_columns.get(table_name, set())))
            meta = self._col_meta.get(table_name)
            rle = getattr(self, '_rle_metadata', {}).get(table_name)
            saved = {}
            for i, store in enumerate((self._dict_encoders, self._delta_data)):
                if (table_name, column) in store:
                    saved[i] = store.pop((table_name, column))
            saved_rle = rle.pop(column) if isinstance(rle, dict) and column in rle else None
            self._schemas[table_name] = rm(schema)
            self._columns[table_name] = rm(cols)
            self._dict_encoded_columns[table_name] = dsets[0] - {column}
            self._delta_encoded_columns[table_name] = dsets[1] - {column}
            if meta is not None:
                self._col_meta[table_name] = rm(meta)
            try:
                self._commit(table_name)
            except BaseException:
                self._schemas[table_name] = schema
                self._columns[table_name] = cols
                self._dict_encoded_columns[table_name], self._delta_encoded_columns[table_name] = dsets
                if meta is not None:
                    self._col_meta[table_name] = meta
                for i, store in enumerate((self._dict_encoders, self._delta_data)):
                    if i in saved:
                        store[(table_name, column)] = saved[i]
                if saved_rle is not None:
                    rle[column] = saved_rle
                raise

    def get_schema(self, table_name: str) -> Optional[Dict[str, type]]:
        """Get table schema."""
        return self._schemas.get(table_name)

    def drop_table(self, table_name: str) -> bool:
        """Drop a table (see ``_drop_table_locked``)."""
        with self._claim_lock, self._lock(table_name):
            return self._drop_table_locked(table_name)

    def _drop_table_locked(self, table_name: str) -> bool:
        """Drop a table.

        Args:
            table_name: Table name

        Returns:
            True if dropped, False if not found
        """
        if table_name not in self._schemas:
            return False

        tdir = self._table_dir(table_name) if self._data_dir is not None else None
        # Drops all in-memory state and closes the cached delta.log handle
        self._forget_table(table_name)
        self._dirs.pop(table_name, None)
        extra = self._extra_dirs.pop(table_name, [])

        # Remove the table's actual directory (legacy raw-name or encoded).
        # Losing duplicate claimants found at load were never loaded, so they
        # may hold the only copy of some data: quarantine them in
        # ``~col_orphans/``, never delete (AUD8-6 r4).
        # Quarantine duplicates FIRST (each move is fsynced by
        # _quarantine_dir), then remove the canonical dir: a crash between
        # the steps leaves the table intact instead of resurrecting a stale
        # duplicate as the sole claimant (AUD8-6 r5).
        for d in extra:
            if os.path.lexists(d) and not (tdir is not None and
                                           os.path.abspath(d) == os.path.abspath(tdir)):
                dest = self._quarantine_dir(d)
                _log.warning("column store: duplicate directory %s of dropped "
                             "table %r moved to %s (nothing deleted)",
                             d, table_name, dest)
        if tdir is not None and os.path.isdir(tdir) and not os.path.islink(tdir):
            # DDL-CRASH-3: park the directory under ~col_orphans/dropping/ in
            # one atomic, dir-fsynced rename, then delete it. A crash leaves
            # the table intact or gone, never half-deleted; _load_tables
            # finishes deleting parked directories.
            park = os.path.join(self._data_dir, ORPHAN_DIR, _DROPPING)
            os.makedirs(park, exist_ok=True)
            dest = os.path.join(park, f"{os.path.basename(tdir)}.{time.time_ns()}")
            os.replace(tdir, dest)
            if self._sync:
                _dio.fsync_dir(park)
                _dio.fsync_dir(self._data_dir)
            shutil.rmtree(dest, ignore_errors=True)
            for d in (park, os.path.dirname(park)):  # leave no empty dirs
                try:
                    os.rmdir(d)
                except OSError:
                    break

        return True

    def rle_compress_column(self, table_name: str, column_name: str) -> Dict[str, Any]:
        """Apply RLE compression to a column (best for sorted/low-cardinality data).

        Args:
            table_name: Name of the table.
            column_name: Name of the column to compress.

        Returns:
            Dict with compression statistics including original count,
            number of runs, and compression ratio.

        Raises:
            KeyError: If the table or column does not exist.
        """
        if table_name not in self._schemas:
            raise KeyError(f"Table '{table_name}' does not exist")
        if column_name not in self._columns[table_name]:
            raise KeyError(f"Column '{column_name}' not found")
        values = self._columns[table_name][column_name]
        encoded = RLEEncoder.encode(values)
        original_len = len(values)
        compressed_runs = len(encoded)
        ratio = original_len / compressed_runs if compressed_runs else 0
        # Store metadata about RLE (keep original for now; real impl would store encoded)
        if not hasattr(self, '_rle_metadata'):
            self._rle_metadata: Dict[str, Dict[str, Any]] = {}
        if table_name not in self._rle_metadata:
            self._rle_metadata[table_name] = {}
        self._rle_metadata[table_name][column_name] = {
            'original_count': original_len,
            'run_count': compressed_runs,
            'compression_ratio': round(ratio, 2),
            'encoded': encoded,
        }
        return {
            'column': column_name,
            'original_values': original_len,
            'runs': compressed_runs,
            'compression_ratio': round(ratio, 2),
        }

    def get_columnar_batch(self, table_name: str, columns: list = None,
                           offset: int = 0, limit: int = None) -> 'ColumnarBatch':
        """Return rows ``[offset, offset + limit)`` as a ColumnarBatch.

        Values are decoded (dictionary-encoded columns give their values,
        not codes). Lazy columns are read only over the requested range,
        so memory is bounded by the batch size (AUD31-COL-8); with no
        ``limit`` the batch is the whole table.

        Args:
            table_name: Name of the table.
            columns: List of column names to include (None = all columns).
            offset: Starting row offset.
            limit: Maximum number of rows to include.

        Returns:
            A ColumnarBatch containing the requested data.

        Raises:
            KeyError: If the table does not exist.
        """
        if table_name not in self._schemas:
            raise KeyError(f"Table '{table_name}' does not exist")
        col_names = columns or list(self._schemas[table_name].keys())
        row_count = self._row_counts[table_name]
        offset = max(0, min(offset, row_count))
        end = min(offset + limit, row_count) if limit else row_count
        cols = {}
        for c in col_names:
            if c in self._columns[table_name]:
                vals = self._columns[table_name][c][offset:end]
                dec = self._decoder(table_name, c)
                if dec is not None:
                    vals = [None if v is None else dec(v) for v in vals]
                cols[c] = list(vals)
        return ColumnarBatch(cols, max(0, end - offset))

    def scan_late_materialize(self, table_name: str,
                              filter_column: str, filter_fn,
                              project_columns: list = None) -> list:
        """Scan with late materialization: filter first, then project.

        Streams the table block by block (AUD31-COL-8): ``filter_fn`` gets
        each decoded non-NULL value of ``filter_column`` (NULLs never pass,
        dictionary-encoded columns pass values, not codes); only passing
        rows of the projected columns are built. Memory is one block per
        needed column plus the result.

        Args:
            table_name: Name of the table.
            filter_column: Column name to apply the filter on.
            filter_fn: Callable that takes a column value and returns bool.
            project_columns: List of column names to include in results
                (None = all columns).

        Returns:
            List of row dicts containing only the projected columns
            for rows that passed the filter, in row order.

        Raises:
            KeyError: If the table or filter column does not exist.
        """
        if table_name not in self._schemas:
            raise KeyError(f"Table '{table_name}' does not exist")
        if filter_column not in self._columns[table_name]:
            raise KeyError(f"Column '{filter_column}' not found")
        tcols = self._columns[table_name]
        proj = [c for c in (project_columns or list(self._schemas[table_name].keys()))
                if c in tcols]
        needed = list(dict.fromkeys([filter_column] + proj))
        fi = needed.index(filter_column)
        pi = [needed.index(c) for c in proj]
        rows: list = []
        for _pos, chunks in self._iter_decoded(table_name, needed):
            fch = chunks[fi]
            for i, v in enumerate(fch):
                if v is not None and filter_fn(v):
                    rows.append({c: chunks[j][i] for c, j in zip(proj, pi)})
        return rows

    def vectorized_aggregate(self, table_name: str, column: str,
                             func: str, filter_column: str = None,
                             filter_fn=None) -> Any:
        """Aggregate a column in one streaming pass (``aggregate`` rules).

        NULLs are skipped, dictionary-encoded columns aggregate values,
        ``count`` of nothing is 0, min/max skip NaN (AUD31-COL-6/7/8).
        ``filter_fn`` sees decoded non-NULL ``filter_column`` values.

        Args:
            table_name: Name of the table.
            column: Column name to aggregate.
            func: Aggregation function ('sum', 'avg', 'min', 'max', 'count').
            filter_column: Optional column name to filter on.
            filter_fn: Optional callable for filtering (takes value, returns bool).

        Returns:
            The aggregated value; None (0 for ``count``) if no value matches.

        Raises:
            KeyError: unknown table or column.
            ValueError: unknown aggregate function.
        """
        if table_name not in self._schemas:
            raise KeyError(f"Table '{table_name}' does not exist")
        tcols = self._columns[table_name]
        if column not in tcols:
            raise KeyError(f"Column '{column}' not found")
        if func not in _STREAM_AGGS:
            raise ValueError(f"Unknown aggregate function: {func}")
        if not (filter_column and filter_fn):
            return self._stream_aggregate(table_name, column, func, [], None)
        if filter_column not in tcols:
            raise KeyError(f"Column '{filter_column}' not found")
        needed = list(dict.fromkeys([column, filter_column]))
        ai, fi = needed.index(column), needed.index(filter_column)

        def values():
            for _pos, chunks in self._iter_decoded(table_name, needed):
                av, fv = chunks[ai], chunks[fi]
                vs = [a for a, f in zip(av, fv)
                      if a is not None and f is not None and filter_fn(f)]
                if vs:
                    yield vs
        return self._agg_chunks(values(), func)

    # ------------------------------------------------------------------
    # Vectorized scan
    # ------------------------------------------------------------------

    def vectorized_scan(self, table_name: str,
                        columns: Optional[List[str]] = None,
                        filter_column: str = None, op: str = None,
                        value: Any = None) -> 'ColumnarBatch':
        """Scan with one ``(op, value)`` filter into a ``ColumnarBatch``.

        Runs ``scan`` (AUD31-COL-8): NULLs never match a comparison
        (``= None`` matches NULLs, ``!= None`` non-NULLs, as in ``scan``),
        str and dictionary-encoded columns compare decoded values, lazy
        columns stream block by block. The filter applies when
        ``filter_column`` and ``op`` are given.

        Args:
            table_name: Table to scan.
            columns: Columns to project (None = all).
            filter_column: Column to filter on (optional).
            op: Comparison operator (``'>'``, ``'<'``, ``'='``, etc.).
            value: Scalar comparison value.

        Returns:
            A ``ColumnarBatch`` with matching rows.

        Raises:
            ValueError: unknown table or column, or bad operator.
        """
        if table_name not in self._schemas:
            raise ValueError(f"Table '{table_name}' does not exist")
        proj = list(columns) if columns else list(self._schemas[table_name].keys())
        flt = {filter_column: (op, value)} if (filter_column and op is not None) else None
        rows = self._scan_locked(table_name, proj, flt)
        proj = [c for c in proj if c in self._columns[table_name]]
        cols = {c: [r[c] for r in rows] for c in proj}
        return ColumnarBatch(cols, len(rows))

    # ------------------------------------------------------------------
    # Block-level statistics (requires binary format)
    # ------------------------------------------------------------------

    def get_block_stats(self, table_name: str,
                        column_name: str) -> Optional[dict]:
        """Return per-block metadata for a column on disk.

        Only available when using binary format (``_use_binary_format``
        is True and the ``.colb`` file exists).

        Returns:
            Dict with ``header`` and ``blocks`` list, or None if
            binary file not found.
        """
        if self._data_dir is None:
            return None
        with self._lock(table_name):
            if table_name not in self._schemas or column_name not in self._schemas[table_name]:
                return None
            first = next(iter(self._columns[table_name].values()), None)
            multi = isinstance(first, _LazyColumn) and len(first.segs) > 1
            if self._log_rows.get(table_name, 0) or self._gen.get(table_name, 0) == 0 or multi \
                    or (isinstance(first, _LazyColumn) and first.tail):
                # fold delta.log and every segment into one column file
                self._commit(table_name, full=True)
            colb_path = safe_join(self._table_dir(table_name), column_name,
                                  f'.g{self._gen[table_name]}.colb')
            if not os.path.isfile(colb_path):
                return None
            return self._block_reader.read_metadata(colb_path)

    # ------------------------------------------------------------------
    # Delta encoding (Priority 10b)
    # ------------------------------------------------------------------

    def enable_delta_encoding(self, table_name: str, column: str) -> Dict[str, Any]:
        """Compute delta-encoding statistics for a numeric column.

        AUD31-COL-12: this is non-persistent side data. The live column is
        never replaced and the on-disk format is unchanged; a delta snapshot
        ``(base, deltas)`` of the column at call time is kept in memory for
        ``get_delta_encoding_stats``. It goes stale on later writes and is
        gone after reopen (``get_delta_encoding_stats`` then returns None).
        Not reachable from ``DatabaseEngine``.

        Args:
            table_name: Table name.
            column: Column to enable delta encoding on.

        Returns:
            Dict with encoding statistics.
        """
        if table_name not in self._schemas:
            raise ValueError(f"Table {table_name} does not exist")
        if column not in self._schemas[table_name]:
            raise ValueError(f"Column '{column}' not in table '{table_name}'")

        values = self._columns[table_name][column]
        base, deltas = DeltaEncoder.encode(values)
        ratio = DeltaEncoder.compression_ratio(values)

        if table_name not in self._delta_encoded_columns:
            self._delta_encoded_columns[table_name] = set()
        self._delta_encoded_columns[table_name].add(column)
        self._delta_data[(table_name, column)] = (base, deltas)

        return {
            'table': table_name,
            'column': column,
            'base_value': base,
            'delta_count': len(deltas),
            'compression_ratio': round(ratio, 2),
        }

    def disable_delta_encoding(self, table_name: str, column: str) -> Dict[str, Any]:
        """Disable delta encoding and restore original values.

        Args:
            table_name: Table name.
            column: Column name.

        Returns:
            Dict with decoding statistics.
        """
        key = (table_name, column)
        if key not in self._delta_data:
            raise ValueError(f"Delta encoding not enabled for {table_name}.{column}")

        base, deltas = self._delta_data[key]
        # The live column is authoritative (it was never replaced; rows may
        # have been inserted/deleted/restored since enable). The delta
        # snapshot is a stale side copy: drop it, never write it back.
        values = self._columns[table_name][column]

        del self._delta_data[key]
        self._delta_encoded_columns[table_name].discard(column)

        return {
            'table': table_name,
            'column': column,
            'values_restored': len(values),
        }

    def get_delta_encoding_stats(self, table_name: str, column: str) -> Optional[Dict[str, Any]]:
        """Get delta encoding statistics for a column."""
        key = (table_name, column)
        if key not in self._delta_data:
            return None
        base, deltas = self._delta_data[key]
        non_none = [d for d in deltas if d is not None]
        return {
            'base_value': base,
            'delta_count': len(deltas),
            'avg_delta': sum(abs(d) for d in non_none) / len(non_none) if non_none else 0,
            'max_delta': max(abs(d) for d in non_none) if non_none else 0,
        }

    # ------------------------------------------------------------------
    # Hash aggregation on raw columns (Priority 12b)
    # ------------------------------------------------------------------

    def hash_aggregate(
        self,
        table_name: str,
        group_by_columns: List[str],
        aggregations: List[Dict[str, str]],
        filter_expr: Optional[Dict[str, Any]] = None,
    ) -> List[Dict[str, Any]]:
        """Columnar GROUP BY with hash aggregation.

        Uses dict-based hash aggregation directly on raw column arrays
        instead of materializing full rows first. Supports multi-column
        group-by and multiple aggregation functions.

        Args:
            table_name: Table to aggregate.
            group_by_columns: Columns to group by.
            aggregations: List of {'function': str, 'column': str, 'alias': str}.
            filter_expr: Optional filter expression.

        Returns:
            List of result row dicts.
        """
        if table_name not in self._schemas:
            raise ValueError(f"Table {table_name} does not exist")

        row_count = self._row_counts[table_name]
        if row_count == 0:
            return []

        # Apply filter to get matching indices
        if filter_expr:
            matching = self._apply_filter(table_name, filter_expr, row_count)
        else:
            matching = range(row_count)

        dict_encoded = self._dict_encoded_columns.get(table_name, set())

        # COL-LAZY-HANG r2: walk all needed columns in aligned windows of
        # ``_CHUNK_ROWS`` rows (``iter_chunks`` for lazy columns, slices for
        # lists) so peak memory is bounded by the window, not the column.
        idx_iter = iter(matching if isinstance(matching, range) else sorted(matching))
        group_specs = []
        for gc in group_by_columns:
            encoder = self._dict_encoders.get((table_name, gc)) if gc in dict_encoded else None
            group_specs.append((gc, encoder, gc in dict_encoded))
        agg_specs = []
        for agg in aggregations:
            col = agg['column']
            encoder = self._dict_encoders.get((table_name, col)) if col in dict_encoded else None
            agg_specs.append((col, encoder, col in dict_encoded))
        names = list(dict.fromkeys([g[0] for g in group_specs] + [a_[0] for a_ in agg_specs]))
        win = _CHUNK_ROWS
        tcols = self._columns[table_name]
        wins = [_aligned_windows(tcols[nm], win, row_count) for nm in names]
        pos = {nm: i for i, nm in enumerate(names)}
        g_pos = [pos[g[0]] for g in group_specs]
        a_pos = [pos[a_[0]] for a_ in agg_specs]

        # Streaming accumulators [n, state] per group (O(groups) memory)
        # with the same results as ``_apply_aggregation`` on the value list.
        funcs = [agg['function'].lower() for agg in aggregations]
        groups: Dict[tuple, List[List]] = {}
        nxt = next(idx_iter, None)
        base = 0
        while nxt is not None and base < row_count:
            try:
                cur = [next(w) for w in wins]
            except StopIteration:
                break
            end = base + len(cur[0])
            while nxt is not None and nxt < end:
                off = nxt - base
                if off < 0:
                    raise IndexError(f"row index {nxt} out of range for {table_name!r}")
                gk_parts = []
                for (_, encoder, is_enc), p_ in zip(group_specs, g_pos):
                    val = cur[p_][off]
                    if is_enc and encoder and val is not None:
                        val = encoder.decode_value(val)
                    if type(val) is float and val != val:
                        val = _NAN_KEY           # one NaN group (AUD31-COL-6)
                    gk_parts.append(val)
                group_key = tuple(gk_parts)
                accs = groups.get(group_key)
                if accs is None:
                    accs = groups[group_key] = [
                        [0, None] if f in _STREAM_AGGS else [0, []] for f in funcs]
                for ai, ((_, encoder, is_enc), p_) in enumerate(zip(agg_specs, a_pos)):
                    val = cur[p_][off]
                    if is_enc and encoder and val is not None:
                        val = encoder.decode_value(val)
                    if val is not None:
                        _agg_step(accs[ai], funcs[ai], val)
                nxt = next(idx_iter, None)
            base = end
        if nxt is not None:
            # The filter only yields ids in [0, row_count); an id past the
            # columns would have raised IndexError on ``col_data[idx]``.
            raise IndexError(f"row index {nxt} out of range for {table_name!r}")

        # Compute final aggregations
        results = []
        for group_key, agg_lists in groups.items():
            row = {}
            for i, gc in enumerate(group_by_columns):
                row[gc] = group_key[i]
            for ai, agg in enumerate(aggregations):
                func = agg['function'].lower()
                alias = agg.get('alias', f"{func}_{agg['column']}")
                cnt, state = agg_lists[ai]
                if not cnt:
                    row[alias] = 0 if func == 'count' else None
                elif func not in _STREAM_AGGS:
                    row[alias] = self._apply_aggregation(state, func)
                elif func == 'count':
                    row[alias] = cnt
                elif func == 'avg':
                    row[alias] = _sum_result(state) / cnt
                elif func == 'sum':
                    row[alias] = _sum_result(state)
                else:
                    row[alias] = state
            results.append(row)

        self._bump('aggregations_performed', len(results))
        return results

    # ------------------------------------------------------------------
    # Auto-detect encoding opportunities
    # ------------------------------------------------------------------

    def auto_encode(self, table_name: str,
                    dict_threshold: float = 0.5,
                    delta_threshold: float = 2.0) -> Dict[str, str]:
        """Detect and apply an encoding per column.

        For each column with non-NULL values, in order:
        - dictionary encoding (persistent) when distinct/non-NULL values
          <= ``dict_threshold``;
        - else, for an all-numeric column, the delta side snapshot of
          ``enable_delta_encoding`` (non-persistent, AUD31-COL-12) when
          ``DeltaEncoder.compression_ratio`` >= ``delta_threshold``;
        - else ``'none'``. An empty or all-NULL column is ``'none'``.
        On a small table with mostly distinct values (e.g. 3 rows, 3
        distinct values) every column is ``'none'``: that is expected, not
        a failure. Not reachable from ``DatabaseEngine``.

        Args:
            table_name: Table name.
            dict_threshold: Max cardinality ratio for dictionary encoding.
            delta_threshold: Min compression ratio for delta encoding.

        Returns:
            Dict mapping column name -> encoding applied ('dict', 'delta', 'none').
        """
        if table_name not in self._schemas:
            raise ValueError(f"Table {table_name} does not exist")

        results = {}
        for col in self._schemas[table_name]:
            values = self._columns[table_name][col]
            if not values:
                results[col] = 'none'
                continue

            non_null = [v for v in values if v is not None]
            if not non_null:
                results[col] = 'none'
                continue

            # Check cardinality for dictionary encoding
            cardinality = len(set(non_null)) / len(non_null) if non_null else 1.0
            if cardinality <= dict_threshold:
                if col not in self._dict_encoded_columns.get(table_name, set()):
                    self.enable_dictionary_encoding(table_name, col)
                results[col] = 'dict'
                continue

            # Check for delta encoding on numeric sorted columns
            if all(isinstance(v, (int, float)) for v in non_null):
                ratio = DeltaEncoder.compression_ratio(non_null)
                if ratio >= delta_threshold:
                    self.enable_delta_encoding(table_name, col)
                    results[col] = 'delta'
                    continue

            results[col] = 'none'
        return results


_STREAM_AGGS = frozenset(('count', 'sum', 'avg', 'min', 'max'))


# Streaming replica of CPython 3.12 ``builtin_sum`` (start=0) so SUM/AVG
# give exactly ``sum(values)``: an exact C-long int phase (exact int or
# bool), then, if that phase ends in an exact float, a float total with a
# Neumaier compensation term (ints that fit a C long are added plainly,
# without compensation), then a generic ``result + item`` phase. The
# compensation is folded in on leaving the float phase when it is finite.
_SUM_INT, _SUM_FLOAT, _SUM_GEN = 0, 1, 2
_LONG_MIN, _LONG_MAX = -(1 << 63), (1 << 63) - 1


def _sum_step(st: list, x: Any) -> None:
    """Add ``x`` to a ``[mode, a, b]`` sum state (see ``_SUM_INT``)."""
    mode = st[0]
    if mode == _SUM_INT:
        tx = type(x)
        if tx is int or tx is bool:
            r = st[1] + x
            if _LONG_MIN <= x <= _LONG_MAX and _LONG_MIN <= r <= _LONG_MAX:
                st[1] = r
                return
        r = st[1] + x
        if type(r) is float:
            st[0], st[1], st[2] = _SUM_FLOAT, r, 0.0
        else:
            st[0], st[1] = _SUM_GEN, r
        return
    if mode == _SUM_FLOAT:
        tx = type(x)
        f = st[1]
        if tx is float:
            t = f + x
            if abs(f) >= abs(x):
                st[2] += (f - t) + x
            else:
                st[2] += (x - t) + f
            st[1] = t
            return
        if isinstance(x, int) and _LONG_MIN <= x <= _LONG_MAX:
            st[1] = f + float(int(x))
            return
        st[0], st[1] = _SUM_GEN, _sum_result(st) + x
        return
    st[1] = st[1] + x


def _sum_result(st: list) -> Any:
    """Return the value ``sum()`` would return for this state."""
    if st[0] == _SUM_FLOAT:
        f, c = st[1], st[2]
        if c and math.isfinite(c):
            f += c
        return f
    return st[1]


def _agg_step(acc: list, func: str, val: Any) -> None:
    """Fold ``val`` into a ``[n, state]`` accumulator (see ``hash_aggregate``)."""
    n = acc[0]
    acc[0] = n + 1
    if func == 'count':
        return
    if func not in _STREAM_AGGS:
        acc[1].append(val)
    elif func in ('sum', 'avg'):
        if n == 0:
            acc[1] = [_SUM_INT, 0, 0.0]
        _sum_step(acc[1], val)
    elif type(val) is float and val != val:
        # min/max skip NaN; an all-NaN group keeps NaN (AUD31-COL-6).
        if n == 0:
            acc[1] = _NAN_KEY
    elif n == 0 or acc[1] is _NAN_KEY:
        acc[1] = val
    elif func == 'min':
        if val < acc[1]:
            acc[1] = val
    elif val > acc[1]:
        acc[1] = val


def _aligned_windows(cd: Any, size: int, n: int):
    """Yield ``cd`` as consecutive lists of exactly ``size`` rows (last shorter).

    Lazy columns are read through ``iter_chunks`` and re-cut, so every
    column of a table yields windows with the same boundaries.
    """
    if not isinstance(cd, _LazyColumn):
        for i in range(0, min(len(cd), n), size):
            yield cd[i:min(i + size, n)]
        return
    buf: list = []
    left = n
    for ch in cd.iter_chunks():
        if left <= 0:
            break
        if len(ch) > left:
            ch = ch[:left]
        left -= len(ch)
        buf.extend(ch)
        while len(buf) >= size:
            yield buf[:size]
            buf = buf[size:]
    if buf:
        yield buf


class _TableLock:
    """Re-entrant per-table lock with writer preference (COL-LAZY-HANG r2).

    ``with lock:`` takes it as a writer: the waiting-writer counter is
    raised before blocking on the inner RLock and lowered once it is held.
    ``with lock.read():`` takes it as a reader: a reader that does not
    already own the lock waits on a Condition while a writer is waiting,
    so a looping reader cannot starve ``insert_batch``. A thread that
    already owns the lock (nested reader or reader under a writer) re-enters
    directly. The uncontended paths make no syscalls beyond the RLock.
    """

    __slots__ = ('_rl', '_cond', '_waiting', '_reader')

    def __init__(self) -> None:
        self._rl = threading.RLock()
        self._cond = threading.Condition(threading.Lock())
        self._waiting = 0
        self._reader = _TableReadCtx(self)

    def acquire(self) -> bool:
        """Acquire as a writer."""
        rl = self._rl
        if rl.acquire(blocking=False):  # free, or re-entry by the owner
            return True
        with self._cond:
            self._waiting += 1
        try:
            rl.acquire()
        finally:
            with self._cond:
                self._waiting -= 1
                if self._waiting == 0:
                    self._cond.notify_all()
        return True

    def acquire_read(self) -> bool:
        """Acquire as a reader (yields to waiting writers)."""
        rl = self._rl
        if self._waiting and not rl._is_owned():
            with self._cond:
                while self._waiting:
                    self._cond.wait()
        rl.acquire()
        return True

    def release(self) -> None:
        """Release one level (reader or writer)."""
        self._rl.release()

    def read(self) -> "_TableReadCtx":
        """Context manager for a reader acquisition."""
        return self._reader

    def __enter__(self) -> "_TableLock":
        self.acquire()
        return self

    def __exit__(self, *exc: Any) -> None:
        self._rl.release()


class _TableReadCtx:
    """Reusable ``with`` adapter for ``_TableLock.acquire_read``."""

    __slots__ = ('_lk',)

    def __init__(self, lk: _TableLock) -> None:
        self._lk = lk

    def __enter__(self) -> _TableLock:
        self._lk.acquire_read()
        return self._lk

    def __exit__(self, *exc: Any) -> None:
        self._lk._rl.release()


def _table_locked(fn):
    """Run a ``ColumnStoreEngine`` reader under the table read lock (CS-LAZY-F1)."""
    import functools

    @functools.wraps(fn)
    def wrapper(self, table_name, *a, **kw):
        with self._lock(table_name).read():
            return fn(self, table_name, *a, **kw)
    return wrapper


# Readers that touch ``_columns`` and did not take the table lock: without
# it a concurrent merge commit could unlink a segment mid-read.
for _name in ('get_column_stats', 'vectorized_scan', 'get_columnar_batch',
              'scan_late_materialize', 'vectorized_aggregate', 'rle_compress_column',
              'hash_aggregate', 'auto_encode', 'enable_delta_encoding',
              'disable_delta_encoding', 'get_delta_encoding_stats',
              'get_dictionary_encoding_stats'):
    setattr(ColumnStoreEngine, _name, _table_locked(getattr(ColumnStoreEngine, _name)))
del _name
