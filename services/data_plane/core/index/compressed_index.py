# Compressed Index Support
# Provides zlib compression for serialized index data, prefix/delta
# encoding for B-tree string keys, and bitmap indexes for
# low-cardinality columns.

import json
import struct
import zlib
import threading
from typing import Any, Dict, List, Optional, Set, Tuple


class CompressedIndex:
    """Compress and decompress serialized index data using zlib.

    Supports two complementary compression strategies:

    1. **Bulk compression** -- serializes an entire index structure to
       JSON, compresses with zlib, and stores the resulting bytes.
    2. **Prefix compression** -- for B-tree indexes whose keys are
       strings, stores only the delta between consecutive sorted keys.

    Thread-safe: all public methods are guarded by an internal lock.

    Args:
        compression_level: zlib compression level (0-9, default 6).
    """

    def __init__(self, compression_level: int = 6):
        if not 0 <= compression_level <= 9:
            raise ValueError("compression_level must be between 0 and 9")
        self._compression_level = compression_level
        self._lock = threading.Lock()

        # Statistics
        self._total_compressed: int = 0
        self._total_uncompressed: int = 0
        self._compress_calls: int = 0
        self._decompress_calls: int = 0

    # ------------------------------------------------------------------
    # Bulk compression
    # ------------------------------------------------------------------

    def compress_index(self, index_data: Any) -> bytes:
        """Serialize and compress arbitrary index data.

        The data is first encoded to JSON bytes, then compressed with
        zlib.  A 4-byte header stores the original (uncompressed) size
        so that decompression can pre-allocate the buffer.

        Args:
            index_data: Any JSON-serializable index structure (dict, list,
                        etc.).

        Returns:
            Compressed bytes with a 4-byte length header.
        """
        raw = json.dumps(index_data, separators=(',', ':')).encode('utf-8')
        raw_size = len(raw)

        with self._lock:
            compressed = zlib.compress(raw, self._compression_level)
            result = struct.pack('<I', raw_size) + compressed

            self._total_uncompressed += raw_size
            self._total_compressed += len(result)
            self._compress_calls += 1

        return result

    def decompress_index(self, compressed: bytes) -> Any:
        """Decompress data produced by :meth:`compress_index`.

        Args:
            compressed: Bytes previously returned by ``compress_index``.

        Returns:
            The original index data structure.

        Raises:
            ValueError: If the data is corrupt or too short.
        """
        if len(compressed) < 4:
            raise ValueError("Compressed data too short (missing size header)")

        raw_size = struct.unpack('<I', compressed[:4])[0]

        with self._lock:
            raw = zlib.decompress(compressed[4:])
            self._decompress_calls += 1

        if len(raw) != raw_size:
            raise ValueError(
                f"Decompressed size mismatch: expected {raw_size}, "
                f"got {len(raw)}"
            )

        return json.loads(raw.decode('utf-8'))

    # ------------------------------------------------------------------
    # Prefix / delta compression for sorted string keys
    # ------------------------------------------------------------------

    def prefix_compress_keys(self, keys: List[str]) -> bytes:
        """Apply prefix (delta) compression to a sorted list of string keys.

        For each consecutive pair of keys the shared prefix length and
        the remaining suffix are stored, producing a compact
        representation when keys share long common prefixes.

        Binary format per entry::

            [2B prefix_len][2B suffix_len][suffix bytes]

        The first key is stored in full (prefix_len = 0).

        Args:
            keys: Sorted list of string keys.

        Returns:
            Compressed bytes.
        """
        if not keys:
            return b''

        parts: List[bytes] = []
        prev = ''

        for key in keys:
            # Compute shared prefix length
            shared = 0
            limit = min(len(prev), len(key))
            while shared < limit and prev[shared] == key[shared]:
                shared += 1

            suffix = key[shared:]
            suffix_bytes = suffix.encode('utf-8')

            parts.append(struct.pack('<HH', shared, len(suffix_bytes)))
            parts.append(suffix_bytes)
            prev = key

        return b''.join(parts)

    def prefix_decompress_keys(self, data: bytes) -> List[str]:
        """Decompress keys produced by :meth:`prefix_compress_keys`.

        Args:
            data: Compressed key bytes.

        Returns:
            List of original string keys in order.
        """
        if not data:
            return []

        keys: List[str] = []
        offset = 0
        prev = ''

        while offset < len(data):
            if offset + 4 > len(data):
                break
            prefix_len, suffix_len = struct.unpack_from('<HH', data, offset)
            offset += 4

            if offset + suffix_len > len(data):
                break

            suffix = data[offset:offset + suffix_len].decode('utf-8')
            offset += suffix_len

            key = prev[:prefix_len] + suffix
            keys.append(key)
            prev = key

        return keys

    # ------------------------------------------------------------------
    # Statistics
    # ------------------------------------------------------------------

    def get_stats(self) -> Dict[str, Any]:
        """Return compression statistics.

        Returns:
            Dictionary with keys: compression_ratio, memory_saved_bytes,
            total_compressed_bytes, total_uncompressed_bytes,
            compress_calls, decompress_calls.
        """
        with self._lock:
            ratio = (
                self._total_compressed / self._total_uncompressed
                if self._total_uncompressed > 0
                else 0.0
            )
            saved = self._total_uncompressed - self._total_compressed
            return {
                'compression_ratio': round(ratio, 4),
                'memory_saved_bytes': max(saved, 0),
                'total_compressed_bytes': self._total_compressed,
                'total_uncompressed_bytes': self._total_uncompressed,
                'compress_calls': self._compress_calls,
                'decompress_calls': self._decompress_calls,
            }


class BitmapIndex:
    """Bitmap index for low-cardinality columns.

    Each distinct value in the indexed column is assigned a bit-vector
    (Python ``int`` used as an arbitrary-precision bitmap) where bit *i*
    is set if row *i* contains that value.

    Ideal for boolean flags, enum/status columns, or any column with a
    small number of distinct values.

    Thread-safe: all public methods are guarded by an internal lock.

    Args:
        column_name: The name of the column this index covers.
    """

    def __init__(self, column_name: str):
        self._column_name = column_name
        self._bitmaps: Dict[Any, int] = {}  # value -> bitmap (int)
        self._row_count: int = 0
        self._lock = threading.RLock()

    @property
    def column_name(self) -> str:
        """The indexed column name."""
        return self._column_name

    # ------------------------------------------------------------------
    # Mutation
    # ------------------------------------------------------------------

    def add_row(self, value: Any) -> int:
        """Register a new row with the given column value.

        Args:
            value: The column value for the new row.

        Returns:
            The zero-based row id assigned to this row.
        """
        with self._lock:
            row_id = self._row_count
            self._row_count += 1

            if value not in self._bitmaps:
                self._bitmaps[value] = 0
            self._bitmaps[value] |= (1 << row_id)

            return row_id

    def bulk_load(self, values: List[Any]) -> None:
        """Load many rows at once (more efficient than repeated add_row).

        Args:
            values: Column values in row order.
        """
        with self._lock:
            for value in values:
                row_id = self._row_count
                self._row_count += 1

                if value not in self._bitmaps:
                    self._bitmaps[value] = 0
                self._bitmaps[value] |= (1 << row_id)

    def remove_row(self, row_id: int, value: Any) -> None:
        """Clear a row from the bitmap.

        Args:
            row_id: The row to remove.
            value: The column value for that row.
        """
        with self._lock:
            if value in self._bitmaps:
                self._bitmaps[value] &= ~(1 << row_id)
                if self._bitmaps[value] == 0:
                    del self._bitmaps[value]

    # ------------------------------------------------------------------
    # Querying
    # ------------------------------------------------------------------

    def find(self, value: Any) -> List[int]:
        """Return row ids where the column equals *value*.

        Args:
            value: The value to search for.

        Returns:
            Sorted list of matching row ids.
        """
        with self._lock:
            bitmap = self._bitmaps.get(value, 0)
            return self._bitmap_to_rows(bitmap)

    def find_any(self, values: List[Any]) -> List[int]:
        """Return row ids where the column matches any of *values* (OR).

        Args:
            values: Values to match against.

        Returns:
            Sorted list of matching row ids.
        """
        with self._lock:
            combined = 0
            for v in values:
                combined |= self._bitmaps.get(v, 0)
            return self._bitmap_to_rows(combined)

    def find_all(self, values: List[Any]) -> List[int]:
        """Return row ids present in ALL given value bitmaps (AND).

        This is useful when combining bitmap indexes on multiple columns.

        Args:
            values: Values whose bitmaps should be intersected.

        Returns:
            Sorted list of matching row ids.
        """
        with self._lock:
            if not values:
                return []
            result = self._bitmaps.get(values[0], 0)
            for v in values[1:]:
                result &= self._bitmaps.get(v, 0)
            return self._bitmap_to_rows(result)

    def find_not(self, value: Any) -> List[int]:
        """Return row ids where the column does NOT equal *value*.

        Args:
            value: The value to exclude.

        Returns:
            Sorted list of matching row ids.
        """
        with self._lock:
            all_bits = (1 << self._row_count) - 1
            exclude = self._bitmaps.get(value, 0)
            return self._bitmap_to_rows(all_bits & ~exclude)

    # ------------------------------------------------------------------
    # Distinct values and cardinality
    # ------------------------------------------------------------------

    def distinct_values(self) -> List[Any]:
        """Return all distinct values in the index.

        Returns:
            List of distinct column values.
        """
        with self._lock:
            return list(self._bitmaps.keys())

    def cardinality(self) -> int:
        """Return the number of distinct values.

        Returns:
            Number of distinct values currently indexed.
        """
        with self._lock:
            return len(self._bitmaps)

    def count(self, value: Any) -> int:
        """Return the number of rows matching *value*.

        Args:
            value: The value to count.

        Returns:
            Number of matching rows.
        """
        with self._lock:
            bitmap = self._bitmaps.get(value, 0)
            return bin(bitmap).count('1')

    # ------------------------------------------------------------------
    # Statistics
    # ------------------------------------------------------------------

    def get_stats(self) -> Dict[str, Any]:
        """Return bitmap index statistics.

        Returns:
            Dictionary with keys: column, row_count, cardinality,
            memory_bytes_estimate, values.
        """
        with self._lock:
            # Estimate memory: each bitmap is a Python int; roughly
            # (row_count / 8) bytes per bitmap.
            bytes_per_bitmap = max(1, (self._row_count + 7) // 8)
            memory_estimate = len(self._bitmaps) * bytes_per_bitmap

            return {
                'column': self._column_name,
                'row_count': self._row_count,
                'cardinality': len(self._bitmaps),
                'memory_bytes_estimate': memory_estimate,
                'values': list(self._bitmaps.keys()),
            }

    # ------------------------------------------------------------------
    # Internal
    # ------------------------------------------------------------------

    @staticmethod
    def _bitmap_to_rows(bitmap: int) -> List[int]:
        """Convert a bitmap integer to a sorted list of set-bit positions.

        Args:
            bitmap: Integer whose set bits represent row ids.

        Returns:
            Sorted list of row ids.
        """
        rows: List[int] = []
        n = bitmap
        pos = 0
        while n:
            if n & 1:
                rows.append(pos)
            n >>= 1
            pos += 1
        return rows
