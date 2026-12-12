# In-process Index Service implementation
# Thread-safe version with RLock

import bisect
import datetime as _dt
import decimal as _decimal
import sys
import time
import threading
from typing import Any, Callable, Dict, List, Optional
## defaultdict removed for AOT compatibility
from services.data_plane.core.index.interface import IndexService


# Type ranks for the total B-tree key order (AUD8-I-1): NULL first, then
# numbers (bool included), then str, then bytes, then every other type by name.
_RANK_NULL = 0
_RANK_NUM = 2
_RANK_STR = 3
_RANK_BYTES = 4
_RANK_TUPLE = 5
_RANK_OTHER = 6

# Types whose values order among themselves; other types fall back to repr.
_SELF_ORDERED = (_dt.datetime, _dt.date, _dt.time, _dt.timedelta)


def _tag_key(value: Any) -> tuple:
    """Return a total, type-tagged sort key for an index key value.

    NULL (None) sorts first, then numbers (bool/int/float/Decimal compare by
    value, so True == 1 as with == and hash; NaN after every number),
    then str, then bytes, then tuples (composite keys, element by element
    with the same tagging), then every other type grouped by type name.
    Never raises for mixed types.
    """
    if value is None:
        return (_RANK_NULL,)
    if isinstance(value, (bool, int, float, _decimal.Decimal)):
        # bool shares the numeric tag so True matches 1, like == and hash
        try:
            if value != value:  # NaN
                return (_RANK_NUM, 1, 0)
        except Exception:
            return (_RANK_NUM, 1, 0)
        return (_RANK_NUM, 0, value)
    if isinstance(value, str):
        return (_RANK_STR, value)
    if isinstance(value, (bytes, bytearray)):
        return (_RANK_BYTES, bytes(value))
    if isinstance(value, tuple):
        return (_RANK_TUPLE, tuple(_tag_key(v) for v in value))
    tname = type(value).__module__ + '.' + type(value).__qualname__
    if isinstance(value, _dt.datetime):
        # naive and aware datetimes do not compare; split them
        return (_RANK_OTHER, tname, 0 if value.tzinfo is None else 1, value)
    if isinstance(value, _SELF_ORDERED):
        return (_RANK_OTHER, tname, 0, value)
    return (_RANK_OTHER, tname, 0, repr(value))


def _is_nan(value: Any) -> bool:
    """True for a NaN scalar (never equal to itself)."""
    try:
        return isinstance(value, (float, _decimal.Decimal)) and value != value
    except Exception:
        return True


def _is_hashable(value: Any) -> bool:
    """True when value can be a dict key."""
    try:
        hash(value)
        return True
    except TypeError:
        return False


def _btree_sort_key(entry) -> tuple:
    """Sort key for a B-tree entry ``(key_value, record)``: the tagged key."""
    return _tag_key(entry[0])


class InProcessIndexService(IndexService):
    """
    Thread-safe in-process implementation with hash, B-tree, and bitmap indexes.

    Bitmap indexes use Python ints as bit arrays, ideal for low-cardinality columns.
    Uses RLock to protect index operations.
    """

    def __init__(self):
        self._indexes = {}  # table -> {index_name -> index_metadata}
        self._hash_indexes = {}  # (table, index_name) -> {key_value -> [records]}
        self._btree_indexes = {}  # (table, index_name) -> sorted list of (key, record)
        self._bitmap_indexes = {}  # (table, index_name) -> {'values': {value -> bitset}, 'row_ids': [record], 'next_id': 0}
        self._lock = threading.RLock()  # Global lock for all index operations

    def create_index(self, table: str, index_name: str, keys: List[str],
                     index_type: str = 'hash') -> None:
        """Create a new index."""
        with self._lock:
            if table not in self._indexes:
                self._indexes[table] = {}

            if index_name in self._indexes[table]:
                raise ValueError(f"Index already exists: {index_name} on {table}")

            if index_type not in ('hash', 'btree', 'composite', 'bitmap'):
                raise ValueError(f"Unknown index type: {index_type}")

            # Store index metadata
            self._indexes[table][index_name] = {
                'name': index_name,
                'keys': keys,
                'type': index_type,
                'entry_count': 0,
            }

            # Initialize index structure
            index_key = (table, index_name)
            if index_type == 'hash':
                self._hash_indexes[index_key] = {}
            elif index_type in ('btree', 'composite'):
                self._btree_indexes[index_key] = []
            elif index_type == 'bitmap':
                self._bitmap_indexes[index_key] = {
                    'values': {},    # value -> bitset (Python int used as bit array)
                    'row_ids': [],   # position -> record (or None if deleted)
                    'next_id': 0,    # auto-incrementing position counter
                }

    def drop_index(self, table: str, index_name: str) -> None:
        """Drop an index."""
        with self._lock:
            if table not in self._indexes or index_name not in self._indexes[table]:
                raise KeyError(f"Index not found: {index_name} on {table}")

            index_metadata = self._indexes[table][index_name]
            index_type = index_metadata['type']
            index_key = (table, index_name)

            # Remove index data
            if index_type == 'hash':
                self._hash_indexes.pop(index_key, None)
            elif index_type == 'bitmap':
                self._bitmap_indexes.pop(index_key, None)
            else:
                self._btree_indexes.pop(index_key, None)

            # Remove metadata
            del self._indexes[table][index_name]

    def insert(self, table: str, record: Dict[str, Any]) -> None:
        """Update all indexes after record insertion.

        Two-phase: every index key is validated (hashable, tagged, insert
        position found) before any index is mutated, so a failure leaves
        no partial or phantom entry in any index.
        """
        with self._lock:
            self._insert_unlocked(table, record)

    def delete(self, table: str, record: Dict[str, Any]) -> None:
        """Update all indexes after record deletion.

        Two-phase like insert: every key is extracted and validated (and
        btree equal-key bounds found) before any index is mutated.
        """
        with self._lock:
            if table not in self._indexes:
                return

            plan = []
            for index_name, metadata in self._indexes[table].items():
                index_type = metadata['type']
                index_key = (table, index_name)
                key_value = self._extract_key(metadata['keys'], record)
                bounds = None
                if index_type in ('hash', 'bitmap'):
                    hash(key_value)  # raises TypeError before any mutation
                elif index_type in ('btree', 'composite'):
                    bounds = self._btree_bounds(self._btree_indexes[index_key],
                                                _tag_key(key_value))
                plan.append((metadata, index_type, index_key, key_value, bounds))

            for metadata, index_type, index_key, key_value, bounds in plan:
                if index_type == 'hash':
                    hidx = self._hash_indexes[index_key]
                    remaining = [r for r in hidx.get(key_value, []) if r != record]
                    if remaining:
                        hidx[key_value] = remaining
                    else:
                        hidx.pop(key_value, None)
                elif index_type == 'bitmap':
                    bitmap_data = self._bitmap_indexes[index_key]
                    for row_id, stored_record in enumerate(bitmap_data['row_ids']):
                        if stored_record is not None and stored_record == record:
                            if key_value in bitmap_data['values']:
                                bitmap_data['values'][key_value] &= ~(1 << row_id)
                                if bitmap_data['values'][key_value] == 0:
                                    del bitmap_data['values'][key_value]
                            # keep the slot (as None) to preserve bit positions
                            bitmap_data['row_ids'][row_id] = None
                            break
                elif index_type in ('btree', 'composite'):
                    entries = self._btree_indexes[index_key]
                    lo, hi = bounds
                    keep = [e for e in entries[lo:hi] if e[1] != record]
                    if len(keep) != hi - lo:
                        entries[lo:hi] = keep
                metadata['entry_count'] -= 1

    def find(self, table: str, index_name: str, key_value: Any) -> List[Dict[str, Any]]:
        """Find records using an index."""
        with self._lock:
            if table not in self._indexes or index_name not in self._indexes[table]:
                raise KeyError(f"Index not found: {index_name} on {table}")

            metadata = self._indexes[table][index_name]
            index_type = metadata['type']
            index_key = (table, index_name)

            # An index must never change a result: match == semantics.
            # NaN equals nothing; an unhashable key matches nothing.
            if _is_nan(key_value):
                return []
            if index_type in ('hash', 'bitmap') and not _is_hashable(key_value):
                return []
            if index_type == 'hash':
                return list(self._hash_indexes[index_key].get(key_value, []))
            elif index_type == 'bitmap':
                bitmap_data = self._bitmap_indexes[index_key]
                bitset = bitmap_data['values'].get(key_value, 0)
                return self._records_from_bitset(bitmap_data, bitset)
            elif index_type in ('btree', 'composite'):
                # find(None) returns the NULL entries; keys compare by tagged order
                entries = self._btree_indexes[index_key]
                lo, hi = self._btree_bounds(entries, _tag_key(key_value))
                return [record for _k, record in entries[lo:hi]]
            else:
                return []

    def find_range(self, table: str, index_name: str, start_key: Any,
                   end_key: Any, inclusive: bool = True) -> List[Dict[str, Any]]:
        """Find records in a key range (B-tree only).

        Args:
            table: Table name
            index_name: Index name
            start_key: Range start
            end_key: Range end
            inclusive: Include start and end keys

        Returns:
            List of matching records
        """
        with self._lock:
            if table not in self._indexes or index_name not in self._indexes[table]:
                raise KeyError(f"Index not found: {index_name} on {table}")

            metadata = self._indexes[table][index_name]
            index_type = metadata['type']

            if index_type == 'hash':
                raise ValueError("Range queries not supported on hash indexes")

            index_key = (table, index_name)
            entries = self._btree_indexes[index_key]
            # NULL keys never fall in a range (SQL semantics). A None bound
            # means that side is unbounded. Bounds of another type select by
            # the total tagged order.
            lo = bisect.bisect_right(entries, (_RANK_NULL,), key=_btree_sort_key)
            hi = len(entries)
            if start_key is not None:
                st = _tag_key(start_key)
                if inclusive:
                    lo = max(lo, bisect.bisect_left(entries, st, key=_btree_sort_key))
                else:
                    lo = max(lo, bisect.bisect_right(entries, st, key=_btree_sort_key))
            if end_key is not None:
                et = _tag_key(end_key)
                if inclusive:
                    hi = bisect.bisect_right(entries, et, key=_btree_sort_key)
                else:
                    hi = bisect.bisect_left(entries, et, key=_btree_sort_key)
            if hi <= lo:
                return []
            return [record for _k, record in entries[lo:hi]]

    def list_indexes(self, table: str) -> List[Dict[str, Any]]:
        """List all indexes for a table."""
        with self._lock:
            if table not in self._indexes:
                return []

            return [dict(idx) for idx in self._indexes[table].values()]

    def rebuild_index(self, table: str, index_name: str, records: List[Dict[str, Any]]) -> None:
        """Rebuild an index from scratch.

        Args:
            table: Table name
            index_name: Index name
            records: All records in the table
        """
        with self._lock:
            if table not in self._indexes or index_name not in self._indexes[table]:
                raise KeyError(f"Index not found: {index_name} on {table}")

            metadata = self._indexes[table][index_name]
            index_type = metadata['type']
            index_key = (table, index_name)

            # Build the replacement first; swap only once it fully succeeded
            shadow = self._build_shadow_index(index_type, list(metadata['keys']),
                                              records, len(records), None)
            if index_type == 'hash':
                self._hash_indexes[index_key] = shadow
            elif index_type == 'bitmap':
                self._bitmap_indexes[index_key] = shadow
            else:
                self._btree_indexes[index_key] = shadow
            metadata['entry_count'] = len(records)

    def get_stats(self, table: str, index_name: str) -> Dict[str, Any]:
        """Get index statistics.

        Args:
            table: Table name
            index_name: Index name

        Returns:
            Statistics dictionary
        """
        with self._lock:
            if table not in self._indexes or index_name not in self._indexes[table]:
                raise KeyError(f"Index not found: {index_name} on {table}")

            metadata = self._indexes[table][index_name]
            index_key = (table, index_name)
            index_type = metadata['type']

            stats = {
                'name': index_name,
                'type': index_type,
                'keys': list(metadata['keys']),
                'entry_count': metadata['entry_count'],
            }

            if index_type == 'hash':
                unique_keys = len(self._hash_indexes[index_key])
                stats['unique_keys'] = unique_keys
                if unique_keys > 0:
                    avg_chain_length = metadata['entry_count'] / unique_keys
                    stats['avg_chain_length'] = avg_chain_length
            elif index_type == 'bitmap':
                bitmap_data = self._bitmap_indexes[index_key]
                unique_values = len(bitmap_data['values'])
                total_bits_set = sum(
                    bin(bitset).count('1') for bitset in bitmap_data['values'].values()
                )
                stats['unique_values'] = unique_values
                stats['total_bits_set'] = total_bits_set
                stats['cardinality'] = unique_values
            elif index_type in ('btree', 'composite'):
                stats['sorted_entries'] = len(self._btree_indexes[index_key])

            return stats

    def _insert_unlocked(self, table: str, record: Dict[str, Any]) -> None:
        """Internal insert without lock - for use within locked sections.

        Phase 1 computes and validates every index's key and insert position
        without touching state; phase 2 applies them. Positions stay valid
        because each index owns a distinct structure.
        """
        plan = self._plan_insert(table, record)
        self._apply_insert_plan(plan, record)

    def validate_insert(self, table: str, record: Dict[str, Any]) -> None:
        """Raise exactly as ``insert`` would for ``record``, without mutating any index.

        Lets a caller check index keys (hashable, taggable) before it writes storage.
        """
        with self._lock:
            self._plan_insert(table, record)

    def _plan_insert(self, table: str, record: Dict[str, Any]) -> list:
        """Phase 1 of insert: compute and validate every key and position (no mutation)."""
        if table not in self._indexes:
            return []

        plan = []
        for index_name, metadata in self._indexes[table].items():
            index_type = metadata['type']
            index_key = (table, index_name)
            key_value = self._extract_key(metadata['keys'], record)
            if index_type in ('hash', 'bitmap'):
                hash(key_value)  # raises TypeError before any mutation
                plan.append((metadata, index_type, index_key, key_value, None))
            elif index_type in ('btree', 'composite'):
                pos = bisect.bisect_right(self._btree_indexes[index_key],
                                          _tag_key(key_value), key=_btree_sort_key)
                plan.append((metadata, index_type, index_key, key_value, pos))
            else:
                plan.append((metadata, index_type, index_key, key_value, None))
        return plan

    def _apply_insert_plan(self, plan: list, record: Dict[str, Any]) -> None:
        """Phase 2 of insert: apply a plan from ``_plan_insert``."""
        for metadata, index_type, index_key, key_value, pos in plan:
            if index_type == 'hash':
                self._hash_indexes[index_key].setdefault(key_value, []).append(record)
            elif index_type == 'bitmap':
                bitmap_data = self._bitmap_indexes[index_key]
                row_id = bitmap_data['next_id']
                bitmap_data['next_id'] += 1
                bitmap_data['row_ids'].append(record)
                bitmap_data['values'][key_value] = (
                    bitmap_data['values'].get(key_value, 0) | (1 << row_id))
            elif index_type in ('btree', 'composite'):
                self._btree_indexes[index_key].insert(pos, (key_value, record))
            metadata['entry_count'] += 1

    def _btree_bounds(self, entries: list, tagged: tuple) -> tuple:
        """Return ``(lo, hi)`` slice bounds of entries whose tagged key equals ``tagged``."""
        lo = bisect.bisect_left(entries, tagged, key=_btree_sort_key)
        hi = bisect.bisect_right(entries, tagged, lo=lo, key=_btree_sort_key)
        return lo, hi

    def _records_from_bitset(self, bitmap_data: Dict[str, Any], bitset: int) -> List[Dict[str, Any]]:
        """Extract records from a bitset by iterating set bits.

        Args:
            bitmap_data: The bitmap index data structure
            bitset: Integer bitset where bit N = 1 means row N matches

        Returns:
            List of matching records (excluding deleted/None slots)
        """
        results = []
        row_ids = bitmap_data['row_ids']
        temp = bitset
        while temp:
            # Find lowest set bit position
            bit_pos = (temp & -temp).bit_length() - 1
            if bit_pos < len(row_ids) and row_ids[bit_pos] is not None:
                results.append(row_ids[bit_pos])
            # Clear lowest set bit
            temp &= temp - 1
        return results

    def _validate_bitmap_index(self, table: str, index_name: str) -> Dict[str, Any]:
        """Validate that a bitmap index exists and return its data.

        Args:
            table: Table name
            index_name: Index name

        Returns:
            The bitmap index data structure

        Raises:
            KeyError: If the index does not exist
            ValueError: If the index is not a bitmap type
        """
        if table not in self._indexes or index_name not in self._indexes[table]:
            raise KeyError(f"Index not found: {index_name} on {table}")

        metadata = self._indexes[table][index_name]
        if metadata['type'] != 'bitmap':
            raise ValueError(f"Index '{index_name}' is not a bitmap index (type: {metadata['type']})")

        index_key = (table, index_name)
        return self._bitmap_indexes[index_key]

    def bitmap_and(self, table: str, index_name: str, values: List[Any]) -> List[Dict[str, Any]]:
        """AND multiple value bitsets together for multi-predicate queries.

        Args:
            table: Table name
            index_name: Bitmap index name
            values: List of values whose bitsets will be ANDed

        Returns:
            List of records where ALL values match
        """
        with self._lock:
            bitmap_data = self._validate_bitmap_index(table, index_name)

            if not values:
                return []

            # Start with the first value's bitset
            result_bitset = bitmap_data['values'].get(values[0], 0)

            # AND with each subsequent value's bitset
            for value in values[1:]:
                result_bitset &= bitmap_data['values'].get(value, 0)
                if result_bitset == 0:
                    return []  # Short-circuit: no matches possible

            return self._records_from_bitset(bitmap_data, result_bitset)

    def bitmap_or(self, table: str, index_name: str, values: List[Any]) -> List[Dict[str, Any]]:
        """OR multiple value bitsets together for OR queries.

        Args:
            table: Table name
            index_name: Bitmap index name
            values: List of values whose bitsets will be ORed

        Returns:
            List of records where ANY value matches
        """
        with self._lock:
            bitmap_data = self._validate_bitmap_index(table, index_name)

            if not values:
                return []

            # OR all value bitsets together
            result_bitset = 0
            for value in values:
                result_bitset |= bitmap_data['values'].get(value, 0)

            return self._records_from_bitset(bitmap_data, result_bitset)

    def bitmap_count(self, table: str, index_name: str, value: Any) -> int:
        """Return the popcount of a bitmap value's bitset.

        Counts matching rows without materializing records.

        Args:
            table: Table name
            index_name: Bitmap index name
            value: The value to count occurrences of

        Returns:
            Number of matching rows
        """
        with self._lock:
            bitmap_data = self._validate_bitmap_index(table, index_name)
            bitset = bitmap_data['values'].get(value, 0)
            return bin(bitset).count('1')

    def compress_index(self, table: str, index_name: str) -> Dict[str, Any]:
        """Compress an index to reduce memory usage.

        For hash indexes: deduplicate record references and remove empty buckets.
        For btree indexes: sort, deduplicate entries, and compact the list.
        For bitmap indexes: compact row_ids by removing None slots and
            rebuilding bitsets; report run-length encoding stats.

        Args:
            table: Table name
            index_name: Index name

        Returns:
            Compression statistics with original_size, compressed_size, and ratio.
        """
        with self._lock:
            if table not in self._indexes or index_name not in self._indexes[table]:
                raise KeyError(f"Index not found: {index_name} on {table}")

            metadata = self._indexes[table][index_name]
            index_type = metadata['type']
            index_key = (table, index_name)

            if index_type == 'hash':
                return self._compress_hash_index(index_key, metadata)
            elif index_type in ('btree', 'composite'):
                return self._compress_btree_index(index_key, metadata)
            elif index_type == 'bitmap':
                return self._compress_bitmap_index(index_key, metadata)
            else:
                raise ValueError(f"Unknown index type: {index_type}")

    def _compress_hash_index(self, index_key: tuple, metadata: Dict[str, Any]) -> Dict[str, Any]:
        """Compress a hash index by deduplicating references and removing empty buckets.

        Args:
            index_key: (table, index_name) tuple
            metadata: Index metadata dict

        Returns:
            Compression statistics
        """
        hash_data = self._hash_indexes[index_key]

        # Measure original size: total number of record references across all buckets
        original_entries = 0
        for bucket_records in hash_data.values():
            original_entries += len(bucket_records)

        # Remove empty buckets
        empty_keys = [k for k, v in hash_data.items() if not v]
        for k in empty_keys:
            del hash_data[k]

        # Deduplicate within each bucket (by identity via dict representation)
        compressed_entries = 0
        for key_value in list(hash_data.keys()):
            records = hash_data[key_value]
            # Deduplicate: keep unique records (preserving order)
            seen = []
            deduped = []
            for rec in records:
                rec_key = id(rec)
                if rec_key not in seen:
                    seen.append(rec_key)
                    deduped.append(rec)
            hash_data[key_value] = deduped
            compressed_entries += len(deduped)

        # Estimate sizes using sys.getsizeof for the data structures
        original_size = max(original_entries, 1)
        compressed_size = max(compressed_entries, 1)

        ratio = compressed_size / original_size if original_size > 0 else 1.0

        # Update entry count
        metadata['entry_count'] = compressed_entries

        return {
            'original_size': original_entries,
            'compressed_size': compressed_entries,
            'ratio': ratio,
            'empty_buckets_removed': len(empty_keys),
            'index_type': 'hash',
        }

    def _compress_btree_index(self, index_key: tuple, metadata: Dict[str, Any]) -> Dict[str, Any]:
        """Compress a btree index by sorting and deduplicating entries.

        Args:
            index_key: (table, index_name) tuple
            metadata: Index metadata dict

        Returns:
            Compression statistics
        """
        btree_data = self._btree_indexes[index_key]
        original_size = len(btree_data)

        # Deduplicate: remove entries that have the same key and same record (by identity)
        seen = set()
        compacted = []
        for key_value, record in btree_data:
            entry_id = (key_value, id(record))
            if entry_id not in seen:
                seen.add(entry_id)
                compacted.append((key_value, record))

        # Re-sort compacted entries
        compacted.sort(key=_btree_sort_key)

        self._btree_indexes[index_key] = compacted
        compressed_size = len(compacted)

        metadata['entry_count'] = compressed_size

        ratio = compressed_size / original_size if original_size > 0 else 1.0

        return {
            'original_size': original_size,
            'compressed_size': compressed_size,
            'ratio': ratio,
            'duplicates_removed': original_size - compressed_size,
            'index_type': 'btree',
        }

    def _compress_bitmap_index(self, index_key: tuple, metadata: Dict[str, Any]) -> Dict[str, Any]:
        """Compress a bitmap index by compacting row_ids and rebuilding bitsets.

        Removes None (deleted) slots from row_ids and reassigns bit positions.
        Also reports run-length encoding statistics on the bitsets.

        Args:
            index_key: (table, index_name) tuple
            metadata: Index metadata dict

        Returns:
            Compression statistics
        """
        bitmap_data = self._bitmap_indexes[index_key]
        keys_list = metadata['keys']

        original_row_count = len(bitmap_data['row_ids'])
        original_bitset_bits = sum(
            bitset.bit_length() for bitset in bitmap_data['values'].values()
        )

        # Collect non-None records and rebuild
        live_records = [
            rec for rec in bitmap_data['row_ids'] if rec is not None
        ]

        # Rebuild the bitmap from scratch with compacted row_ids
        new_values = {}
        new_row_ids = []
        for new_id, record in enumerate(live_records):
            new_row_ids.append(record)
            # Extract key value
            if len(keys_list) == 1:
                key_value = record.get(keys_list[0])
            else:
                key_value = tuple(record.get(k) for k in keys_list)

            if key_value not in new_values:
                new_values[key_value] = 0
            new_values[key_value] |= (1 << new_id)

        bitmap_data['values'] = new_values
        bitmap_data['row_ids'] = new_row_ids
        bitmap_data['next_id'] = len(new_row_ids)

        compressed_row_count = len(new_row_ids)
        compressed_bitset_bits = sum(
            bitset.bit_length() for bitset in new_values.values()
        )

        # Calculate RLE statistics on bitsets
        total_rle_runs = 0
        for bitset in new_values.values():
            total_rle_runs += self._count_rle_runs(bitset)

        original_size = max(original_row_count + original_bitset_bits, 1)
        compressed_size = max(compressed_row_count + compressed_bitset_bits, 1)
        ratio = compressed_size / original_size if original_size > 0 else 1.0

        metadata['entry_count'] = compressed_row_count

        return {
            'original_size': original_row_count + original_bitset_bits,
            'compressed_size': compressed_row_count + compressed_bitset_bits,
            'ratio': ratio,
            'null_slots_removed': original_row_count - compressed_row_count,
            'rle_runs': total_rle_runs,
            'index_type': 'bitmap',
        }

    def _count_rle_runs(self, bitset: int) -> int:
        """Count the number of run-length encoding runs in a bitset.

        A run is a consecutive sequence of the same bit value (0 or 1).

        Args:
            bitset: The integer bitset to analyze

        Returns:
            Number of RLE runs
        """
        if bitset == 0:
            return 1  # Single run of zeros

        runs = 1
        bit_length = bitset.bit_length()
        prev_bit = bitset & 1
        for i in range(1, bit_length):
            current_bit = (bitset >> i) & 1
            if current_bit != prev_bit:
                runs += 1
                prev_bit = current_bit
        return runs

    def online_rebuild_index(self, table: str, index_name: str,
                             records: List[Dict[str, Any]],
                             progress_callback: Optional[Callable[[float], None]] = None) -> Dict[str, Any]:
        """Rebuild an index online using a shadow-swap strategy.

        Creates a shadow index, populates it from the provided records,
        then atomically swaps it in place of the old index. The original
        index remains queryable until the swap completes.

        Args:
            table: Table name
            index_name: Index name
            records: All records to index
            progress_callback: Optional callback invoked with percent complete (0.0-100.0)

        Returns:
            Statistics with records_indexed and duration_ms.
        """
        start_time = time.monotonic()

        # Read metadata under lock
        with self._lock:
            if table not in self._indexes or index_name not in self._indexes[table]:
                raise KeyError(f"Index not found: {index_name} on {table}")

            metadata = self._indexes[table][index_name]
            index_type = metadata['type']
            keys = list(metadata['keys'])

        # Build shadow index outside the lock so reads can continue
        total = len(records)
        shadow_data = self._build_shadow_index(
            index_type, keys, records, total, progress_callback
        )

        # Atomic swap under lock
        with self._lock:
            # Verify index still exists (could have been dropped concurrently)
            if table not in self._indexes or index_name not in self._indexes[table]:
                raise KeyError(f"Index was dropped during rebuild: {index_name} on {table}")

            index_key = (table, index_name)

            if index_type == 'hash':
                self._hash_indexes[index_key] = shadow_data
            elif index_type in ('btree', 'composite'):
                self._btree_indexes[index_key] = shadow_data
            elif index_type == 'bitmap':
                self._bitmap_indexes[index_key] = shadow_data

            # Update metadata
            self._indexes[table][index_name]['entry_count'] = total

        end_time = time.monotonic()
        duration_ms = (end_time - start_time) * 1000.0

        # Final progress callback
        if progress_callback is not None:
            progress_callback(100.0)

        return {
            'records_indexed': total,
            'duration_ms': round(duration_ms, 3),
            'index_type': index_type,
        }

    def _build_shadow_index(self, index_type: str, keys: List[str],
                            records: List[Dict[str, Any]], total: int,
                            progress_callback: Optional[Callable[[float], None]]) -> Any:
        """Build a shadow index data structure from records.

        Args:
            index_type: Type of index (hash, btree, composite, bitmap)
            keys: Index key column names
            records: Records to index
            total: Total record count (for progress reporting)
            progress_callback: Optional progress callback

        Returns:
            The built index data structure ready for swap.
        """
        if index_type in ('hash', 'bitmap'):
            for record in records:
                key_value = self._extract_key(keys, record)
                if not _is_hashable(key_value):
                    raise TypeError(
                        f"{index_type} index on {keys} cannot store unhashable key "
                        f"of type {type(key_value).__name__}; index left unchanged")

        if index_type == 'hash':
            shadow = {}
            for i, record in enumerate(records):
                key_value = self._extract_key(keys, record)
                if key_value not in shadow:
                    shadow[key_value] = []
                shadow[key_value].append(record)
                if progress_callback is not None and total > 0:
                    pct = ((i + 1) / total) * 100.0
                    # Report progress at regular intervals to avoid excessive callbacks
                    if (i + 1) % max(1, total // 20) == 0 or i == total - 1:
                        progress_callback(pct)
            return shadow

        elif index_type in ('btree', 'composite'):
            shadow = []
            for i, record in enumerate(records):
                key_value = self._extract_key(keys, record)
                shadow.append((key_value, record))
                if progress_callback is not None and total > 0:
                    pct = ((i + 1) / total) * 100.0
                    if (i + 1) % max(1, total // 20) == 0 or i == total - 1:
                        progress_callback(pct)
            shadow.sort(key=_btree_sort_key)
            return shadow

        elif index_type == 'bitmap':
            shadow = {
                'values': {},
                'row_ids': [],
                'next_id': 0,
            }
            for i, record in enumerate(records):
                key_value = self._extract_key(keys, record)
                row_id = shadow['next_id']
                shadow['next_id'] += 1
                shadow['row_ids'].append(record)
                if key_value not in shadow['values']:
                    shadow['values'][key_value] = 0
                shadow['values'][key_value] |= (1 << row_id)
                if progress_callback is not None and total > 0:
                    pct = ((i + 1) / total) * 100.0
                    if (i + 1) % max(1, total // 20) == 0 or i == total - 1:
                        progress_callback(pct)
            return shadow

        else:
            raise ValueError(f"Unknown index type: {index_type}")

    def _extract_key(self, keys: List[str], record: Dict[str, Any]) -> Any:
        """Extract the index key value from a record.

        Args:
            keys: List of column names forming the index key
            record: The record to extract from

        Returns:
            The key value (single value or tuple for composite keys)
        """
        if len(keys) == 1:
            return record.get(keys[0])
        return tuple(record.get(k) for k in keys)

    def get_index_memory_estimate(self, table: str, index_name: str) -> Dict[str, Any]:
        """Estimate the memory usage of an index.

        Uses sys.getsizeof for shallow size estimates of the index data structures.

        Args:
            table: Table name
            index_name: Index name

        Returns:
            Dictionary with memory estimates in bytes.
        """
        with self._lock:
            if table not in self._indexes or index_name not in self._indexes[table]:
                raise KeyError(f"Index not found: {index_name} on {table}")

            metadata = self._indexes[table][index_name]
            index_type = metadata['type']
            index_key = (table, index_name)

            if index_type == 'hash':
                return self._estimate_hash_memory(index_key, metadata)
            elif index_type in ('btree', 'composite'):
                return self._estimate_btree_memory(index_key, metadata)
            elif index_type == 'bitmap':
                return self._estimate_bitmap_memory(index_key, metadata)
            else:
                raise ValueError(f"Unknown index type: {index_type}")

    def _estimate_hash_memory(self, index_key: tuple, metadata: Dict[str, Any]) -> Dict[str, Any]:
        """Estimate memory usage for a hash index.

        Args:
            index_key: (table, index_name) tuple
            metadata: Index metadata dict

        Returns:
            Memory estimate dictionary
        """
        hash_data = self._hash_indexes[index_key]
        structure_size = sys.getsizeof(hash_data)
        keys_size = sum(sys.getsizeof(k) for k in hash_data)
        lists_size = sum(sys.getsizeof(v) for v in hash_data.values())
        records_size = sum(
            sys.getsizeof(rec) for bucket in hash_data.values() for rec in bucket
        )
        total = structure_size + keys_size + lists_size + records_size

        return {
            'index_name': metadata['name'],
            'index_type': 'hash',
            'total_bytes': total,
            'structure_bytes': structure_size,
            'keys_bytes': keys_size,
            'values_bytes': lists_size + records_size,
            'bucket_count': len(hash_data),
            'entry_count': metadata['entry_count'],
        }

    def _estimate_btree_memory(self, index_key: tuple, metadata: Dict[str, Any]) -> Dict[str, Any]:
        """Estimate memory usage for a btree index.

        Args:
            index_key: (table, index_name) tuple
            metadata: Index metadata dict

        Returns:
            Memory estimate dictionary
        """
        btree_data = self._btree_indexes[index_key]
        structure_size = sys.getsizeof(btree_data)
        entries_size = sum(
            sys.getsizeof(entry) + sys.getsizeof(entry[0]) + sys.getsizeof(entry[1])
            for entry in btree_data
        )
        total = structure_size + entries_size

        return {
            'index_name': metadata['name'],
            'index_type': metadata['type'],
            'total_bytes': total,
            'structure_bytes': structure_size,
            'entries_bytes': entries_size,
            'entry_count': metadata['entry_count'],
        }

    def _estimate_bitmap_memory(self, index_key: tuple, metadata: Dict[str, Any]) -> Dict[str, Any]:
        """Estimate memory usage for a bitmap index.

        Args:
            index_key: (table, index_name) tuple
            metadata: Index metadata dict

        Returns:
            Memory estimate dictionary
        """
        bitmap_data = self._bitmap_indexes[index_key]
        values_size = sys.getsizeof(bitmap_data['values'])
        bitsets_size = sum(
            sys.getsizeof(k) + sys.getsizeof(v)
            for k, v in bitmap_data['values'].items()
        )
        row_ids_size = sys.getsizeof(bitmap_data['row_ids'])
        records_size = sum(
            sys.getsizeof(rec) for rec in bitmap_data['row_ids'] if rec is not None
        )
        total = values_size + bitsets_size + row_ids_size + records_size

        return {
            'index_name': metadata['name'],
            'index_type': 'bitmap',
            'total_bytes': total,
            'bitsets_bytes': values_size + bitsets_size,
            'row_ids_bytes': row_ids_size + records_size,
            'unique_values': len(bitmap_data['values']),
            'entry_count': metadata['entry_count'],
        }
