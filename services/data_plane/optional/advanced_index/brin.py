"""
BRIN (Block Range Index) - Phase 17

A compact index that stores min/max summaries for ranges of data blocks.
Extremely space-efficient but only useful for naturally ordered/clustered data.
"""

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Set, Tuple, Callable
from collections import OrderedDict
import threading

from . import snapshot as _snap


@dataclass
class BlockSummary:
    """Summary statistics for a block range."""
    block_id: int
    min_value: Any
    max_value: Any
    null_count: int = 0
    row_count: int = 0
    is_all_nulls: bool = False
    # True when the block holds mutually incomparable values (mixed types):
    # min/max are meaningless and the block always "may match".
    unsummarizable: bool = False


class BRINIndex:
    """
    Block Range Index implementation.

    Stores min/max values for ranges of physical table blocks.
    Very compact (O(blocks) space) but requires naturally ordered data.

    Best for:
    - Time-series data (timestamp column)
    - Append-only tables
    - Columns with natural correlation to physical order

    Not suitable for:
    - Randomly distributed values
    - Frequently updated data (summaries only widen; stale summaries give
      false positives only -- use resummarize_block to tighten)
    """

    def __init__(
        self,
        pages_per_range: int = 128,
        comparator: Optional[Callable[[Any, Any], int]] = None
    ):
        """
        Initialize BRIN index.

        Args:
            pages_per_range: Number of pages per summarized range
            comparator: Optional custom comparison function

        Raises:
            ValueError: if pages_per_range is not an int >= 1 (a
                non-positive range would make every search miss rows).
        """
        if isinstance(pages_per_range, bool) or not isinstance(pages_per_range, int) \
                or pages_per_range < 1:
            raise ValueError(
                f"pages_per_range must be an integer >= 1, got {pages_per_range!r}")
        self._pages_per_range = pages_per_range
        self._comparator = comparator or self._default_compare
        self._summaries: Dict[int, BlockSummary] = OrderedDict()
        self._lock = threading.RLock()

    def _default_compare(self, a: Any, b: Any) -> int:
        """Default comparison function."""
        if a is None and b is None:
            return 0
        if a is None:
            return -1
        if b is None:
            return 1
        if a < b:
            return -1
        if a > b:
            return 1
        return 0

    def _cmp(self, a: Any, b: Any) -> Optional[int]:
        """Compare a and b; None when they are incomparable (e.g. str vs int)."""
        try:
            return self._comparator(a, b)
        except TypeError:
            return None

    def _skip(self, summary: BlockSummary) -> bool:
        """True when a value predicate can never match this block."""
        return summary.is_all_nulls or (
            not summary.unsummarizable
            and summary.min_value is None and summary.max_value is None)

    def add_block(
        self,
        block_id: int,
        min_value: Any,
        max_value: Any,
        null_count: int = 0,
        row_count: int = 0
    ) -> None:
        """
        Add or update summary for a block.

        Args:
            block_id: Physical block identifier
            min_value: Minimum value in block
            max_value: Maximum value in block
            null_count: Number of null values
            row_count: Total rows in block
        """
        with self._lock:
            is_all_nulls = (null_count == row_count and row_count > 0)

            self._summaries[block_id] = BlockSummary(
                block_id=block_id,
                min_value=min_value,
                max_value=max_value,
                null_count=null_count,
                row_count=row_count,
                is_all_nulls=is_all_nulls
            )

    def add_value(self, block_id: int, value: Any) -> None:
        """
        Add a single value to a block summary.

        Updates min/max as needed.

        Args:
            block_id: Block identifier
            value: Value to incorporate
        """
        with self._lock:
            if block_id not in self._summaries:
                self._summaries[block_id] = BlockSummary(
                    block_id=block_id,
                    min_value=value,
                    max_value=value,
                    row_count=1,
                    null_count=1 if value is None else 0,
                    is_all_nulls=value is None
                )
            else:
                summary = self._summaries[block_id]
                summary.row_count += 1

                if value is None:
                    summary.null_count += 1
                elif not summary.unsummarizable:
                    lo = None if summary.min_value is None else \
                        self._cmp(value, summary.min_value)
                    hi = None if summary.max_value is None else \
                        self._cmp(value, summary.max_value)
                    if (summary.min_value is not None and lo is None) or \
                       (summary.max_value is not None and hi is None):
                        summary.unsummarizable = True
                    else:
                        if summary.min_value is None or lo < 0:
                            summary.min_value = value
                        if summary.max_value is None or hi > 0:
                            summary.max_value = value

                summary.is_all_nulls = (summary.null_count == summary.row_count)

    def remove_block(self, block_id: int) -> bool:
        """Remove summary for a block."""
        with self._lock:
            if block_id in self._summaries:
                del self._summaries[block_id]
                return True
            return False

    def search_equals(self, value: Any) -> Set[int]:
        """
        Find blocks that might contain value.

        Returns blocks where min <= value <= max.

        Args:
            value: Value to search for

        Returns:
            Set of block IDs that might contain the value
        """
        with self._lock:
            if value is None:
                return {s.block_id for s in self._summaries.values()
                       if s.null_count > 0}

            result = set()
            for summary in self._summaries.values():
                if self._skip(summary):
                    continue
                if summary.unsummarizable:
                    result.add(summary.block_id)
                    continue
                lo = self._cmp(summary.min_value, value)
                hi = self._cmp(summary.max_value, value)
                if (lo is None or lo <= 0) and (hi is None or hi >= 0):
                    result.add(summary.block_id)

            return result

    def search_range(
        self,
        min_value: Any,
        max_value: Any,
        min_inclusive: bool = True,
        max_inclusive: bool = True
    ) -> Set[int]:
        """
        Find blocks that might contain values in range.

        All-NULL blocks (and blocks with no non-NULL min/max) never match.

        Args:
            min_value: Range minimum (None for unbounded)
            max_value: Range maximum (None for unbounded)
            min_inclusive: Include min_value in range
            max_inclusive: Include max_value in range

        Returns:
            Set of block IDs that might overlap with range
        """
        with self._lock:
            result = set()

            for summary in self._summaries.values():
                if self._skip(summary):
                    continue
                if summary.unsummarizable:
                    result.add(summary.block_id)
                    continue

                # Check if block range overlaps with query range
                overlaps = self._ranges_overlap(
                    summary.min_value, summary.max_value,
                    min_value, max_value,
                    min_inclusive, max_inclusive
                )
                if overlaps:
                    result.add(summary.block_id)

            return result

    def _ranges_overlap(
        self,
        block_min: Any,
        block_max: Any,
        query_min: Any,
        query_max: Any,
        min_inclusive: bool,
        max_inclusive: bool
    ) -> bool:
        """Check if block range overlaps with query range."""
        # Handle unbounded ranges
        if query_min is None and query_max is None:
            return True

        if query_min is not None:
            # Block max must be >= query min
            cmp = self._cmp(block_max, query_min)
            if cmp is None:
                pass  # incomparable: may match
            elif cmp < 0:
                return False
            if cmp == 0 and not min_inclusive:
                return False

        if query_max is not None:
            # Block min must be <= query max
            cmp = self._cmp(block_min, query_max)
            if cmp is None:
                pass  # incomparable: may match
            elif cmp > 0:
                return False
            if cmp == 0 and not max_inclusive:
                return False

        return True

    def search_less_than(self, value: Any, inclusive: bool = False) -> Set[int]:
        """
        Find blocks that might contain values less than value.

        Args:
            value: Upper bound
            inclusive: Include value itself

        Returns:
            Set of block IDs
        """
        if value is None or (isinstance(value, float) and value != value):
            raise ValueError("brin comparison value must not be None or NaN")
        with self._lock:
            result = set()

            for summary in self._summaries.values():
                if self._skip(summary):
                    continue
                if summary.unsummarizable:
                    result.add(summary.block_id)
                    continue

                cmp = self._cmp(summary.min_value, value)
                if cmp is None:
                    result.add(summary.block_id)
                elif cmp < 0:
                    result.add(summary.block_id)
                elif cmp == 0 and inclusive:
                    result.add(summary.block_id)

            return result

    def search_greater_than(self, value: Any, inclusive: bool = False) -> Set[int]:
        """
        Find blocks that might contain values greater than value.

        Args:
            value: Lower bound
            inclusive: Include value itself

        Returns:
            Set of block IDs
        """
        if value is None or (isinstance(value, float) and value != value):
            raise ValueError("brin comparison value must not be None or NaN")
        with self._lock:
            result = set()

            for summary in self._summaries.values():
                if self._skip(summary):
                    continue
                if summary.unsummarizable:
                    result.add(summary.block_id)
                    continue

                cmp = self._cmp(summary.max_value, value)
                if cmp is None:
                    result.add(summary.block_id)
                elif cmp > 0:
                    result.add(summary.block_id)
                elif cmp == 0 and inclusive:
                    result.add(summary.block_id)

            return result

    def search_is_null(self) -> Set[int]:
        """Find blocks that contain NULL values."""
        with self._lock:
            return {s.block_id for s in self._summaries.values()
                   if s.null_count > 0}

    def search_is_not_null(self) -> Set[int]:
        """Find blocks that contain non-NULL values."""
        with self._lock:
            return {s.block_id for s in self._summaries.values()
                   if not s.is_all_nulls}

    def get_block_summary(self, block_id: int) -> Optional[Tuple[Any, Any]]:
        """Get (min, max) summary for a block."""
        with self._lock:
            summary = self._summaries.get(block_id)
            if summary:
                return (summary.min_value, summary.max_value)
            return None

    def get_full_summary(self, block_id: int) -> Optional[BlockSummary]:
        """Get full summary object for a block."""
        with self._lock:
            return self._summaries.get(block_id)

    def get_all_summaries(self) -> List[BlockSummary]:
        """Get all block summaries."""
        with self._lock:
            return list(self._summaries.values())

    def summarize_data(
        self,
        data: List[Tuple[int, Any]],
        block_size: int = 1000
    ) -> None:
        """
        Build BRIN index from sorted data.

        Args:
            data: List of (row_id, value) pairs, assumed sorted by row_id
            block_size: Number of rows per block
        """
        with self._lock:
            self._summaries.clear()
            if block_size <= 0:
                raise ValueError("block_size must be positive")

            # Block is derived from row_id for every row, so the input may
            # be unsorted, gapped, or start past block 0.
            # block -> [min, max, nulls, rows, unsummarizable]
            stats: Dict[int, List[Any]] = {}
            for row_id, value in data:
                st = stats.setdefault(row_id // block_size,
                                      [None, None, 0, 0, False])
                st[3] += 1
                if value is None:
                    st[2] += 1
                    continue
                if st[4]:
                    continue
                if st[0] is None:
                    st[0] = st[1] = value
                    continue
                lo = self._cmp(value, st[0])
                hi = self._cmp(value, st[1])
                if lo is None or hi is None:
                    st[4] = True
                    continue
                if lo < 0:
                    st[0] = value
                if hi > 0:
                    st[1] = value

            for block_id in sorted(stats):
                bmin, bmax, nulls, rows, unsum = stats[block_id]
                self._summaries[block_id] = BlockSummary(
                    block_id=block_id,
                    min_value=bmin,
                    max_value=bmax,
                    null_count=nulls,
                    row_count=rows,
                    is_all_nulls=(nulls == rows),
                    unsummarizable=unsum
                )

    def resummarize_block(self, block_id: int, values: List[Any]) -> None:
        """
        Rebuild one block's summary from its current values.

        Summaries only widen on add_value; after deletes/updates they may be
        stale, which yields false positives only (never false negatives).
        Call this to tighten a block; an empty list removes the summary.

        Args:
            block_id: Block identifier
            values: All current values in the block (None for NULL)
        """
        with self._lock:
            self._summaries.pop(block_id, None)
            for v in values:
                self.add_value(block_id, v)

    @property
    def block_count(self) -> int:
        """Number of summarized blocks."""
        return len(self._summaries)

    def get_stats(self) -> Dict[str, Any]:
        """Get index statistics."""
        with self._lock:
            total_rows = sum(s.row_count for s in self._summaries.values())
            total_nulls = sum(s.null_count for s in self._summaries.values())

            # Calculate overall min/max
            overall_min = None
            overall_max = None
            for summary in self._summaries.values():
                if not summary.is_all_nulls:
                    if overall_min is None or \
                       self._comparator(summary.min_value, overall_min) < 0:
                        overall_min = summary.min_value
                    if overall_max is None or \
                       self._comparator(summary.max_value, overall_max) > 0:
                        overall_max = summary.max_value

            return {
                'type': 'BRIN',
                'block_count': len(self._summaries),
                'pages_per_range': self._pages_per_range,
                'total_rows': total_rows,
                'total_nulls': total_nulls,
                'overall_min': overall_min,
                'overall_max': overall_max
            }

    def clear(self) -> None:
        """Clear the index."""
        with self._lock:
            self._summaries.clear()

    # ---- snapshot / restore -------------------------------------------

    def to_dict(self) -> Dict[str, Any]:
        """Return a versioned snapshot of all block summaries.

        Raises:
            SnapshotError: if a custom comparator is set (not serializable)
                or a summary value has an unsupported type.
        """
        if getattr(self._comparator, "__func__", None) is not \
                BRINIndex._default_compare:
            raise _snap.SnapshotError(
                "BRIN with a custom comparator cannot be snapshotted")
        enc = _snap.encode_value
        with self._lock:
            body = {"pages_per_range": self._pages_per_range,
                    "summaries": [
                        [s.block_id, enc(s.min_value), enc(s.max_value),
                         s.null_count, s.row_count, s.is_all_nulls,
                         s.unsummarizable]
                        for s in self._summaries.values()]}
            return _snap.wrap("brin", body)

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "BRINIndex":
        """Restore from :meth:`to_dict` output.

        Raises:
            SnapshotError: corrupt or old-version snapshot.
        """
        return cls._from_body(_snap.unwrap(data, ("brin",)))

    @classmethod
    def _from_body(cls, body: Dict[str, Any]) -> "BRINIndex":
        dec = _snap.decode_value
        idx = cls(pages_per_range=int(body["pages_per_range"]))
        for (bid, lo, hi, nulls, rows, all_nulls, unsum) in body["summaries"]:
            if not isinstance(bid, int) or isinstance(bid, bool):
                raise _snap.SnapshotError("BRIN block id must be int")
            idx._summaries[bid] = BlockSummary(
                block_id=bid, min_value=dec(lo), max_value=dec(hi),
                null_count=int(nulls), row_count=int(rows),
                is_all_nulls=bool(all_nulls), unsummarizable=bool(unsum))
        return idx

    def save(self, path: str) -> None:
        """Write a snapshot to ``path`` atomically."""
        _snap.write_atomic(path, self.to_dict())

    @classmethod
    def load(cls, path: str, rebuild: Any = None) -> Optional["BRINIndex"]:
        """Load from ``path``; on a bad snapshot return ``rebuild()`` (or None)."""
        return _snap.load_or_rebuild(cls.from_dict, path,
                                     rebuild or (lambda: None))


class BRINMultiColumnIndex:
    """
    Multi-column BRIN index.

    Stores summaries for multiple columns per block.
    """

    def __init__(self, columns: List[str], pages_per_range: int = 128):
        self._columns = columns
        self._indexes: Dict[str, BRINIndex] = {
            col: BRINIndex(pages_per_range) for col in columns
        }
        self._lock = threading.RLock()

    def add_row(self, block_id: int, values: Dict[str, Any]) -> None:
        """Add a row's values to appropriate block summaries."""
        with self._lock:
            for col, value in values.items():
                if col in self._indexes:
                    self._indexes[col].add_value(block_id, value)

    def search_column(
        self,
        column: str,
        min_value: Any = None,
        max_value: Any = None
    ) -> Set[int]:
        """Search a specific column."""
        if column not in self._indexes:
            return set()
        return self._indexes[column].search_range(min_value, max_value)

    def search_multi_column(
        self,
        conditions: Dict[str, Tuple[Any, Any]]
    ) -> Set[int]:
        """
        Search multiple columns with AND semantics.

        Args:
            conditions: Dict of column -> (min, max) tuples

        Returns:
            Set of block IDs matching all conditions
        """
        with self._lock:
            result: Optional[Set[int]] = None

            for column, (min_val, max_val) in conditions.items():
                if column not in self._indexes:
                    continue

                blocks = self._indexes[column].search_range(min_val, max_val)
                if result is None:
                    result = blocks
                else:
                    result &= blocks

                if result is not None and not result:
                    return set()

            return result or set()

    def get_column_summary(
        self,
        column: str,
        block_id: int
    ) -> Optional[Tuple[Any, Any]]:
        """Get summary for a column in a block."""
        if column not in self._indexes:
            return None
        return self._indexes[column].get_block_summary(block_id)

    def get_stats(self) -> Dict[str, Any]:
        """Get combined statistics."""
        with self._lock:
            return {
                'type': 'BRIN_MultiColumn',
                'columns': self._columns,
                'column_stats': {
                    col: idx.get_stats()
                    for col, idx in self._indexes.items()
                }
            }

    def clear(self) -> None:
        """Clear all indexes."""
        with self._lock:
            for idx in self._indexes.values():
                idx.clear()

    # ---- snapshot / restore -------------------------------------------

    def to_dict(self) -> Dict[str, Any]:
        """Return a versioned snapshot of every column's summaries."""
        with self._lock:
            cols = {}
            for col, idx in self._indexes.items():
                cols[col] = _snap.unwrap(idx.to_dict(), ("brin",))
            return _snap.wrap("brin_multi",
                              {"columns": list(self._columns), "indexes": cols})

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "BRINMultiColumnIndex":
        """Restore from :meth:`to_dict` output.

        Raises:
            SnapshotError: corrupt or old-version snapshot.
        """
        body = _snap.unwrap(data, ("brin_multi",))
        columns = [str(c) for c in body["columns"]]
        if set(columns) != set(body["indexes"]):
            raise _snap.SnapshotError("BRIN multi-column snapshot inconsistent")
        idx = cls(columns)
        idx._indexes = {c: BRINIndex._from_body(body["indexes"][c])
                        for c in columns}
        return idx

    def save(self, path: str) -> None:
        """Write a snapshot to ``path`` atomically."""
        _snap.write_atomic(path, self.to_dict())

    @classmethod
    def load(cls, path: str,
             rebuild: Any = None) -> Optional["BRINMultiColumnIndex"]:
        """Load from ``path``; on a bad snapshot return ``rebuild()`` (or None)."""
        return _snap.load_or_rebuild(cls.from_dict, path,
                                     rebuild or (lambda: None))
