"""
Window Functions - Phase 20

SQL window functions for analytical queries.
"""

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Callable, Tuple
from abc import ABC, abstractmethod
from enum import Enum


class FrameType(Enum):
    """Window frame type.

    In this standalone executor, ROWS offsets count rows and RANGE supports
    only UNBOUNDED / CURRENT ROW bounds (peers included); a RANGE offset is
    treated as a row count here. GROUPS is not implemented (it behaves like
    ROWS here). SQL (``execute_sql``) goes through query/window_executor.py:
    ROWS frames, RANGE frames with numeric offsets over exactly one numeric
    ORDER BY key, and GROUPS refused with "GROUPS window frames are not
    supported" (SQLX-2).
    """
    ROWS = "rows"
    RANGE = "range"
    GROUPS = "groups"


class FrameBound(Enum):
    """Window frame boundary."""
    UNBOUNDED_PRECEDING = "unbounded preceding"
    UNBOUNDED_FOLLOWING = "unbounded following"
    CURRENT_ROW = "current row"
    PRECEDING = "preceding"
    FOLLOWING = "following"


@dataclass
class WindowFrame:
    """Defines the window frame for aggregation."""
    frame_type: FrameType = FrameType.RANGE
    start_bound: FrameBound = FrameBound.UNBOUNDED_PRECEDING
    start_offset: int = 0
    end_bound: FrameBound = FrameBound.CURRENT_ROW
    end_offset: int = 0


@dataclass
class WindowSpec:
    """
    Window specification for window functions.

    Defines PARTITION BY, ORDER BY, and frame clauses.
    """
    partition_by: List[str] = field(default_factory=list)
    order_by: List[Tuple] = field(default_factory=list)  # (column, ascending[, nulls_first])
    frame: Optional[WindowFrame] = None

    def get_partition_key(self, row: Dict[str, Any]) -> Tuple:
        """Get partition key for a row."""
        return tuple(row.get(col) for col in self.partition_by)

    def sort_key(self, row: Dict[str, Any]) -> Tuple:
        """Get the raw ORDER BY values of a row (used for peer equality)."""
        return tuple(row.get(entry[0]) for entry in self.order_by)

    def sort_rows(self, rows: List[Dict[str, Any]]) -> None:
        """Sort rows in place by ORDER BY (stable multi-pass sort).

        Each order_by entry is (column, ascending) or
        (column, ascending, nulls_first).  Defaults match PostgreSQL:
        NULLS LAST for ASC, NULLS FIRST for DESC.  DESC uses a reversed
        stable sort, so any comparable type (including strings) works.
        """
        for entry in reversed(self.order_by):
            col, asc = entry[0], entry[1]
            nulls_first = entry[2] if len(entry) > 2 and entry[2] is not None else (not asc)
            # In the sorted direction, nulls go after values when null_high.
            null_high = asc != nulls_first

            def key(r: Dict[str, Any], col: str = col, null_high: bool = null_high) -> Tuple:
                v = r.get(col)
                if v is None:
                    return (1 if null_high else -1, 0)
                return (0, v)
            rows.sort(key=key, reverse=not asc)

    def peer_bounds(self, rows: List[Dict[str, Any]], idx: int) -> Tuple[int, int]:
        """Return [start, end) of the peer group of rows[idx] (sorted rows)."""
        if not self.order_by:
            return 0, len(rows)
        k = self.sort_key(rows[idx])
        s = idx
        while s > 0 and self.sort_key(rows[s - 1]) == k:
            s -= 1
        e = idx + 1
        while e < len(rows) and self.sort_key(rows[e]) == k:
            e += 1
        return s, e


def _default_frame_rows(rows: List[Dict], current_idx: int, spec: 'WindowSpec') -> List[Dict]:
    """Default frame: whole partition without ORDER BY, else
    RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW (peers included)."""
    if not spec.order_by:
        return rows
    return rows[:spec.peer_bounds(rows, current_idx)[1]]


class WindowFunction(ABC):
    """Base class for window functions."""

    def __init__(self, column: Optional[str] = None):
        self.column = column

    @abstractmethod
    def compute(
        self,
        rows: List[Dict[str, Any]],
        current_idx: int,
        spec: WindowSpec
    ) -> Any:
        """
        Compute window function value for current row.

        Args:
            rows: All rows in the partition
            current_idx: Index of current row
            spec: Window specification

        Returns:
            Computed value
        """
        pass


class RowNumber(WindowFunction):
    """ROW_NUMBER() - assigns sequential numbers."""

    def compute(self, rows, current_idx, spec) -> int:
        return current_idx + 1


class Rank(WindowFunction):
    """RANK() - rank with gaps for ties."""

    def compute(self, rows, current_idx, spec) -> int:
        if not spec.order_by or current_idx == 0:
            return 1

        current_key = spec.sort_key(rows[current_idx])
        rank = 1
        for i in range(current_idx):
            if spec.sort_key(rows[i]) != current_key:
                rank = i + 1

        # Count ties before current
        ties_before = 0
        for i in range(current_idx):
            if spec.sort_key(rows[i]) == current_key:
                return i + 1

        return current_idx + 1


class DenseRank(WindowFunction):
    """DENSE_RANK() - rank without gaps."""

    def compute(self, rows, current_idx, spec) -> int:
        if not spec.order_by or current_idx == 0:
            return 1

        current_key = spec.sort_key(rows[current_idx])

        # Count distinct keys before current
        seen_keys = set()
        for i in range(current_idx):
            key = spec.sort_key(rows[i])
            seen_keys.add(key)
            if key == current_key:
                return len(seen_keys)

        return len(seen_keys) + 1


class NTile(WindowFunction):
    """NTILE(n) - divides rows into n buckets."""

    def __init__(self, num_buckets: int):
        super().__init__()
        self.num_buckets = num_buckets

    def compute(self, rows, current_idx, spec) -> int:
        n = len(rows)
        bucket_size = n // self.num_buckets
        remainder = n % self.num_buckets

        # First 'remainder' buckets get one extra row
        if bucket_size == 0:
            return min(current_idx + 1, self.num_buckets)

        if current_idx < (bucket_size + 1) * remainder:
            return current_idx // (bucket_size + 1) + 1
        else:
            adjusted = current_idx - (bucket_size + 1) * remainder
            return remainder + adjusted // bucket_size + 1


class Lag(WindowFunction):
    """LAG(column, offset, default) - value from preceding row."""

    def __init__(self, column: str, offset: int = 1, default: Any = None):
        super().__init__(column)
        self.offset = offset
        self.default = default

    def compute(self, rows, current_idx, spec) -> Any:
        target_idx = current_idx - self.offset
        if target_idx < 0:
            return self.default
        return rows[target_idx].get(self.column, self.default)


class Lead(WindowFunction):
    """LEAD(column, offset, default) - value from following row."""

    def __init__(self, column: str, offset: int = 1, default: Any = None):
        super().__init__(column)
        self.offset = offset
        self.default = default

    def compute(self, rows, current_idx, spec) -> Any:
        target_idx = current_idx + self.offset
        if target_idx >= len(rows):
            return self.default
        return rows[target_idx].get(self.column, self.default)


class FirstValue(WindowFunction):
    """FIRST_VALUE(column) - first value in window."""

    def compute(self, rows, current_idx, spec) -> Any:
        if not rows:
            return None
        frame_rows = self._get_frame_rows(rows, current_idx, spec)
        if frame_rows:
            return frame_rows[0].get(self.column)
        return None

    def _get_frame_rows(self, rows, current_idx, spec) -> List[Dict]:
        """Get rows in the window frame."""
        if spec.frame is None:
            return _default_frame_rows(rows, current_idx, spec)
        return AggregateWindowFunction._get_frame_rows(self, rows, current_idx, spec)


class LastValue(WindowFunction):
    """LAST_VALUE(column) - last value in window."""

    def compute(self, rows, current_idx, spec) -> Any:
        if not rows:
            return None
        frame_rows = self._get_frame_rows(rows, current_idx, spec)
        if frame_rows:
            return frame_rows[-1].get(self.column)
        return None

    def _get_frame_rows(self, rows, current_idx, spec) -> List[Dict]:
        """Get rows in the window frame."""
        if spec.frame is None:
            return _default_frame_rows(rows, current_idx, spec)
        return AggregateWindowFunction._get_frame_rows(self, rows, current_idx, spec)


class AggregateWindowFunction(WindowFunction):
    """Base class for aggregate window functions."""

    def _get_frame_rows(
        self,
        rows: List[Dict],
        current_idx: int,
        spec: WindowSpec
    ) -> List[Dict]:
        """Get rows in the window frame."""
        if spec.frame is None:
            return _default_frame_rows(rows, current_idx, spec)

        frame = spec.frame
        start_idx = 0
        end_idx = len(rows)

        # Calculate start
        if frame.start_bound == FrameBound.UNBOUNDED_PRECEDING:
            start_idx = 0
        elif frame.start_bound == FrameBound.CURRENT_ROW:
            start_idx = current_idx
            if frame.frame_type == FrameType.RANGE:
                start_idx = spec.peer_bounds(rows, current_idx)[0]
        elif frame.start_bound == FrameBound.PRECEDING:
            start_idx = max(0, current_idx - frame.start_offset)
        elif frame.start_bound == FrameBound.FOLLOWING:
            start_idx = min(len(rows), current_idx + frame.start_offset)

        # Calculate end
        if frame.end_bound == FrameBound.UNBOUNDED_FOLLOWING:
            end_idx = len(rows)
        elif frame.end_bound == FrameBound.CURRENT_ROW:
            end_idx = current_idx + 1
            if frame.frame_type == FrameType.RANGE:
                end_idx = spec.peer_bounds(rows, current_idx)[1]
        elif frame.end_bound == FrameBound.PRECEDING:
            end_idx = max(0, current_idx - frame.end_offset + 1)
        elif frame.end_bound == FrameBound.FOLLOWING:
            end_idx = min(len(rows), current_idx + frame.end_offset + 1)

        return rows[start_idx:end_idx]


class SumOver(AggregateWindowFunction):
    """SUM(column) OVER - running/window sum."""

    def compute(self, rows, current_idx, spec) -> float:
        frame_rows = self._get_frame_rows(rows, current_idx, spec)
        values = [r.get(self.column, 0) for r in frame_rows if r.get(self.column) is not None]
        return sum(values)


class AvgOver(AggregateWindowFunction):
    """AVG(column) OVER - running/window average."""

    def compute(self, rows, current_idx, spec) -> Optional[float]:
        frame_rows = self._get_frame_rows(rows, current_idx, spec)
        values = [r.get(self.column) for r in frame_rows if r.get(self.column) is not None]
        if not values:
            return None
        return sum(values) / len(values)


class CountOver(AggregateWindowFunction):
    """COUNT(column) OVER - running/window count."""

    def compute(self, rows, current_idx, spec) -> int:
        frame_rows = self._get_frame_rows(rows, current_idx, spec)
        if self.column:
            return sum(1 for r in frame_rows if r.get(self.column) is not None)
        return len(frame_rows)


class MinOver(AggregateWindowFunction):
    """MIN(column) OVER - running/window minimum."""

    def compute(self, rows, current_idx, spec) -> Any:
        frame_rows = self._get_frame_rows(rows, current_idx, spec)
        values = [r.get(self.column) for r in frame_rows if r.get(self.column) is not None]
        return min(values) if values else None


class MaxOver(AggregateWindowFunction):
    """MAX(column) OVER - running/window maximum."""

    def compute(self, rows, current_idx, spec) -> Any:
        frame_rows = self._get_frame_rows(rows, current_idx, spec)
        values = [r.get(self.column) for r in frame_rows if r.get(self.column) is not None]
        return max(values) if values else None


class WindowExecutor:
    """
    Executes window functions on a result set.
    """

    def execute(
        self,
        rows: List[Dict[str, Any]],
        functions: List[Tuple[str, WindowFunction, WindowSpec]]
    ) -> List[Dict[str, Any]]:
        """
        Execute window functions and add computed columns.

        Args:
            rows: Input rows
            functions: List of (output_column, function, spec) tuples

        Returns:
            Rows with added window function columns
        """
        if not rows:
            return rows

        result = [dict(row) for row in rows]  # Copy rows

        for output_col, func, spec in functions:
            # Partition the data
            partitions = self._partition(result, spec)

            # Process each partition
            for partition_rows in partitions.values():
                # Sort within partition
                if spec.order_by:
                    spec.sort_rows(partition_rows)

                # Compute function for each row
                for idx, row in enumerate(partition_rows):
                    value = func.compute(partition_rows, idx, spec)
                    row[output_col] = value

        return result

    def _partition(
        self,
        rows: List[Dict[str, Any]],
        spec: WindowSpec
    ) -> Dict[Tuple, List[Dict[str, Any]]]:
        """Partition rows by partition key."""
        if not spec.partition_by:
            return {(): rows}

        partitions: Dict[Tuple, List[Dict]] = {}
        for row in rows:
            key = spec.get_partition_key(row)
            if key not in partitions:
                partitions[key] = []
            partitions[key].append(row)

        return partitions
