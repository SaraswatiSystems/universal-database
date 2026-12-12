# Window Function Executor
# Phase 8.5: Window Functions Support

from typing import Any, Callable, Dict, List, Optional, Tuple
from dataclasses import dataclass

from services.data_plane.optional.query.aggregates import _nan_last_key


@dataclass
class WindowSpec:
    """Window specification (OVER clause)."""
    partition_by: List[str]  # PARTITION BY columns
    order_by: List[Tuple[str, str]]  # [(column, 'ASC'/'DESC'), ...]
    frame_start: Optional[str] = None  # UNBOUNDED PRECEDING, N PRECEDING, CURRENT ROW
    frame_end: Optional[str] = None  # CURRENT ROW, N FOLLOWING, UNBOUNDED FOLLOWING
    frame_type: str = 'ROWS'  # 'ROWS' or 'RANGE' (GROUPS is refused by the parser)


@dataclass
class WindowFunction:
    """Represents a parsed window function."""
    name: str  # ROW_NUMBER, RANK, SUM, etc.
    column: Optional[str]  # Column for aggregates (SUM(salary))
    alias: Optional[str]  # Result column name
    window: WindowSpec  # OVER clause
    offset: int = 1  # LAG/LEAD offset; NTH_VALUE n
    default_column: Optional[str] = None  # LAG/LEAD default (per-row column)


class WindowFunctionExecutor:
    """Executes window functions on data rows.

    Supports:
    - Ranking: ROW_NUMBER(), RANK(), DENSE_RANK(), NTILE(n)
    - Value: LAG(), LEAD(), FIRST_VALUE(), LAST_VALUE(), NTH_VALUE()
    - Aggregate: SUM(), AVG(), MIN(), MAX(), COUNT() OVER (...)
    """

    def __init__(self):
        self._functions: Dict[str, Callable] = {
            'ROW_NUMBER': self._row_number,
            'RANK': self._rank,
            'DENSE_RANK': self._dense_rank,
            'PERCENT_RANK': self._percent_rank,
            'CUME_DIST': self._cume_dist,
            'NTILE': self._ntile,
            'LAG': self._lag,
            'LEAD': self._lead,
            'FIRST_VALUE': self._first_value,
            'LAST_VALUE': self._last_value,
            'NTH_VALUE': self._nth_value,
            'SUM': self._window_sum,
            'AVG': self._window_avg,
            'MIN': self._window_min,
            'MAX': self._window_max,
            'COUNT': self._window_count,
        }

    def execute(
        self,
        rows: List[Dict[str, Any]],
        window_funcs: List[WindowFunction]
    ) -> List[Dict[str, Any]]:
        """Execute window functions on rows.

        Args:
            rows: Input rows
            window_funcs: List of window functions to apply

        Returns:
            Rows with window function results added
        """
        if not rows:
            return []

        # Make a copy of rows to add window function results
        result = [dict(row) for row in rows]

        for wf in window_funcs:
            self._apply_window_function(result, wf)

        return result

    def _apply_window_function(
        self,
        rows: List[Dict[str, Any]],
        wf: WindowFunction
    ) -> None:
        """Apply a single window function to rows (in-place)."""
        func_name = wf.name.upper()
        if func_name not in self._functions:
            raise ValueError(f"Unknown window function: {func_name}")

        window = wf.window
        result_col = wf.alias or wf.name.lower()

        # Partition rows
        partitions = self._partition_rows(rows, window.partition_by)

        from services.data_plane.optional.query.sql_service import _tick, _check_deadline
        for partition_rows in _tick(partitions.values()):
            _check_deadline()  # SQL-TIMEOUT-a: partitions can be large
            # Sort partition by ORDER BY
            if window.order_by:
                self._sort_partition(partition_rows, window.order_by)

            # Apply function to partition
            func = self._functions[func_name]
            if window.frame_start and func_name in self._FRAMED:
                values = self._framed_values(partition_rows, wf, func, func_name)
            else:
                values = func(partition_rows, wf)
                if not window.order_by and func_name in self._PEER_FRAMED and values:
                    # No ORDER BY: the default frame is the whole partition,
                    # so every row gets the partition-wide result.
                    values = [values[-1]] * len(values)
                elif window.order_by and func_name in self._PEER_FRAMED:
                    # Default frame is RANGE UNBOUNDED PRECEDING .. CURRENT ROW:
                    # ORDER BY peers (ties) share the value of the last peer.
                    spec = self._ext_spec(window.order_by)
                    i = 0
                    while i < len(partition_rows):
                        e = spec.peer_bounds(partition_rows, i)[1]
                        values[i:e] = [values[e - 1]] * (e - i)
                        i = e

            # Assign results back to rows
            for i, row in enumerate(_tick(partition_rows)):
                row[result_col] = values[i]

    _PEER_FRAMED = {'SUM', 'AVG', 'MIN', 'MAX', 'COUNT', 'LAST_VALUE', 'NTH_VALUE'}

    @staticmethod
    def _ext_spec(order_by: List[Tuple[str, str]]) -> Any:
        """extended_sql WindowSpec for ``order_by`` ((col, 'ASC'|'DESC'[, nulls_first]))."""
        from services.data_plane.optional.extended_sql.window_functions import WindowSpec as _ES
        return _ES(order_by=[(e[0], str(e[1]).upper() != 'DESC') + tuple(e[2:]) for e in order_by])

    _FRAMED = {'SUM', 'AVG', 'MIN', 'MAX', 'COUNT', 'FIRST_VALUE', 'LAST_VALUE', 'NTH_VALUE'}

    @staticmethod
    def _frame_bound(bound: str, i: int, n: int) -> int:
        """Map a ROWS frame bound to a partition index."""
        b = ' '.join(bound.upper().split())
        if b == 'UNBOUNDED PRECEDING':
            return 0
        if b == 'UNBOUNDED FOLLOWING':
            return n - 1
        if b == 'CURRENT ROW':
            return i
        parts = b.split()
        if len(parts) == 2 and parts[0].isdigit() and parts[1] in ('PRECEDING', 'FOLLOWING'):
            k = int(parts[0])
            return i - k if parts[1] == 'PRECEDING' else i + k
        raise ValueError(f"Invalid window frame bound: {bound}")

    def _framed_values(self, part: List[Dict[str, Any]], wf: 'WindowFunction',
                       func: Callable, func_name: str) -> List[Any]:
        """Evaluate an aggregate / FIRST_VALUE / LAST_VALUE over a ROWS or RANGE frame per row."""
        n = len(part)
        end = wf.window.frame_end or 'CURRENT ROW'
        from services.data_plane.optional.query.sql_service import _tick
        bounds = (self._range_bounds(part, wf.window, end)
                  if str(wf.window.frame_type).upper() == 'RANGE' else None)
        out = []
        for i in _tick(range(n)):
            if bounds is not None:
                lo, hi = bounds[i]
            else:
                lo = max(0, self._frame_bound(wf.window.frame_start, i, n))
                hi = min(n - 1, self._frame_bound(end, i, n))
            window = part[lo:hi + 1] if lo <= hi else []
            if not window:
                out.append(0 if func_name == 'COUNT' else None)
            else:
                out.append(func(window, wf)[-1])
        return out

    @staticmethod
    def _range_offset(bound: str) -> Optional[Tuple[float, int]]:
        """``n PRECEDING`` / ``n FOLLOWING`` -> (n, -1 | +1); None for other bounds."""
        if bound in ('UNBOUNDED PRECEDING', 'UNBOUNDED FOLLOWING', 'CURRENT ROW'):
            return None
        parts = bound.split()
        if len(parts) == 2 and parts[1] in ('PRECEDING', 'FOLLOWING'):
            try:
                k = float(parts[0]) if not parts[0].isdigit() else int(parts[0])
            except ValueError:
                raise ValueError(f"Invalid RANGE frame bound: {bound}")
            if k < 0:
                raise ValueError("RANGE frame offset must not be negative")
            return k, (-1 if parts[1] == 'PRECEDING' else 1)
        raise ValueError(f"Invalid RANGE frame bound: {bound}")

    def _range_bounds(self, part: List[Dict[str, Any]], window: 'WindowSpec',
                      end: str) -> List[Tuple[int, int]]:
        """Inclusive (lo, hi) partition indexes of a RANGE frame for each row.

        Offsets need exactly one numeric ORDER BY key. The frame holds the
        rows whose key lies within [cur - n, cur + m] (directions flip for
        DESC); CURRENT ROW includes every peer; a NULL-key row's offset
        bound is its NULL peer group, and non-NULL rows never reach NULLs.
        """
        import bisect
        start = ' '.join((window.frame_start or 'UNBOUNDED PRECEDING').upper().split())
        end = ' '.join(end.upper().split())
        so, eo = self._range_offset(start), self._range_offset(end)
        n = len(part)
        spec = self._ext_spec(window.order_by)
        peers: List[Tuple[int, int]] = []
        i = 0
        while i < n:
            s, e = spec.peer_bounds(part, i) if window.order_by else (0, n)
            peers.extend([(s, e)] * (e - i))
            i = e
        ys: List[float] = []
        seg = 0
        col = None
        sign = 1
        if so is not None or eo is not None:
            if len(window.order_by) != 1:
                raise ValueError("RANGE with an offset requires exactly one ORDER BY key")
            col = window.order_by[0][0]
            sign = -1 if str(window.order_by[0][1]).upper() == 'DESC' else 1
            keys = [r.get(col) for r in part]
            for k in keys:
                if k is not None and (isinstance(k, bool) or not isinstance(k, (int, float))):
                    raise ValueError("RANGE with an offset requires a numeric ORDER BY key")
            nn = [j for j, k in enumerate(keys) if k is not None]
            seg = nn[0] if nn else 0
            ys = [sign * keys[j] for j in nn]  # ascending in sort order
        out = []
        for i in range(n):
            ps, pe = peers[i]
            x = part[i].get(col) if col is not None else None
            if start == 'UNBOUNDED PRECEDING':
                lo = 0
            elif so is None or x is None:
                lo = ps
            else:
                lo = seg + bisect.bisect_left(ys, sign * x + so[1] * so[0])
            if end == 'UNBOUNDED FOLLOWING':
                hi = n - 1
            elif eo is None or x is None:
                hi = pe - 1
            else:
                hi = seg + bisect.bisect_right(ys, sign * x + eo[1] * eo[0]) - 1
            out.append((lo, hi))
        return out

    def _partition_rows(
        self,
        rows: List[Dict[str, Any]],
        partition_cols: List[str]
    ) -> Dict[tuple, List[Dict[str, Any]]]:
        """Partition rows by specified columns.

        Args:
            rows: Input rows
            partition_cols: Columns to partition by

        Returns:
            Dict mapping partition key to rows in that partition
        """
        if not partition_cols:
            # No partition - all rows in one group
            return {(): rows}

        from services.data_plane.optional.query.sql_service import _tick
        partitions: Dict[tuple, List[Dict]] = {}
        for row in _tick(rows):
            key = tuple(row.get(col) for col in partition_cols)
            if key not in partitions:
                partitions[key] = []
            partitions[key].append(row)

        return partitions

    def _sort_partition(
        self,
        rows: List[Dict[str, Any]],
        order_by: List[Tuple[str, str]]
    ) -> None:
        """Sort partition rows in-place by ORDER BY columns."""
        # Per-column direction; NULLS LAST for ASC, NULLS FIRST for DESC (PostgreSQL).
        self._ext_spec(order_by).sort_rows(rows)

    # Ranking functions

    def _row_number(
        self,
        rows: List[Dict[str, Any]],
        wf: WindowFunction
    ) -> List[int]:
        """ROW_NUMBER(): Sequential numbers 1, 2, 3, ..."""
        return list(range(1, len(rows) + 1))

    def _rank(
        self,
        rows: List[Dict[str, Any]],
        wf: WindowFunction
    ) -> List[int]:
        """RANK(): Same rank for ties, gaps after ties."""
        if not wf.window.order_by:
            return [1] * len(rows)

        result = []
        prev_key = None
        rank = 1

        for i, row in enumerate(rows):
            key = tuple(row.get(e[0]) for e in wf.window.order_by)
            if key != prev_key:
                rank = i + 1
                prev_key = key
            result.append(rank)

        return result

    def _percent_rank(
        self,
        rows: List[Dict[str, Any]],
        wf: WindowFunction
    ) -> List[float]:
        """PERCENT_RANK(): (rank - 1) / (n - 1); 0.0 for a one-row partition."""
        n = len(rows)
        if n <= 1:
            return [0.0] * n
        return [(r - 1) / (n - 1) for r in self._rank(rows, wf)]

    def _cume_dist(
        self,
        rows: List[Dict[str, Any]],
        wf: WindowFunction
    ) -> List[float]:
        """CUME_DIST(): (index of the last peer + 1) / n; no ORDER BY means
        every row is a peer (1.0)."""
        n = len(rows)
        if not wf.window.order_by:
            return [1.0] * n
        keys = [tuple(row.get(e[0]) for e in wf.window.order_by) for row in rows]
        result = [0.0] * n
        i = 0
        while i < n:
            j = i
            while j + 1 < n and keys[j + 1] == keys[i]:
                j += 1
            for k in range(i, j + 1):
                result[k] = (j + 1) / n
            i = j + 1
        return result

    def _dense_rank(
        self,
        rows: List[Dict[str, Any]],
        wf: WindowFunction
    ) -> List[int]:
        """DENSE_RANK(): Same rank for ties, no gaps."""
        if not wf.window.order_by:
            return [1] * len(rows)

        result = []
        prev_key = None
        rank = 0

        for row in rows:
            key = tuple(row.get(e[0]) for e in wf.window.order_by)
            if key != prev_key:
                rank += 1
                prev_key = key
            result.append(rank)

        return result

    def _ntile(
        self,
        rows: List[Dict[str, Any]],
        wf: WindowFunction
    ) -> List[int]:
        """NTILE(n): Divide into n buckets."""
        # Get n from column (which is the argument)
        n = int(wf.column) if wf.column else 4
        n = max(1, n)

        result = []
        row_count = len(rows)
        bucket_size = row_count // n
        remainder = row_count % n

        bucket = 1
        count = 0
        threshold = bucket_size + (1 if remainder > 0 else 0)

        for _ in rows:
            result.append(bucket)
            count += 1
            if count >= threshold:
                bucket += 1
                count = 0
                if bucket <= remainder:
                    threshold = bucket_size + 1
                else:
                    threshold = bucket_size

        return result

    # Value functions

    def _shifted(self, rows: List[Dict[str, Any]], wf: WindowFunction,
                 step: int) -> List[Optional[Any]]:
        """Value ``wf.offset`` rows away (``step`` -1 back, +1 ahead), else
        the row's default (``wf.default_column``) or NULL."""
        col, off, dcol = wf.column, wf.offset, wf.default_column
        n = len(rows)
        out = []
        for i in range(n):
            j = i + step * off
            if 0 <= j < n:
                out.append(rows[j].get(col))
            else:
                out.append(rows[i].get(dcol) if dcol is not None else None)
        return out

    def _lag(self, rows: List[Dict[str, Any]], wf: WindowFunction) -> List[Optional[Any]]:
        """LAG(col [, offset [, default]]): value ``offset`` rows back."""
        return self._shifted(rows, wf, -1)

    def _lead(self, rows: List[Dict[str, Any]], wf: WindowFunction) -> List[Optional[Any]]:
        """LEAD(col [, offset [, default]]): value ``offset`` rows ahead."""
        return self._shifted(rows, wf, 1)

    def _nth_value(self, rows: List[Dict[str, Any]], wf: WindowFunction) -> List[Optional[Any]]:
        """NTH_VALUE(col, n): per row, the n-th row of the frame that starts
        at the first row and ends at that row (NULL while shorter); peer and
        explicit frames are applied by the caller."""
        k = wf.offset - 1
        v = rows[k].get(wf.column) if k < len(rows) else None
        return [v if i >= k else None for i in range(len(rows))]

    def _first_value(
        self,
        rows: List[Dict[str, Any]],
        wf: WindowFunction
    ) -> List[Any]:
        """FIRST_VALUE(col): First value in partition."""
        col = wf.column
        if not rows:
            return []
        first_val = rows[0].get(col)
        return [first_val] * len(rows)

    def _last_value(
        self,
        rows: List[Dict[str, Any]],
        wf: WindowFunction
    ) -> List[Any]:
        """LAST_VALUE(col): last value of the frame."""
        col = wf.column
        if not rows:
            return []
        # Per row, the last row so far: the caller widens it to the frame
        # (peers, whole partition without ORDER BY, or an explicit frame).
        return [r.get(col) for r in rows]

    # Aggregate window functions

    def _window_sum(
        self,
        rows: List[Dict[str, Any]],
        wf: WindowFunction
    ) -> List[float]:
        """SUM() as window function (running sum)."""
        col = wf.column
        result = []
        running_sum = None  # SUM over no non-NULL values is NULL

        for row in rows:
            val = row.get(col)
            if val is not None:
                if isinstance(val, (str, bytes)):
                    deny = getattr(val, '_deny', None)  # masked column value
                    if deny is not None:
                        deny()
                    raise ValueError("SUM() OVER: non-numeric value")
                running_sum = val if running_sum is None else running_sum + val
            result.append(running_sum)

        return result

    def _window_avg(
        self,
        rows: List[Dict[str, Any]],
        wf: WindowFunction
    ) -> List[Optional[float]]:
        """AVG() as window function (running average)."""
        col = wf.column
        result = []
        running_sum = 0
        count = 0

        for row in rows:
            val = row.get(col)
            if val is not None:
                running_sum += val
                count += 1
            result.append(running_sum / count if count > 0 else None)

        return result

    def _window_min(
        self,
        rows: List[Dict[str, Any]],
        wf: WindowFunction
    ) -> List[Optional[Any]]:
        """MIN() as window function (running min)."""
        col = wf.column
        result = []
        running_min = None

        for row in rows:
            val = row.get(col)
            if val is not None:
                if running_min is None or _nan_last_key(val) < _nan_last_key(running_min):  # AUD32-3-WIN
                    running_min = val
            result.append(running_min)

        return result

    def _window_max(
        self,
        rows: List[Dict[str, Any]],
        wf: WindowFunction
    ) -> List[Optional[Any]]:
        """MAX() as window function (running max)."""
        col = wf.column
        result = []
        running_max = None

        for row in rows:
            val = row.get(col)
            if val is not None:
                if running_max is None or _nan_last_key(val) > _nan_last_key(running_max):  # AUD32-3-WIN
                    running_max = val
            result.append(running_max)

        return result

    def _window_count(
        self,
        rows: List[Dict[str, Any]],
        wf: WindowFunction
    ) -> List[int]:
        """COUNT() as window function (running count)."""
        col = wf.column
        result = []
        count = 0

        for row in rows:
            if col is None or col == '*':
                count += 1
            else:
                val = row.get(col)
                if val is not None:
                    count += 1
            result.append(count)

        return result
