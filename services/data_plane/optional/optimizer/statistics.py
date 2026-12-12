# Query Optimizer Statistics Collection
# Phase 8.6: Statistics for cost-based optimization

import random
import threading
import math
from collections import Counter
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple
from datetime import datetime


@dataclass
class HistogramBucket:
    """A single bucket in an equi-depth histogram.

    Attributes:
        lower_bound: Lower bound of the bucket (inclusive).
        upper_bound: Upper bound of the bucket (inclusive).
        row_count: Number of rows falling into this bucket.
        distinct_count: Number of distinct values in this bucket.
    """
    lower_bound: Any
    upper_bound: Any
    row_count: int = 0
    distinct_count: int = 0


@dataclass
class Histogram:
    """Equi-depth histogram for selectivity estimation.

    An equi-depth histogram divides the data into buckets of approximately
    equal row counts, enabling more accurate selectivity estimates than
    simple uniform distribution assumptions.

    Attributes:
        column: Column name this histogram is for.
        buckets: List of histogram buckets sorted by value range.
        total_rows: Total number of non-null rows represented.
        null_count: Number of null values in the column.
    """
    column: str
    buckets: List[HistogramBucket] = field(default_factory=list)
    total_rows: int = 0
    null_count: int = 0

    def estimate_equality_selectivity(self, value: Any) -> float:
        """Estimate selectivity for an equality predicate (column = value).

        Uses the histogram bucket containing the value to estimate the
        probability that a random row matches the equality condition.

        Args:
            value: The value to match against.

        Returns:
            Estimated selectivity as a fraction between 0 and 1.
        """
        if self.total_rows == 0:
            return 0.1

        for bucket in self.buckets:
            try:
                if bucket.lower_bound <= value <= bucket.upper_bound:
                    if bucket.distinct_count > 0:
                        # Assume uniform distribution within bucket
                        return (bucket.row_count / bucket.distinct_count) / self.total_rows
                    return bucket.row_count / self.total_rows
            except TypeError:
                continue

        # Value not found in any bucket
        return 1.0 / max(self.total_rows, 1)

    def estimate_range_selectivity(
        self,
        operator: str,
        value: Any
    ) -> float:
        """Estimate selectivity for a range predicate (column op value).

        Walks through the histogram buckets to count the fraction of rows
        that satisfy the range condition.

        Args:
            operator: Comparison operator ('>', '>=', '<', '<=').
            value: The comparison value.

        Returns:
            Estimated selectivity as a fraction between 0 and 1.
        """
        if self.total_rows == 0 or not self.buckets:
            return 0.3

        matching_rows = 0

        for bucket in self.buckets:
            try:
                if operator in ('>', '>='):
                    if bucket.lower_bound >= value:
                        # Entire bucket is above the value
                        matching_rows += bucket.row_count
                    elif bucket.upper_bound >= value:
                        # Partial bucket overlap -- interpolate
                        range_size = bucket.upper_bound - bucket.lower_bound
                        if range_size > 0:
                            fraction = (bucket.upper_bound - value) / range_size
                        else:
                            fraction = 0.5
                        matching_rows += bucket.row_count * max(0.0, min(1.0, fraction))
                elif operator in ('<', '<='):
                    if bucket.upper_bound <= value:
                        # Entire bucket is below the value
                        matching_rows += bucket.row_count
                    elif bucket.lower_bound <= value:
                        # Partial bucket overlap -- interpolate
                        range_size = bucket.upper_bound - bucket.lower_bound
                        if range_size > 0:
                            fraction = (value - bucket.lower_bound) / range_size
                        else:
                            fraction = 0.5
                        matching_rows += bucket.row_count * max(0.0, min(1.0, fraction))
            except TypeError:
                # Non-comparable types, assume half the bucket matches
                matching_rows += bucket.row_count * 0.5

        selectivity = matching_rows / self.total_rows
        return max(0.0, min(1.0, selectivity))

    def estimate_between_selectivity(
        self,
        low_value: Any,
        high_value: Any
    ) -> float:
        """Estimate selectivity for a BETWEEN predicate.

        Counts the fraction of rows in buckets that overlap with [low, high].

        Args:
            low_value: Lower bound of the range (inclusive).
            high_value: Upper bound of the range (inclusive).

        Returns:
            Estimated selectivity as a fraction between 0 and 1.
        """
        if self.total_rows == 0 or not self.buckets:
            return 0.3

        matching_rows = 0

        for bucket in self.buckets:
            try:
                if bucket.lower_bound >= low_value and bucket.upper_bound <= high_value:
                    # Entire bucket is within range
                    matching_rows += bucket.row_count
                elif bucket.upper_bound < low_value or bucket.lower_bound > high_value:
                    # Bucket is completely outside range
                    continue
                else:
                    # Partial overlap -- interpolate
                    bucket_range = bucket.upper_bound - bucket.lower_bound
                    if bucket_range > 0:
                        overlap_low = max(bucket.lower_bound, low_value)
                        overlap_high = min(bucket.upper_bound, high_value)
                        fraction = (overlap_high - overlap_low) / bucket_range
                    else:
                        fraction = 0.5
                    matching_rows += bucket.row_count * max(0.0, min(1.0, fraction))
            except TypeError:
                matching_rows += bucket.row_count * 0.5

        selectivity = matching_rows / self.total_rows
        return max(0.0, min(1.0, selectivity))


@dataclass
class ColumnStatistics:
    """Statistics for a single column."""
    column: str
    null_count: int = 0
    distinct_count: int = 0
    min_value: Optional[Any] = None
    max_value: Optional[Any] = None
    avg_length: float = 0.0  # For string columns
    histogram: List[Tuple[Any, int]] = field(default_factory=list)  # (bucket_bound, count)
    equi_depth_histogram: Optional[Histogram] = None
    most_common: Dict[Any, int] = field(default_factory=dict)  # value -> frequency
    non_null_count: int = 0

    def estimate_equality(self, value: Any) -> Optional[float]:
        """Estimate ``column = value`` from most-common values and distinct count.

        Returns None when there is no frequency information.
        """
        total = self.non_null_count + self.null_count
        if total == 0 or self.distinct_count == 0:
            return None
        try:
            if value in self.most_common:
                return self.most_common[value] / total
        except TypeError:
            return None
        rest_rows = self.non_null_count - sum(self.most_common.values())
        rest_distinct = self.distinct_count - len(self.most_common)
        if rest_rows <= 0 or rest_distinct <= 0:
            return 0.0
        return (rest_rows / rest_distinct) / total


@dataclass
class TableStatistics:
    """Statistics for a table."""
    table: str
    row_count: int = 0
    avg_row_size: int = 100  # Estimated bytes per row
    columns: Dict[str, ColumnStatistics] = field(default_factory=dict)
    last_analyzed: Optional[datetime] = None
    sample_size: int = 0  # rows the column statistics were built from (AUD15-8)

    def get_selectivity(self, column: str, operator: str, value: Any) -> float:
        """Estimate selectivity of a predicate.

        Selectivity is the fraction of rows that match the predicate (0 to 1).
        When an equi-depth histogram is available for the column, it is used
        for more accurate estimation. Otherwise, falls back to uniform
        distribution assumptions using min/max/distinct statistics.

        Args:
            column: Column name
            operator: Comparison operator
            value: Comparison value

        Returns:
            Estimated selectivity (fraction of rows matching)
        """
        if column not in self.columns:
            # No statistics, assume 10% selectivity
            return 0.1

        col_stats = self.columns[column]

        if col_stats.distinct_count == 0:
            return 0.1

        # Use histogram-based estimation when available
        if col_stats.equi_depth_histogram is not None:
            hist = col_stats.equi_depth_histogram
            eq = col_stats.estimate_equality(value) if operator in ('=', '!=') else None
            if eq is not None:
                return eq if operator == '=' else 1.0 - eq
            if operator == '=':
                return hist.estimate_equality_selectivity(value)
            elif operator == '!=':
                return 1.0 - hist.estimate_equality_selectivity(value)
            elif operator in ('>', '>=', '<', '<='):
                return hist.estimate_range_selectivity(operator, value)
            elif operator == 'BETWEEN' and isinstance(value, (list, tuple)) and len(value) == 2:
                return hist.estimate_between_selectivity(value[0], value[1])

        # Fallback: uniform distribution assumptions
        eq = col_stats.estimate_equality(value) if operator in ('=', '!=') else None
        if eq is not None:
            return eq if operator == '=' else 1.0 - eq
        if operator == '=':
            return 1.0 / col_stats.distinct_count
        elif operator == '!=':
            return 1.0 - (1.0 / col_stats.distinct_count)
        elif operator in ('>', '>=', '<', '<='):
            # Range selectivity estimation
            if col_stats.min_value is None or col_stats.max_value is None:
                return 0.3
            try:
                range_size = col_stats.max_value - col_stats.min_value
                if range_size == 0:
                    return 0.5
                if operator in ('>', '>='):
                    fraction = (col_stats.max_value - value) / range_size
                else:
                    fraction = (value - col_stats.min_value) / range_size
                return max(0.0, min(1.0, fraction))
            except TypeError:
                return 0.3

        return 0.1  # Default


class StatisticsCollector:
    """Collects and maintains table statistics.

    Staleness is tracked per table by a modification counter. The engine
    calls ``note_table_modified(table, n_rows)`` after committed DML; the
    counter advances and the next ``get_or_collect`` re-analyzes lazily
    (O(1) check, no table scan, when nothing changed). Once a table has
    received a hook signal it is "tracked" and the scan is skipped entirely.

    Untracked tables (hook not wired) never scan per plan: only the O(1)
    ``storage.count()`` row-count signal is checked, so a same-count
    UPDATE stays stale until ANALYZE or the hook. Wire the hook for
    precise invalidation.
    """

    MCV_SIZE = 10
    #: AUD15-8: at most this many rows are kept per ANALYZE. Larger tables
    #: are streamed (``begin_scan`` when the storage has it) through a
    #: deterministic reservoir sample, so memory stays bounded; ``row_count``
    #: is still the exact number of rows scanned, while column statistics
    #: (nulls, distinct, MCV, histogram) describe the sample. Selectivities
    #: are fractions, so they stay comparable.
    MAX_ANALYZE_ROWS = 100_000

    def __init__(self, storage_service, catalog_service,
                 max_analyze_rows: Optional[int] = None):
        self._storage = storage_service
        self._catalog = catalog_service
        self._stats: Dict[str, TableStatistics] = {}
        self._mod_counter: Dict[str, int] = {}
        self._analyzed_at: Dict[str, int] = {}
        self._tracked: set = set()
        # AUD15-8: guards _stats, _mod_counter, _analyzed_at and _tracked.
        # Never held across a storage scan.
        self._lock = threading.RLock()
        cap = self.MAX_ANALYZE_ROWS if max_analyze_rows is None else int(max_analyze_rows)
        if cap < 1:
            raise ValueError("max_analyze_rows must be >= 1")
        self._max_rows = cap

    @property
    def max_analyze_rows(self) -> int:
        """Row cap per ANALYZE (reservoir sample size)."""
        return self._max_rows

    def note_table_modified(self, table: str, n_rows: int = 1) -> None:
        """Signal that committed DML changed ``n_rows`` rows of ``table``.

        Cheap (O(1)); stats are recomputed lazily on the next plan.
        A call with ``n_rows <= 0`` still marks the table as tracked.

        Args:
            table: Table name
            n_rows: Number of rows inserted/updated/deleted
        """
        with self._lock:
            self._tracked.add(table)
            if n_rows > 0:
                self._mod_counter[table] = self._mod_counter.get(table, 0) + int(n_rows)

    def modification_count(self, table: str) -> int:
        """Total rows reported modified for ``table`` via the hook."""
        with self._lock:
            return self._mod_counter.get(table, 0)

    def _sample_rows(self, table: str) -> Tuple[List[Dict[str, Any]], int]:
        """Return (at most ``max_analyze_rows`` rows, total row count).

        Streams via ``begin_scan`` when available; otherwise falls back to
        ``read`` (whose result is still reduced to the sample before the
        per-column work).
        """
        cap = self._max_rows
        begin = getattr(self._storage, 'begin_scan', None)
        # AUD15-8-F1 r3: a binary-page file scan raises
        # ScanConcurrentModificationError when a concurrent rewrite GCs a
        # TOAST chunk it still needs. Retry the scan once, then fall back to
        # a full read() so ANALYZE never fails on a concurrent write.
        for _attempt in range(2):
            cursor = None
            if callable(begin):
                try:
                    cursor = begin(table)
                except NotImplementedError:
                    cursor = None
            if cursor is None:
                break
            try:
                return self._reservoir(cursor, cap)
            except Exception as e:  # noqa: BLE001
                if type(e).__name__ != 'ScanConcurrentModificationError':
                    raise
            finally:
                close = getattr(cursor, 'close', None)
                if callable(close):
                    try:
                        close()
                    except Exception:  # noqa: BLE001
                        pass
        return self._reservoir(self._storage.read(table) or [], cap)

    @staticmethod
    def _reservoir(source: Any, cap: int) -> Tuple[List[Dict[str, Any]], int]:
        """Reservoir-sample ``source`` to ``cap`` rows (seeded, deterministic)."""
        rng = random.Random(0)
        sample: List[Dict[str, Any]] = []
        total = 0
        for row in source:
            total += 1
            if len(sample) < cap:
                sample.append(row)
            else:
                j = rng.randrange(total)
                if j < cap:
                    sample[j] = row
        return sample, total

    def analyze(self, table: str) -> TableStatistics:
        """Analyze a table and collect statistics.

        At most ``max_analyze_rows`` rows are kept (reservoir sample); see
        ``MAX_ANALYZE_ROWS``. Thread-safe: the scan runs without the lock and
        the result is published under it.

        Args:
            table: Table name

        Returns:
            Collected statistics
        """
        with self._lock:
            mark = self._mod_counter.get(table, 0)
        rows, total = self._sample_rows(table)

        stats = TableStatistics(
            table=table,
            row_count=total,
            last_analyzed=datetime.now(),
            sample_size=len(rows),
        )

        if rows:
            schema = self._catalog.get_schema(table) or {}
            for col_name in schema.keys():
                stats.columns[col_name] = self._analyze_column(rows, col_name)
            stats.avg_row_size = sum(
                self._estimate_value_size(v) for v in rows[0].values()
            )

        with self._lock:
            # A newer analyze (taken at a later mark) wins over this one.
            if self._analyzed_at.get(table, -1) <= mark or table not in self._stats:
                self._analyzed_at[table] = mark
                self._stats[table] = stats
        return stats

    def _analyze_column(
        self,
        rows: List[Dict],
        column: str,
        num_histogram_buckets: int = 10
    ) -> ColumnStatistics:
        """Analyze a single column.

        Collects basic statistics (nulls, distinct count, min, max) and
        builds an equi-depth histogram when the column values are sortable.

        Args:
            rows: Table rows
            column: Column name
            num_histogram_buckets: Number of buckets for the equi-depth histogram

        Returns:
            Column statistics including histogram when possible
        """
        values = [row.get(column) for row in rows]

        # Count nulls
        null_count = sum(1 for v in values if v is None)
        non_null = [v for v in values if v is not None]

        # Count distinct values and keep the most common ones (MCV list)
        most_common: Dict[Any, int] = {}
        try:
            freq = Counter(non_null)
            distinct_count = len(freq)
            for v, n in freq.most_common(self.MCV_SIZE):
                if n > 1:
                    most_common[v] = n
        except TypeError:
            # Unhashable values
            distinct_count = len(non_null)

        # Min/max
        min_value = None
        max_value = None
        if non_null:
            try:
                min_value = min(non_null)
                max_value = max(non_null)
            except TypeError:
                pass

        # Average length for strings
        avg_length = 0.0
        string_values = [v for v in non_null if isinstance(v, str)]
        if string_values:
            avg_length = sum(len(v) for v in string_values) / len(string_values)

        # Build equi-depth histogram
        histogram = self._build_equi_depth_histogram(
            column, non_null, null_count, num_histogram_buckets
        )

        return ColumnStatistics(
            column=column,
            null_count=null_count,
            distinct_count=distinct_count,
            min_value=min_value,
            max_value=max_value,
            avg_length=avg_length,
            equi_depth_histogram=histogram,
            most_common=most_common,
            non_null_count=len(non_null)
        )

    def _build_equi_depth_histogram(
        self,
        column: str,
        non_null_values: List[Any],
        null_count: int,
        num_buckets: int = 10
    ) -> Optional[Histogram]:
        """Build an equi-depth histogram from column values.

        Sorts the non-null values and divides them into approximately
        equal-sized buckets. Each bucket records its value range, row count,
        and distinct value count.

        Args:
            column: Column name.
            non_null_values: List of non-null values for the column.
            null_count: Number of null values.
            num_buckets: Desired number of histogram buckets.

        Returns:
            An equi-depth Histogram, or None if values are not sortable
            or the column has no data.
        """
        if not non_null_values:
            return None

        # Try to sort values -- not all types are comparable
        try:
            sorted_values = sorted(non_null_values)
        except TypeError:
            return None

        total_rows = len(sorted_values)
        num_buckets = min(num_buckets, total_rows)
        if num_buckets <= 0:
            return None

        rows_per_bucket = math.ceil(total_rows / num_buckets)
        buckets: List[HistogramBucket] = []

        for i in range(0, total_rows, rows_per_bucket):
            bucket_values = sorted_values[i:i + rows_per_bucket]
            if not bucket_values:
                continue

            try:
                distinct_in_bucket = len(set(bucket_values))
            except TypeError:
                distinct_in_bucket = len(bucket_values)

            buckets.append(HistogramBucket(
                lower_bound=bucket_values[0],
                upper_bound=bucket_values[-1],
                row_count=len(bucket_values),
                distinct_count=distinct_in_bucket
            ))

        return Histogram(
            column=column,
            buckets=buckets,
            total_rows=total_rows,
            null_count=null_count
        )

    def _estimate_value_size(self, value: Any) -> int:
        """Estimate memory size of a value in bytes."""
        if value is None:
            return 0
        elif isinstance(value, bool):
            return 1
        elif isinstance(value, int):
            return 8
        elif isinstance(value, float):
            return 8
        elif isinstance(value, str):
            return len(value.encode('utf-8'))
        elif isinstance(value, (list, dict)):
            return 100  # Rough estimate
        else:
            return 50  # Default

    def get_stats(self, table: str) -> Optional[TableStatistics]:
        """Get cached statistics for a table.

        Args:
            table: Table name

        Returns:
            Cached statistics or None
        """
        with self._lock:
            return self._stats.get(table)

    def get_or_collect(self, table: str) -> TableStatistics:
        """Get statistics, collecting if not cached.

        Args:
            table: Table name

        Returns:
            Table statistics
        """
        with self._lock:
            cached = self._stats.get(table)
            tracked = table in self._tracked
            stale = self._mod_counter.get(table, 0) != self._analyzed_at.get(table, -1)
        if cached is None:
            return self.analyze(table)
        if tracked:
            return self.analyze(table) if stale else cached
        # Untracked: O(1) row-count signal only; never scan per plan.
        count_fn = getattr(self._storage, 'count', None)
        if count_fn is None:
            return cached
        try:
            n = count_fn(table)
        except Exception:
            return cached
        if n != cached.row_count:
            return self.analyze(table)
        return cached

    def invalidate(self, table: str) -> None:
        """Invalidate cached statistics for a table.

        Args:
            table: Table name
        """
        with self._lock:
            self._stats.pop(table, None)
            self._analyzed_at.pop(table, None)
