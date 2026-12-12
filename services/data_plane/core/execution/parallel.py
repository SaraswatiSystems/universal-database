# Parallel Query Execution Module
#
# Provides true CPU-parallel query execution using multiprocessing to bypass
# the GIL.  Supports parallel scan, aggregate, sort, and hash join operations.
# Falls back gracefully to sequential execution when multiprocessing is
# unavailable or when datasets are too small to benefit from parallelism.

import heapq
import logging
import math
import os
import time
from collections import defaultdict
from dataclasses import dataclass, field
from typing import (
    Any,
    Callable,
    Dict,
    List,
    Optional,
    Tuple,
)

try:
    import multiprocessing
    from multiprocessing import Pool
    _MP_AVAILABLE = True
except ImportError:
    _MP_AVAILABLE = False

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Module-level worker functions (must be picklable)
# ---------------------------------------------------------------------------

def _worker_filter(args: Tuple[List[Dict[str, Any]], Optional[Callable]]) -> List[Dict[str, Any]]:
    """Apply a filter function to a partition of rows.

    Args:
        args: Tuple of (partition, filter_fn).  filter_fn may be None
              (match all).

    Returns:
        Filtered rows from the partition.
    """
    partition, filter_fn = args
    if filter_fn is None:
        return partition
    return [row for row in partition if filter_fn(row)]


def _worker_filter_project(
    args: Tuple[List[Dict[str, Any]], List[str], Optional[Callable]]
) -> List[Dict[str, Any]]:
    """Apply a filter and column projection to a partition of rows.

    Args:
        args: Tuple of (partition, columns, filter_fn).

    Returns:
        Filtered and projected rows from the partition.
    """
    partition, columns, filter_fn = args
    results = []
    for row in partition:
        if filter_fn is not None and not filter_fn(row):
            continue
        results.append({col: row.get(col) for col in columns})
    return results


def _worker_sort(
    args: Tuple[List[Dict[str, Any]], List[Tuple[str, bool]]]
) -> List[Dict[str, Any]]:
    """Sort a partition of rows by the given sort keys.

    Args:
        args: Tuple of (partition, sort_keys) where each sort_key is
              (column_name, ascending).

    Returns:
        Sorted partition.
    """
    partition, sort_keys = args
    if not partition:
        return partition

    def make_sort_key(row: Dict[str, Any]) -> tuple:
        key_parts = []
        for col, ascending in sort_keys:
            val = row.get(col)
            if val is None:
                # Nones sort last for ascending, first for descending
                key_parts.append((1 if ascending else 0, None))
            else:
                key_parts.append((0 if ascending else 1, val if ascending else _negate(val)))
        return tuple(key_parts)

    return sorted(partition, key=make_sort_key)


def _negate(val: Any) -> Any:
    """Negate a value for reverse sorting.

    Args:
        val: A value to negate.

    Returns:
        Negated value for numeric types, or the original value.
    """
    if isinstance(val, (int, float)):
        return -val
    return val


def _worker_partial_aggregate(
    args: Tuple[List[Dict[str, Any]], List[Dict[str, Any]], Optional[List[str]]]
) -> Dict[str, Any]:
    """Compute partial aggregates on a partition.

    Args:
        args: Tuple of (partition, agg_specs, group_by).
              Each agg_spec is a dict with keys: 'function', 'column', 'alias'.
              group_by is an optional list of column names.

    Returns:
        Dict containing partial aggregate results keyed by group.
    """
    partition, agg_specs, group_by = args

    groups: Dict[tuple, Dict[str, Any]] = defaultdict(lambda: {})

    for row in partition:
        if group_by:
            group_key = tuple(row.get(col) for col in group_by)
        else:
            group_key = ()

        bucket = groups[group_key]
        if not bucket:
            # Initialise the bucket
            if group_by:
                for col in group_by:
                    bucket[f"_grp_{col}"] = row.get(col)
            for spec in agg_specs:
                alias = spec.get("alias", f"{spec['function']}_{spec.get('column', '')}")
                func = spec["function"].upper()
                if func == "COUNT":
                    bucket[f"_cnt_{alias}"] = 0
                elif func == "SUM":
                    bucket[f"_sum_{alias}"] = 0
                elif func == "AVG":
                    bucket[f"_sum_{alias}"] = 0
                    bucket[f"_cnt_{alias}"] = 0
                elif func == "MIN":
                    bucket[f"_min_{alias}"] = None
                elif func == "MAX":
                    bucket[f"_max_{alias}"] = None
                elif func == "STDDEV":
                    bucket[f"_sum_{alias}"] = 0
                    bucket[f"_sum_sq_{alias}"] = 0
                    bucket[f"_cnt_{alias}"] = 0

        for spec in agg_specs:
            alias = spec.get("alias", f"{spec['function']}_{spec.get('column', '')}")
            func = spec["function"].upper()
            col = spec.get("column")
            val = row.get(col) if col else None

            if func == "COUNT":
                if col is None or val is not None:
                    bucket[f"_cnt_{alias}"] += 1
            elif func == "SUM":
                if val is not None:
                    bucket[f"_sum_{alias}"] += val
            elif func == "AVG":
                if val is not None:
                    bucket[f"_sum_{alias}"] += val
                    bucket[f"_cnt_{alias}"] += 1
            elif func == "MIN":
                if val is not None:
                    cur = bucket[f"_min_{alias}"]
                    if cur is None or val < cur:
                        bucket[f"_min_{alias}"] = val
            elif func == "MAX":
                if val is not None:
                    cur = bucket[f"_max_{alias}"]
                    if cur is None or val > cur:
                        bucket[f"_max_{alias}"] = val
            elif func == "STDDEV":
                if val is not None:
                    bucket[f"_sum_{alias}"] += val
                    bucket[f"_sum_sq_{alias}"] += val * val
                    bucket[f"_cnt_{alias}"] += 1

    return {"groups": {str(k): v for k, v in groups.items()}, "group_keys": group_by}


def _worker_hash_join(
    args: Tuple[
        List[Dict[str, Any]],
        Dict[Any, List[Dict[str, Any]]],
        str,
        str,
        str,
    ]
) -> List[Dict[str, Any]]:
    """Probe a hash table with a partition of left rows to produce join results.

    Args:
        args: Tuple of (left_partition, hash_table, left_key, right_key, join_type).

    Returns:
        Joined rows from this partition.
    """
    left_partition, hash_table, left_key, right_key, join_type = args
    results = []

    for left_row in left_partition:
        lk = left_row.get(left_key)
        matches = hash_table.get(lk, [])

        if matches:
            for right_row in matches:
                merged = {}
                for k, v in left_row.items():
                    merged[k] = v
                for k, v in right_row.items():
                    if k in merged:
                        merged[f"right_{k}"] = v
                    else:
                        merged[k] = v
                results.append(merged)
        elif join_type in ("LEFT", "left"):
            merged = dict(left_row)
            results.append(merged)

    return results


# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

@dataclass
class ParallelExecutionConfig:
    """Configuration for parallel query execution.

    Attributes:
        max_workers: Maximum number of worker processes.  Defaults to
            the number of available CPUs.
        min_partition_size: Minimum row count below which parallelism is
            not used (overhead would exceed benefit).
        chunk_size: Target number of rows per partition.
        enable_parallel_scan: Allow parallel table scans.
        enable_parallel_aggregate: Allow parallel aggregation.
        enable_parallel_sort: Allow parallel sort.
        enable_parallel_join: Allow parallel hash joins.
        memory_limit_mb: Soft memory limit in megabytes across all workers.
    """

    max_workers: int = field(default_factory=lambda: os.cpu_count() or 4)
    min_partition_size: int = 1000
    chunk_size: int = 5000
    enable_parallel_scan: bool = True
    enable_parallel_aggregate: bool = True
    enable_parallel_sort: bool = True
    enable_parallel_join: bool = True
    memory_limit_mb: int = 256


# ---------------------------------------------------------------------------
# DataPartitioner
# ---------------------------------------------------------------------------

class DataPartitioner:
    """Splits data into chunks suitable for parallel processing.

    Supports both contiguous (range) partitioning and hash-based
    partitioning on a key column.
    """

    def partition_rows(
        self,
        rows: List[Dict[str, Any]],
        num_partitions: int,
    ) -> List[List[Dict[str, Any]]]:
        """Partition rows into roughly equal contiguous chunks.

        Args:
            rows: The rows to partition.
            num_partitions: Desired number of partitions.

        Returns:
            A list of partitions, each being a list of row dicts.
        """
        if num_partitions <= 0:
            num_partitions = 1
        if not rows:
            return [[] for _ in range(num_partitions)]

        n = len(rows)
        chunk = max(1, math.ceil(n / num_partitions))
        partitions = []
        for i in range(0, n, chunk):
            partitions.append(rows[i : i + chunk])
        # Pad with empty lists if fewer partitions were created
        while len(partitions) < num_partitions:
            partitions.append([])
        return partitions

    def partition_by_key(
        self,
        rows: List[Dict[str, Any]],
        key: str,
        num_partitions: int,
    ) -> List[List[Dict[str, Any]]]:
        """Partition rows by hashing a key column.

        Rows with the same key value always land in the same partition,
        which is important for group-by and join operations.

        Args:
            rows: The rows to partition.
            key: The column name to hash on.
            num_partitions: Desired number of partitions.

        Returns:
            A list of partitions, each being a list of row dicts.
        """
        if num_partitions <= 0:
            num_partitions = 1

        partitions: List[List[Dict[str, Any]]] = [[] for _ in range(num_partitions)]
        for row in rows:
            h = hash(row.get(key)) % num_partitions
            partitions[h].append(row)
        return partitions

    def estimate_partitions(
        self,
        row_count: int,
        config: ParallelExecutionConfig,
    ) -> int:
        """Determine the optimal number of partitions.

        Uses the row count, chunk size, and max workers to decide.

        Args:
            row_count: Number of rows in the dataset.
            config: Parallel execution configuration.

        Returns:
            Recommended number of partitions (>= 1).
        """
        if row_count < config.min_partition_size:
            return 1
        desired = max(1, math.ceil(row_count / config.chunk_size))
        return min(desired, config.max_workers)


# ---------------------------------------------------------------------------
# ParallelScanner
# ---------------------------------------------------------------------------

class ParallelScanner:
    """Performs parallel table scans using a multiprocessing pool.

    Falls back to single-threaded execution when the dataset is small
    or multiprocessing is unavailable.
    """

    def __init__(self) -> None:
        self._partitioner = DataPartitioner()

    def parallel_scan(
        self,
        table_data: List[Dict[str, Any]],
        filter_fn: Optional[Callable[[Dict[str, Any]], bool]],
        num_workers: int,
    ) -> List[Dict[str, Any]]:
        """Scan a table in parallel, applying an optional filter.

        Args:
            table_data: All rows of the table.
            filter_fn: Optional predicate returning True for rows to keep.
                       Must be a module-level function or functools.partial
                       (not a closure) for pickling.
            num_workers: Number of worker processes to use.

        Returns:
            Filtered rows from the table.
        """
        if not table_data:
            return []

        if num_workers <= 1 or not _MP_AVAILABLE:
            return _worker_filter((table_data, filter_fn))

        partitions = self._partitioner.partition_rows(table_data, num_workers)
        work_items = [(p, filter_fn) for p in partitions if p]

        if not work_items:
            return []

        try:
            with Pool(processes=min(num_workers, len(work_items))) as pool:
                results = pool.map(_worker_filter, work_items)
            merged: List[Dict[str, Any]] = []
            for part in results:
                merged.extend(part)
            return merged
        except Exception as exc:
            logger.warning("Parallel scan failed, falling back to sequential: %s", exc)
            return _worker_filter((table_data, filter_fn))

    def parallel_scan_with_projection(
        self,
        table_data: List[Dict[str, Any]],
        columns: List[str],
        filter_fn: Optional[Callable[[Dict[str, Any]], bool]],
        num_workers: int,
    ) -> List[Dict[str, Any]]:
        """Scan a table in parallel with filter and column projection.

        Args:
            table_data: All rows of the table.
            columns: List of column names to project.
            filter_fn: Optional predicate for row filtering.
            num_workers: Number of worker processes.

        Returns:
            Filtered and projected rows.
        """
        if not table_data:
            return []

        if num_workers <= 1 or not _MP_AVAILABLE:
            return _worker_filter_project((table_data, columns, filter_fn))

        partitions = self._partitioner.partition_rows(table_data, num_workers)
        work_items = [(p, columns, filter_fn) for p in partitions if p]

        if not work_items:
            return []

        try:
            with Pool(processes=min(num_workers, len(work_items))) as pool:
                results = pool.map(_worker_filter_project, work_items)
            merged: List[Dict[str, Any]] = []
            for part in results:
                merged.extend(part)
            return merged
        except Exception as exc:
            logger.warning("Parallel scan+project failed, falling back: %s", exc)
            return _worker_filter_project((table_data, columns, filter_fn))


# ---------------------------------------------------------------------------
# ParallelAggregator
# ---------------------------------------------------------------------------

class ParallelAggregator:
    """Computes aggregates in parallel across data partitions.

    Each worker computes partial aggregates on its partition; the main
    process then merges the partial results.

    Supported functions: COUNT, SUM, AVG, MIN, MAX, STDDEV.
    """

    def __init__(self) -> None:
        self._partitioner = DataPartitioner()

    def parallel_aggregate(
        self,
        rows: List[Dict[str, Any]],
        agg_specs: List[Dict[str, Any]],
        group_by: Optional[List[str]],
        num_workers: int,
    ) -> List[Dict[str, Any]]:
        """Compute aggregates in parallel.

        Args:
            rows: Input rows.
            agg_specs: List of aggregate specifications.  Each spec is a
                dict with keys ``function`` (str), ``column`` (str or None),
                and optional ``alias`` (str).
            group_by: Optional list of column names to group by.
            num_workers: Number of worker processes.

        Returns:
            List of result dicts, one per group (or a single row if
            no group_by).
        """
        if not rows:
            return self._empty_result(agg_specs, group_by)

        if num_workers <= 1 or not _MP_AVAILABLE:
            partials = [_worker_partial_aggregate((rows, agg_specs, group_by))]
        else:
            if group_by:
                partitions = self._partitioner.partition_by_key(
                    rows, group_by[0], num_workers
                )
            else:
                partitions = self._partitioner.partition_rows(rows, num_workers)

            work_items = [(p, agg_specs, group_by) for p in partitions if p]
            if not work_items:
                return self._empty_result(agg_specs, group_by)

            try:
                with Pool(processes=min(num_workers, len(work_items))) as pool:
                    partials = pool.map(_worker_partial_aggregate, work_items)
            except Exception as exc:
                logger.warning("Parallel aggregate failed, falling back: %s", exc)
                partials = [_worker_partial_aggregate((rows, agg_specs, group_by))]

        return self._merge_partials(partials, agg_specs, group_by)

    def _compute_partial(
        self,
        partition: List[Dict[str, Any]],
        agg_specs: List[Dict[str, Any]],
        group_by: Optional[List[str]],
    ) -> Dict[str, Any]:
        """Compute partial aggregates on a single partition.

        Args:
            partition: Rows in this partition.
            agg_specs: Aggregate specifications.
            group_by: Optional grouping columns.

        Returns:
            Partial aggregate results.
        """
        return _worker_partial_aggregate((partition, agg_specs, group_by))

    def _merge_partials(
        self,
        partials: List[Dict[str, Any]],
        agg_specs: List[Dict[str, Any]],
        group_by: Optional[List[str]],
    ) -> List[Dict[str, Any]]:
        """Merge partial aggregate results from multiple workers.

        Args:
            partials: List of partial aggregate dicts from workers.
            agg_specs: Aggregate specifications.
            group_by: Optional grouping columns.

        Returns:
            Final merged aggregate results.
        """
        merged_groups: Dict[str, Dict[str, Any]] = {}

        for partial in partials:
            groups = partial.get("groups", {})
            for gk, bucket in groups.items():
                if gk not in merged_groups:
                    merged_groups[gk] = dict(bucket)
                else:
                    dest = merged_groups[gk]
                    for spec in agg_specs:
                        alias = spec.get("alias", f"{spec['function']}_{spec.get('column', '')}")
                        func = spec["function"].upper()
                        if func == "COUNT":
                            dest[f"_cnt_{alias}"] = dest.get(f"_cnt_{alias}", 0) + bucket.get(f"_cnt_{alias}", 0)
                        elif func == "SUM":
                            dest[f"_sum_{alias}"] = dest.get(f"_sum_{alias}", 0) + bucket.get(f"_sum_{alias}", 0)
                        elif func == "AVG":
                            dest[f"_sum_{alias}"] = dest.get(f"_sum_{alias}", 0) + bucket.get(f"_sum_{alias}", 0)
                            dest[f"_cnt_{alias}"] = dest.get(f"_cnt_{alias}", 0) + bucket.get(f"_cnt_{alias}", 0)
                        elif func == "MIN":
                            bv = bucket.get(f"_min_{alias}")
                            dv = dest.get(f"_min_{alias}")
                            if bv is not None:
                                if dv is None or bv < dv:
                                    dest[f"_min_{alias}"] = bv
                        elif func == "MAX":
                            bv = bucket.get(f"_max_{alias}")
                            dv = dest.get(f"_max_{alias}")
                            if bv is not None:
                                if dv is None or bv > dv:
                                    dest[f"_max_{alias}"] = bv
                        elif func == "STDDEV":
                            dest[f"_sum_{alias}"] = dest.get(f"_sum_{alias}", 0) + bucket.get(f"_sum_{alias}", 0)
                            dest[f"_sum_sq_{alias}"] = dest.get(f"_sum_sq_{alias}", 0) + bucket.get(f"_sum_sq_{alias}", 0)
                            dest[f"_cnt_{alias}"] = dest.get(f"_cnt_{alias}", 0) + bucket.get(f"_cnt_{alias}", 0)

        # Build final output rows
        results: List[Dict[str, Any]] = []
        for _gk, bucket in merged_groups.items():
            row: Dict[str, Any] = {}
            if group_by:
                for col in group_by:
                    row[col] = bucket.get(f"_grp_{col}")

            for spec in agg_specs:
                alias = spec.get("alias", f"{spec['function']}_{spec.get('column', '')}")
                func = spec["function"].upper()
                if func == "COUNT":
                    row[alias] = bucket.get(f"_cnt_{alias}", 0)
                elif func == "SUM":
                    row[alias] = bucket.get(f"_sum_{alias}", 0)
                elif func == "AVG":
                    s = bucket.get(f"_sum_{alias}", 0)
                    c = bucket.get(f"_cnt_{alias}", 0)
                    row[alias] = s / c if c > 0 else None
                elif func == "MIN":
                    row[alias] = bucket.get(f"_min_{alias}")
                elif func == "MAX":
                    row[alias] = bucket.get(f"_max_{alias}")
                elif func == "STDDEV":
                    s = bucket.get(f"_sum_{alias}", 0)
                    sq = bucket.get(f"_sum_sq_{alias}", 0)
                    c = bucket.get(f"_cnt_{alias}", 0)
                    if c > 1:
                        variance = (sq - (s * s) / c) / (c - 1)
                        row[alias] = math.sqrt(max(0, variance))
                    else:
                        row[alias] = 0.0 if c == 1 else None

            results.append(row)

        return results

    @staticmethod
    def _empty_result(
        agg_specs: List[Dict[str, Any]],
        group_by: Optional[List[str]],
    ) -> List[Dict[str, Any]]:
        """Return an empty aggregate result.

        Args:
            agg_specs: Aggregate specifications.
            group_by: Optional grouping columns.

        Returns:
            A single-row result with zero/None values when no group_by,
            or an empty list when group_by is specified.
        """
        if group_by:
            return []
        row: Dict[str, Any] = {}
        for spec in agg_specs:
            alias = spec.get("alias", f"{spec['function']}_{spec.get('column', '')}")
            func = spec["function"].upper()
            if func == "COUNT":
                row[alias] = 0
            elif func in ("SUM", "AVG", "MIN", "MAX", "STDDEV"):
                row[alias] = None
        return [row]


# ---------------------------------------------------------------------------
# ParallelSorter
# ---------------------------------------------------------------------------

class ParallelSorter:
    """Parallel sort using per-partition sort followed by k-way merge.

    Each worker sorts its partition independently.  The main process
    then performs a k-way merge of the sorted partitions using a heap.
    """

    def __init__(self) -> None:
        self._partitioner = DataPartitioner()

    def parallel_sort(
        self,
        rows: List[Dict[str, Any]],
        sort_keys: List[Tuple[str, bool]],
        num_workers: int,
    ) -> List[Dict[str, Any]]:
        """Sort rows in parallel.

        Args:
            rows: Input rows.
            sort_keys: List of (column_name, ascending) tuples defining
                the sort order.
            num_workers: Number of worker processes.

        Returns:
            Sorted list of rows.
        """
        if not rows:
            return []

        if num_workers <= 1 or not _MP_AVAILABLE:
            return _worker_sort((rows, sort_keys))

        partitions = self._partitioner.partition_rows(rows, num_workers)
        work_items = [(p, sort_keys) for p in partitions if p]

        if not work_items:
            return []

        try:
            with Pool(processes=min(num_workers, len(work_items))) as pool:
                sorted_parts = pool.map(_worker_sort, work_items)
            return self._k_way_merge(sorted_parts, sort_keys)
        except Exception as exc:
            logger.warning("Parallel sort failed, falling back: %s", exc)
            return _worker_sort((rows, sort_keys))

    def _k_way_merge(
        self,
        sorted_partitions: List[List[Dict[str, Any]]],
        sort_keys: List[Tuple[str, bool]],
    ) -> List[Dict[str, Any]]:
        """Merge k sorted partitions into a single sorted list.

        Uses a min-heap for efficient O(N log k) merging.

        Args:
            sorted_partitions: List of individually sorted partitions.
            sort_keys: Sort key specifications.

        Returns:
            A single merged sorted list.
        """
        if not sorted_partitions:
            return []
        if len(sorted_partitions) == 1:
            return sorted_partitions[0]

        result: List[Dict[str, Any]] = []
        heap: List[Tuple[tuple, int, int]] = []  # (sort_key, partition_idx, row_idx)

        for pi, partition in enumerate(sorted_partitions):
            if partition:
                key = self._make_heap_key(partition[0], sort_keys)
                heapq.heappush(heap, (key, pi, 0))

        while heap:
            _key, pi, ri = heapq.heappop(heap)
            result.append(sorted_partitions[pi][ri])
            next_ri = ri + 1
            if next_ri < len(sorted_partitions[pi]):
                next_key = self._make_heap_key(
                    sorted_partitions[pi][next_ri], sort_keys
                )
                heapq.heappush(heap, (next_key, pi, next_ri))

        return result

    @staticmethod
    def _make_heap_key(
        row: Dict[str, Any],
        sort_keys: List[Tuple[str, bool]],
    ) -> tuple:
        """Build a comparable tuple for heap ordering.

        Args:
            row: The row dict.
            sort_keys: Sort key specifications.

        Returns:
            A tuple suitable for heap comparison.
        """
        parts: List[Any] = []
        for col, ascending in sort_keys:
            val = row.get(col)
            if val is None:
                # Nones sort last for ascending, first for descending
                parts.append((1 if ascending else 0, 0))
            else:
                if ascending:
                    parts.append((0, val))
                else:
                    if isinstance(val, (int, float)):
                        parts.append((0, -val))
                    else:
                        # For non-numeric descending, wrap so comparison inverts
                        parts.append((0, _DescendingWrapper(val)))
        return tuple(parts)


class _DescendingWrapper:
    """Wrapper that inverts comparison order for non-numeric values.

    Used internally by ParallelSorter for descending sort on strings
    and other comparable types.
    """

    __slots__ = ("_val",)

    def __init__(self, val: Any) -> None:
        self._val = val

    def __lt__(self, other: "_DescendingWrapper") -> bool:
        return self._val > other._val

    def __le__(self, other: "_DescendingWrapper") -> bool:
        return self._val >= other._val

    def __gt__(self, other: "_DescendingWrapper") -> bool:
        return self._val < other._val

    def __ge__(self, other: "_DescendingWrapper") -> bool:
        return self._val <= other._val

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, _DescendingWrapper):
            return NotImplemented
        return self._val == other._val

    def __repr__(self) -> str:
        return f"_DescendingWrapper({self._val!r})"


# ---------------------------------------------------------------------------
# ParallelHashJoin
# ---------------------------------------------------------------------------

class ParallelHashJoin:
    """Parallel hash join implementation for two tables.

    Build phase constructs a hash table on the smaller (right) table.
    Probe phase partitions the larger (left) table across workers,
    each of which probes the shared hash table.

    Supports INNER, LEFT, and RIGHT join types.
    """

    def __init__(self) -> None:
        self._partitioner = DataPartitioner()

    def parallel_join(
        self,
        left: List[Dict[str, Any]],
        right: List[Dict[str, Any]],
        left_key: str,
        right_key: str,
        join_type: str,
        num_workers: int,
    ) -> List[Dict[str, Any]]:
        """Execute a parallel hash join.

        Args:
            left: Left table rows.
            right: Right table rows.
            left_key: Join column in the left table.
            right_key: Join column in the right table.
            join_type: One of 'INNER', 'LEFT', 'RIGHT'.
            num_workers: Number of worker processes.

        Returns:
            Joined result rows.
        """
        jtype = join_type.upper()

        if jtype == "RIGHT":
            # Flip tables and keys, execute as LEFT, then swap back
            result = self._execute_join(
                right, left, right_key, left_key, "LEFT", num_workers
            )
            return result

        return self._execute_join(left, right, left_key, right_key, jtype, num_workers)

    def _execute_join(
        self,
        left: List[Dict[str, Any]],
        right: List[Dict[str, Any]],
        left_key: str,
        right_key: str,
        join_type: str,
        num_workers: int,
    ) -> List[Dict[str, Any]]:
        """Internal join execution.

        Args:
            left: Left (probe) table rows.
            right: Right (build) table rows.
            left_key: Join column in left table.
            right_key: Join column in right table.
            join_type: 'INNER' or 'LEFT'.
            num_workers: Number of workers.

        Returns:
            Joined rows.
        """
        # Build phase: create hash table from right side
        hash_table: Dict[Any, List[Dict[str, Any]]] = defaultdict(list)
        for row in right:
            key_val = row.get(right_key)
            hash_table[key_val].append(row)
        hash_table_dict = dict(hash_table)

        if not left:
            return []

        if num_workers <= 1 or not _MP_AVAILABLE:
            return _worker_hash_join((left, hash_table_dict, left_key, right_key, join_type))

        partitions = self._partitioner.partition_rows(left, num_workers)
        work_items = [
            (p, hash_table_dict, left_key, right_key, join_type)
            for p in partitions
            if p
        ]

        if not work_items:
            return []

        try:
            with Pool(processes=min(num_workers, len(work_items))) as pool:
                results = pool.map(_worker_hash_join, work_items)
            merged: List[Dict[str, Any]] = []
            for part in results:
                merged.extend(part)
            return merged
        except Exception as exc:
            logger.warning("Parallel join failed, falling back: %s", exc)
            return _worker_hash_join((left, hash_table_dict, left_key, right_key, join_type))


# ---------------------------------------------------------------------------
# ParallelQueryEngine — main coordinator
# ---------------------------------------------------------------------------

class ParallelQueryEngine:
    """Orchestrates parallel execution of query plans.

    Analyses a query plan dictionary and decides which operations
    to parallelise based on data size and configuration.  Chains
    operations in the order: scan -> join -> aggregate -> sort.

    Usage::

        config = ParallelExecutionConfig(max_workers=4)
        engine = ParallelQueryEngine(config)
        result = engine.execute_parallel(plan, table_data)
        engine.close()

    The *plan* dict supports these keys:

    - ``table`` (str): Primary table name.
    - ``filter`` (callable or None): Row filter predicate.
    - ``columns`` (list of str or None): Column projection.
    - ``join`` (dict or None): ``{table, left_key, right_key, type}``.
    - ``aggregate`` (dict or None): ``{specs: [...], group_by: [...]}``.
    - ``sort`` (list of tuples or None): ``[(col, ascending), ...]``.
    """

    def __init__(self, config: Optional[ParallelExecutionConfig] = None) -> None:
        """Initialise the parallel query engine.

        Args:
            config: Execution configuration.  Uses defaults if None.
        """
        self._config = config or ParallelExecutionConfig()
        self._scanner = ParallelScanner()
        self._aggregator = ParallelAggregator()
        self._sorter = ParallelSorter()
        self._joiner = ParallelHashJoin()
        self._partitioner = DataPartitioner()

        # Statistics
        self._stats_lock = __import__("threading").Lock()
        self._queries_executed: int = 0
        self._queries_parallelized: int = 0
        self._total_partitions: int = 0
        self._total_rows_processed: int = 0
        self._total_time_seconds: float = 0.0

        self._closed = False

    def execute_parallel(
        self,
        plan: Dict[str, Any],
        table_data: Dict[str, List[Dict[str, Any]]],
    ) -> List[Dict[str, Any]]:
        """Execute a query plan, parallelising where beneficial.

        Args:
            plan: Query plan dictionary.  See class docstring for
                supported keys.
            table_data: Mapping of table names to their row lists.

        Returns:
            Query result rows.

        Raises:
            ValueError: If the plan references an unknown table.
            RuntimeError: If the engine has been closed.
        """
        if self._closed:
            raise RuntimeError("ParallelQueryEngine has been closed")

        start = time.monotonic()
        table_name = plan.get("table", "")
        rows = table_data.get(table_name)
        if rows is None:
            raise ValueError(f"Table '{table_name}' not found in table_data")

        row_count = len(rows)
        parallelise = self.should_parallelize(row_count)
        num_workers = (
            self._partitioner.estimate_partitions(row_count, self._config)
            if parallelise
            else 1
        )

        # --- Scan phase ---
        filter_fn = plan.get("filter")
        columns = plan.get("columns")
        if columns and self._config.enable_parallel_scan and parallelise:
            result = self._scanner.parallel_scan_with_projection(
                rows, columns, filter_fn, num_workers
            )
        elif self._config.enable_parallel_scan and parallelise:
            result = self._scanner.parallel_scan(rows, filter_fn, num_workers)
        else:
            if filter_fn:
                result = [r for r in rows if filter_fn(r)]
            else:
                result = list(rows)
            if columns:
                result = [{c: r.get(c) for c in columns} for r in result]

        # --- Join phase ---
        join_spec = plan.get("join")
        if join_spec:
            join_table = join_spec.get("table", "")
            right_rows = table_data.get(join_table)
            if right_rows is None:
                raise ValueError(f"Join table '{join_table}' not found in table_data")

            join_parallel = (
                self._config.enable_parallel_join
                and parallelise
                and len(result) >= self._config.min_partition_size
            )
            jw = num_workers if join_parallel else 1
            result = self._joiner.parallel_join(
                result,
                right_rows,
                join_spec.get("left_key", ""),
                join_spec.get("right_key", ""),
                join_spec.get("type", "INNER"),
                jw,
            )

        # --- Aggregate phase ---
        agg_spec = plan.get("aggregate")
        if agg_spec:
            agg_parallel = (
                self._config.enable_parallel_aggregate
                and parallelise
                and len(result) >= self._config.min_partition_size
            )
            aw = num_workers if agg_parallel else 1
            result = self._aggregator.parallel_aggregate(
                result,
                agg_spec.get("specs", []),
                agg_spec.get("group_by"),
                aw,
            )

        # --- Sort phase ---
        sort_keys = plan.get("sort")
        if sort_keys:
            sort_parallel = (
                self._config.enable_parallel_sort
                and parallelise
                and len(result) >= self._config.min_partition_size
            )
            sw = num_workers if sort_parallel else 1
            result = self._sorter.parallel_sort(result, sort_keys, sw)

        # --- Update stats ---
        elapsed = time.monotonic() - start
        with self._stats_lock:
            self._queries_executed += 1
            if parallelise:
                self._queries_parallelized += 1
                self._total_partitions += num_workers
            self._total_rows_processed += row_count
            self._total_time_seconds += elapsed

        return result

    def should_parallelize(self, row_count: int) -> bool:
        """Determine whether a dataset is large enough for parallelism.

        Args:
            row_count: Number of rows in the dataset.

        Returns:
            True if parallel execution is expected to be beneficial.
        """
        if not _MP_AVAILABLE:
            return False
        return row_count >= self._config.min_partition_size

    def get_stats(self) -> Dict[str, Any]:
        """Return execution statistics.

        Returns:
            Dictionary with keys: queries_executed, queries_parallelized,
            total_partitions, total_rows_processed, total_time_seconds,
            speedup_estimates, mp_available.
        """
        with self._stats_lock:
            avg_partitions = (
                self._total_partitions / self._queries_parallelized
                if self._queries_parallelized > 0
                else 0
            )
            return {
                "queries_executed": self._queries_executed,
                "queries_parallelized": self._queries_parallelized,
                "total_partitions": self._total_partitions,
                "total_rows_processed": self._total_rows_processed,
                "total_time_seconds": round(self._total_time_seconds, 4),
                "speedup_estimates": round(avg_partitions, 2),
                "mp_available": _MP_AVAILABLE,
            }

    def close(self) -> None:
        """Shut down the engine and release resources.

        Safe to call multiple times.
        """
        self._closed = True

    def __del__(self) -> None:
        """Clean up on garbage collection."""
        self.close()

    def __repr__(self) -> str:
        return (
            f"ParallelQueryEngine(workers={self._config.max_workers}, "
            f"closed={self._closed})"
        )
