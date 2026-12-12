"""
Parallel Query Executor Implementation

Provides parallel execution of queries across data partitions.
"""

import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Any, Callable, Dict, List, Optional

from .interface import IParallelExecutor


class ParallelQueryExecutor(IParallelExecutor):
    """
    Executor for parallel query operations.

    Partitions data and executes operations in parallel across partitions,
    then merges results. Useful for large table scans and aggregations.

    Usage:
        executor = ParallelQueryExecutor(storage_service)
        results = executor.parallel_scan("users", lambda r: r["age"] > 21)
    """

    def __init__(
        self,
        storage_service: Any,
        max_workers: int = 4,
        min_partition_size: int = 100
    ):
        """
        Initialize the parallel executor.

        Args:
            storage_service: Storage service for data access
            max_workers: Maximum parallel workers
            min_partition_size: Minimum rows per partition (avoid over-parallelizing)
        """
        self._storage = storage_service
        self._max_workers = max_workers
        self._min_partition_size = min_partition_size

        self._lock = threading.Lock()
        self._stats = {
            'parallel_scans': 0,
            'parallel_aggregates': 0,
            'parallel_maps': 0,
            'total_rows_processed': 0,
            'total_execution_time_ms': 0,
            'parallel_speedup_sum': 0,
            'operations_count': 0,
        }

    def parallel_scan(
        self,
        table: str,
        predicate: Callable[[Dict[str, Any]], bool],
        partitions: int = 4
    ) -> List[Dict[str, Any]]:
        """
        Execute a parallel table scan across partitions.

        Partitions the table data and scans each partition in parallel,
        then merges results.
        """
        start_time = time.time()

        # Get all rows from storage
        all_rows = self._storage.read(table)
        row_count = len(all_rows)

        # Decide if parallelization is worthwhile
        effective_partitions = self._calculate_partitions(row_count, partitions)

        if effective_partitions <= 1:
            # Not worth parallelizing
            results = [row for row in all_rows if predicate(row)]
            self._record_stats('parallel_scans', row_count, start_time, 1.0)
            return results

        # Partition data
        partitioned = self._partition_data(all_rows, effective_partitions)

        # Execute parallel scan
        results = []
        results_lock = threading.Lock()

        def scan_partition(partition: List[Dict]) -> List[Dict]:
            return [row for row in partition if predicate(row)]

        with ThreadPoolExecutor(max_workers=self._max_workers) as executor:
            futures = [executor.submit(scan_partition, p) for p in partitioned]

            for future in as_completed(futures):
                partition_results = future.result()
                with results_lock:
                    results.extend(partition_results)

        # Calculate speedup
        elapsed = (time.time() - start_time) * 1000

        # Estimate sequential time (rough approximation)
        sequential_estimate = elapsed * effective_partitions * 0.8  # 80% efficiency estimate
        speedup = sequential_estimate / elapsed if elapsed > 0 else 1.0

        self._record_stats('parallel_scans', row_count, start_time, speedup)

        return results

    def parallel_aggregate(
        self,
        table: str,
        agg_fn: Callable[[List[Dict[str, Any]]], Any],
        combine_fn: Callable[[List[Any]], Any],
        partitions: int = 4
    ) -> Any:
        """
        Execute parallel aggregation with map-reduce pattern.

        Each partition computes a partial aggregate, then partials are combined.

        Example:
            # Parallel sum
            result = executor.parallel_aggregate(
                "orders",
                agg_fn=lambda rows: sum(r["amount"] for r in rows),
                combine_fn=lambda partials: sum(partials)
            )
        """
        start_time = time.time()

        all_rows = self._storage.read(table)
        row_count = len(all_rows)

        effective_partitions = self._calculate_partitions(row_count, partitions)

        if effective_partitions <= 1:
            result = agg_fn(all_rows)
            self._record_stats('parallel_aggregates', row_count, start_time, 1.0)
            return result

        partitioned = self._partition_data(all_rows, effective_partitions)

        partial_results = []

        with ThreadPoolExecutor(max_workers=self._max_workers) as executor:
            futures = [executor.submit(agg_fn, p) for p in partitioned]

            for future in as_completed(futures):
                partial_results.append(future.result())

        result = combine_fn(partial_results)

        elapsed = (time.time() - start_time) * 1000
        speedup = effective_partitions * 0.7  # Rough speedup estimate

        self._record_stats('parallel_aggregates', row_count, start_time, speedup)

        return result

    def parallel_map(
        self,
        table: str,
        map_fn: Callable[[Dict[str, Any]], Any],
        partitions: int = 4
    ) -> List[Any]:
        """
        Apply a function to each row in parallel.

        Useful for transformations that can be applied independently to each row.
        """
        start_time = time.time()

        all_rows = self._storage.read(table)
        row_count = len(all_rows)

        effective_partitions = self._calculate_partitions(row_count, partitions)

        if effective_partitions <= 1:
            results = [map_fn(row) for row in all_rows]
            self._record_stats('parallel_maps', row_count, start_time, 1.0)
            return results

        partitioned = self._partition_data(all_rows, effective_partitions)

        def map_partition(partition: List[Dict]) -> List[Any]:
            return [map_fn(row) for row in partition]

        all_results = []

        with ThreadPoolExecutor(max_workers=self._max_workers) as executor:
            futures = []
            for i, p in enumerate(partitioned):
                futures.append((i, executor.submit(map_partition, p)))

            # Collect results in order
            ordered_results = [None] * len(futures)
            for i, future in futures:
                ordered_results[i] = future.result()

            for partition_results in ordered_results:
                all_results.extend(partition_results)

        elapsed = (time.time() - start_time) * 1000
        speedup = effective_partitions * 0.7

        self._record_stats('parallel_maps', row_count, start_time, speedup)

        return all_results

    def parallel_count(
        self,
        table: str,
        predicate: Optional[Callable[[Dict[str, Any]], bool]] = None,
        partitions: int = 4
    ) -> int:
        """
        Count rows matching predicate in parallel.

        Args:
            table: Table name
            predicate: Filter function, None for total count
            partitions: Number of parallel partitions

        Returns:
            Count of matching rows
        """
        if predicate is None:
            predicate = lambda x: True

        def count_partition(rows: List[Dict]) -> int:
            return sum(1 for r in rows if predicate(r))

        return self.parallel_aggregate(
            table,
            agg_fn=count_partition,
            combine_fn=sum,
            partitions=partitions
        )

    def parallel_sum(
        self,
        table: str,
        column: str,
        predicate: Optional[Callable[[Dict[str, Any]], bool]] = None,
        partitions: int = 4
    ) -> float:
        """
        Sum column values in parallel.

        Args:
            table: Table name
            column: Column to sum
            predicate: Optional filter function
            partitions: Number of parallel partitions

        Returns:
            Sum of column values
        """
        if predicate is None:
            predicate = lambda x: True

        def sum_partition(rows: List[Dict]) -> float:
            return sum(r.get(column, 0) for r in rows if predicate(r))

        return self.parallel_aggregate(
            table,
            agg_fn=sum_partition,
            combine_fn=sum,
            partitions=partitions
        )

    def parallel_avg(
        self,
        table: str,
        column: str,
        predicate: Optional[Callable[[Dict[str, Any]], bool]] = None,
        partitions: int = 4
    ) -> float:
        """
        Calculate average of column values in parallel.

        Args:
            table: Table name
            column: Column to average
            predicate: Optional filter function
            partitions: Number of parallel partitions

        Returns:
            Average of column values
        """
        if predicate is None:
            predicate = lambda x: True

        def stats_partition(rows: List[Dict]) -> tuple:
            total = 0.0
            count = 0
            for r in rows:
                if predicate(r) and column in r:
                    total += r[column]
                    count += 1
            return (total, count)

        def combine_stats(partials: List[tuple]) -> float:
            total_sum = sum(p[0] for p in partials)
            total_count = sum(p[1] for p in partials)
            return total_sum / total_count if total_count > 0 else 0.0

        return self.parallel_aggregate(
            table,
            agg_fn=stats_partition,
            combine_fn=combine_stats,
            partitions=partitions
        )

    def parallel_min_max(
        self,
        table: str,
        column: str,
        partitions: int = 4
    ) -> tuple:
        """
        Find min and max of column in parallel.

        Args:
            table: Table name
            column: Column to analyze
            partitions: Number of parallel partitions

        Returns:
            Tuple of (min_value, max_value)
        """
        def minmax_partition(rows: List[Dict]) -> tuple:
            values = [r[column] for r in rows if column in r]
            if not values:
                return (None, None)
            return (min(values), max(values))

        def combine_minmax(partials: List[tuple]) -> tuple:
            mins = [p[0] for p in partials if p[0] is not None]
            maxs = [p[1] for p in partials if p[1] is not None]
            return (
                min(mins) if mins else None,
                max(maxs) if maxs else None
            )

        return self.parallel_aggregate(
            table,
            agg_fn=minmax_partition,
            combine_fn=combine_minmax,
            partitions=partitions
        )

    def _calculate_partitions(self, row_count: int, requested_partitions: int) -> int:
        """Calculate effective number of partitions based on data size."""
        if row_count < self._min_partition_size:
            return 1

        max_partitions = row_count // self._min_partition_size
        return min(requested_partitions, max_partitions, self._max_workers)

    def _partition_data(
        self,
        data: List[Any],
        partitions: int
    ) -> List[List[Any]]:
        """Partition data into roughly equal chunks."""
        if partitions <= 1:
            return [data]

        chunk_size = max(1, len(data) // partitions)
        result = []

        for i in range(0, len(data), chunk_size):
            result.append(data[i:i + chunk_size])

        # If we have more partitions than requested, merge the last ones
        while len(result) > partitions:
            last = result.pop()
            result[-1].extend(last)

        return result

    def _record_stats(
        self,
        operation_type: str,
        rows_processed: int,
        start_time: float,
        speedup: float
    ) -> None:
        """Record operation statistics."""
        elapsed_ms = (time.time() - start_time) * 1000

        with self._lock:
            self._stats[operation_type] += 1
            self._stats['total_rows_processed'] += rows_processed
            self._stats['total_execution_time_ms'] += elapsed_ms
            self._stats['parallel_speedup_sum'] += speedup
            self._stats['operations_count'] += 1

    def get_stats(self) -> Dict[str, Any]:
        """Get parallel execution statistics."""
        with self._lock:
            stats = dict(self._stats)
            stats['max_workers'] = self._max_workers
            stats['min_partition_size'] = self._min_partition_size

            if stats['operations_count'] > 0:
                stats['avg_speedup'] = (
                    stats['parallel_speedup_sum'] / stats['operations_count']
                )
                stats['avg_rows_per_operation'] = (
                    stats['total_rows_processed'] / stats['operations_count']
                )
            else:
                stats['avg_speedup'] = 0
                stats['avg_rows_per_operation'] = 0

            return stats
