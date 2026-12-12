"""Parallel Scan Executor - Execute table scans using multiple worker threads.

Partitions a table into chunks and scans each chunk in parallel using
a thread pool. Results are gathered and merged.
"""

import time
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Any, Callable, Dict, List, Optional, Tuple


class ParallelScanExecutor:
    """Execute table scans in parallel using multiple worker threads.

    Splits table data into partitions and distributes scan work across
    a thread pool for improved throughput on large tables.
    """

    def __init__(self, storage_service=None, max_workers: int = 4):
        """Initialize the parallel scan executor.

        Args:
            storage_service: Storage service for reading table data.
            max_workers: Maximum number of worker threads.
        """
        self._storage = storage_service
        self._max_workers = max_workers
        self._stats = {
            'scans_executed': 0,
            'total_rows_scanned': 0,
            'parallel_speedup_sum': 0.0,
        }

    def parallel_scan(self, table_name: str,
                      predicate: Callable = None,
                      columns: List[str] = None,
                      num_partitions: int = None) -> List[Dict[str, Any]]:
        """Scan a table in parallel by partitioning rows across workers.

        Args:
            table_name: Table to scan.
            predicate: Optional filter function that takes a row dict
                and returns True to include the row.
            columns: Optional list of column names for projection.
            num_partitions: Number of partitions (defaults to max_workers).

        Returns:
            List of matching records.
        """
        if not self._storage:
            return []

        all_rows = self._storage.read(table_name)
        if not all_rows:
            return []

        n_parts = num_partitions or self._max_workers
        if n_parts < 1:
            n_parts = 1

        # Partition the rows
        chunk_size = max(1, len(all_rows) // n_parts)
        partitions = []
        for i in range(0, len(all_rows), chunk_size):
            partitions.append(all_rows[i:i + chunk_size])

        start = time.perf_counter()

        # Process partitions in parallel
        results = []
        with ThreadPoolExecutor(max_workers=min(n_parts, self._max_workers)) as executor:
            futures = []
            for partition in partitions:
                futures.append(executor.submit(
                    self._scan_partition, partition, predicate, columns
                ))
            for future in as_completed(futures):
                results.extend(future.result())

        elapsed = time.perf_counter() - start
        self._stats['scans_executed'] += 1
        self._stats['total_rows_scanned'] += len(all_rows)

        return results

    @staticmethod
    def _scan_partition(rows: List[Dict], predicate: Callable = None,
                        columns: List[str] = None) -> List[Dict]:
        """Scan a partition of rows with optional filter and projection.

        Args:
            rows: Partition of row dicts to scan.
            predicate: Optional filter function.
            columns: Optional projection columns.

        Returns:
            Filtered and projected rows from this partition.
        """
        result = []
        for row in rows:
            if predicate and not predicate(row):
                continue
            if columns:
                result.append({c: row.get(c) for c in columns})
            else:
                result.append(row)
        return result

    def parallel_aggregate(self, table_name: str, column: str,
                           func: str, predicate: Callable = None,
                           num_partitions: int = None) -> Any:
        """Perform aggregation in parallel across partitions.

        Each partition computes a partial aggregate, which are then merged.

        Args:
            table_name: Table to aggregate.
            column: Column name to aggregate.
            func: Aggregation function ('count', 'sum', 'avg', 'min', 'max').
            predicate: Optional filter function.
            num_partitions: Number of partitions (defaults to max_workers).

        Returns:
            Aggregated result value.
        """
        if not self._storage:
            return None

        all_rows = self._storage.read(table_name)
        if not all_rows:
            return None

        n_parts = num_partitions or self._max_workers
        chunk_size = max(1, len(all_rows) // n_parts)
        partitions = []
        for i in range(0, len(all_rows), chunk_size):
            partitions.append(all_rows[i:i + chunk_size])

        with ThreadPoolExecutor(max_workers=min(n_parts, self._max_workers)) as executor:
            futures = [
                executor.submit(self._partial_aggregate, p, column, func, predicate)
                for p in partitions
            ]
            partials = [f.result() for f in futures]

        return self._merge_aggregates(partials, func)

    @staticmethod
    def _partial_aggregate(rows: List[Dict], column: str, func: str,
                           predicate: Callable = None) -> Dict[str, Any]:
        """Compute partial aggregate for a partition.

        Args:
            rows: Partition of row dicts.
            column: Column to aggregate.
            func: Aggregation function name.
            predicate: Optional filter function.

        Returns:
            Dict with partial aggregate values (count, sum, min, max).
        """
        values = []
        for row in rows:
            if predicate and not predicate(row):
                continue
            v = row.get(column)
            if v is not None:
                values.append(v)

        if not values:
            return {'count': 0, 'sum': 0, 'min': None, 'max': None}

        return {
            'count': len(values),
            'sum': sum(values),
            'min': min(values),
            'max': max(values),
        }

    @staticmethod
    def _merge_aggregates(partials: List[Dict[str, Any]], func: str) -> Any:
        """Merge partial aggregates from parallel workers.

        Args:
            partials: List of partial aggregate dicts from each partition.
            func: Aggregation function name to compute the final result.

        Returns:
            Final aggregated value.
        """
        total_count = sum(p['count'] for p in partials)
        total_sum = sum(p['sum'] for p in partials)
        all_mins = [p['min'] for p in partials if p['min'] is not None]
        all_maxs = [p['max'] for p in partials if p['max'] is not None]

        if func == 'count':
            return total_count
        elif func == 'sum':
            return total_sum
        elif func == 'avg':
            return total_sum / total_count if total_count else None
        elif func == 'min':
            return min(all_mins) if all_mins else None
        elif func == 'max':
            return max(all_maxs) if all_maxs else None
        return None

    def get_stats(self) -> Dict[str, Any]:
        """Return executor statistics.

        Returns:
            Dict with scan count, total rows scanned, and speedup metrics.
        """
        return dict(self._stats)
