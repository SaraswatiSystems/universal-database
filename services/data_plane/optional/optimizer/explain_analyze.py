"""EXPLAIN ANALYZE - Execute queries and capture actual runtime statistics.

Unlike plain EXPLAIN (which only shows estimated costs), EXPLAIN ANALYZE
actually executes the query and reports real metrics: actual row counts,
actual execution time per operator, and deviation from estimates.
"""

import time
from typing import Any, Callable, Dict, List, Optional


class ExplainAnalyzeResult:
    """Result of an EXPLAIN ANALYZE execution."""

    def __init__(self, plan: Dict[str, Any], actual_metrics: Dict[str, Any],
                 total_time_ms: float, rows_returned: int):
        self.plan = plan
        self.actual_metrics = actual_metrics
        self.total_time_ms = total_time_ms
        self.rows_returned = rows_returned

    def to_dict(self) -> Dict[str, Any]:
        """Convert the result to a dictionary representation.

        Returns:
            Dict containing plan, metrics, timing, and row count.
        """
        return {
            'plan': self.plan,
            'actual_metrics': self.actual_metrics,
            'total_time_ms': round(self.total_time_ms, 3),
            'rows_returned': self.rows_returned,
        }

    def format(self) -> str:
        """Format as human-readable string.

        Returns:
            Multi-line string with plan details and actual metrics.
        """
        lines = ["EXPLAIN ANALYZE"]
        lines.append(f"  Total time: {self.total_time_ms:.3f} ms")
        lines.append(f"  Rows returned: {self.rows_returned}")
        if self.plan:
            lines.append(f"  Plan type: {self.plan.get('type', 'unknown')}")
            est_cost = self.plan.get('estimated_cost', 'N/A')
            lines.append(f"  Estimated cost: {est_cost}")
        for key, value in self.actual_metrics.items():
            lines.append(f"  {key}: {value}")
        return '\n'.join(lines)


class ExplainAnalyzeExecutor:
    """Executor that wraps query execution with timing and metrics collection.

    Provides analyze_select and analyze_aggregate methods that execute
    the query while capturing actual runtime statistics such as rows
    scanned, filter selectivity, and timing breakdowns.
    """

    def __init__(self, storage_service=None, execution_service=None,
                 optimizer=None):
        """Initialize the EXPLAIN ANALYZE executor.

        Args:
            storage_service: Storage service for reading table data.
            execution_service: Execution service (optional, for future use).
            optimizer: Query optimizer (optional, for plan estimation).
        """
        self._storage = storage_service
        self._execution = execution_service
        self._optimizer = optimizer
        self._history: List[ExplainAnalyzeResult] = []

    def analyze_select(self, table_name: str, predicate: Callable = None,
                       columns: List[str] = None,
                       plan: Dict[str, Any] = None) -> ExplainAnalyzeResult:
        """Execute a SELECT and capture actual metrics.

        Args:
            table_name: Table to query.
            predicate: Optional filter function that takes a row dict
                and returns True to include the row.
            columns: Optional list of column names for projection.
            plan: Optional estimated plan from the optimizer.

        Returns:
            ExplainAnalyzeResult with actual execution metrics.
        """
        start = time.perf_counter()

        # Execute the actual query
        if self._storage:
            all_rows = self._storage.read(table_name)
        else:
            all_rows = []

        read_time = time.perf_counter()

        # Apply predicate
        if predicate:
            rows = [r for r in all_rows if predicate(r)]
        else:
            rows = all_rows

        filter_time = time.perf_counter()

        # Apply projection
        if columns:
            rows = [{c: r.get(c) for c in columns} for r in rows]

        end = time.perf_counter()

        total_ms = (end - start) * 1000

        actual_metrics = {
            'actual_rows_scanned': len(all_rows),
            'actual_rows_returned': len(rows),
            'scan_time_ms': round((read_time - start) * 1000, 3),
            'filter_time_ms': round((filter_time - read_time) * 1000, 3),
            'projection_time_ms': round((end - filter_time) * 1000, 3),
            'selectivity': round(len(rows) / len(all_rows), 4) if all_rows else 0,
        }

        # Compare with estimates
        if plan:
            est_rows = plan.get('estimated_rows', 0)
            if est_rows > 0:
                actual_metrics['estimate_deviation'] = round(
                    abs(len(rows) - est_rows) / est_rows, 4
                )

        result = ExplainAnalyzeResult(
            plan=plan or {},
            actual_metrics=actual_metrics,
            total_time_ms=total_ms,
            rows_returned=len(rows),
        )
        self._history.append(result)
        return result

    def analyze_aggregate(self, table_name: str, column: str,
                          func: str, predicate: Callable = None,
                          plan: Dict[str, Any] = None) -> ExplainAnalyzeResult:
        """Execute an aggregation and capture actual metrics.

        Args:
            table_name: Table to query.
            column: Column name to aggregate.
            func: Aggregation function ('count', 'sum', 'avg', 'min', 'max').
            predicate: Optional filter function.
            plan: Optional estimated plan from the optimizer.

        Returns:
            ExplainAnalyzeResult with actual aggregation metrics.
        """
        start = time.perf_counter()

        if self._storage:
            all_rows = self._storage.read(table_name)
        else:
            all_rows = []

        if predicate:
            rows = [r for r in all_rows if predicate(r)]
        else:
            rows = all_rows

        values = [r.get(column) for r in rows if r.get(column) is not None]

        if func == 'count':
            result_value = len(values)
        elif func == 'sum':
            result_value = sum(values)
        elif func == 'avg':
            result_value = sum(values) / len(values) if values else None
        elif func == 'min':
            result_value = min(values) if values else None
        elif func == 'max':
            result_value = max(values) if values else None
        else:
            result_value = None

        end = time.perf_counter()
        total_ms = (end - start) * 1000

        actual_metrics = {
            'actual_rows_scanned': len(all_rows),
            'actual_rows_aggregated': len(values),
            'aggregation_result': result_value,
            'total_time_ms': round(total_ms, 3),
        }

        result = ExplainAnalyzeResult(
            plan=plan or {},
            actual_metrics=actual_metrics,
            total_time_ms=total_ms,
            rows_returned=1,
        )
        self._history.append(result)
        return result

    def get_history(self) -> List[Dict[str, Any]]:
        """Return history of EXPLAIN ANALYZE executions.

        Returns:
            List of result dicts from previous analyze calls.
        """
        return [r.to_dict() for r in self._history]

    def clear_history(self) -> None:
        """Clear the execution history."""
        self._history.clear()
