"""
Query Profiler - Phase 19

Execution profiling, performance metrics, and query analysis.
"""

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Callable
from datetime import datetime, timedelta
from collections import defaultdict
import threading
import time
import contextlib


@dataclass
class QueryMetrics:
    """Metrics for a single query execution."""
    query_hash: str
    sql: str
    start_time: datetime
    end_time: Optional[datetime] = None
    execution_time_ms: float = 0.0
    planning_time_ms: float = 0.0
    rows_scanned: int = 0
    rows_returned: int = 0
    index_hits: int = 0
    cache_hit: bool = False
    memory_used_bytes: int = 0
    error: Optional[str] = None


@dataclass
class QueryProfile:
    """Aggregated profile for a query pattern."""
    query_pattern: str
    execution_count: int = 0
    total_time_ms: float = 0.0
    avg_time_ms: float = 0.0
    min_time_ms: float = float('inf')
    max_time_ms: float = 0.0
    total_rows_scanned: int = 0
    total_rows_returned: int = 0
    error_count: int = 0
    last_executed: Optional[datetime] = None


class QueryProfiler:
    """
    Profiler for query execution analysis.

    Tracks execution metrics, identifies slow queries, and provides
    performance recommendations.
    """

    def __init__(
        self,
        slow_query_threshold_ms: float = 1000.0,
        max_history: int = 1000,
        sample_rate: float = 1.0  # 1.0 = profile all queries
    ):
        self._slow_threshold = slow_query_threshold_ms
        self._max_history = max_history
        self._sample_rate = sample_rate

        self._history: List[QueryMetrics] = []
        self._profiles: Dict[str, QueryProfile] = {}
        self._slow_queries: List[QueryMetrics] = []
        self._lock = threading.RLock()

        # Counters
        self._total_queries = 0
        self._total_time_ms = 0.0
        self._total_errors = 0

    def _should_profile(self) -> bool:
        """Check if we should profile based on sample rate."""
        import random
        return random.random() < self._sample_rate

    @contextlib.contextmanager
    def profile_query(self, sql: str, query_hash: Optional[str] = None):
        """
        Context manager to profile a query execution.

        Usage:
            with profiler.profile_query("SELECT * FROM users") as metrics:
                # Execute query
                metrics.rows_returned = len(results)
        """
        if not self._should_profile():
            # Return dummy metrics
            yield QueryMetrics(query_hash="", sql=sql, start_time=datetime.now())
            return

        import hashlib
        if query_hash is None:
            # Normalize SQL for grouping (remove literals)
            normalized = self._normalize_sql(sql)
            query_hash = hashlib.md5(normalized.encode()).hexdigest()[:16]

        metrics = QueryMetrics(
            query_hash=query_hash,
            sql=sql,
            start_time=datetime.now()
        )

        start = time.perf_counter()

        try:
            yield metrics
        except Exception as e:
            metrics.error = str(e)
            raise
        finally:
            end = time.perf_counter()
            metrics.end_time = datetime.now()
            metrics.execution_time_ms = (end - start) * 1000

            self._record_metrics(metrics)

    def _normalize_sql(self, sql: str) -> str:
        """Normalize SQL by replacing literals with placeholders."""
        import re

        # Replace string literals
        normalized = re.sub(r"'[^']*'", "'?'", sql)
        # Replace numbers
        normalized = re.sub(r'\b\d+\b', '?', normalized)
        # Collapse whitespace
        normalized = re.sub(r'\s+', ' ', normalized).strip()

        return normalized

    def _record_metrics(self, metrics: QueryMetrics) -> None:
        """Record query metrics."""
        with self._lock:
            self._total_queries += 1
            self._total_time_ms += metrics.execution_time_ms

            if metrics.error:
                self._total_errors += 1

            # Add to history
            self._history.append(metrics)
            if len(self._history) > self._max_history:
                self._history.pop(0)

            # Check for slow query
            if metrics.execution_time_ms > self._slow_threshold:
                self._slow_queries.append(metrics)
                if len(self._slow_queries) > 100:
                    self._slow_queries.pop(0)

            # Update profile
            self._update_profile(metrics)

    def _update_profile(self, metrics: QueryMetrics) -> None:
        """Update aggregated profile for query pattern."""
        normalized = self._normalize_sql(metrics.sql)

        if normalized not in self._profiles:
            self._profiles[normalized] = QueryProfile(query_pattern=normalized)

        profile = self._profiles[normalized]
        profile.execution_count += 1
        profile.total_time_ms += metrics.execution_time_ms
        profile.avg_time_ms = profile.total_time_ms / profile.execution_count
        profile.min_time_ms = min(profile.min_time_ms, metrics.execution_time_ms)
        profile.max_time_ms = max(profile.max_time_ms, metrics.execution_time_ms)
        profile.total_rows_scanned += metrics.rows_scanned
        profile.total_rows_returned += metrics.rows_returned
        profile.last_executed = metrics.end_time

        if metrics.error:
            profile.error_count += 1

    def record(
        self,
        sql: str,
        execution_time_ms: float,
        rows_scanned: int = 0,
        rows_returned: int = 0,
        **kwargs
    ) -> None:
        """Manually record query metrics."""
        import hashlib

        normalized = self._normalize_sql(sql)
        query_hash = hashlib.md5(normalized.encode()).hexdigest()[:16]

        metrics = QueryMetrics(
            query_hash=query_hash,
            sql=sql,
            start_time=datetime.now() - timedelta(milliseconds=execution_time_ms),
            end_time=datetime.now(),
            execution_time_ms=execution_time_ms,
            rows_scanned=rows_scanned,
            rows_returned=rows_returned,
            **kwargs
        )

        self._record_metrics(metrics)

    def get_slow_queries(self, limit: int = 10) -> List[QueryMetrics]:
        """Get slowest queries."""
        with self._lock:
            sorted_queries = sorted(
                self._slow_queries,
                key=lambda m: m.execution_time_ms,
                reverse=True
            )
            return sorted_queries[:limit]

    def get_most_frequent(self, limit: int = 10) -> List[QueryProfile]:
        """Get most frequently executed query patterns."""
        with self._lock:
            sorted_profiles = sorted(
                self._profiles.values(),
                key=lambda p: p.execution_count,
                reverse=True
            )
            return sorted_profiles[:limit]

    def get_highest_total_time(self, limit: int = 10) -> List[QueryProfile]:
        """Get queries with highest total execution time."""
        with self._lock:
            sorted_profiles = sorted(
                self._profiles.values(),
                key=lambda p: p.total_time_ms,
                reverse=True
            )
            return sorted_profiles[:limit]

    def get_recommendations(self) -> List[str]:
        """Generate performance recommendations."""
        recommendations = []

        with self._lock:
            # Find queries with high scan/return ratio
            for profile in self._profiles.values():
                if profile.total_rows_returned > 0:
                    ratio = profile.total_rows_scanned / profile.total_rows_returned
                    if ratio > 100:
                        recommendations.append(
                            f"Consider adding an index for: {profile.query_pattern[:50]}... "
                            f"(scans {ratio:.0f}x more rows than returned)"
                        )

            # Find slow queries
            slow_profiles = [
                p for p in self._profiles.values()
                if p.avg_time_ms > self._slow_threshold
            ]
            for profile in slow_profiles[:5]:
                recommendations.append(
                    f"Slow query pattern (avg {profile.avg_time_ms:.1f}ms): "
                    f"{profile.query_pattern[:50]}..."
                )

            # High error rate queries
            for profile in self._profiles.values():
                if profile.execution_count > 10:
                    error_rate = profile.error_count / profile.execution_count
                    if error_rate > 0.1:
                        recommendations.append(
                            f"High error rate ({error_rate:.1%}) for: "
                            f"{profile.query_pattern[:50]}..."
                        )

        return recommendations

    def get_stats(self) -> Dict[str, Any]:
        """Get profiler statistics."""
        with self._lock:
            avg_time = (
                self._total_time_ms / self._total_queries
                if self._total_queries > 0 else 0
            )

            return {
                'total_queries': self._total_queries,
                'total_time_ms': self._total_time_ms,
                'avg_time_ms': avg_time,
                'total_errors': self._total_errors,
                'slow_query_count': len(self._slow_queries),
                'unique_patterns': len(self._profiles),
                'history_size': len(self._history),
                'slow_threshold_ms': self._slow_threshold
            }

    def reset(self) -> None:
        """Reset all profiling data."""
        with self._lock:
            self._history.clear()
            self._profiles.clear()
            self._slow_queries.clear()
            self._total_queries = 0
            self._total_time_ms = 0.0
            self._total_errors = 0


class ExecutionTimer:
    """
    Simple execution timer for measuring operation durations.
    """

    def __init__(self):
        self._timers: Dict[str, List[float]] = defaultdict(list)
        self._lock = threading.RLock()

    @contextlib.contextmanager
    def time(self, operation: str):
        """Time an operation."""
        start = time.perf_counter()
        try:
            yield
        finally:
            duration = (time.perf_counter() - start) * 1000
            with self._lock:
                self._timers[operation].append(duration)

    def record(self, operation: str, duration_ms: float) -> None:
        """Manually record a duration."""
        with self._lock:
            self._timers[operation].append(duration_ms)

    def get_stats(self, operation: str) -> Dict[str, float]:
        """Get statistics for an operation."""
        with self._lock:
            times = self._timers.get(operation, [])
            if not times:
                return {'count': 0}

            return {
                'count': len(times),
                'total_ms': sum(times),
                'avg_ms': sum(times) / len(times),
                'min_ms': min(times),
                'max_ms': max(times)
            }

    def get_all_stats(self) -> Dict[str, Dict[str, float]]:
        """Get statistics for all operations."""
        with self._lock:
            return {op: self.get_stats(op) for op in self._timers}

    def reset(self) -> None:
        """Reset all timers."""
        with self._lock:
            self._timers.clear()
