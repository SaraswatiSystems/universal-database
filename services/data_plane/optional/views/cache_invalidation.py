# Cache Invalidation and Dependency Tracking
# Phase 11.3: Smart cache invalidation strategies

from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Optional, Set, Tuple
from datetime import datetime
from enum import Enum
import threading
import re


class InvalidationStrategy(Enum):
    """Cache invalidation strategies."""
    IMMEDIATE = "IMMEDIATE"  # Invalidate immediately on change
    LAZY = "LAZY"  # Mark stale, invalidate on next access
    BATCH = "BATCH"  # Collect invalidations, apply periodically
    PATTERN = "PATTERN"  # Invalidate based on query patterns


@dataclass
class DependencyInfo:
    """Information about cache entry dependencies."""
    cache_key: str
    query: str
    tables: Set[str]
    columns: Set[Tuple[str, str]]  # (table, column) pairs
    created_at: datetime


@dataclass
class InvalidationEvent:
    """Record of a cache invalidation."""
    event_id: str
    table: str
    operation: str  # INSERT, UPDATE, DELETE
    affected_keys: Set[str]
    timestamp: datetime
    metadata: Dict[str, Any] = field(default_factory=dict)


class DependencyTracker:
    """Tracks dependencies between queries and tables/columns.

    Used to determine which cache entries to invalidate
    when data changes.

    Example:
        tracker = DependencyTracker()

        # Register query dependencies
        tracker.register(
            cache_key="abc123",
            query="SELECT * FROM users WHERE dept = 'sales'",
            tables={"users"},
            columns={("users", "dept")}
        )

        # Find entries to invalidate when users table changes
        keys = tracker.get_affected_keys(table="users")
    """

    def __init__(self):
        """Initialize dependency tracker."""
        # cache_key -> DependencyInfo
        self._dependencies: Dict[str, DependencyInfo] = {}

        # table -> set of cache keys
        self._table_keys: Dict[str, Set[str]] = {}

        # (table, column) -> set of cache keys
        self._column_keys: Dict[Tuple[str, str], Set[str]] = {}

        self._lock = threading.RLock()

    def register(
        self,
        cache_key: str,
        query: str,
        tables: Set[str],
        columns: Optional[Set[Tuple[str, str]]] = None
    ) -> None:
        """Register dependencies for a cache entry.

        Args:
            cache_key: Cache entry key
            query: Original query
            tables: Tables accessed
            columns: Specific columns accessed (optional)
        """
        with self._lock:
            # Remove existing if present
            self.unregister(cache_key)

            # Create dependency info
            dep_info = DependencyInfo(
                cache_key=cache_key,
                query=query,
                tables=tables,
                columns=columns or set(),
                created_at=datetime.utcnow()
            )

            self._dependencies[cache_key] = dep_info

            # Update table index
            for table in tables:
                if table not in self._table_keys:
                    self._table_keys[table] = set()
                self._table_keys[table].add(cache_key)

            # Update column index
            for table, column in (columns or set()):
                col_key = (table, column)
                if col_key not in self._column_keys:
                    self._column_keys[col_key] = set()
                self._column_keys[col_key].add(cache_key)

    def unregister(self, cache_key: str) -> bool:
        """Remove dependencies for a cache entry.

        Args:
            cache_key: Cache entry key

        Returns:
            True if entry was found and removed
        """
        with self._lock:
            if cache_key not in self._dependencies:
                return False

            dep_info = self._dependencies[cache_key]

            # Remove from table index
            for table in dep_info.tables:
                if table in self._table_keys:
                    self._table_keys[table].discard(cache_key)

            # Remove from column index
            for col_key in dep_info.columns:
                if col_key in self._column_keys:
                    self._column_keys[col_key].discard(cache_key)

            # Remove dependency info
            del self._dependencies[cache_key]

            return True

    def get_affected_keys(
        self,
        table: Optional[str] = None,
        columns: Optional[Set[Tuple[str, str]]] = None
    ) -> Set[str]:
        """Get cache keys affected by a table/column change.

        Args:
            table: Changed table
            columns: Changed columns (optional, for more precise invalidation)

        Returns:
            Set of affected cache keys
        """
        with self._lock:
            affected = set()

            if table:
                affected.update(self._table_keys.get(table, set()))

            if columns:
                for col_key in columns:
                    affected.update(self._column_keys.get(col_key, set()))

            return affected

    def get_dependencies(self, cache_key: str) -> Optional[DependencyInfo]:
        """Get dependency info for a cache key.

        Args:
            cache_key: Cache key

        Returns:
            Dependency info or None
        """
        with self._lock:
            return self._dependencies.get(cache_key)

    def clear(self) -> None:
        """Clear all tracked dependencies."""
        with self._lock:
            self._dependencies.clear()
            self._table_keys.clear()
            self._column_keys.clear()

    def get_stats(self) -> Dict[str, Any]:
        """Get tracker statistics.

        Returns:
            Statistics dict
        """
        with self._lock:
            return {
                "tracked_entries": len(self._dependencies),
                "tracked_tables": len(self._table_keys),
                "tracked_columns": len(self._column_keys),
            }


class CacheInvalidator:
    """Handles cache invalidation on data changes.

    Provides various invalidation strategies and integrates
    with query cache and materialized views.

    Example:
        invalidator = CacheInvalidator(
            query_cache=cache,
            view_manager=views,
            strategy=InvalidationStrategy.IMMEDIATE
        )

        # Call when data changes
        invalidator.on_insert("users", {"id": 1, "name": "Alice"})
        invalidator.on_update("users", {"id": 1}, {"name": "Bob"})
        invalidator.on_delete("users", {"id": 1})
    """

    def __init__(
        self,
        query_cache=None,
        view_manager=None,
        strategy: InvalidationStrategy = InvalidationStrategy.IMMEDIATE,
        batch_interval_seconds: int = 5
    ):
        """Initialize cache invalidator.

        Args:
            query_cache: QueryCache instance
            view_manager: MaterializedViewManager instance
            strategy: Invalidation strategy
            batch_interval_seconds: Interval for batch invalidation
        """
        self._query_cache = query_cache
        self._view_manager = view_manager
        self._strategy = strategy
        self._batch_interval = batch_interval_seconds

        self._dependency_tracker = DependencyTracker()

        # Pending invalidations for batch mode
        self._pending_tables: Set[str] = set()
        self._pending_columns: Set[Tuple[str, str]] = set()

        # Event history
        self._events: List[InvalidationEvent] = []
        self._max_events = 1000

        self._lock = threading.RLock()
        self._event_counter = 0

        # Batch processing thread
        self._batch_thread: Optional[threading.Thread] = None
        self._stop_batch = threading.Event()

        if strategy == InvalidationStrategy.BATCH:
            self._start_batch_thread()

    def register_dependency(
        self,
        cache_key: str,
        query: str,
        tables: Set[str],
        columns: Optional[Set[Tuple[str, str]]] = None
    ) -> None:
        """Register a cache entry's dependencies.

        Args:
            cache_key: Cache key
            query: Query string
            tables: Tables accessed
            columns: Columns accessed (optional)
        """
        self._dependency_tracker.register(cache_key, query, tables, columns)

    def unregister_dependency(self, cache_key: str) -> None:
        """Unregister a cache entry's dependencies.

        Args:
            cache_key: Cache key
        """
        self._dependency_tracker.unregister(cache_key)

    def on_insert(
        self,
        table: str,
        row: Dict[str, Any]
    ) -> Set[str]:
        """Handle insert operation.

        Args:
            table: Table name
            row: Inserted row

        Returns:
            Set of invalidated cache keys
        """
        columns = {(table, col) for col in row.keys()}
        return self._invalidate(table, "INSERT", columns)

    def on_update(
        self,
        table: str,
        key: Dict[str, Any],
        updates: Dict[str, Any]
    ) -> Set[str]:
        """Handle update operation.

        Args:
            table: Table name
            key: Row key
            updates: Updated columns

        Returns:
            Set of invalidated cache keys
        """
        columns = {(table, col) for col in updates.keys()}
        return self._invalidate(table, "UPDATE", columns)

    def on_delete(
        self,
        table: str,
        key: Dict[str, Any]
    ) -> Set[str]:
        """Handle delete operation.

        Args:
            table: Table name
            key: Deleted row key

        Returns:
            Set of invalidated cache keys
        """
        return self._invalidate(table, "DELETE", None)

    def _invalidate(
        self,
        table: str,
        operation: str,
        columns: Optional[Set[Tuple[str, str]]] = None
    ) -> Set[str]:
        """Invalidate affected cache entries.

        Args:
            table: Changed table
            operation: Type of change
            columns: Changed columns

        Returns:
            Set of invalidated keys
        """
        if self._strategy == InvalidationStrategy.BATCH:
            with self._lock:
                self._pending_tables.add(table)
                if columns:
                    self._pending_columns.update(columns)
            return set()

        # Immediate or lazy invalidation
        return self._do_invalidate(table, operation, columns)

    def _do_invalidate(
        self,
        table: str,
        operation: str,
        columns: Optional[Set[Tuple[str, str]]] = None
    ) -> Set[str]:
        """Actually perform invalidation.

        Args:
            table: Changed table
            operation: Type of change
            columns: Changed columns

        Returns:
            Set of invalidated keys
        """
        # Get affected keys
        affected_keys = self._dependency_tracker.get_affected_keys(table, columns)

        # Invalidate query cache
        if self._query_cache:
            for key in affected_keys:
                self._query_cache.invalidate(key)
            # Also invalidate by table
            self._query_cache.invalidate_table(table)

        # Invalidate materialized views
        if self._view_manager:
            self._view_manager.invalidate_for_table(table)

        # Record event
        self._record_event(table, operation, affected_keys)

        return affected_keys

    def _record_event(
        self,
        table: str,
        operation: str,
        affected_keys: Set[str]
    ) -> None:
        """Record an invalidation event.

        Args:
            table: Table name
            operation: Operation type
            affected_keys: Affected cache keys
        """
        with self._lock:
            self._event_counter += 1
            event = InvalidationEvent(
                event_id=f"inv_{self._event_counter:08d}",
                table=table,
                operation=operation,
                affected_keys=affected_keys.copy(),
                timestamp=datetime.utcnow()
            )

            self._events.append(event)

            # Trim old events
            if len(self._events) > self._max_events:
                self._events = self._events[-self._max_events:]

    def _start_batch_thread(self) -> None:
        """Start batch processing thread."""
        self._stop_batch.clear()
        self._batch_thread = threading.Thread(
            target=self._batch_loop,
            daemon=True
        )
        self._batch_thread.start()

    def _batch_loop(self) -> None:
        """Background loop for batch invalidation."""
        while not self._stop_batch.is_set():
            self._stop_batch.wait(timeout=self._batch_interval)

            if self._stop_batch.is_set():
                break

            with self._lock:
                tables = self._pending_tables.copy()
                columns = self._pending_columns.copy()
                self._pending_tables.clear()
                self._pending_columns.clear()

            for table in tables:
                self._do_invalidate(table, "BATCH", columns if columns else None)

    def stop(self) -> None:
        """Stop background processing."""
        self._stop_batch.set()
        if self._batch_thread:
            self._batch_thread.join(timeout=5)

    def flush_pending(self) -> Set[str]:
        """Flush pending batch invalidations.

        Returns:
            Set of invalidated keys
        """
        all_affected = set()

        with self._lock:
            tables = self._pending_tables.copy()
            columns = self._pending_columns.copy()
            self._pending_tables.clear()
            self._pending_columns.clear()

        for table in tables:
            affected = self._do_invalidate(table, "FLUSH", columns if columns else None)
            all_affected.update(affected)

        return all_affected

    def get_recent_events(self, limit: int = 100) -> List[InvalidationEvent]:
        """Get recent invalidation events.

        Args:
            limit: Maximum events to return

        Returns:
            List of recent events
        """
        with self._lock:
            return self._events[-limit:]

    def get_stats(self) -> Dict[str, Any]:
        """Get invalidator statistics.

        Returns:
            Statistics dict
        """
        with self._lock:
            return {
                "strategy": self._strategy.value,
                "pending_tables": len(self._pending_tables),
                "pending_columns": len(self._pending_columns),
                "total_events": len(self._events),
                "tracker": self._dependency_tracker.get_stats(),
            }


def parse_query_tables(query: str) -> Set[str]:
    """Parse table names from a SQL query.

    Args:
        query: SQL query

    Returns:
        Set of table names
    """
    tables = set()

    # Match FROM clause
    from_match = re.search(r'\bFROM\s+(\w+)', query, re.IGNORECASE)
    if from_match:
        tables.add(from_match.group(1).lower())

    # Match JOIN clauses
    join_matches = re.findall(r'\bJOIN\s+(\w+)', query, re.IGNORECASE)
    for match in join_matches:
        tables.add(match.lower())

    # Match UPDATE/INSERT/DELETE
    update_match = re.search(r'\bUPDATE\s+(\w+)', query, re.IGNORECASE)
    if update_match:
        tables.add(update_match.group(1).lower())

    insert_match = re.search(r'\bINSERT\s+INTO\s+(\w+)', query, re.IGNORECASE)
    if insert_match:
        tables.add(insert_match.group(1).lower())

    delete_match = re.search(r'\bDELETE\s+FROM\s+(\w+)', query, re.IGNORECASE)
    if delete_match:
        tables.add(delete_match.group(1).lower())

    return tables
