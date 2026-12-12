"""
Concurrency Interface Definitions

Defines abstract interfaces for thread pool and parallel execution.
"""

from abc import ABC, abstractmethod
from concurrent.futures import Future
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Callable, Dict, List, Optional


class QueryPriority(Enum):
    """Query execution priority levels."""
    LOW = 1
    NORMAL = 2
    HIGH = 3
    CRITICAL = 4


@dataclass
class QueryTask:
    """
    Represents a query task for execution in the thread pool.

    Attributes:
        task_id: Unique identifier for the task
        query_fn: Function to execute (should return query results)
        priority: Execution priority
        timeout_seconds: Maximum execution time, None for no limit
        metadata: Additional task metadata for tracking
    """
    task_id: str
    query_fn: Callable[[], Any]
    priority: QueryPriority = QueryPriority.NORMAL
    timeout_seconds: Optional[float] = None
    metadata: Dict[str, Any] = field(default_factory=dict)

    def __lt__(self, other: 'QueryTask') -> bool:
        """Compare by priority for priority queue ordering."""
        return self.priority.value > other.priority.value  # Higher value = higher priority


class IQueryThreadPool(ABC):
    """
    Interface for query thread pool.

    Manages a pool of worker threads for concurrent query execution.
    """

    @abstractmethod
    def submit(self, task: QueryTask) -> Future:
        """
        Submit a query task for execution.

        Args:
            task: The query task to execute

        Returns:
            Future representing the pending result
        """
        pass

    @abstractmethod
    def submit_batch(self, tasks: List[QueryTask]) -> List[Future]:
        """
        Submit multiple tasks for parallel execution.

        Args:
            tasks: List of query tasks

        Returns:
            List of Futures, one per task
        """
        pass

    @abstractmethod
    def submit_callable(
        self,
        fn: Callable[[], Any],
        priority: QueryPriority = QueryPriority.NORMAL,
        timeout: Optional[float] = None
    ) -> Future:
        """
        Submit a callable directly without creating QueryTask.

        Convenience method for simple submissions.

        Args:
            fn: Function to execute
            priority: Execution priority
            timeout: Maximum execution time

        Returns:
            Future representing the pending result
        """
        pass

    @abstractmethod
    def shutdown(self, wait: bool = True, timeout: Optional[float] = None) -> None:
        """
        Shutdown the thread pool.

        Args:
            wait: If True, wait for pending tasks to complete
            timeout: Maximum time to wait for completion
        """
        pass

    @abstractmethod
    def get_stats(self) -> Dict[str, Any]:
        """
        Get thread pool statistics.

        Returns:
            Dict with stats like submitted, completed, failed, active, etc.
        """
        pass

    @abstractmethod
    def get_active_count(self) -> int:
        """
        Get number of currently executing tasks.

        Returns:
            Number of active tasks
        """
        pass

    @abstractmethod
    def get_pending_count(self) -> int:
        """
        Get number of tasks waiting in queue.

        Returns:
            Number of pending tasks
        """
        pass


class IParallelExecutor(ABC):
    """
    Interface for parallel query execution.

    Provides methods to execute queries in parallel across data partitions.
    """

    @abstractmethod
    def parallel_scan(
        self,
        table: str,
        predicate: Callable[[Dict[str, Any]], bool],
        partitions: int = 4
    ) -> List[Dict[str, Any]]:
        """
        Execute a parallel table scan across partitions.

        Data is partitioned and each partition is scanned in parallel.
        Results are merged and returned.

        Args:
            table: Table name to scan
            predicate: Filter function for rows
            partitions: Number of parallel partitions

        Returns:
            List of matching rows
        """
        pass

    @abstractmethod
    def parallel_aggregate(
        self,
        table: str,
        agg_fn: Callable[[List[Dict[str, Any]]], Any],
        combine_fn: Callable[[List[Any]], Any],
        partitions: int = 4
    ) -> Any:
        """
        Execute parallel aggregation with map-reduce pattern.

        Each partition computes a partial aggregate (map phase),
        then partial results are combined (reduce phase).

        Args:
            table: Table name
            agg_fn: Function to compute partial aggregate on partition
            combine_fn: Function to combine partial aggregates
            partitions: Number of parallel partitions

        Returns:
            Combined aggregate result
        """
        pass

    @abstractmethod
    def parallel_map(
        self,
        table: str,
        map_fn: Callable[[Dict[str, Any]], Any],
        partitions: int = 4
    ) -> List[Any]:
        """
        Apply a function to each row in parallel.

        Args:
            table: Table name
            map_fn: Function to apply to each row
            partitions: Number of parallel partitions

        Returns:
            List of mapped results
        """
        pass

    @abstractmethod
    def get_stats(self) -> Dict[str, Any]:
        """
        Get parallel execution statistics.

        Returns:
            Dict with stats like total_operations, avg_speedup, etc.
        """
        pass
