"""
Query Thread Pool Implementation

Thread pool for concurrent query execution with priority support.
"""

import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor, Future, TimeoutError as FutureTimeoutError
from typing import Any, Callable, Dict, List, Optional

from .interface import IQueryThreadPool, QueryTask, QueryPriority


class QueryThreadPool(IQueryThreadPool):
    """
    Thread pool for concurrent query execution.

    Wraps ThreadPoolExecutor with additional features:
    - Query priority support
    - Timeout handling
    - Detailed statistics tracking
    - Task cancellation

    Usage:
        pool = QueryThreadPool(max_workers=4)
        future = pool.submit_callable(lambda: db.select("users"))
        result = future.result()
        pool.shutdown()
    """

    def __init__(
        self,
        max_workers: int = 4,
        thread_name_prefix: str = "query_worker"
    ):
        """
        Initialize the query thread pool.

        Args:
            max_workers: Maximum number of worker threads
            thread_name_prefix: Prefix for worker thread names
        """
        self._max_workers = max_workers
        self._executor = ThreadPoolExecutor(
            max_workers=max_workers,
            thread_name_prefix=thread_name_prefix
        )

        self._lock = threading.Lock()
        self._stats = {
            'submitted': 0,
            'completed': 0,
            'failed': 0,
            'timed_out': 0,
            'cancelled': 0,
            'active': 0,
            'total_execution_time_ms': 0,
            'max_execution_time_ms': 0,
            'min_execution_time_ms': float('inf'),
        }

        self._active_tasks: Dict[str, Future] = {}
        self._pending_count = 0
        self._shutdown = False

    def submit(self, task: QueryTask) -> Future:
        """
        Submit a query task for execution.

        The task is wrapped to track timing and handle timeouts.
        """
        if self._shutdown:
            raise RuntimeError("Thread pool has been shut down")

        with self._lock:
            self._stats['submitted'] += 1
            self._pending_count += 1

        def wrapped_task():
            start_time = time.time()

            with self._lock:
                self._stats['active'] += 1
                self._pending_count -= 1

            try:
                result = task.query_fn()

                execution_time_ms = (time.time() - start_time) * 1000

                with self._lock:
                    self._stats['completed'] += 1
                    self._stats['total_execution_time_ms'] += execution_time_ms
                    self._stats['max_execution_time_ms'] = max(
                        self._stats['max_execution_time_ms'],
                        execution_time_ms
                    )
                    if execution_time_ms < self._stats['min_execution_time_ms']:
                        self._stats['min_execution_time_ms'] = execution_time_ms

                return result

            except Exception as e:
                with self._lock:
                    self._stats['failed'] += 1
                raise

            finally:
                with self._lock:
                    self._stats['active'] -= 1
                    if task.task_id in self._active_tasks:
                        del self._active_tasks[task.task_id]

        future = self._executor.submit(wrapped_task)

        with self._lock:
            self._active_tasks[task.task_id] = future

        # Schedule timeout check if specified
        if task.timeout_seconds is not None:
            self._schedule_timeout_check(task.task_id, task.timeout_seconds)

        return future

    def submit_batch(self, tasks: List[QueryTask]) -> List[Future]:
        """Submit multiple tasks for parallel execution."""
        return [self.submit(task) for task in tasks]

    def submit_callable(
        self,
        fn: Callable[[], Any],
        priority: QueryPriority = QueryPriority.NORMAL,
        timeout: Optional[float] = None
    ) -> Future:
        """Submit a callable directly without creating QueryTask."""
        task = QueryTask(
            task_id=str(uuid.uuid4()),
            query_fn=fn,
            priority=priority,
            timeout_seconds=timeout
        )
        return self.submit(task)

    def _schedule_timeout_check(self, task_id: str, timeout_seconds: float) -> None:
        """Schedule a timeout check for a task."""
        def check_timeout():
            time.sleep(timeout_seconds)

            with self._lock:
                future = self._active_tasks.get(task_id)
                if future and not future.done():
                    future.cancel()
                    self._stats['timed_out'] += 1
                    self._stats['active'] -= 1
                    if task_id in self._active_tasks:
                        del self._active_tasks[task_id]

        timer_thread = threading.Thread(
            target=check_timeout,
            daemon=True,
            name=f"timeout-{task_id[:8]}"
        )
        timer_thread.start()

    def shutdown(self, wait: bool = True, timeout: Optional[float] = None) -> None:
        """
        Shutdown the thread pool.

        Args:
            wait: If True, wait for pending tasks to complete
            timeout: Maximum time to wait (only used if wait=True)
        """
        self._shutdown = True

        # Cancel all pending tasks if not waiting
        if not wait:
            with self._lock:
                for task_id, future in list(self._active_tasks.items()):
                    if not future.done():
                        future.cancel()
                        self._stats['cancelled'] += 1

        self._executor.shutdown(wait=wait)

    def get_stats(self) -> Dict[str, Any]:
        """Get thread pool statistics."""
        with self._lock:
            stats = dict(self._stats)
            stats['max_workers'] = self._max_workers
            stats['pending'] = self._pending_count

            # Calculate averages
            if stats['completed'] > 0:
                stats['avg_execution_time_ms'] = (
                    stats['total_execution_time_ms'] / stats['completed']
                )
            else:
                stats['avg_execution_time_ms'] = 0

            # Handle infinity case for min
            if stats['min_execution_time_ms'] == float('inf'):
                stats['min_execution_time_ms'] = 0

            # Calculate throughput (tasks per second)
            if stats['total_execution_time_ms'] > 0:
                stats['throughput'] = (
                    stats['completed'] * 1000 / stats['total_execution_time_ms']
                )
            else:
                stats['throughput'] = 0

            return stats

    def get_active_count(self) -> int:
        """Get number of currently executing tasks."""
        with self._lock:
            return self._stats['active']

    def get_pending_count(self) -> int:
        """Get number of tasks waiting in queue."""
        with self._lock:
            return self._pending_count

    def cancel_task(self, task_id: str) -> bool:
        """
        Cancel a pending task.

        Args:
            task_id: ID of the task to cancel

        Returns:
            True if task was cancelled, False if not found or already done
        """
        with self._lock:
            future = self._active_tasks.get(task_id)
            if future and not future.done():
                if future.cancel():
                    self._stats['cancelled'] += 1
                    del self._active_tasks[task_id]
                    return True
        return False

    def wait_for_completion(self, timeout: Optional[float] = None) -> bool:
        """
        Wait for all active tasks to complete.

        Args:
            timeout: Maximum time to wait

        Returns:
            True if all tasks completed, False if timeout
        """
        start_time = time.time()

        while True:
            with self._lock:
                if self._stats['active'] == 0 and self._pending_count == 0:
                    return True

            if timeout is not None:
                elapsed = time.time() - start_time
                if elapsed >= timeout:
                    return False

            time.sleep(0.01)  # Small sleep to prevent busy waiting


class PriorityQueryThreadPool(QueryThreadPool):
    """
    Thread pool with priority queue for task ordering.

    Higher priority tasks are executed before lower priority ones.
    """

    def __init__(
        self,
        max_workers: int = 4,
        thread_name_prefix: str = "priority_query_worker"
    ):
        super().__init__(max_workers, thread_name_prefix)
        self._priority_queue: List[QueryTask] = []
        self._queue_lock = threading.Lock()
        self._queue_condition = threading.Condition(self._queue_lock)

        # Start worker threads for priority processing
        self._workers: List[threading.Thread] = []
        self._worker_shutdown = False

        for i in range(max_workers):
            worker = threading.Thread(
                target=self._priority_worker,
                daemon=True,
                name=f"{thread_name_prefix}-{i}"
            )
            worker.start()
            self._workers.append(worker)

    def submit(self, task: QueryTask) -> Future:
        """Submit task to priority queue."""
        if self._shutdown:
            raise RuntimeError("Thread pool has been shut down")

        future = Future()

        with self._queue_condition:
            # Insert maintaining priority order (higher priority first)
            insert_idx = 0
            for i, queued_task in enumerate(self._priority_queue):
                if task.priority.value > queued_task.priority.value:
                    insert_idx = i
                    break
                insert_idx = i + 1

            self._priority_queue.insert(insert_idx, (task, future))

            with self._lock:
                self._stats['submitted'] += 1
                self._pending_count += 1

            self._queue_condition.notify()

        return future

    def _priority_worker(self) -> None:
        """Worker thread that processes tasks from priority queue."""
        while not self._worker_shutdown:
            task = None
            future = None

            with self._queue_condition:
                while not self._priority_queue and not self._worker_shutdown:
                    self._queue_condition.wait(timeout=0.1)

                if self._worker_shutdown:
                    break

                if self._priority_queue:
                    task, future = self._priority_queue.pop(0)

            if task and future:
                start_time = time.time()

                with self._lock:
                    self._stats['active'] += 1
                    self._pending_count -= 1

                try:
                    result = task.query_fn()
                    future.set_result(result)

                    execution_time_ms = (time.time() - start_time) * 1000

                    with self._lock:
                        self._stats['completed'] += 1
                        self._stats['total_execution_time_ms'] += execution_time_ms

                except Exception as e:
                    future.set_exception(e)
                    with self._lock:
                        self._stats['failed'] += 1

                finally:
                    with self._lock:
                        self._stats['active'] -= 1

    def shutdown(self, wait: bool = True, timeout: Optional[float] = None) -> None:
        """Shutdown the priority thread pool."""
        self._shutdown = True
        self._worker_shutdown = True

        with self._queue_condition:
            self._queue_condition.notify_all()

        if wait:
            for worker in self._workers:
                worker.join(timeout=timeout)

        super().shutdown(wait=False)
