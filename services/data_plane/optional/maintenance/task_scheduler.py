"""
Background Task Scheduler Implementation

Schedules and executes background maintenance tasks.
"""

import math
import threading
import time
import logging
from typing import Any, Dict, List, Optional

from .interface import IBackgroundTaskScheduler, MaintenanceTask, TaskStatus


logger = logging.getLogger(__name__)

#: Default caps (AUD5-3). Messages are fixed text and never echo input.
DEFAULT_MIN_INTERVAL_SECONDS = 1.0
DEFAULT_MAX_TASKS = 1024
MAX_TASK_ID_LENGTH = 128


class BackgroundTaskScheduler(IBackgroundTaskScheduler):
    """
    Background task scheduler for maintenance operations.

    Runs tasks on a configurable schedule in background daemon threads.
    Supports periodic tasks, one-time tasks, and manual triggering.

    Usage:
        scheduler = BackgroundTaskScheduler()
        scheduler.schedule(MaintenanceTask(
            task_id="cleanup",
            name="Cache Cleanup",
            task_fn=lambda: cache.cleanup_expired(),
            interval_seconds=60
        ))
        scheduler.start()
        # ... later ...
        scheduler.stop()
    """

    def __init__(self, max_concurrent_tasks: int = 2,
                 max_tasks: int = DEFAULT_MAX_TASKS,
                 min_interval_seconds: float = DEFAULT_MIN_INTERVAL_SECONDS):
        """
        Initialize the scheduler.

        Args:
            max_concurrent_tasks: Maximum tasks running simultaneously
            max_tasks: Maximum number of registered tasks
            min_interval_seconds: Smallest accepted ``interval_seconds``
        """
        self._max_tasks = int(max_tasks)
        self._min_interval = float(min_interval_seconds)
        if (isinstance(max_concurrent_tasks, bool)
                or not isinstance(max_concurrent_tasks, int)
                or max_concurrent_tasks < 1):
            raise ValueError("max_concurrent_tasks must be an int >= 1")
        self._max_concurrent = max_concurrent_tasks
        self._tasks: Dict[str, MaintenanceTask] = {}
        self._task_status: Dict[str, TaskStatus] = {}
        self._task_next_run: Dict[str, float] = {}
        self._task_last_run: Dict[str, float] = {}
        self._task_retry_count: Dict[str, int] = {}

        self._lock = threading.Lock()
        self._running = False
        self._scheduler_thread: Optional[threading.Thread] = None
        self._active_workers = 0
        self._workers: set = set()
        self._task_last_error: Dict[str, str] = {}
        self._worker_condition = threading.Condition(self._lock)

        self._stats = {
            'tasks_scheduled': 0,
            'tasks_completed': 0,
            'tasks_failed': 0,
            'total_runs': 0,
            'total_run_time_ms': 0,
        }

    def _validate_task(self, task: MaintenanceTask) -> None:
        """Validate a task before registration (raises ValueError, fixed text)."""
        if not isinstance(task, MaintenanceTask):
            raise ValueError("task must be a MaintenanceTask")
        tid = task.task_id
        if not isinstance(tid, str) or not tid:
            raise ValueError("task_id must be a non-empty string")
        if len(tid) > MAX_TASK_ID_LENGTH or '\x00' in tid:
            raise ValueError("task_id is too long or contains NUL")
        if not callable(task.task_fn):
            raise ValueError("task_fn must be callable")
        iv = task.interval_seconds
        if iv is not None:
            if isinstance(iv, bool) or not isinstance(iv, (int, float)):
                raise ValueError("interval_seconds must be a number or None")
            if not math.isfinite(iv) or iv < self._min_interval:
                raise ValueError("interval_seconds is out of range")
        mr = task.max_retries
        if isinstance(mr, bool) or not isinstance(mr, int) or mr < 0 or mr > 100:
            raise ValueError("max_retries is out of range")

    def schedule(self, task: MaintenanceTask) -> str:
        """Schedule a maintenance task.

        Raises:
            ValueError: invalid task, duplicate id, or task cap reached. The
                task is never left half-registered.
        """
        self._validate_task(task)
        with self._lock:
            if task.task_id in self._tasks:
                raise ValueError("Task already scheduled")
            if len(self._tasks) >= self._max_tasks:
                raise ValueError("Too many scheduled tasks")

            now = time.time()
            next_run = None
            if task.run_immediately:
                next_run = now
            elif task.interval_seconds:
                next_run = now + task.interval_seconds

            # All validation done: register atomically under the lock.
            self._tasks[task.task_id] = task
            self._task_status[task.task_id] = TaskStatus.PENDING
            self._task_retry_count[task.task_id] = 0
            if next_run is not None:
                self._task_next_run[task.task_id] = next_run

            self._stats['tasks_scheduled'] += 1
            return task.task_id

    def unschedule(self, task_id: str) -> bool:
        """Remove a task from the schedule."""
        with self._lock:
            if task_id not in self._tasks:
                return False

            del self._tasks[task_id]
            self._task_status.pop(task_id, None)
            self._task_next_run.pop(task_id, None)
            self._task_last_run.pop(task_id, None)
            self._task_retry_count.pop(task_id, None)
            self._task_last_error.pop(task_id, None)
            return True

    def run_now(self, task_id: str) -> bool:
        """Run a scheduled task immediately."""
        with self._lock:
            if task_id not in self._tasks:
                return False

            task = self._tasks[task_id]
            if not task.enabled:
                return False

            self._task_next_run[task_id] = time.time()
            return True

    def get_task_status(self, task_id: str) -> Optional[TaskStatus]:
        """Get status of a task."""
        with self._lock:
            return self._task_status.get(task_id)

    def list_tasks(self) -> List[Dict[str, Any]]:
        """List all scheduled tasks."""
        with self._lock:
            result = []
            for task_id, task in self._tasks.items():
                result.append({
                    'task_id': task_id,
                    'name': task.name,
                    'status': self._task_status.get(task_id, TaskStatus.PENDING).name,
                    'interval_seconds': task.interval_seconds,
                    'enabled': task.enabled,
                    'next_run': self._task_next_run.get(task_id),
                    'last_run': self._task_last_run.get(task_id),
                    'retry_count': self._task_retry_count.get(task_id, 0),
                    'last_error': self._task_last_error.get(task_id),
                })
            return result

    def start(self) -> None:
        """Start the scheduler."""
        with self._lock:
            if self._running:
                return

            self._running = True

        self._scheduler_thread = threading.Thread(
            target=self._scheduler_loop,
            daemon=True,
            name="task-scheduler"
        )
        self._scheduler_thread.start()

    def stop(self, wait: bool = True) -> None:
        """Stop the scheduler."""
        with self._lock:
            self._running = False
            self._worker_condition.notify_all()

        if wait and self._scheduler_thread:
            self._scheduler_thread.join(timeout=5)
            self._scheduler_thread = None
        if wait:
            deadline = time.time() + 5
            with self._lock:
                workers = list(self._workers)
            for w in workers:
                w.join(timeout=max(0.0, deadline - time.time()))

    def is_running(self) -> bool:
        """Check if scheduler is running."""
        with self._lock:
            return self._running

    def get_stats(self) -> Dict[str, Any]:
        """Get scheduler statistics."""
        with self._lock:
            stats = dict(self._stats)
            stats['running'] = self._running
            stats['active_workers'] = self._active_workers
            stats['scheduled_tasks'] = len(self._tasks)
            stats['max_concurrent'] = self._max_concurrent

            if stats['total_runs'] > 0:
                stats['avg_run_time_ms'] = (
                    stats['total_run_time_ms'] / stats['total_runs']
                )
            else:
                stats['avg_run_time_ms'] = 0

            return stats

    def enable_task(self, task_id: str) -> bool:
        """Enable a disabled task."""
        with self._lock:
            if task_id not in self._tasks:
                return False
            self._tasks[task_id].enabled = True
            return True

    def disable_task(self, task_id: str) -> bool:
        """Disable a task (keeps it scheduled but won't run)."""
        with self._lock:
            if task_id not in self._tasks:
                return False
            self._tasks[task_id].enabled = False
            return True

    def _scheduler_loop(self) -> None:
        """Main scheduler loop."""
        while True:
            with self._lock:
                if not self._running:
                    break

            now = time.time()
            tasks_to_run = []

            with self._lock:
                for task_id, next_run in list(self._task_next_run.items()):
                    if next_run <= now:
                        task = self._tasks.get(task_id)
                        if task and task.enabled:
                            status = self._task_status.get(task_id)
                            if status != TaskStatus.RUNNING:
                                tasks_to_run.append(task_id)

            # AUD12-1: the concurrency cap is checked per task inside
            # _run_task, under the lock, right before a worker starts. A
            # task that does not fit stays pending and runs on a later tick.
            for task_id in tasks_to_run:
                if not self._run_task(task_id):
                    break

            # Sleep briefly before next check
            time.sleep(0.1)

    def _run_task(self, task_id: str) -> bool:
        """Run a task in a worker thread.

        Returns False only when the concurrency cap is reached (the task
        stays pending with its next_run untouched); True otherwise.
        """
        with self._lock:
            if task_id not in self._tasks:
                return True
            if self._active_workers >= self._max_concurrent:
                return False
            task = self._tasks[task_id]
            if (not task.enabled
                    or self._task_status.get(task_id) == TaskStatus.RUNNING
                    or task_id not in self._task_next_run):
                return True
            self._task_status[task_id] = TaskStatus.RUNNING
            self._active_workers += 1

            # Remove from next_run (will be rescheduled after completion)
            self._task_next_run.pop(task_id, None)

        def task_wrapper():
            start_time = time.time()
            success = False

            try:
                task.task_fn()
                success = True

                with self._lock:
                    self._stats['tasks_completed'] += 1
                    if self._tasks.get(task_id) is task:
                        self._task_status[task_id] = TaskStatus.COMPLETED
                        self._task_retry_count[task_id] = 0

            except Exception as e:
                logger.error(f"Task {task_id} failed: {e}")

                with self._lock:
                    retry_count = self._task_retry_count.get(task_id, 0)

                    if self._tasks.get(task_id) is not task:
                        # Unscheduled while running: keep no state.
                        self._stats['tasks_failed'] += 1
                    elif retry_count < task.max_retries:
                        self._task_retry_count[task_id] = retry_count + 1
                        self._task_status[task_id] = TaskStatus.PENDING
                        # Schedule retry with backoff
                        self._task_next_run[task_id] = time.time() + (2 ** retry_count)
                    else:
                        self._task_status[task_id] = TaskStatus.FAILED
                        self._stats['tasks_failed'] += 1
                        self._task_retry_count[task_id] = 0
                        self._task_last_error[task_id] = repr(e)
                        # A periodic task keeps its schedule: record the
                        # failure and try again at the next interval.
                        if task.interval_seconds:
                            self._task_next_run[task_id] = (
                                time.time() + task.interval_seconds)

            finally:
                elapsed_ms = (time.time() - start_time) * 1000

                with self._lock:
                    self._active_workers -= 1
                    self._workers.discard(threading.current_thread())
                    self._stats['total_runs'] += 1
                    self._stats['total_run_time_ms'] += elapsed_ms
                    live = self._tasks.get(task_id) is task
                    if live:
                        self._task_last_run[task_id] = time.time()

                    # Reschedule periodic tasks
                    if live and success and task.interval_seconds:
                        self._task_next_run[task_id] = time.time() + task.interval_seconds
                        self._task_status[task_id] = TaskStatus.PENDING

                    self._worker_condition.notify_all()

        worker = threading.Thread(
            target=task_wrapper,
            daemon=True,
            name=f"task-{task_id[:8]}"
        )
        with self._lock:
            self._workers.add(worker)
        worker.start()
        return True

