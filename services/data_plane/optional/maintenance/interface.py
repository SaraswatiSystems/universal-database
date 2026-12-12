"""
Maintenance Task Interface Definitions

Defines abstract interfaces for background task scheduling.
"""

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Callable, Dict, List, Optional


class TaskStatus(Enum):
    """Task execution status."""
    PENDING = 1
    RUNNING = 2
    COMPLETED = 3
    FAILED = 4
    CANCELLED = 5


@dataclass
class MaintenanceTask:
    """
    Represents a background maintenance task.

    Attributes:
        task_id: Unique identifier for the task
        name: Human-readable task name
        task_fn: Function to execute
        interval_seconds: Repeat interval (None for one-time tasks)
        run_immediately: If True, run immediately on schedule
        enabled: If False, task is scheduled but won't run
        max_retries: Maximum retry attempts on failure
    """
    task_id: str
    name: str
    task_fn: Callable[[], Any]
    interval_seconds: Optional[int] = None
    run_immediately: bool = False
    enabled: bool = True
    max_retries: int = 0
    metadata: Dict[str, Any] = field(default_factory=dict)


class IBackgroundTaskScheduler(ABC):
    """
    Interface for background task scheduling.

    Manages a pool of background tasks that run periodically or on-demand.
    """

    @abstractmethod
    def schedule(self, task: MaintenanceTask) -> str:
        """
        Schedule a maintenance task.

        Args:
            task: The maintenance task to schedule

        Returns:
            Task ID
        """
        pass

    @abstractmethod
    def unschedule(self, task_id: str) -> bool:
        """
        Remove a task from the schedule.

        Args:
            task_id: ID of task to remove

        Returns:
            True if task was removed
        """
        pass

    @abstractmethod
    def run_now(self, task_id: str) -> bool:
        """
        Run a scheduled task immediately.

        Args:
            task_id: ID of task to run

        Returns:
            True if task was started
        """
        pass

    @abstractmethod
    def get_task_status(self, task_id: str) -> Optional[TaskStatus]:
        """
        Get status of a task.

        Args:
            task_id: Task identifier

        Returns:
            Task status, or None if not found
        """
        pass

    @abstractmethod
    def list_tasks(self) -> List[Dict[str, Any]]:
        """
        List all scheduled tasks.

        Returns:
            List of task information dicts
        """
        pass

    @abstractmethod
    def start(self) -> None:
        """Start the scheduler."""
        pass

    @abstractmethod
    def stop(self, wait: bool = True) -> None:
        """
        Stop the scheduler.

        Args:
            wait: If True, wait for running tasks to complete
        """
        pass

    @abstractmethod
    def is_running(self) -> bool:
        """
        Check if scheduler is running.

        Returns:
            True if scheduler is running
        """
        pass

    @abstractmethod
    def get_stats(self) -> Dict[str, Any]:
        """
        Get scheduler statistics.

        Returns:
            Dict with scheduler stats
        """
        pass
