"""
Execution Service Module

Provides CRUD execution, hash/merge joins, parallel scanning,
async query execution, and query control.
"""

from .interface import ExecutionService
from .local import InProcessExecutionService
from .parallel import (
    ParallelQueryEngine,
    ParallelScanner,
    ParallelAggregator,
    ParallelSorter,
    ParallelHashJoin,
    ParallelExecutionConfig,
)
from .async_engine import AsyncQueryExecutor, AsyncConnection

__all__ = [
    # Interface
    'ExecutionService',
    # Main implementation
    'InProcessExecutionService',
    # Parallel execution
    'ParallelQueryEngine',
    'ParallelScanner',
    'ParallelAggregator',
    'ParallelSorter',
    'ParallelHashJoin',
    'ParallelExecutionConfig',
    # Async execution
    'AsyncQueryExecutor',
    'AsyncConnection',
]
