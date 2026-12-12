# Query Optimizer Module
# Phase 8.6 + Phase 19: Cost-Based Query Optimizer with Performance Optimization

from .statistics import TableStatistics, ColumnStatistics, StatisticsCollector
from .cost_model import CostModel, CostEstimate
from .optimizer import QueryOptimizer, QueryPlan
from .buffer_pool import BufferPool, Page, PoolFullError, DirtyPageError
from .query_cache import QueryCache, PreparedStatementCache, CacheEntry
from .profiler import QueryProfiler, QueryMetrics, QueryProfile, ExecutionTimer
from .explain_analyze import ExplainAnalyzeResult, ExplainAnalyzeExecutor
from .parallel_scan import ParallelScanExecutor
from .prepared_integration import PreparedStatementRegistry

__all__ = [
    # Statistics
    'TableStatistics',
    'ColumnStatistics',
    'StatisticsCollector',

    # Cost Model
    'CostModel',
    'CostEstimate',

    # Optimizer
    'QueryOptimizer',
    'QueryPlan',

    # Buffer Pool (Phase 19)
    'BufferPool',
    'Page',

    # Query Cache (Phase 19)
    'QueryCache',
    'PreparedStatementCache',
    'CacheEntry',

    # Profiler (Phase 19)
    'QueryProfiler',
    'QueryMetrics',
    'QueryProfile',
    'ExecutionTimer',

    # EXPLAIN ANALYZE
    'ExplainAnalyzeResult',
    'ExplainAnalyzeExecutor',

    # Parallel Scan
    'ParallelScanExecutor',

    # Prepared Statement Integration
    'PreparedStatementRegistry',
]
