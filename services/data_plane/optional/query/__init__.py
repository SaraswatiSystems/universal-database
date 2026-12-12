"""
Query Services Module - Phases 2 & 8

Provides SQL, JSON, and KV query execution with aggregation, JOINs,
subqueries, window functions, CTEs, and a cost-based SQL parser.
"""

from .sql_service import SQLQueryService
from .json_service import JSONQueryService
from .kv_service import KVService
from .sql_parser import SQLParser, ParsedColumn, ParsedTable, ParsedJoin, CaseExpression
from .aggregates import AggregateFunction, AggregateExecutor, GroupByExecutor
from .window_executor import WindowSpec, WindowFunction, WindowFunctionExecutor
from .cte_executor import CTEExecutor
from .subquery_executor import SubqueryExecutor

__all__ = [
    # Query services
    'SQLQueryService',
    'JSONQueryService',
    'KVService',
    # SQL parser
    'SQLParser',
    'ParsedColumn',
    'ParsedTable',
    'ParsedJoin',
    'CaseExpression',
    # Aggregation
    'AggregateFunction',
    'AggregateExecutor',
    'GroupByExecutor',
    # Window functions
    'WindowSpec',
    'WindowFunction',
    'WindowFunctionExecutor',
    # CTEs
    'CTEExecutor',
    # Subqueries
    'SubqueryExecutor',
]
