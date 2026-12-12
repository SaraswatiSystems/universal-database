"""
Query Optimizer Interfaces - Phase 19

Defines interfaces for statistics, cost estimation, and query planning.
"""

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple, Set
from enum import Enum
from datetime import datetime


class ScanType(Enum):
    """Types of table scans."""
    SEQ_SCAN = "seq_scan"        # Full table scan
    INDEX_SCAN = "index_scan"    # Index lookup
    INDEX_ONLY = "index_only"    # Index-only scan
    BITMAP_SCAN = "bitmap_scan"  # Bitmap index scan


class JoinType(Enum):
    """Types of join algorithms."""
    NESTED_LOOP = "nested_loop"
    HASH_JOIN = "hash_join"
    MERGE_JOIN = "merge_join"
    INDEX_JOIN = "index_join"


class AggregationType(Enum):
    """Types of aggregation."""
    PLAIN = "plain"       # No grouping
    SORTED = "sorted"     # Group by pre-sorted input
    HASHED = "hashed"     # Hash-based grouping


@dataclass
class ColumnStatistics:
    """Statistics for a table column."""
    column_name: str
    null_count: int = 0
    distinct_count: int = 0
    min_value: Any = None
    max_value: Any = None
    avg_width: float = 0.0  # Average bytes per value
    most_common_values: List[Tuple[Any, float]] = field(default_factory=list)
    histogram_bounds: List[Any] = field(default_factory=list)
    correlation: float = 0.0  # Physical vs logical ordering correlation


@dataclass
class TableStatistics:
    """Statistics for a table."""
    table_name: str
    row_count: int = 0
    page_count: int = 0
    avg_row_width: float = 0.0
    last_analyzed: Optional[datetime] = None
    columns: Dict[str, ColumnStatistics] = field(default_factory=dict)


@dataclass
class IndexStatistics:
    """Statistics for an index."""
    index_name: str
    table_name: str
    columns: List[str] = field(default_factory=list)
    unique: bool = False
    row_count: int = 0
    page_count: int = 0
    tree_height: int = 0
    leaf_pages: int = 0
    distinct_keys: int = 0


@dataclass
class PlanNode:
    """A node in an execution plan tree."""
    node_type: str
    estimated_rows: float = 0.0
    estimated_cost: float = 0.0
    actual_rows: int = 0
    actual_time_ms: float = 0.0
    children: List['PlanNode'] = field(default_factory=list)
    properties: Dict[str, Any] = field(default_factory=dict)

    def total_cost(self) -> float:
        """Total cost including children."""
        child_cost = sum(c.total_cost() for c in self.children)
        return self.estimated_cost + child_cost


@dataclass
class ExecutionPlan:
    """Complete execution plan for a query."""
    root: PlanNode
    total_cost: float = 0.0
    estimated_rows: float = 0.0
    planning_time_ms: float = 0.0
    execution_time_ms: float = 0.0


class IStatisticsCollector(ABC):
    """
    Interface for collecting and managing table/index statistics.
    """

    @abstractmethod
    def analyze_table(self, table_name: str, sample_percent: float = 10.0) -> TableStatistics:
        """Collect statistics for a table."""
        pass

    @abstractmethod
    def get_table_stats(self, table_name: str) -> Optional[TableStatistics]:
        """Get cached statistics for a table."""
        pass

    @abstractmethod
    def analyze_index(self, index_name: str) -> IndexStatistics:
        """Collect statistics for an index."""
        pass

    @abstractmethod
    def get_index_stats(self, index_name: str) -> Optional[IndexStatistics]:
        """Get cached statistics for an index."""
        pass

    @abstractmethod
    def estimate_selectivity(
        self,
        table_name: str,
        column_name: str,
        operator: str,
        value: Any
    ) -> float:
        """Estimate selectivity of a predicate."""
        pass


class ICostModel(ABC):
    """
    Interface for estimating query operation costs.
    """

    @abstractmethod
    def seq_scan_cost(self, table_stats: TableStatistics) -> float:
        """Estimate cost of sequential scan."""
        pass

    @abstractmethod
    def index_scan_cost(
        self,
        table_stats: TableStatistics,
        index_stats: IndexStatistics,
        selectivity: float
    ) -> float:
        """Estimate cost of index scan."""
        pass

    @abstractmethod
    def nested_loop_join_cost(
        self,
        outer_rows: float,
        inner_cost: float,
        inner_rows: float
    ) -> float:
        """Estimate cost of nested loop join."""
        pass

    @abstractmethod
    def hash_join_cost(
        self,
        outer_rows: float,
        inner_rows: float,
        outer_cost: float,
        inner_cost: float
    ) -> float:
        """Estimate cost of hash join."""
        pass

    @abstractmethod
    def sort_cost(self, rows: float, width: float) -> float:
        """Estimate cost of sorting."""
        pass

    @abstractmethod
    def aggregate_cost(
        self,
        rows: float,
        groups: float,
        agg_type: AggregationType
    ) -> float:
        """Estimate cost of aggregation."""
        pass


class IQueryPlanner(ABC):
    """
    Interface for query planning and optimization.
    """

    @abstractmethod
    def plan_query(self, query: str) -> ExecutionPlan:
        """Generate execution plan for query."""
        pass

    @abstractmethod
    def explain(self, query: str, analyze: bool = False) -> str:
        """Generate human-readable plan explanation."""
        pass

    @abstractmethod
    def estimate_cardinality(
        self,
        table_name: str,
        predicates: List[Tuple[str, str, Any]]
    ) -> float:
        """Estimate result cardinality with predicates."""
        pass


class IBufferPool(ABC):
    """
    Interface for buffer pool management.
    """

    @abstractmethod
    def get_page(self, table_name: str, page_id: int) -> Optional[Any]:
        """Get a page from the buffer pool."""
        pass

    @abstractmethod
    def pin_page(self, table_name: str, page_id: int) -> bool:
        """Pin a page to prevent eviction."""
        pass

    @abstractmethod
    def unpin_page(self, table_name: str, page_id: int) -> None:
        """Unpin a page to allow eviction."""
        pass

    @abstractmethod
    def flush_page(self, table_name: str, page_id: int) -> bool:
        """Flush a dirty page to disk."""
        pass

    @abstractmethod
    def get_stats(self) -> Dict[str, Any]:
        """Get buffer pool statistics."""
        pass


class IQueryCache(ABC):
    """
    Interface for query result caching.
    """

    @abstractmethod
    def get(self, query_key: str) -> Optional[Any]:
        """Get cached result."""
        pass

    @abstractmethod
    def put(self, query_key: str, result: Any, ttl_seconds: int = 300) -> None:
        """Cache a result."""
        pass

    @abstractmethod
    def invalidate(self, table_name: str) -> int:
        """Invalidate cache entries for a table."""
        pass

    @abstractmethod
    def clear(self) -> None:
        """Clear all cached entries."""
        pass
