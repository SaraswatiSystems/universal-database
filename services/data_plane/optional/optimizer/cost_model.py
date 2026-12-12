# Query Optimizer Cost Model
# Phase 8.6: Cost estimation for query operations

from dataclasses import dataclass
from typing import Any, Dict, List, Optional

from .statistics import TableStatistics


@dataclass
class CostEstimate:
    """Cost estimate for an operation."""
    cpu_cost: float  # CPU cycles (relative units)
    io_cost: float  # I/O operations
    memory_cost: float  # Memory usage (bytes)
    estimated_rows: int  # Rows produced
    total_cost: float = 0.0  # Combined cost

    def __post_init__(self):
        # Weight factors for combining costs
        cpu_weight = 1.0
        io_weight = 10.0  # I/O is more expensive
        memory_weight = 0.01

        self.total_cost = (
            self.cpu_cost * cpu_weight +
            self.io_cost * io_weight +
            self.memory_cost * memory_weight
        )


class CostModel:
    """Cost model for estimating query operation costs."""

    # Cost units (arbitrary, relative to each other)
    SEQ_SCAN_COST_PER_ROW = 1.0
    INDEX_SCAN_COST_PER_ROW = 0.1
    HASH_BUILD_COST_PER_ROW = 2.0
    HASH_PROBE_COST_PER_ROW = 0.1
    NESTED_LOOP_COST_PER_ROW = 10.0
    MERGE_JOIN_COST_PER_ROW = 0.5
    SORT_COST_PER_ROW = 2.0
    FILTER_COST_PER_ROW = 0.1
    PROJECT_COST_PER_ROW = 0.05
    AGGREGATE_COST_PER_ROW = 0.5

    def __init__(self):
        pass

    def estimate_scan(
        self,
        table_stats: TableStatistics,
        predicate: Optional[Dict] = None
    ) -> CostEstimate:
        """Estimate cost of a full table scan.

        Args:
            table_stats: Table statistics
            predicate: Optional WHERE predicate

        Returns:
            Cost estimate
        """
        row_count = table_stats.row_count

        # Apply selectivity if predicate exists
        output_rows = row_count
        if predicate:
            selectivity = self._estimate_selectivity(table_stats, predicate)
            output_rows = int(row_count * selectivity)

        cpu_cost = row_count * self.SEQ_SCAN_COST_PER_ROW
        if predicate:
            cpu_cost += row_count * self.FILTER_COST_PER_ROW

        io_cost = (row_count * table_stats.avg_row_size) / 4096  # Pages

        return CostEstimate(
            cpu_cost=cpu_cost,
            io_cost=io_cost,
            memory_cost=0,  # Sequential scan doesn't buffer
            estimated_rows=output_rows
        )

    def estimate_index_scan(
        self,
        table_stats: TableStatistics,
        predicate: Dict,
        index_selectivity: float = 0.1
    ) -> CostEstimate:
        """Estimate cost of an index scan.

        Args:
            table_stats: Table statistics
            predicate: WHERE predicate using index
            index_selectivity: Estimated fraction of rows matched

        Returns:
            Cost estimate
        """
        output_rows = int(table_stats.row_count * index_selectivity)

        # Index lookup cost + row fetch cost
        cpu_cost = output_rows * self.INDEX_SCAN_COST_PER_ROW
        io_cost = output_rows * 2  # Index + row access

        return CostEstimate(
            cpu_cost=cpu_cost,
            io_cost=io_cost,
            memory_cost=0,
            estimated_rows=output_rows
        )

    def estimate_hash_join(
        self,
        left_rows: int,
        right_rows: int,
        join_selectivity: float = 0.1
    ) -> CostEstimate:
        """Estimate cost of a hash join.

        Args:
            left_rows: Rows from left table
            right_rows: Rows from right table
            join_selectivity: Estimated output/input ratio

        Returns:
            Cost estimate
        """
        # Build hash table on smaller side
        build_rows = min(left_rows, right_rows)
        probe_rows = max(left_rows, right_rows)

        cpu_cost = (
            build_rows * self.HASH_BUILD_COST_PER_ROW +
            probe_rows * self.HASH_PROBE_COST_PER_ROW
        )
        io_cost = (left_rows + right_rows) * 0.1
        memory_cost = build_rows * 100  # Estimate hash table size

        output_rows = int(left_rows * right_rows * join_selectivity)

        return CostEstimate(
            cpu_cost=cpu_cost,
            io_cost=io_cost,
            memory_cost=memory_cost,
            estimated_rows=output_rows
        )

    def estimate_nested_loop_join(
        self,
        left_rows: int,
        right_rows: int,
        join_selectivity: float = 0.1
    ) -> CostEstimate:
        """Estimate cost of a nested loop join.

        Args:
            left_rows: Rows from left table
            right_rows: Rows from right table
            join_selectivity: Estimated output/input ratio

        Returns:
            Cost estimate
        """
        cpu_cost = left_rows * right_rows * self.NESTED_LOOP_COST_PER_ROW
        io_cost = left_rows * right_rows * 0.01

        output_rows = int(left_rows * right_rows * join_selectivity)

        return CostEstimate(
            cpu_cost=cpu_cost,
            io_cost=io_cost,
            memory_cost=0,  # No extra memory needed
            estimated_rows=output_rows
        )

    def estimate_merge_join(
        self,
        left_rows: int,
        right_rows: int,
        already_sorted: bool = False
    ) -> CostEstimate:
        """Estimate cost of a merge join.

        Args:
            left_rows: Rows from left table
            right_rows: Rows from right table
            already_sorted: Whether inputs are already sorted

        Returns:
            Cost estimate
        """
        sort_cost = 0.0
        if not already_sorted:
            # Add sorting cost
            sort_cost = (
                left_rows * self.SORT_COST_PER_ROW +
                right_rows * self.SORT_COST_PER_ROW
            )

        merge_cost = (left_rows + right_rows) * self.MERGE_JOIN_COST_PER_ROW
        cpu_cost = sort_cost + merge_cost
        io_cost = (left_rows + right_rows) * 0.1

        # Merge join output depends on key overlap
        output_rows = min(left_rows, right_rows)

        return CostEstimate(
            cpu_cost=cpu_cost,
            io_cost=io_cost,
            memory_cost=0,
            estimated_rows=output_rows
        )

    def estimate_sort(self, input_rows: int) -> CostEstimate:
        """Estimate cost of sorting.

        Args:
            input_rows: Number of rows to sort

        Returns:
            Cost estimate
        """
        cpu_cost = input_rows * self.SORT_COST_PER_ROW
        memory_cost = input_rows * 100  # In-memory sort

        return CostEstimate(
            cpu_cost=cpu_cost,
            io_cost=0,
            memory_cost=memory_cost,
            estimated_rows=input_rows
        )

    def estimate_aggregate(
        self,
        input_rows: int,
        group_columns: int = 0,
        distinct_groups: int = 0
    ) -> CostEstimate:
        """Estimate cost of aggregation.

        Args:
            input_rows: Number of input rows
            group_columns: Number of GROUP BY columns
            distinct_groups: Estimated distinct groups

        Returns:
            Cost estimate
        """
        cpu_cost = input_rows * self.AGGREGATE_COST_PER_ROW

        if group_columns > 0:
            # Hash-based grouping
            memory_cost = distinct_groups * 100
            output_rows = distinct_groups
        else:
            # Single group
            memory_cost = 100
            output_rows = 1

        return CostEstimate(
            cpu_cost=cpu_cost,
            io_cost=0,
            memory_cost=memory_cost,
            estimated_rows=output_rows
        )

    def _estimate_selectivity(
        self,
        table_stats: TableStatistics,
        predicate: Dict
    ) -> float:
        """Estimate predicate selectivity.

        Args:
            table_stats: Table statistics
            predicate: Parsed predicate

        Returns:
            Selectivity (fraction 0-1)
        """
        if 'operator' in predicate and 'conditions' in predicate:
            # Compound predicate (AND/OR)
            op = predicate['operator']
            conditions = predicate['conditions']

            selectivities = [
                self._estimate_selectivity(table_stats, c)
                for c in conditions
            ]

            if op == 'AND':
                # Multiply selectivities (independence assumption)
                result = 1.0
                for s in selectivities:
                    result *= s
                return result
            elif op == 'OR':
                # Inclusion-exclusion (simplified)
                result = 0.0
                for s in selectivities:
                    result = result + s - result * s
                return result

        elif 'column' in predicate:
            column = predicate['column']
            operator = predicate.get('operator', '=')
            value = predicate.get('value')

            return table_stats.get_selectivity(column, operator, value)

        return 0.5  # Default

    def choose_join_algorithm(
        self,
        left_rows: int,
        right_rows: int,
        has_equality: bool,
        has_index: bool = False
    ) -> str:
        """Choose the best join algorithm based on input sizes.

        Args:
            left_rows: Rows from left table
            right_rows: Rows from right table
            has_equality: Whether join has equality condition
            has_index: Whether an index is available

        Returns:
            Recommended join algorithm name
        """
        if has_equality:
            # Hash join is usually best for equality joins
            hash_cost = self.estimate_hash_join(left_rows, right_rows)
            nested_cost = self.estimate_nested_loop_join(left_rows, right_rows)

            if hash_cost.total_cost < nested_cost.total_cost:
                return 'HASH_JOIN'

        # For small tables, nested loop is fine
        if left_rows * right_rows < 10000:
            return 'NESTED_LOOP'

        return 'HASH_JOIN' if has_equality else 'NESTED_LOOP'
