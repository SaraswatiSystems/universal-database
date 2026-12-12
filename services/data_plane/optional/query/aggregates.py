# Aggregate Function Implementations for SQL
# Phase 8.1: GROUP BY and Aggregation Functions

from typing import Any, Callable, Dict, List, Optional
from dataclasses import dataclass
import math


@dataclass
class AggregateFunction:
    """Represents a parsed aggregate function."""
    name: str  # SUM, COUNT, AVG, MIN, MAX, etc.
    column: Optional[str]  # Column name, or None for COUNT(*)
    alias: Optional[str] = None  # AS alias
    distinct: bool = False  # COUNT(DISTINCT col)


class AggregateExecutor:
    """Executes aggregate functions on grouped data."""

    # Registry of aggregate functions
    _functions: Dict[str, Callable] = {}

    @classmethod
    def register(cls, name: str, func: Callable):
        """Register an aggregate function."""
        cls._functions[name.upper()] = func

    @classmethod
    def execute(cls, name: str, values: List[Any], distinct: bool = False) -> Any:
        """Execute an aggregate function on a list of values.

        Args:
            name: Function name (COUNT, SUM, AVG, etc.)
            values: List of values to aggregate
            distinct: Whether to consider only distinct values

        Returns:
            Aggregated result
        """
        name = name.upper()
        if name not in cls._functions:
            raise ValueError(f"Unknown aggregate function: {name}")

        if distinct:
            # Remove duplicates while preserving order
            seen = set()
            unique_values = []
            for v in values:
                if v not in seen:
                    seen.add(v)
                    unique_values.append(v)
            values = unique_values

        return cls._functions[name](values)


# Register built-in aggregate functions

def _count(values: List[Any]) -> int:
    """COUNT: Count non-null values."""
    return sum(1 for v in values if v is not None)


def _count_star(values: List[Any]) -> int:
    """COUNT(*): Count all rows including nulls."""
    return len(values)


def _sum(values: List[Any]) -> Optional[float]:
    """SUM: Sum of values; NULL over empty or all-NULL input (SQL standard)."""
    non_null = [v for v in values if v is not None]
    if not non_null:
        return None
    return sum(non_null)


def _avg(values: List[Any]) -> Optional[float]:
    """AVG: Average of values."""
    non_null = [v for v in values if v is not None]
    if not non_null:
        return None
    return sum(non_null) / len(non_null)


def _nan_last_key(v: Any) -> tuple:
    """Total-order key: NaN greater than every number (Postgres; AUD32-3)."""
    return (1, 0) if isinstance(v, float) and v != v else (0, v)


def _min(values: List[Any]) -> Optional[Any]:
    """MIN: Minimum value."""
    non_null = [v for v in values if v is not None]
    if not non_null:
        return None
    return min(non_null, key=_nan_last_key)


def _max(values: List[Any]) -> Optional[Any]:
    """MAX: Maximum value."""
    non_null = [v for v in values if v is not None]
    if not non_null:
        return None
    return max(non_null, key=_nan_last_key)


def _stddev(values: List[Any]) -> Optional[float]:
    """STDDEV: Standard deviation (population)."""
    non_null = [v for v in values if v is not None]
    if len(non_null) < 1:
        return None
    if len(non_null) == 1:
        return 0.0

    mean = sum(non_null) / len(non_null)
    variance = sum((x - mean) ** 2 for x in non_null) / len(non_null)
    return math.sqrt(variance)


def _stddev_sample(values: List[Any]) -> Optional[float]:
    """STDDEV_SAMP: Standard deviation (sample)."""
    non_null = [v for v in values if v is not None]
    if len(non_null) < 2:
        return None

    mean = sum(non_null) / len(non_null)
    variance = sum((x - mean) ** 2 for x in non_null) / (len(non_null) - 1)
    return math.sqrt(variance)


def _variance(values: List[Any]) -> Optional[float]:
    """VARIANCE: Variance (population)."""
    non_null = [v for v in values if v is not None]
    if len(non_null) < 1:
        return None
    if len(non_null) == 1:
        return 0.0

    mean = sum(non_null) / len(non_null)
    return sum((x - mean) ** 2 for x in non_null) / len(non_null)


def _variance_sample(values: List[Any]) -> Optional[float]:
    """VAR_SAMP: Variance (sample)."""
    non_null = [v for v in values if v is not None]
    if len(non_null) < 2:
        return None

    mean = sum(non_null) / len(non_null)
    return sum((x - mean) ** 2 for x in non_null) / (len(non_null) - 1)


# Register all functions
AggregateExecutor.register('COUNT', _count)
AggregateExecutor.register('COUNT_STAR', _count_star)
AggregateExecutor.register('SUM', _sum)
AggregateExecutor.register('AVG', _avg)
AggregateExecutor.register('MIN', _min)
AggregateExecutor.register('MAX', _max)
AggregateExecutor.register('STDDEV', _stddev)
AggregateExecutor.register('STDDEV_POP', _stddev)
AggregateExecutor.register('STDDEV_SAMP', _stddev_sample)
AggregateExecutor.register('VARIANCE', _variance)
AggregateExecutor.register('VAR_POP', _variance)
AggregateExecutor.register('VAR_SAMP', _variance_sample)


class GroupByExecutor:
    """Executes GROUP BY with aggregate functions."""

    def __init__(self):
        self._agg_executor = AggregateExecutor

    def execute(
        self,
        rows: List[Dict[str, Any]],
        group_columns: List[str],
        aggregates: List[AggregateFunction],
        having: Optional[Dict] = None
    ) -> List[Dict[str, Any]]:
        """Execute GROUP BY with aggregates.

        Args:
            rows: Input rows
            group_columns: Columns to group by
            aggregates: List of aggregate functions to apply
            having: Optional HAVING clause filter

        Returns:
            List of grouped/aggregated rows
        """
        # Special case: no GROUP BY but has aggregates (aggregate entire table)
        if not group_columns:
            results = self._aggregate_all(rows, aggregates)
            if having:
                # No GROUP BY: the whole input is one group for HAVING.
                canonical = {f"{a.name}({a.column or '*'})": self._compute_aggregate(a, rows)
                             for a in aggregates}
                for node in self._having_aggregates(having):
                    key = f"{node['function']}({node.get('column') or '*'})"
                    if key not in canonical:
                        canonical[key] = self._compute_aggregate(AggregateFunction(
                            name=node['function'],
                            column=self._resolve_agg_column(node.get('column'), rows)), rows)
                results = [r for r in results if self._evaluate_having({**r, **canonical}, having)]
            return results

        # Group rows by group_columns
        groups: Dict[tuple, List[Dict]] = {}
        for row in rows:
            key = tuple(row.get(col) for col in group_columns)
            if key not in groups:
                groups[key] = []
            groups[key].append(row)

        # Apply aggregates to each group
        results = []
        canonical_rows = []  # aggregate values under COUNT(*)-style names, for HAVING
        for group_key, group_rows in groups.items():
            result_row = {}
            canonical = {}

            # Add group columns
            for i, col in enumerate(group_columns):
                result_row[col] = group_key[i]

            # Add aggregate results
            for agg in aggregates:
                agg_result = self._compute_aggregate(agg, group_rows)
                result_key = agg.alias or f"{agg.name}({agg.column or '*'})"
                result_row[result_key] = agg_result
                canonical[f"{agg.name}({agg.column or '*'})"] = agg_result

            # HAVING aggregates that are not projected are computed per group too.
            for node in self._having_aggregates(having):
                key = f"{node['function']}({node.get('column') or '*'})"
                if key not in canonical:
                    canonical[key] = self._compute_aggregate(AggregateFunction(
                        name=node['function'],
                        column=self._resolve_agg_column(node.get('column'), group_rows)),
                        group_rows)

            results.append(result_row)
            canonical_rows.append(canonical)

        # Apply HAVING filter (an aliased aggregate is still reachable as COUNT(*) etc.)
        if having:
            results = [r for r, c in zip(results, canonical_rows)
                       if self._evaluate_having({**r, **c}, having)]

        return results

    @classmethod
    def _having_aggregates(cls, having: Optional[Dict]) -> List[Dict]:
        """All aggregate condition nodes in a HAVING tree."""
        if not having:
            return []
        if 'conditions' in having:
            out: List[Dict] = []
            for c in having['conditions']:
                out.extend(cls._having_aggregates(c))
            return out
        return [having] if having.get('type') == 'aggregate' else []

    @staticmethod
    def _resolve_agg_column(col: Optional[str], rows: List[Dict[str, Any]]) -> Optional[str]:
        """``u.id`` -> ``id`` unless the rows carry the qualified key."""
        if not col or '.' not in col or any(col in r for r in rows):
            return col
        return col.split('.', 1)[1]

    def _aggregate_all(
        self,
        rows: List[Dict[str, Any]],
        aggregates: List[AggregateFunction]
    ) -> List[Dict[str, Any]]:
        """Aggregate entire table (no GROUP BY)."""
        result_row = {}

        for agg in aggregates:
            agg_result = self._compute_aggregate(agg, rows)
            result_key = agg.alias or f"{agg.name}({agg.column or '*'})"
            result_row[result_key] = agg_result

        return [result_row] if result_row else []

    def _compute_aggregate(
        self,
        agg: AggregateFunction,
        rows: List[Dict[str, Any]]
    ) -> Any:
        """Compute a single aggregate function on rows."""
        name = agg.name.upper()

        # COUNT(*) special case
        if name == 'COUNT' and agg.column in (None, '*'):
            return len(rows)

        # Extract column values
        values = [row.get(agg.column) for row in rows]

        # Execute aggregate
        return self._agg_executor.execute(name, values, agg.distinct)

    def _evaluate_having(self, row: Dict[str, Any], having: Dict) -> bool:
        """Evaluate HAVING clause on an aggregated row."""
        if 'operator' in having and 'conditions' in having:
            # Compound condition (AND/OR)
            op = having['operator']
            conditions = having['conditions']

            if op == 'AND':
                return all(self._evaluate_having(row, c) for c in conditions)
            elif op == 'OR':
                return any(self._evaluate_having(row, c) for c in conditions)
        elif 'type' in having and having['type'] == 'aggregate':
            # Aggregate condition (e.g., HAVING COUNT(*) > 1)
            func = having['function']
            col = having.get('column') or '*'
            key = f"{func}({col})"
            operator = having['operator']
            value = having['value']

            row_value = row.get(key)
            if row_value is None:
                return False

            if operator == '=':
                return row_value == value
            elif operator == '!=':
                return row_value != value
            elif operator == '>':
                return row_value > value
            elif operator == '<':
                return row_value < value
            elif operator == '>=':
                return row_value >= value
            elif operator == '<=':
                return row_value <= value
        elif 'column' in having:
            # Simple column condition
            column = having['column']
            operator = having['operator']
            value = having['value']

            row_value = row.get(column)
            if row_value is None:
                return False

            if operator == '=':
                return row_value == value
            elif operator == '!=':
                return row_value != value
            elif operator == '>':
                return row_value > value
            elif operator == '<':
                return row_value < value
            elif operator == '>=':
                return row_value >= value
            elif operator == '<=':
                return row_value <= value

        return True
