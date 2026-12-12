"""
Common Table Expressions (CTEs) - Phase 20

WITH clause support for SQL queries, including recursive CTEs.
"""

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Callable, Set
from enum import Enum

from services.data_plane.optional.query.fn_limits import value_size

# SQL-FN-DOS: cumulative budgets for recursive CTE output.
MAX_RECURSIVE_ROWS = 100_000
MAX_RECURSIVE_BYTES = 64 * 1024 * 1024
MAX_RECURSIVE_ITERATIONS = 10_000


@dataclass
class CTEDefinition:
    """
    Definition of a Common Table Expression.

    Represents one named subquery in a WITH clause.
    """
    name: str
    columns: List[str] = field(default_factory=list)  # Optional column aliases
    query: Dict[str, Any] = field(default_factory=dict)  # Parsed subquery
    is_recursive: bool = False
    materialized: Optional[bool] = None  # None = auto, True = force, False = inline


@dataclass
class CTEContext:
    """Execution context for CTEs."""
    definitions: Dict[str, CTEDefinition] = field(default_factory=dict)
    results: Dict[str, List[Dict[str, Any]]] = field(default_factory=dict)
    dependencies: Dict[str, Set[str]] = field(default_factory=dict)


class CTEExecutor:
    """
    Executes Common Table Expressions.

    Handles:
    - Simple CTEs (named subqueries)
    - Recursive CTEs
    - Multiple CTEs with dependencies
    - Materialization hints
    """

    def __init__(
        self,
        query_executor: Callable[[Dict[str, Any], Dict[str, List[Dict]]], List[Dict[str, Any]]]
    ):
        """
        Initialize CTE executor.

        Args:
            query_executor: Function to execute a parsed query
                            Takes (query, cte_tables) and returns results
        """
        self._execute_query = query_executor

    def execute(
        self,
        cte_definitions: List[CTEDefinition],
        main_query: Dict[str, Any]
    ) -> List[Dict[str, Any]]:
        """
        Execute a query with CTEs.

        Args:
            cte_definitions: List of CTE definitions
            main_query: The main query that uses CTEs

        Returns:
            Query results
        """
        context = CTEContext()

        # Build dependency graph and order CTEs
        for cte in cte_definitions:
            context.definitions[cte.name] = cte
            context.dependencies[cte.name] = self._find_dependencies(
                cte.query, set(d.name for d in cte_definitions)
            )

        # Execute CTEs in dependency order
        execution_order = self._topological_sort(context.dependencies)

        for cte_name in execution_order:
            cte = context.definitions[cte_name]
            if cte.is_recursive:
                result = self._execute_recursive_cte(cte, context)
            else:
                result = self._execute_cte(cte, context)

            # Apply column aliases if specified
            if cte.columns:
                result = self._apply_column_aliases(result, cte.columns)

            context.results[cte_name] = result

        # Execute main query with CTE results available
        return self._execute_query(main_query, context.results)

    def _execute_cte(
        self,
        cte: CTEDefinition,
        context: CTEContext
    ) -> List[Dict[str, Any]]:
        """Execute a simple (non-recursive) CTE."""
        return self._execute_query(cte.query, context.results)

    def _execute_recursive_cte(
        self,
        cte: CTEDefinition,
        context: CTEContext,
        max_iterations: Optional[int] = None
    ) -> List[Dict[str, Any]]:
        """
        Execute a recursive CTE.

        A recursive CTE has the form:
        WITH RECURSIVE cte_name AS (
            <anchor query>
            UNION [ALL]
            <recursive query referencing cte_name>
        )
        """
        if max_iterations is None:
            max_iterations = MAX_RECURSIVE_ITERATIONS
        query = cte.query

        # Extract anchor and recursive parts
        if 'union' not in query:
            # Not actually recursive
            return self._execute_cte(cte, context)

        anchor_query = query.get('anchor', query.get('left'))
        recursive_query = query.get('recursive', query.get('right'))
        union_all = query.get('union_all', False)

        # Execute anchor query
        result = self._execute_query(anchor_query, context.results)
        working_set = list(result)
        all_rows = list(result)

        # Iterate until fixed point
        iterations = 0
        total_rows = 0
        total_bytes = 0
        seen_rows = set()

        def row_key(row: Dict[str, Any]) -> Any:
            return repr(sorted(row.items(), key=lambda kv: kv[0]))

        if not union_all:
            # UNION (distinct): dedupe the anchor too; this is the cycle guard
            deduped = []
            for row in all_rows:
                k = row_key(row)
                if k not in seen_rows:
                    seen_rows.add(k)
                    deduped.append(row)
            all_rows = deduped
            working_set = list(deduped)

        while working_set:
            if iterations >= max_iterations:
                raise ValueError(
                    f"Recursive CTE '{cte.name}' exceeded the recursive CTE "
                    f"iteration cap MAX_RECURSIVE_ITERATIONS={max_iterations} "
                    f"(possible cycle; use UNION instead of UNION ALL "
                    f"or add a termination condition)")
            iterations += 1

            # Make current working set available as the CTE
            cte_tables = dict(context.results)
            cte_tables[cte.name] = working_set

            # Execute recursive query
            new_rows = self._execute_query(recursive_query, cte_tables)

            if not new_rows:
                break

            # Filter for UNION (distinct)
            if not union_all:
                filtered = []
                for row in new_rows:
                    k = row_key(row)
                    if k not in seen_rows:
                        seen_rows.add(k)
                        filtered.append(row)
                new_rows = filtered

            if not new_rows:
                break

            total_rows += len(new_rows)
            if total_rows > MAX_RECURSIVE_ROWS:
                raise ValueError(
                    f"Recursive CTE '{cte.name}' exceeded {MAX_RECURSIVE_ROWS} rows")
            for row in new_rows:
                vals = row.values() if isinstance(row, dict) else row
                for v in vals:
                    if isinstance(v, (str, bytes, bytearray)):
                        total_bytes += len(v)
                    elif isinstance(v, (list, tuple, dict)):
                        total_bytes += value_size(v)
            if total_bytes > MAX_RECURSIVE_BYTES:
                raise ValueError(
                    f"Recursive CTE '{cte.name}' exceeded {MAX_RECURSIVE_BYTES} bytes")

            all_rows.extend(new_rows)
            working_set = new_rows

        return all_rows

    def _find_dependencies(
        self,
        query: Dict[str, Any],
        cte_names: Set[str]
    ) -> Set[str]:
        """Find which CTEs a query depends on."""
        deps = set()

        def scan(obj):
            if isinstance(obj, dict):
                # Check for table references
                table = obj.get('table') or obj.get('from')
                if isinstance(table, str) and table in cte_names:
                    deps.add(table)

                # Check joins
                for join in obj.get('joins', []):
                    if join.get('table') in cte_names:
                        deps.add(join['table'])

                # Recurse
                for v in obj.values():
                    scan(v)

            elif isinstance(obj, list):
                for item in obj:
                    scan(item)

        scan(query)
        return deps

    def _topological_sort(
        self,
        dependencies: Dict[str, Set[str]]
    ) -> List[str]:
        """Sort CTEs by dependencies (Kahn's algorithm)."""
        in_degree = {name: 0 for name in dependencies}
        for name, deps in dependencies.items():
            for dep in deps:
                if dep in in_degree:
                    in_degree[name] += 1

        # Start with nodes that have no dependencies
        queue = [name for name, degree in in_degree.items() if degree == 0]
        result = []

        while queue:
            node = queue.pop(0)
            result.append(node)

            # Reduce in-degree of dependents
            for name, deps in dependencies.items():
                if node in deps:
                    in_degree[name] -= 1
                    if in_degree[name] == 0 and name not in result:
                        queue.append(name)

        # Handle cycles (add remaining)
        for name in dependencies:
            if name not in result:
                result.append(name)

        return result

    def _apply_column_aliases(
        self,
        rows: List[Dict[str, Any]],
        aliases: List[str]
    ) -> List[Dict[str, Any]]:
        """Apply column aliases to result rows."""
        if not rows or not aliases:
            return rows

        result = []
        for row in rows:
            new_row = {}
            cols = list(row.keys())
            for i, alias in enumerate(aliases):
                if i < len(cols):
                    new_row[alias] = row[cols[i]]
            result.append(new_row)

        return result


class RecursiveCTE:
    """
    Helper for building recursive CTEs programmatically.
    """

    def __init__(self, name: str, columns: Optional[List[str]] = None):
        self.name = name
        self.columns = columns or []
        self.anchor_query: Optional[Dict] = None
        self.recursive_query: Optional[Dict] = None
        self.union_all = True

    def anchor(self, query: Dict[str, Any]) -> 'RecursiveCTE':
        """Set the anchor (base case) query."""
        self.anchor_query = query
        return self

    def recursive(self, query: Dict[str, Any]) -> 'RecursiveCTE':
        """Set the recursive query."""
        self.recursive_query = query
        return self

    def distinct(self) -> 'RecursiveCTE':
        """Use UNION instead of UNION ALL."""
        self.union_all = False
        return self

    def build(self) -> CTEDefinition:
        """Build the CTE definition."""
        return CTEDefinition(
            name=self.name,
            columns=self.columns,
            query={
                'union': True,
                'anchor': self.anchor_query,
                'recursive': self.recursive_query,
                'union_all': self.union_all
            },
            is_recursive=True
        )
