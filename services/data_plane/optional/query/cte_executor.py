# CTE (Common Table Expressions) Executor
# Phase 8.4: WITH clause support

from typing import Any, Callable, Dict, List, Optional


class CTEExecutor:
    """Executes Common Table Expressions (WITH clauses).

    Supports:
    - Simple CTEs: WITH name AS (SELECT ...)
    - Multiple CTEs: WITH a AS (...), b AS (...)
    - CTE references in FROM and JOIN clauses
    """

    def __init__(self, query_executor: Callable[[Dict], List[Dict]]):
        """Initialize with query execution function.

        Args:
            query_executor: Function that executes parsed query and returns results
        """
        self._execute_query = query_executor
        self._cte_cache: Dict[str, List[Dict[str, Any]]] = {}

    def execute_with_ctes(
        self,
        ctes: List[Dict[str, Any]],
        main_query: Dict[str, Any]
    ) -> List[Dict[str, Any]]:
        """Execute query with CTE definitions.

        Args:
            ctes: List of CTE definitions [{'name': str, 'query': Dict}, ...]
            main_query: The main SELECT query that uses the CTEs

        Returns:
            Query results
        """
        # Clear cache for new query
        self._cte_cache.clear()

        # Execute each CTE and cache results
        for cte in ctes:
            cte_name = cte['name']
            cte_query = cte['query']

            # Execute CTE query (may reference previously defined CTEs)
            cte_results = self._execute_cte_query(cte_query)
            self._cte_cache[cte_name.upper()] = cte_results

        # Execute main query with CTE references resolved
        result = self._execute_main_query(main_query)

        # Clear cache after query
        self._cte_cache.clear()

        return result

    def _execute_cte_query(self, query: Dict[str, Any]) -> List[Dict[str, Any]]:
        """Execute a CTE query, resolving references to earlier CTEs.

        Args:
            query: Parsed CTE query

        Returns:
            CTE results
        """
        table_name = query.get('table', '').upper()

        # Check if this references another CTE
        if table_name in self._cte_cache:
            # Use cached CTE results as the source
            return self._apply_query_to_rows(
                self._cte_cache[table_name],
                query
            )

        # Otherwise execute as normal query
        return self._execute_query(query)

    def _execute_main_query(self, query: Dict[str, Any]) -> List[Dict[str, Any]]:
        """Execute the main query after CTEs are resolved.

        Args:
            query: Parsed main query

        Returns:
            Query results
        """
        table_name = query.get('table', '').upper()

        # Check if main table is a CTE
        if table_name in self._cte_cache:
            return self._apply_query_to_rows(
                self._cte_cache[table_name],
                query
            )

        # Check for CTE references in JOINs
        if 'joins' in query:
            return self._execute_query_with_cte_joins(query)

        # Normal execution
        return self._execute_query(query)

    def _execute_query_with_cte_joins(
        self,
        query: Dict[str, Any]
    ) -> List[Dict[str, Any]]:
        """Execute query with potential CTE references in JOINs.

        Args:
            query: Parsed query with joins

        Returns:
            Query results
        """
        # For now, delegate to main executor which handles joins
        # The main executor should be updated to check CTE cache
        return self._execute_query(query)

    def _apply_query_to_rows(
        self,
        rows: List[Dict[str, Any]],
        query: Dict[str, Any]
    ) -> List[Dict[str, Any]]:
        """Apply query operations (WHERE, ORDER BY, etc.) to rows.

        Args:
            rows: Input rows
            query: Query with operations to apply

        Returns:
            Filtered/transformed rows
        """
        result = rows

        # Apply WHERE filter
        if 'where' in query:
            result = self._filter_rows(result, query['where'])

        # Apply ORDER BY
        if 'order_by' in query:
            from services.data_plane.optional.query.sql_parser import normalize_order_by
            for item in reversed(normalize_order_by(query['order_by'])):
                col, desc = item['expr'], item['desc']
                nf = desc if item['nulls_first'] is None else item['nulls_first']
                nulls = [r for r in result if r.get(col) is None]
                vals = sorted((r for r in result if r.get(col) is not None),
                              key=lambda r, c=col: r[c], reverse=desc)
                result = nulls + vals if nf else vals + nulls

        # Apply LIMIT/OFFSET
        offset = query.get('offset', 0)
        limit = query.get('limit')
        if offset or limit:
            end = (offset + limit) if limit else None
            result = result[offset:end]

        # Project columns
        columns = query.get('columns', '*')
        if columns != '*' and columns:
            result = self._project_columns(result, columns)

        return result

    def _filter_rows(
        self,
        rows: List[Dict[str, Any]],
        where: Dict[str, Any]
    ) -> List[Dict[str, Any]]:
        """Filter rows based on WHERE clause.

        Args:
            rows: Input rows
            where: Parsed WHERE clause

        Returns:
            Filtered rows
        """
        return [row for row in rows if self._evaluate_condition(row, where)]

    def _evaluate_condition(
        self,
        row: Dict[str, Any],
        condition: Dict[str, Any]
    ) -> bool:
        """Evaluate a WHERE condition on a row.

        Args:
            row: Data row
            condition: Parsed condition

        Returns:
            True if condition matches
        """
        if 'operator' in condition and 'conditions' in condition:
            # Compound condition (AND/OR)
            op = condition['operator']
            conditions = condition['conditions']

            if op == 'AND':
                return all(self._evaluate_condition(row, c) for c in conditions)
            elif op == 'OR':
                return any(self._evaluate_condition(row, c) for c in conditions)

        elif 'column' in condition:
            column = condition['column']
            operator = condition.get('operator', '=')
            value = condition['value']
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

    def _project_columns(
        self,
        rows: List[Dict[str, Any]],
        columns: List[Any]
    ) -> List[Dict[str, Any]]:
        """Project specific columns from rows.

        Args:
            rows: Input rows
            columns: List of column names or dicts with aliases

        Returns:
            Projected rows
        """
        result = []
        for row in rows:
            projected = {}
            for col in columns:
                if isinstance(col, dict):
                    name = col['name']
                    alias = col.get('alias', name)
                    projected[alias] = row.get(name)
                else:
                    projected[col] = row.get(col)
            result.append(projected)
        return result

    def get_cte_data(self, cte_name: str) -> Optional[List[Dict[str, Any]]]:
        """Get cached CTE data by name.

        Args:
            cte_name: CTE name

        Returns:
            Cached CTE data or None
        """
        return self._cte_cache.get(cte_name.upper())

    def has_cte(self, name: str) -> bool:
        """Check if a CTE with given name exists.

        Args:
            name: CTE name

        Returns:
            True if CTE exists
        """
        return name.upper() in self._cte_cache
