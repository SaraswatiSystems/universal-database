# Subquery Execution Engine
# Phase 8.3: Subquery Support

from typing import Any, Callable, Dict, List, Optional


def _deadline() -> None:
    """Raise SQLTimeoutError once the current SQL statement deadline passed."""
    from services.data_plane.optional.query.sql_service import _check_deadline
    _check_deadline()


class SubqueryExecutor:
    """Executes subqueries for SQL processing.

    Supports:
    - Scalar subqueries: (SELECT MAX(price) FROM products)
    - Column subqueries: IN (SELECT id FROM users)
    - Table subqueries: FROM (SELECT * FROM ...) AS derived
    - EXISTS/NOT EXISTS: EXISTS (SELECT 1 FROM ...)
    - Correlated subqueries: Reference outer query columns
    """

    def __init__(self, query_executor: Callable[[str], Any]):
        """Initialize with query execution function.

        Args:
            query_executor: Function that executes SQL and returns results
        """
        self._execute_query = query_executor

    def execute_scalar(
        self,
        subquery: Dict[str, Any],
        outer_row: Optional[Dict[str, Any]] = None
    ) -> Any:
        """Execute scalar subquery returning a single value.

        Args:
            subquery: Parsed subquery dict
            outer_row: Optional row from outer query for correlated subqueries

        Returns:
            Single scalar value from subquery

        Raises:
            ValueError: If subquery returns more than one row/column
        """
        # Build and execute the subquery
        results = self._execute_subquery(subquery, outer_row)

        if not results:
            return None

        if len(results) > 1:
            raise ValueError("Scalar subquery returned more than one row")

        # Get first row's first column value
        row = results[0]
        if not row:
            return None

        # Get first value from row
        values = list(row.values())
        if len(values) > 1 and subquery.get('check_single_column', True):
            raise ValueError("Scalar subquery returned more than one column")

        return values[0] if values else None

    def execute_column(
        self,
        subquery: Dict[str, Any],
        outer_row: Optional[Dict[str, Any]] = None
    ) -> List[Any]:
        """Execute subquery returning a list of values (single column).

        Used for IN (SELECT ...) and NOT IN (SELECT ...) clauses.

        Args:
            subquery: Parsed subquery dict
            outer_row: Optional row from outer query for correlated subqueries

        Returns:
            List of values from the subquery's single column
        """
        results = self._execute_subquery(subquery, outer_row)

        if not results:
            return []

        # Extract first column value from each row
        values = []
        for i, row in enumerate(results):
            if not (i & 1023):
                _deadline()
            if row:
                first_value = list(row.values())[0]
                values.append(first_value)

        return values

    def execute_table(
        self,
        subquery: Dict[str, Any],
        outer_row: Optional[Dict[str, Any]] = None
    ) -> List[Dict[str, Any]]:
        """Execute table subquery returning multiple rows/columns.

        Used for derived tables: FROM (SELECT ...) AS alias

        Args:
            subquery: Parsed subquery dict
            outer_row: Optional row from outer query for correlated subqueries

        Returns:
            List of row dicts from subquery
        """
        return self._execute_subquery(subquery, outer_row)

    def execute_exists(
        self,
        subquery: Dict[str, Any],
        outer_row: Optional[Dict[str, Any]] = None
    ) -> bool:
        """Execute EXISTS subquery checking if any rows returned.

        Args:
            subquery: Parsed subquery dict
            outer_row: Row from outer query (for correlated subqueries)

        Returns:
            True if subquery returns at least one row
        """
        # Add LIMIT 1 optimization for EXISTS
        subquery_with_limit = dict(subquery)
        subquery_with_limit['limit'] = 1

        results = self._execute_subquery(subquery_with_limit, outer_row)
        return len(results) > 0

    def execute_in(
        self,
        value: Any,
        subquery: Dict[str, Any],
        outer_row: Optional[Dict[str, Any]] = None,
        negated: bool = False
    ) -> bool:
        """Check if value is IN (or NOT IN) subquery results.

        Args:
            value: Value to check
            subquery: Parsed subquery dict
            outer_row: Optional row from outer query
            negated: If True, check NOT IN

        Returns:
            True if value is in (or not in) results
        """
        result_values = self.execute_column(subquery, outer_row)

        if negated:
            return value not in result_values
        return value in result_values

    def _execute_subquery(
        self,
        subquery: Dict[str, Any],
        outer_row: Optional[Dict[str, Any]] = None
    ) -> List[Dict[str, Any]]:
        """Execute a subquery and return results.

        Args:
            subquery: Parsed subquery dict
            outer_row: Optional row from outer query for variable substitution

        Returns:
            List of row dicts
        """
        _deadline()  # SQL-TIMEOUT-SUBQ: honour the statement deadline per run
        # For correlated subqueries, substitute outer row values
        if outer_row and subquery.get('correlated'):
            subquery = self._substitute_outer_refs(subquery, outer_row)

        # Execute the subquery
        if 'sql' in subquery:
            # Raw SQL string
            return self._execute_query(subquery['sql'])
        elif 'parsed' in subquery:
            # Already parsed query plan
            return self._execute_parsed(subquery['parsed'])
        else:
            # Assume subquery IS the parsed plan
            return self._execute_parsed(subquery)

    def _substitute_outer_refs(
        self,
        subquery: Dict[str, Any],
        outer_row: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Substitute outer query column references in correlated subquery.

        Args:
            subquery: Parsed subquery with outer references
            outer_row: Current row from outer query

        Returns:
            Modified subquery with values substituted
        """
        import copy
        modified = copy.deepcopy(subquery)

        # Find and substitute outer references in WHERE clause
        if 'where' in modified:
            modified['where'] = self._substitute_in_condition(
                modified['where'], outer_row
            )

        return modified

    def _substitute_in_condition(
        self,
        condition: Dict[str, Any],
        outer_row: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Substitute outer references in a condition."""
        import copy
        modified = copy.deepcopy(condition)

        if 'conditions' in modified:
            # Compound condition (AND/OR)
            modified['conditions'] = [
                self._substitute_in_condition(c, outer_row)
                for c in modified['conditions']
            ]
        elif 'outer_ref' in modified:
            # This is a reference to outer query
            outer_col = modified['outer_ref']
            modified['value'] = outer_row.get(outer_col)
            del modified['outer_ref']

        return modified

    def _execute_parsed(self, parsed: Dict[str, Any]) -> List[Dict[str, Any]]:
        """Execute a parsed query plan.

        This is a placeholder - actual execution is delegated to the query executor.
        """
        # The query executor should handle parsed plans
        return self._execute_query(parsed)


def parse_subquery(sql: str, start_pos: int = 0) -> tuple:
    """Extract a subquery from SQL string.

    Finds matching parentheses and returns the subquery contents.

    Args:
        sql: SQL string containing subquery
        start_pos: Position of opening parenthesis

    Returns:
        Tuple of (subquery_sql, end_position)
    """
    if sql[start_pos] != '(':
        raise ValueError(f"Expected '(' at position {start_pos}")

    paren_depth = 1
    pos = start_pos + 1

    while pos < len(sql) and paren_depth > 0:
        if sql[pos] == '(':
            paren_depth += 1
        elif sql[pos] == ')':
            paren_depth -= 1
        pos += 1

    if paren_depth != 0:
        raise ValueError("Unmatched parentheses in subquery")

    # Extract content between parentheses
    subquery_sql = sql[start_pos + 1:pos - 1].strip()

    return subquery_sql, pos


def is_subquery(value_str: str) -> bool:
    """Check if a string value represents a subquery.

    Args:
        value_str: String to check

    Returns:
        True if value starts with (SELECT
    """
    cleaned = value_str.strip()
    return cleaned.startswith('(') and 'SELECT' in cleaned.upper()
