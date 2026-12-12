# SQL Parser Implementation
# Phase 8: Extended with GROUP BY, HAVING, aggregates, JOINs
# Phase 23: Added CASE, BETWEEN, IS NULL, LIKE, UNION, INTERSECT, EXCEPT

import re
import uuid
from typing import Any, Dict, List, Optional, Tuple
from dataclasses import dataclass, field


@dataclass
class ParsedColumn:
    """Represents a parsed column in SELECT."""
    name: str  # Column name or '*'
    alias: Optional[str] = None
    is_aggregate: bool = False
    aggregate_func: Optional[str] = None  # COUNT, SUM, AVG, etc.
    aggregate_column: Optional[str] = None  # Column in aggregate
    distinct: bool = False  # For COUNT(DISTINCT col)


@dataclass
class CaseExpression:
    """Represents a CASE WHEN ... THEN ... ELSE ... END expression."""
    when_clauses: List[Dict[str, Any]] = field(default_factory=list)
    else_value: Any = None
    alias: Optional[str] = None


@dataclass
class ParsedTable:
    """Represents a parsed table reference."""
    name: str
    alias: Optional[str] = None


@dataclass
class ParsedJoin:
    """Represents a parsed JOIN clause."""
    join_type: str  # INNER, LEFT, RIGHT, FULL, CROSS
    table: ParsedTable
    condition: Optional[Dict] = None  # ON condition


class SQLParser:
    """SQL parser for SELECT, INSERT, UPDATE, DELETE statements.

    Phase 8 additions:
    - GROUP BY clause
    - HAVING clause
    - Aggregate functions (COUNT, SUM, AVG, MIN, MAX, STDDEV, VARIANCE)
    - Table aliases
    - JOIN syntax (INNER, LEFT, RIGHT, FULL OUTER, CROSS)
    """

    # Aggregate function pattern
    AGG_PATTERN = re.compile(
        r'(COUNT|SUM|AVG|MIN|MAX|STDDEV|STDDEV_POP|STDDEV_SAMP|VARIANCE|VAR_POP|VAR_SAMP)\s*\(\s*(DISTINCT\s+)?(\*|\w+(?:\.\w+)?)\s*\)',
        re.IGNORECASE
    )

    # CASE expression pattern
    CASE_PATTERN = re.compile(
        r'CASE\s+(.+?)\s+END',
        re.IGNORECASE | re.DOTALL
    )

    def __init__(self):
        self.keywords = {
            'SELECT', 'FROM', 'WHERE', 'INSERT', 'INTO', 'VALUES',
            'UPDATE', 'SET', 'DELETE', 'AND', 'OR', 'ORDER', 'BY',
            'LIMIT', 'OFFSET', 'ASC', 'DESC', 'GROUP', 'HAVING',
            'JOIN', 'INNER', 'LEFT', 'RIGHT', 'FULL', 'OUTER', 'CROSS', 'ON',
            'AS', 'COUNT', 'SUM', 'AVG', 'MIN', 'MAX', 'DISTINCT',
            'CASE', 'WHEN', 'THEN', 'ELSE', 'END', 'BETWEEN', 'LIKE',
            'IS', 'NULL', 'NOT', 'IN', 'EXISTS', 'UNION', 'INTERSECT',
            'EXCEPT', 'ALL', 'ROLLUP', 'CUBE', 'GROUPING', 'SETS'
        }

    def parse(self, query: str) -> Dict[str, Any]:
        """Parse SQL query into execution plan.

        Args:
            query: SQL query string

        Returns:
            Parsed query plan

        Raises:
            ValueError: If query is invalid
        """
        query = query.strip()
        if not query:
            raise ValueError("Empty query")

        # Remove trailing semicolon
        if query.endswith(';'):
            query = query[:-1].strip()

        # Trailing RETURNING clause on DML (outside quotes)
        returning = None
        if re.match(r'(INSERT|UPDATE|DELETE)\b', query, re.IGNORECASE):
            query, returning = self._split_returning(query)
        if returning is not None:
            plan = self.parse(query)
            plan['returning'] = returning
            return plan

        # Determine query type
        query_upper = query.upper()

        # Check for set operations (UNION, INTERSECT, EXCEPT) at the top level
        set_op = self._find_set_operation(query)
        if set_op:
            # SQL-INSERT-UNION: a DML statement with a top-level set operation
            # used to be planned as a plain SELECT (nothing written). Refuse.
            if re.match(r'\s*(INSERT|UPDATE|DELETE)\b', query, re.IGNORECASE):
                raise ValueError("UNION/INTERSECT/EXCEPT is not supported in "
                                 "INSERT/UPDATE/DELETE")
            return self._parse_set_operation(query, set_op)

        # Check for WITH (CTE) clause first
        if query_upper.startswith('WITH'):
            return self._parse_with(query)
        elif query_upper.startswith('SELECT'):
            return self._parse_select(query)
        elif query_upper.startswith('INSERT'):
            return self._parse_insert(query)
        elif query_upper.startswith('UPDATE'):
            return self._parse_update(query)
        elif query_upper.startswith('DELETE'):
            return self._parse_delete(query)
        else:
            raise ValueError(f"Unsupported query type: {query}")

    def _parse_with(self, query: str) -> Dict[str, Any]:
        """Parse WITH (CTE) clause.

        Format: WITH cte_name AS (SELECT ...) [, cte2 AS (...)] SELECT ...
        """
        plan = {'type': 'SELECT', 'ctes': []}

        # Find where WITH clause ends and main SELECT begins
        # Need to handle nested parentheses
        query_upper = query.upper()

        # Remove 'WITH' keyword
        remaining = query[4:].strip()
        recursive = False
        rm = re.match(r'RECURSIVE\b', remaining, re.IGNORECASE)
        if rm:
            recursive = True
            remaining = remaining[rm.end():].strip()

        # Parse CTEs until we hit the main SELECT
        while True:
            # Parse CTE name [ (col, ...) ]
            cte_match = re.match(r'(\w+)\s*(?:\(([\w\s,]*)\))?\s*AS\s*\(', remaining, re.IGNORECASE)
            if not cte_match:
                break

            cte_name = cte_match.group(1)
            cte_cols = [c.strip() for c in (cte_match.group(2) or '').split(',') if c.strip()]
            remaining = remaining[cte_match.end() - 1:]  # Keep the opening paren

            # Find matching closing parenthesis
            cte_sql, end_pos = self._extract_parenthesized(remaining)
            remaining = remaining[end_pos:].strip()

            # Parse the CTE query
            cte_query = self.parse(cte_sql) if recursive else self._parse_select(cte_sql)

            entry = {'name': cte_name, 'query': cte_query}
            if cte_cols:
                entry['columns'] = cte_cols
            if recursive:
                entry['recursive'] = True
            plan['ctes'].append(entry)

            # Check for comma (more CTEs) or SELECT (main query)
            if remaining.startswith(','):
                remaining = remaining[1:].strip()
            elif remaining.upper().startswith('SELECT'):
                break
            else:
                break

        # Parse the main SELECT query
        if remaining.upper().startswith('SELECT'):
            main_query = self._parse_select(remaining)
            # Merge main query into plan
            for key, value in main_query.items():
                if key != 'type':
                    plan[key] = value
        else:
            raise ValueError("WITH is only supported before SELECT "
                             "(WITH ... UPDATE/DELETE/INSERT are not supported)")

        return plan

    def _extract_parenthesized(self, text: str) -> tuple:
        """Extract content within matching parentheses.

        Args:
            text: String starting with '('

        Returns:
            Tuple of (content, end_position)
        """
        if not text.startswith('('):
            raise ValueError("Expected '(' at start of text")

        paren_depth = 0
        pos = 0

        for i, char in enumerate(text):
            if char == '(':
                paren_depth += 1
            elif char == ')':
                paren_depth -= 1
                if paren_depth == 0:
                    # Found matching close paren
                    content = text[1:i].strip()
                    return content, i + 1

        raise ValueError("Unmatched parentheses")

    # Keywords that cannot be table aliases
    JOIN_KEYWORDS = {'JOIN', 'INNER', 'LEFT', 'RIGHT', 'FULL', 'OUTER', 'CROSS',
                     'WHERE', 'GROUP', 'HAVING', 'ORDER', 'LIMIT', 'OFFSET', 'ON'}

    @staticmethod
    def _mask_nested(text: str) -> str:
        """Replace characters inside string literals and parentheses with
        ``\\x02`` (parentheses and quotes themselves are kept), same length."""
        out = []
        depth = 0
        i, n = 0, len(text)
        while i < n:
            ch = text[i]
            if ch == "'":
                j = i + 1
                while j < n:
                    if text[j] == "'":
                        if j + 1 < n and text[j + 1] == "'":
                            j += 2
                            continue
                        break
                    j += 1
                out.append("'" + '\x02' * (min(j, n) - i - 1) + ("'" if j < n else ''))
                i = j + 1
                continue
            if ch == '(':
                depth += 1
                out.append(ch)
            elif ch == ')':
                depth = max(0, depth - 1)
                out.append(ch)
            else:
                out.append('\x02' if depth > 0 else ch)
            i += 1
        return ''.join(out)

    _WINDOW_SPEC_KEYWORDS = {'PARTITION', 'ORDER', 'ROWS', 'RANGE', 'GROUPS'}

    def _parse_select(self, query: str) -> Dict[str, Any]:
        """Parse SELECT, first cutting a top-level ``WINDOW name AS (spec)[, ...]``
        clause (SQLX-3); ``OVER name`` / ``OVER (name ...)`` resolve against it."""
        windows, query = self._cut_window_clause(query)
        prev = getattr(self, '_named_windows', None)
        self._named_windows = windows
        try:
            return self._parse_select_body(query)
        finally:
            self._named_windows = prev

    def _cut_window_clause(self, query: str) -> tuple:
        """``({name: spec text}, query without the WINDOW clause)``. The clause
        is found with the quote/paren-aware ``_find_top_level``; ``OVER name``
        is resolved per window call in ``_parse_window_function``."""
        pos = self._find_top_level(query, r'WINDOW\s+[A-Za-z_]\w*\s+AS\s*\(')
        windows: Dict[str, str] = {}
        if pos is not None:
            end = len(query)
            for pat in (r'ORDER\s+BY\b', r'LIMIT\b', r'OFFSET\b', r'FETCH\s+(?:FIRST|NEXT)\b'):
                p = self._find_top_level(query, pat, pos)
                if p is not None:
                    end = min(end, p)
            clause = query[pos:end]
            body = re.match(r'WINDOW\s+', clause, re.IGNORECASE)
            rest = clause[body.end():]
            while rest.strip():
                m = re.match(r'\s*([A-Za-z_]\w*)\s+AS\s*\(', rest, re.IGNORECASE)
                if not m:
                    raise ValueError("Invalid WINDOW clause")
                content, end_pos = self._extract_parenthesized(rest[m.end() - 1:])
                name = m.group(1).lower()
                if name in windows:
                    raise ValueError(f"window '{m.group(1)}' is defined more than once")
                windows[name] = content.strip()
                rest = rest[m.end() - 1 + end_pos:]
                cm = re.match(r'\s*,', rest)
                if cm:
                    rest = rest[cm.end():]
                elif rest.strip():
                    raise ValueError("Invalid WINDOW clause")
            query = (query[:pos].rstrip() + ' ' + query[end:]).strip()
        return windows, query

    def _resolve_named_window(self, content: str, bare: bool = False) -> str:
        """Expand a leading window name in OVER (...) content; ``bare`` is
        ``OVER name`` without parentheses."""
        m = re.match(r'\s*([A-Za-z_]\w*)\b', content)
        if not m or m.group(1).upper() in self._WINDOW_SPEC_KEYWORDS:
            return content
        name = m.group(1)
        spec = (getattr(self, '_named_windows', None) or {}).get(name.lower())
        if spec is None:
            raise ValueError(f"unknown window '{name}'")
        extra = content[m.end():].strip()
        if bare:
            # Bare ``OVER w`` uses the window as is, frame included (Postgres,
            # sqlite; SQLX-3-F1). ``OVER (w ...)`` copies it, which both
            # refuse for a framed window, so that stays an error below.
            return spec
        if re.search(r'\b(ROWS|RANGE|GROUPS)\b', spec, re.IGNORECASE):
            raise ValueError(f"window '{name}' has a frame clause and cannot be referenced")
        if re.match(r'PARTITION\s+BY\b', extra, re.IGNORECASE):
            raise ValueError(f"cannot override PARTITION BY of window '{name}'")
        if re.match(r'ORDER\s+BY\b', extra, re.IGNORECASE):
            if re.search(r'\bORDER\s+BY\b', spec, re.IGNORECASE):
                raise ValueError(f"cannot override ORDER BY of window '{name}'")
        return (spec + ' ' + extra).strip()

    def _parse_select_body(self, query: str) -> Dict[str, Any]:
        """Parse SELECT statement.

        Format: SELECT <columns> FROM <table> [JOIN ...] [WHERE <condition>]
                [GROUP BY <cols>] [HAVING <condition>] [ORDER BY <col>] [LIMIT <n>]
        """
        plan = {'type': 'SELECT'}

        # Derived table: FROM (SELECT ...) alias
        # Derived tables: FROM (SELECT ...) alias / JOIN (SELECT ...) alias.
        # Each becomes a named relation source (__derived_N) carrying its plan.
        derived_plans: Dict[str, Dict[str, Any]] = {}
        while True:
            found = self._extract_derived_table(query, f"__derived_{len(derived_plans)}")
            if found is None:
                break
            query, inner, name = found
            derived_plans[name] = self._parse_select(inner)
        if derived_plans:
            plan = self._parse_select(query)
            if plan.get('table') in derived_plans:
                plan['derived'] = derived_plans[plan['table']]
                plan['table'] = plan.get('table_alias') or plan['table']
            for join in plan.get('joins', []):
                if join.get('table') in derived_plans:
                    join['derived'] = derived_plans[join['table']]
                    join['table'] = join.get('alias') or join['table']
            return plan

        # Extract SELECT columns and FROM clause
        # Only capture table alias if it's not a keyword
        select_from_pattern = re.compile(
            r'SELECT\s+(.+?)\s+FROM\s+(\w+)(?:\s+AS\s+(\w+)|\s+(?!(?:JOIN|LEFT|RIGHT|INNER|FULL|CROSS|WHERE|GROUP|HAVING|ORDER|LIMIT|ON)\b)(\w+))?',
            re.IGNORECASE | re.DOTALL
        )
        # ``IS [NOT] DISTINCT FROM`` is an operator, not the FROM clause: blank
        # its whitespace (same length, so offsets into ``query`` stay valid).
        masked = re.sub(r'(\bIS\s+(?:NOT\s+)?DISTINCT)(\s+)(?=FROM\b)',
                        lambda m: m.group(1) + '\x01' * len(m.group(2)),
                        query, flags=re.IGNORECASE)
        # A FROM inside parentheses (scalar subquery in the SELECT list) or a
        # string literal is not the statement's FROM: mask those spans
        # (same length, so offsets stay valid).
        masked = self._mask_nested(masked)
        match = select_from_pattern.match(masked)
        if not match:
            if re.match(r'\s*SELECT\b', masked, re.IGNORECASE) and \
                    not re.search(r'\bFROM\b', re.sub(r"'(?:[^']|'')*'", "''", masked), re.IGNORECASE):
                # Computed SELECT without FROM: evaluated by the SQL service
                # against a single empty row.
                return {'type': 'SELECT', 'no_from_sql': query}
            raise ValueError("Invalid SELECT syntax")

        columns_str = query[match.start(1):match.end(1)].strip()
        # Handle SELECT DISTINCT
        distinct_select = False
        if columns_str.upper().startswith('DISTINCT '):
            distinct_select = True
            columns_str = columns_str[9:].strip()
        table_name = match.group(2).strip()
        # Alias is either from AS clause (group 3) or implicit alias (group 4)
        table_alias = match.group(3) or match.group(4)

        plan['table'] = table_name
        if table_alias and table_alias.upper() not in self.JOIN_KEYWORDS:
            plan['table_alias'] = table_alias

        # Parse columns (including aggregates and window functions)
        parsed_columns = self._parse_select_columns(columns_str)
        plan['columns'] = parsed_columns['columns']
        if distinct_select:
            plan['distinct'] = True
        if parsed_columns['aggregates']:
            plan['aggregates'] = parsed_columns['aggregates']
        if parsed_columns.get('window_functions'):
            plan['window_functions'] = parsed_columns['window_functions']
        if isinstance(plan['columns'], list):
            # SELECT-list order across columns / aggregates / window functions.
            plan['select_order'] = parsed_columns['order']

        # Extract JOINs
        joins = self._parse_joins(query)
        if joins:
            plan['joins'] = joins

        # Extract the top-level WHERE clause (before GROUP BY, ORDER BY, LIMIT)
        where_text = self._top_level_where(query)
        if where_text is not None:
            self._set_where(plan, where_text)

        # Extract GROUP BY (with ROLLUP / CUBE / GROUPING SETS support)
        # Only the statement's own GROUP BY / HAVING (not a subquery's).
        gpos = self._find_top_level(query, r'GROUP\s+BY\b')
        group_match = re.compile(
            r'GROUP\s+BY\s+(.+?)(?:\s+HAVING|\s+ORDER\s+BY|\s+LIMIT|\s*$)',
            re.IGNORECASE
        ).match(query, gpos) if gpos is not None else None
        if group_match:
            group_str = group_match.group(1).strip()
            group_info = self._parse_group_by_extended(group_str)
            if 'modifier' in group_info:
                plan['group_by'] = group_info
            else:
                plan['group_by'] = group_info.get('columns', [])

        # Extract HAVING
        hpos = self._find_top_level(query, r'HAVING\b')
        having_match = re.compile(
            r'HAVING\s+(.+?)(?:\s+ORDER\s+BY|\s+LIMIT|\s*$)',
            re.IGNORECASE
        ).match(query, hpos) if hpos is not None else None
        if having_match:
            # Compiled by sql_expr in SQLService._prepare (having_text -> having_ast).
            plan['having_text'] = having_match.group(1).strip()

        # ORDER BY / LIMIT / OFFSET / FETCH -- only the statement's own (not
        # one inside OVER (...) or a subquery).
        tail_pos = [p for p in (self._find_top_level(query, r'ORDER\s+BY\b'),
                                self._find_top_level(query, r'LIMIT\b'),
                                self._find_top_level(query, r'OFFSET\b'),
                                self._find_top_level(query, r'FETCH\s+(?:FIRST|NEXT)\b'))
                    if p is not None]
        if tail_pos:
            order_by, limit, offset = self._parse_select_tail(query[min(tail_pos):])
            if order_by:
                plan['order_by'] = order_by
            if limit is not None:
                plan['limit'] = limit
            if offset is not None:
                plan['offset'] = offset

        return plan

    def _extract_derived_table(self, query: str, name: str) -> Optional[tuple]:
        """Find the first ``FROM|JOIN (SELECT ...) alias`` at paren depth 0.

        Args:
            query: SQL text.
            name: Relation name substituted for the parenthesized subquery.

        Returns:
            (rewritten_query, inner_sql, name) or None when absent.

        Raises:
            ValueError: if the derived table has no alias.
        """
        masked = re.sub(r"'(?:[^']|'')*'", lambda m: 'x' * len(m.group(0)), query)
        masked = re.sub(r'\bIS\s+(?:NOT\s+)?DISTINCT\s+FROM\b',
                        lambda m: 'x' * len(m.group(0)), masked, flags=re.IGNORECASE)
        depth = 0
        in_from = False  # inside the top-level FROM list (comma relations)
        for i, ch in enumerate(masked):
            if ch == '(':
                depth += 1
            elif ch == ')':
                depth -= 1
            elif depth == 0 and (ch == ',' or i == 0
                                 or not (masked[i - 1].isalnum() or masked[i - 1] == '_')):
                if re.match(r'FROM\b', masked[i:], re.IGNORECASE):
                    in_from = True
                elif re.match(self._FROM_END.pattern, masked[i:], re.IGNORECASE):
                    in_from = False
                m = re.match(r'(FROM|JOIN|,)\s*\(', masked[i:], re.IGNORECASE)
                if not m or (m.group(1) == ',' and not in_from):
                    continue
                start = i + m.end() - 1
                inner, end = self._extract_parenthesized(query[start:])
                if not re.match(r'\s*SELECT\b', inner, re.IGNORECASE):
                    continue
                rest = query[start + end:]
                am = re.match(r'\s*(?:AS\s+)?(\w+)', rest, re.IGNORECASE)
                if not am or am.group(1).upper() in self.JOIN_KEYWORDS:
                    raise ValueError("Derived table requires an alias")
                sep = m.group(1) + ('' if m.group(1) == ',' else ' ')
                rewritten = f"{query[:i]}{sep}{name} {am.group(1)}{rest[am.end():]}"
                return rewritten, inner.strip(), name
        return None

    # Window function pattern
    WINDOW_PATTERN = re.compile(
        r'(ROW_NUMBER|PERCENT_RANK|CUME_DIST|RANK|DENSE_RANK|NTILE|LAG|LEAD|FIRST_VALUE|LAST_VALUE|SUM|AVG|MIN|MAX|COUNT)\s*\(\s*(\*|\w+(?:\.\w+)?)?\s*\)\s+OVER\s*(?:\(|(?=[A-Za-z_]))',
        re.IGNORECASE
    )

    _SIMPLE_COL = re.compile(r'(?:\w+\.)?(?:\w+|\*)(?:\s+AS\s+\w+)?', re.IGNORECASE)

    @classmethod
    def _normalize_alias(cls, col: str) -> str:
        """Rewrite ``expr AS "x"`` and ``expr x`` (no AS) to ``expr AS x``."""
        if cls._SIMPLE_COL.fullmatch(col):
            return col
        # Trailing quoted alias, with or without AS (incl. after OVER (...)).
        qm = re.fullmatch(r'(.*?\S)\s+(?:AS\s+)?"((?:[^"]|"")*)"', col,
                          re.IGNORECASE | re.DOTALL)
        if qm and qm.group(1).count('(') == qm.group(1).count(')') \
                and not qm.group(1).rstrip().endswith('.'):
            if re.fullmatch(r'\w+', qm.group(2)):
                return f"{qm.group(1)} AS {qm.group(2)}"
            raise ValueError("Quoted column aliases may only contain letters, digits "
                             "and underscores")
        if re.search(r'\sAS\s+\w+\s*$', col, re.IGNORECASE):
            return col
        wm = re.fullmatch(r'(.*\bOVER\s*\(.*\))\s+([A-Za-z_]\w*)', col, re.IGNORECASE | re.DOTALL)
        if wm:
            return f"{wm.group(1)} AS {wm.group(2)}"
        from services.data_plane.optional.query.sql_expr import split_implicit_alias
        head, alias = split_implicit_alias(col)
        return f"{head} AS {alias}" if alias else col

    def _parse_select_columns(self, columns_str: str) -> Dict[str, Any]:
        """Parse SELECT columns including aggregates and window functions.

        Returns:
            Dict with 'columns' (list of column names or '*'),
            'aggregates' (list of aggregate function dicts), and
            'window_functions' (list of window function dicts)
        """
        result = {'columns': [], 'aggregates': [], 'window_functions': [], 'order': []}

        if columns_str.strip() == '*':
            result['columns'] = '*'
            return result

        # Split by comma, but respect parentheses
        columns = self._split_columns(columns_str)

        for col in columns:
            col = self._normalize_alias(col.strip())

            # Check for CASE expression
            if col.upper().startswith('CASE') and re.match(
                    r'^CASE\b.*\bEND(?:\s+AS\s+\w+)?\s*$', col, re.IGNORECASE | re.DOTALL):
                # Aggregates inside CASE are hoisted from the compiled AST.
                result['order'].append(('c', len(result['columns'])))
                result['columns'].append(self._parse_case_expression(col))
                continue

            # Check for window function (has OVER clause)
            if self.WINDOW_PATTERN.search(col) or self._general_window(col):
                window_func = self._parse_window_function(col)
                if window_func:
                    # An expression argument (``SUM(COUNT(*))``, ``SUM(v*2)``)
                    # stays as arg_text, compiled by sql_expr (-> arg_ast).
                    result['order'].append(('w', len(result['window_functions'])))
                    result['window_functions'].append(window_func)
                    continue

            qm = re.fullmatch(r'((?:"[^"]+"|\w+)\.)?"([^"]+)"', col.strip())
            if qm:
                # Quoted identifier ("g", c."g"): the column, named unquoted.
                qual = (qm.group(1) or '').replace('"', '')
                name = qual + qm.group(2)
                result['order'].append(('c', len(result['columns'])))
                result['columns'].append({'expr': col.strip(), 'alias': qm.group(2)
                                          if not qual else name})
                continue

            # Check for aggregate function (no OVER clause); the whole item
            # must be the call (``COUNT(*) + 1`` is an expression).
            agg_match = self.AGG_PATTERN.match(col)
            if agg_match and not re.fullmatch(r'\s*(?:AS\s+\w+)?\s*', col[agg_match.end():],
                                              re.IGNORECASE):
                agg_match = None
            if agg_match:
                func_name = agg_match.group(1).upper()
                distinct = agg_match.group(2) is not None
                agg_col = agg_match.group(3)

                # Check for alias: COUNT(*) AS total
                alias_match = re.search(r'\s+AS\s+(\w+)\s*$', col, re.IGNORECASE)
                alias = alias_match.group(1) if alias_match else None

                result['order'].append(('a', len(result['aggregates'])))
                result['aggregates'].append({
                    'function': func_name,
                    'column': agg_col if agg_col != '*' else None,
                    'distinct': distinct,
                    'alias': alias
                })
            elif (not re.fullmatch(r'(?:\w+\.)?(?:\w+|\*)(?:\s+AS\s+\w+)?', col, re.IGNORECASE)
                  or re.match(r'(?:\d|NULL\b|TRUE\b|FALSE\b)', col, re.IGNORECASE)):
                # Expression / literal / function call: evaluated per row
                am = re.match(r'^(.*?)\s+AS\s+(\w+)\s*$', col, re.IGNORECASE | re.DOTALL)
                if am:
                    expr, alias = am.group(1).strip(), am.group(2)
                else:
                    from services.data_plane.optional.query.sql_expr import split_implicit_alias
                    expr, alias = split_implicit_alias(col)
                    alias = alias or col
                # Aggregates inside the expression are hoisted from its AST.
                result['order'].append(('c', len(result['columns'])))
                result['columns'].append({'expr': expr, 'alias': alias})
            else:
                # Regular column, possibly with alias
                # [qualifier.]column [AS] alias (qualified names occur in JOINs)
                alias_match = re.match(r'^\s*((?:\w+\.)?\w+)\s+(?:AS\s+)?(\w+)\s*$', col, re.IGNORECASE)
                result['order'].append(('c', len(result['columns'])))
                if alias_match:
                    result['columns'].append({
                        'name': alias_match.group(1),
                        'alias': alias_match.group(2)
                    })
                else:
                    result['columns'].append(col.strip())

        return result

    def _parse_window_function(self, col_str: str) -> Optional[Dict[str, Any]]:
        """Parse a window function with OVER clause.

        Format: FUNC(col) OVER (PARTITION BY col1 ORDER BY col2 DESC) AS alias
        """
        # Match function name and column
        arg_text = None
        extra: List[str] = []
        func_match = self.WINDOW_PATTERN.match(col_str)
        if func_match:
            func_name = func_match.group(1).upper()
            func_col = func_match.group(2)
            if func_col == '*':
                func_col = None
            if func_col is None and func_name in ('LAG', 'LEAD', 'FIRST_VALUE', 'LAST_VALUE'):
                raise ValueError(f"{func_name} requires a column argument")
            over_start = col_str.upper().rfind('OVER', 0, func_match.end())
        else:
            general = self._general_window(col_str)
            if not general:
                return None
            func_name, arg_text, over_start, extra = general
            func_col = None

        # Extract content inside OVER (...)
        over_part = col_str[over_start + 4:].strip()
        bare_name = False
        if over_part.startswith('('):
            paren_content, end_pos = self._extract_parenthesized(over_part)
            remaining = over_part[end_pos:].strip()
        else:
            # ``OVER name`` (SQLX-3): a bare window name, no parentheses.
            nm = re.match(r'([A-Za-z_]\w*)\b', over_part)
            if nm and nm.group(1).upper() != 'AS':
                paren_content = nm.group(1)
                remaining = over_part[nm.end():]
                bare_name = True
            else:
                paren_content = ""
                remaining = over_part

        # Parse OVER clause content (a leading window name expands; SQLX-3)
        window_spec = self._parse_over_clause(
            self._resolve_named_window(paren_content, bare=bare_name))

        # Check for alias
        alias_match = re.search(r'\s+AS\s+(\w+)\s*$', remaining, re.IGNORECASE)
        if not alias_match:
            alias_match = re.search(r'\s+AS\s+(\w+)\s*$', col_str, re.IGNORECASE)
        alias = alias_match.group(1) if alias_match else None

        out = {
            'function': func_name,
            'column': func_col,
            'alias': alias,
            'window': window_spec
        }
        if arg_text is not None:
            out['arg_text'] = arg_text
        # LAG/LEAD offset [, default]; NTH_VALUE n (compiled in SQLService).
        if extra:
            out['offset_text'] = extra[0]
            if len(extra) > 1:
                out['default_text'] = extra[1]
        return out

    _GENERAL_WINDOW_HEAD = re.compile(r'\s*(SUM|AVG|MIN|MAX|COUNT|FIRST_VALUE|LAST_VALUE|LAG|LEAD|NTH_VALUE)\s*\(',
                                      re.IGNORECASE)

    def _general_window(self, col: str) -> Optional[tuple]:
        """``FUNC(<expression>) OVER (`` at the start of ``col``:
        ``(FUNC, argument text, index of OVER)``, else None."""
        m = self._GENERAL_WINDOW_HEAD.match(col)
        if not m:
            return None
        close = self._matching_paren(col, m.end() - 1)
        if close < 0:
            return None
        om = re.compile(r'\s*OVER\s*(?:\(|\s(?=[A-Za-z_]))', re.IGNORECASE).match(col, close + 1)
        if not om:
            return None
        name = m.group(1).upper()
        arg = col[m.end():close].strip()
        if not arg:
            if name in ('LAG', 'LEAD', 'NTH_VALUE', 'FIRST_VALUE', 'LAST_VALUE'):
                raise ValueError(f"{name} requires an argument")
            return None
        if re.match(r'DISTINCT\b', arg, re.IGNORECASE):
            return None
        args = self._split_top_level_commas(arg)
        if any(not a for a in args):
            raise ValueError(f"{name}: empty argument")
        lo, hi = {'LAG': (1, 3), 'LEAD': (1, 3), 'NTH_VALUE': (2, 2)}.get(name, (1, 1))
        if not lo <= len(args) <= hi:
            want = str(lo) if lo == hi else f"{lo} to {hi}"
            raise ValueError(f"{name} takes {want} argument(s), got {len(args)}")
        over = col.upper().find('OVER', close + 1)
        return name, args[0], over, args[1:]

    def _parse_over_clause(self, content: str) -> Dict[str, Any]:
        """Parse OVER clause content.

        Format: PARTITION BY col1, col2 ORDER BY col3 DESC
        """
        window_spec = {
            'partition_by': [],
            'order_by': []
        }

        if not content:
            return window_spec

        content = content.strip()

        # Parse PARTITION BY
        partition_match = re.search(
            r'PARTITION\s+BY\s+(.+?)(?:\s+ORDER\s+BY|\s+ROWS\b|\s+RANGE\b|\s+GROUPS\b|\s*$)',
            content, re.IGNORECASE
        )
        if partition_match:
            partition_cols = partition_match.group(1).strip()
            window_spec['partition_by'] = self._split_top_level_commas(partition_cols)

        # Parse ORDER BY
        order_match = re.search(
            r'ORDER\s+BY\s+(.+?)(?:\s+ROWS\b|\s+RANGE\b|\s+GROUPS\b|\s*$)',
            content, re.IGNORECASE
        )
        if order_match:
            order_part = order_match.group(1).strip()
            order_cols = []
            for item in self._split_top_level_commas(order_part):
                # (expression text, 'ASC'|'DESC'); compiled in SQLService._prepare.
                # (expression text, 'ASC'|'DESC', nulls_first|None)
                nulls_first = None
                nm = re.search(r'\s+NULLS\s+(FIRST|LAST)\s*$', item, re.IGNORECASE)
                if nm:
                    nulls_first = nm.group(1).upper() == 'FIRST'
                    item = item[:nm.start()]
                dm = re.search(r'\s+(ASC|DESC)\s*$', item, re.IGNORECASE)
                direction = dm.group(1).upper() if dm else 'ASC'
                order_cols.append((item[:dm.start()].strip() if dm else item.strip(),
                                   direction, nulls_first))
            window_spec['order_by'] = order_cols

        # Frame clause: matched on a masked copy (string literals and
        # parenthesised text hidden, same length) so keywords inside literals
        # never count; the bound text is then sliced from ``content``.
        frame_match = re.search(
            r'\b(ROWS|RANGE|GROUPS)\s+(?:BETWEEN\s+(.+?)\s+AND\s+(.+?)|(.+?))\s*$',
            self._mask_nested(content), re.IGNORECASE)
        if frame_match:
            kind = frame_match.group(1).upper()
            if kind == 'GROUPS':
                raise ValueError("GROUPS window frames are not supported")

            def grp(g: int) -> Optional[str]:
                return content[frame_match.start(g):frame_match.end(g)] \
                    if frame_match.group(g) is not None else None
            start = grp(2) or grp(4)
            end = grp(3) or 'CURRENT ROW'
            start = ' '.join(start.upper().split())
            end = ' '.join(end.upper().split())
            window_spec['frame_start'] = start
            window_spec['frame_end'] = end
            window_spec['frame_type'] = kind
            if kind == 'RANGE':
                has_offset = False
                for b in (start, end):
                    if b in ('UNBOUNDED PRECEDING', 'UNBOUNDED FOLLOWING', 'CURRENT ROW'):
                        continue
                    bm = re.fullmatch(r'(-?)\s*((?:\d+(?:\.\d*)?|\.\d+)(?:E[+-]?\d+)?)\s+(PRECEDING|FOLLOWING)', b)
                    if not bm:
                        raise ValueError(f"Invalid RANGE frame bound: {b}")
                    if bm.group(1):
                        raise ValueError("RANGE frame offset must not be negative")
                    has_offset = True
                if has_offset and len(window_spec['order_by']) != 1:
                    raise ValueError("RANGE with an offset requires exactly one "
                                     "ORDER BY key")

        return window_spec

    def _split_columns(self, columns_str: str) -> List[str]:
        """Split column list respecting parentheses."""
        result = []
        current = ""
        paren_depth = 0

        for char in columns_str:
            if char == '(':
                paren_depth += 1
                current += char
            elif char == ')':
                paren_depth -= 1
                current += char
            elif char == ',' and paren_depth == 0:
                result.append(current.strip())
                current = ""
            else:
                current += char

        if current.strip():
            result.append(current.strip())

        return result

    _JOIN_HEADER = re.compile(
        r'\b(?:(INNER|CROSS|LEFT(?:\s+OUTER)?|RIGHT(?:\s+OUTER)?|FULL(?:\s+OUTER)?)\s+)?'
        r'JOIN\s+(\w+)(?:\s+(?:AS\s+)?(?!(?:ON|USING|JOIN|INNER|LEFT|RIGHT|FULL|CROSS|NATURAL|'
        r'WHERE|GROUP|HAVING|ORDER|LIMIT|OFFSET|UNION|INTERSECT|EXCEPT|WINDOW)\b)(\w+))?',
        re.IGNORECASE)
    _COMMA_RELATION = re.compile(
        r',\s*(\w+)(?:\s+(?:AS\s+)?(?!(?:ON|USING|JOIN|INNER|LEFT|RIGHT|FULL|CROSS|NATURAL|'
        r'WHERE|GROUP|HAVING|ORDER|LIMIT|OFFSET|UNION|INTERSECT|EXCEPT|WINDOW)\b)(\w+))?',
        re.IGNORECASE)
    _FROM_END = re.compile(
        r'\b(?:WHERE|GROUP\s+BY|HAVING|ORDER\s+BY|LIMIT|OFFSET|UNION|INTERSECT|EXCEPT|WINDOW)\b',
        re.IGNORECASE)

    def _parse_joins(self, query: str) -> List[Dict]:
        """Parse the JOIN clauses of the top-level FROM.

        Works on a masked copy of the query (string literals and parenthesised
        text hidden) so an ON condition ends only at the next top-level JOIN
        header or clause keyword. Each join keeps its ON text (``on_text``,
        compiled to an sql_expr AST by the SQL service) and, when the
        condition is a plain equality, the legacy ``on`` dict. ``USING (c, ..)``
        becomes ``using``: the list of shared column names.
        """
        masked = self._mask_nested(query)
        fm = re.search(r'\bFROM\b', masked, re.IGNORECASE)
        if fm is None:
            return []
        em = self._FROM_END.search(masked, fm.end())
        stop = em.start() if em else len(masked)
        # (start, end, type, table, alias): JOIN headers, plus a CROSS join
        # for each top-level comma relation (``FROM a, b`` = ``a CROSS JOIN b``;
        # WHERE then filters).
        headers = []
        for match in self._JOIN_HEADER.finditer(masked, fm.end(), stop):
            join_type = ' '.join((match.group(1) or 'INNER').upper().split())
            join_type = join_type.replace('OUTER', '').strip() or 'INNER'
            headers.append((match.start(), match.end(), join_type,
                            match.group(2), match.group(3)))
        for cm in re.finditer(r',', masked[:stop]):
            if cm.start() < fm.end():
                continue
            match = self._COMMA_RELATION.match(masked, cm.start(), stop)
            if match is None:
                raise ValueError("Unsupported relation after ',' in FROM")
            headers.append((match.start(), match.end(), 'CROSS',
                            match.group(1), match.group(2)))
        headers.sort()
        joins = []
        for i, (_, h_end, join_type, h_table, h_alias) in enumerate(headers):
            seg_end = headers[i + 1][0] if i + 1 < len(headers) else stop
            join_info: Dict[str, Any] = {'type': join_type, 'table': h_table}
            if h_alias:
                join_info['alias'] = h_alias
            rest = query[h_end:seg_end].strip()
            um = re.match(r'USING\s*\((.*)\)\s*$', rest, re.IGNORECASE | re.DOTALL) \
                if rest else None
            if um is not None:
                if join_type == 'CROSS':
                    raise ValueError("CROSS JOIN does not take a USING clause")
                names = [n.strip() for n in um.group(1).split(',')]
                if not names or any(re.fullmatch(r'[A-Za-z_]\w*', n) is None for n in names):
                    raise ValueError(f"Invalid JOIN ... USING column list: {um.group(1)[:40]!r}")
                low = [n.lower() for n in names]
                if len(set(low)) != len(low):
                    raise ValueError("Column specified more than once in JOIN ... USING")
                join_info['using'] = names
            elif rest:
                om = re.match(r'ON\b', rest, re.IGNORECASE)
                if om is None:
                    raise ValueError(f"Unsupported JOIN syntax near: {rest[:40]!r}")
                on_text = rest[om.end():].strip()
                if not on_text:
                    raise ValueError("JOIN ... ON requires a condition")
                join_info['on_text'] = on_text
                legacy = self._parse_join_condition(on_text)
                if legacy is not None:
                    join_info['on'] = legacy
            joins.append(join_info)
        return joins

    def _parse_join_condition(self, condition: str) -> Optional[Dict[str, Any]]:
        """Legacy dict for an ON that is exactly ``[t1.]col = [t2.]col``
        (used by the optimizer's cost model); None for anything else."""
        match = re.fullmatch(r'\s*(\w+)\.(\w+)\s*=\s*(\w+)\.(\w+)\s*', condition)
        if match:
            return {
                'left_table': match.group(1),
                'left_column': match.group(2),
                'right_table': match.group(3),
                'right_column': match.group(4),
                'operator': '='
            }
        match = re.fullmatch(r'\s*(\w+)\s*=\s*(\w+)\s*', condition)
        if match:
            return {
                'left_column': match.group(1),
                'right_column': match.group(2),
                'operator': '='
            }
        return None

    @staticmethod
    def _split_returning(query: str):
        """Split ``... RETURNING a, b`` → (query, ['a', 'b'] | '*'); (query, None) if absent."""
        quote, last = None, -1
        upper = query.upper()
        for i, ch in enumerate(query):
            if quote:
                if ch == quote:
                    quote = None
            elif ch in ("'", '"'):
                quote = ch
            elif (upper.startswith('RETURNING', i) and i > 0 and query[i - 1].isspace()
                  and (i + 9 == len(query) or query[i + 9].isspace())):
                last = i
        if last < 0:
            return query, None
        cols = query[last + 9:].strip()
        if not cols:
            raise ValueError("RETURNING needs a column list or *")
        returning = '*' if cols == '*' else [c.strip() for c in SQLParser._split_top_commas(cols)]
        return query[:last].strip(), returning

    def _parse_insert(self, query: str) -> Dict[str, Any]:
        """Parse INSERT statement.

        Forms:
            INSERT INTO t [(cols)] VALUES (v, ...)[, (v, ...)]*
            INSERT INTO t [(cols)] SELECT ...
        Commas and parentheses inside quoted strings are handled.
        """
        query, on_conflict = self._split_on_conflict(query.strip().rstrip(';'))
        m = re.match(r'INSERT\s+INTO\s+(\w+)\s*(?:\(([^)]*)\))?\s*(VALUES\b|SELECT\b)(.*)$',
                     query, re.IGNORECASE | re.DOTALL)
        if not m:
            raise ValueError("Invalid INSERT syntax")
        table, col_text, kind, rest = m.group(1), m.group(2), m.group(3).upper(), m.group(4)
        columns = [c.strip() for c in col_text.split(',')] if col_text else None
        plan: Dict[str, Any] = {'type': 'INSERT', 'table': table}
        if on_conflict:
            plan['on_conflict'] = on_conflict

        if kind == 'SELECT':
            plan['select'] = self.parse('SELECT' + rest)
            if columns:
                plan['columns'] = columns
            return plan

        tuples = self._split_value_tuples(rest)
        if not tuples:
            raise ValueError("Invalid INSERT syntax: no VALUES")
        rows = [[self._parse_assign_value(v) for v in self._split_top_commas(t)] for t in tuples]
        if columns:
            for r in rows:
                if len(r) != len(columns):
                    raise ValueError("Column count doesn't match value count")
            dicts = [dict(zip(columns, r)) for r in rows]
            if len(dicts) == 1:
                plan['data'] = dicts[0]
            else:
                plan['rows'] = dicts
        elif len(rows) == 1:
            plan['values'] = rows[0]  # mapped to schema order at execution
        else:
            plan['values_rows'] = rows
        return plan

    def _split_on_conflict(self, query: str):
        """Split a trailing ``ON CONFLICT [(cols)] DO NOTHING | DO UPDATE SET ...``.

        Returns ``(insert_sql, spec_or_None)``; spec is
        ``{'target': [cols] | None, 'action': 'nothing'|'update', 'set': {col: expr_sql}}``.
        """
        masked = re.sub(r"'(?:[^']|'')*'", lambda m: "'" + 'x' * (len(m.group(0)) - 2) + "'", query)
        m = re.search(r'\bON\s+CONFLICT\b', masked, re.IGNORECASE)
        if not m:
            return query, None
        head, tail = query[:m.start()].rstrip(), query[m.end():].strip()
        cm = re.fullmatch(r'(?:\(([^)]*)\)\s*)?DO\s+(NOTHING|UPDATE\s+SET\s+(.+))',
                          tail, re.IGNORECASE | re.DOTALL)
        if not cm:
            raise ValueError(f"Invalid ON CONFLICT clause: {tail!r}")
        target = [c.strip() for c in cm.group(1).split(',') if c.strip()] if cm.group(1) else None
        if cm.group(2).upper() == 'NOTHING':
            return head, {'target': target, 'action': 'nothing', 'set': {}}
        if not target:
            raise ValueError("ON CONFLICT DO UPDATE requires a conflict target: ON CONFLICT (col, ...)")
        assignments = {}
        for part in self._split_top_commas(cm.group(3)):
            col, eq, expr = part.partition('=')
            if not eq or not col.strip():
                raise ValueError(f"Invalid SET assignment in ON CONFLICT: {part!r}")
            assignments[col.strip()] = expr.strip()
        return head, {'target': target, 'action': 'update', 'set': assignments}

    @staticmethod
    def _split_value_tuples(text: str) -> List[str]:
        """Return the inside of each top-level ``( ... )`` group, quote-aware."""
        groups, depth, quote, start = [], 0, None, None
        for i, ch in enumerate(text):
            if quote:
                if ch == quote:
                    quote = None
                continue
            if ch in ("'", '"'):
                quote = ch
            elif ch == '(':
                if depth == 0:
                    start = i + 1
                depth += 1
            elif ch == ')':
                depth -= 1
                if depth == 0:
                    groups.append(text[start:i])
            elif depth == 0 and not ch.isspace() and ch != ',':
                raise ValueError(f"Unexpected text in VALUES: {text[i:i + 20]!r}")
        if depth != 0 or quote:
            raise ValueError("Unbalanced parentheses or quotes in VALUES")
        return groups

    @staticmethod
    def _split_top_commas(text: str) -> List[str]:
        """Split on commas outside quotes and parentheses."""
        parts, depth, quote, cur = [], 0, None, []
        for ch in text:
            if quote:
                cur.append(ch)
                if ch == quote:
                    quote = None
                continue
            if ch in ("'", '"'):
                quote = ch
            elif ch == '(':
                depth += 1
            elif ch == ')':
                depth -= 1
            elif ch == ',' and depth == 0:
                parts.append(''.join(cur).strip())
                cur = []
                continue
            cur.append(ch)
        parts.append(''.join(cur).strip())
        return parts

    def _parse_update(self, query: str) -> Dict[str, Any]:
        """Parse UPDATE statement.

        Format: UPDATE <table> SET <col>=<val>[, ...] [WHERE <condition>]
        """
        plan = {'type': 'UPDATE'}

        # Extract table and SET clause
        match = re.match(r'UPDATE\s+(\w+)\s+SET\s+(.+?)(?:\s+WHERE\s+(.+))?$', query, re.IGNORECASE)
        if not match:
            raise ValueError("Invalid UPDATE syntax")

        plan['table'] = match.group(1)

        # Parse SET assignments
        set_clause = match.group(2).strip()
        where_text = match.group(3)
        head = re.match(r'UPDATE\s+\w+\s+SET\s+', query, re.IGNORECASE)
        rest = query[head.end():]
        cut = self._find_top_level(rest, r'WHERE\b')
        if cut is not None:
            set_clause, where_text = rest[:cut].strip(), rest[cut + 5:].strip()
        else:
            set_clause, where_text = rest.strip(), None
        assignments = {}
        for assignment in self._split_top_commas(set_clause):
            parts = assignment.split('=', 1)
            if len(parts) != 2:
                raise ValueError(f"Invalid SET clause: {assignment}")
            col = parts[0].strip()
            val = self._parse_assign_value(parts[1].strip())
            assignments[col] = val

        plan['data'] = assignments

        # Parse WHERE clause
        if where_text:
            self._set_where(plan, where_text.strip())

        return plan

    def _parse_delete(self, query: str) -> Dict[str, Any]:
        """Parse DELETE statement.

        Format: DELETE FROM <table> [WHERE <condition>]
        """
        plan = {'type': 'DELETE'}

        match = re.match(r'DELETE\s+FROM\s+(\w+)(?:\s+WHERE\s+(.+))?$', query, re.IGNORECASE)
        if not match:
            raise ValueError("Invalid DELETE syntax")

        plan['table'] = match.group(1)

        if match.group(2):
            self._set_where(plan, match.group(2).strip())

        return plan

    def _set_where(self, plan: Dict[str, Any], text: str) -> None:
        """Store the raw WHERE text (``where_sql``, evaluated by sql_expr) and,
        when the legacy dict parser understands it, the dict tree (``where``)
        that EXPLAIN, the optimizer and older callers read."""
        plan['where_sql'] = text
        try:
            plan['where'] = self._parse_where(text)
        except Exception:  # noqa: BLE001 - legacy tree is best effort
            pass

    @staticmethod
    def _find_top_level(text: str, pattern: str, start: int = 0) -> Optional[int]:
        """Index of the first match of ``pattern`` (at a word start) outside
        quotes and parentheses, or None."""
        rx = re.compile(pattern, re.IGNORECASE)
        depth, quote = 0, None
        for i in range(start, len(text)):
            ch = text[i]
            if quote:
                if ch == quote:
                    quote = None
                continue
            if ch in ("'", '"'):
                quote = ch
            elif ch == '(':
                depth += 1
            elif ch == ')':
                depth -= 1
            elif depth == 0 and (i == 0 or not (text[i - 1].isalnum() or text[i - 1] == '_')) \
                    and rx.match(text, i):
                return i
        return None

    def _top_level_where(self, query: str) -> Optional[str]:
        """Text of the statement's own WHERE clause (subqueries skipped), or None."""
        pos = self._find_top_level(query, r'WHERE\b')
        if pos is None:
            return None
        body = pos + 5
        end = self._find_top_level(
            query, r'(?:GROUP\s+BY|HAVING|ORDER\s+BY|LIMIT|OFFSET|WINDOW)\b', body)
        return query[body:end].strip() if end is not None else query[body:].strip()

    def _parse_where(self, where_clause: str) -> Dict[str, Any]:
        """Parse WHERE clause into a predicate tree.

        Precedence (loosest first): OR, AND, NOT, parenthesised group, condition.
        Splitting respects parentheses, quoted strings and ``BETWEEN x AND y``.
        """
        text = where_clause.strip()
        ors = self._split_top_level(text, 'OR')
        if len(ors) > 1:
            return {'operator': 'OR', 'conditions': [self._parse_where(p) for p in ors]}
        ands = self._split_top_level(text, 'AND')
        if len(ands) > 1:
            return {'operator': 'AND', 'conditions': [self._parse_where(p) for p in ands]}
        not_match = re.match(r'NOT\s+(?!EXISTS\b)(.+)$', text, re.IGNORECASE | re.DOTALL)
        if not_match:
            return {'operator': 'NOT', 'conditions': [self._parse_where(not_match.group(1))]}
        if text.startswith('(') and self._matching_paren(text, 0) == len(text) - 1:
            inner = text[1:-1].strip()
            if not re.match(r'SELECT\b', inner, re.IGNORECASE):
                return self._parse_where(inner)
        return self._parse_condition(text)

    @staticmethod
    def _matching_paren(text: str, open_idx: int) -> int:
        """Index of the ')' matching ``text[open_idx]`` (ignores quoted parens), or -1."""
        depth, quote = 0, None
        for i in range(open_idx, len(text)):
            ch = text[i]
            if quote:
                if ch == quote:
                    quote = None
            elif ch in ("'", '"'):
                quote = ch
            elif ch == '(':
                depth += 1
            elif ch == ')':
                depth -= 1
                if depth == 0:
                    return i
        return -1

    @staticmethod
    def _split_top_level(text: str, keyword: str) -> List[str]:
        """Split on a boolean keyword outside parentheses, quotes and BETWEEN..AND."""
        parts: List[str] = []
        depth, quote, start, i = 0, None, 0, 0
        between_pending = False
        kw_re = re.compile(r'\s+' + keyword + r'\s+', re.IGNORECASE)
        between_re = re.compile(r'\bBETWEEN\b', re.IGNORECASE)
        while i < len(text):
            ch = text[i]
            if quote:
                if ch == quote:
                    quote = None
                i += 1
                continue
            if ch in ("'", '"'):
                quote = ch
            elif ch == '(':
                depth += 1
            elif ch == ')':
                depth -= 1
            elif depth == 0:
                if between_re.match(text, i) and (i == 0 or not text[i - 1].isalnum()):
                    between_pending = True
                m = kw_re.match(text, i)
                if m:
                    if keyword == 'AND' and between_pending:
                        between_pending = False
                    else:
                        parts.append(text[start:i].strip())
                        start = i = m.end()
                        continue
            i += 1
        parts.append(text[start:].strip())
        return [p for p in parts if p] if len(parts) > 1 else [text]

    def _split_conditions(self, where_clause: str) -> List[str]:
        """Split WHERE clause by AND/OR while respecting parentheses."""
        parts = []
        current = ""
        paren_depth = 0
        i = 0
        upper_clause = where_clause.upper()

        while i < len(where_clause):
            if where_clause[i] == '(':
                paren_depth += 1
                current += where_clause[i]
            elif where_clause[i] == ')':
                paren_depth -= 1
                current += where_clause[i]
            elif paren_depth == 0:
                # Check for AND/OR
                if upper_clause[i:i+5] == ' AND ':
                    parts.append(current.strip())
                    current = ""
                    i += 4  # Skip " AND"
                elif upper_clause[i:i+4] == ' OR ':
                    parts.append(current.strip())
                    current = ""
                    i += 3  # Skip " OR"
                else:
                    current += where_clause[i]
            else:
                current += where_clause[i]
            i += 1

        if current.strip():
            parts.append(current.strip())

        return parts if len(parts) > 1 else [where_clause]

    def _parse_condition(self, condition: str) -> Dict[str, Any]:
        """Parse a single condition.

        Supports: col = val, col IN (...), EXISTS (...), col BETWEEN a AND b,
        col IS [NOT] NULL, col [NOT] LIKE pattern, CASE ... END.
        """
        condition = condition.strip()

        # Check for EXISTS/NOT EXISTS
        exists_match = re.match(r'(NOT\s+)?EXISTS\s*\((.+)\)', condition, re.IGNORECASE | re.DOTALL)
        if exists_match:
            negated = exists_match.group(1) is not None
            subquery_sql = exists_match.group(2).strip()
            return {
                'type': 'exists',
                'negated': negated,
                'subquery': self._parse_subquery(subquery_sql)
            }

        # Check for IS NULL / IS NOT NULL
        is_null_match = re.match(r'(\w+(?:\.\w+)?)\s+IS\s+(NOT\s+)?NULL', condition, re.IGNORECASE)
        if is_null_match:
            return {
                'type': 'is_null',
                'column': is_null_match.group(1),
                'negated': is_null_match.group(2) is not None,
            }

        # Check for BETWEEN
        between_match = re.match(
            r'(\w+(?:\.\w+)?)\s+(NOT\s+)?BETWEEN\s+(.+?)\s+AND\s+(.+)',
            condition, re.IGNORECASE
        )
        if between_match:
            return {
                'type': 'between',
                'column': between_match.group(1),
                'negated': between_match.group(2) is not None,
                'low': self._parse_value(between_match.group(3).strip()),
                'high': self._parse_value(between_match.group(4).strip()),
            }

        # Check for LIKE / NOT LIKE
        like_match = re.match(
            r'(\w+(?:\.\w+)?)\s+(NOT\s+)?LIKE\s+(.+)',
            condition, re.IGNORECASE
        )
        if like_match:
            return {
                'type': 'like',
                'column': like_match.group(1),
                'negated': like_match.group(2) is not None,
                'pattern': self._parse_value(like_match.group(3).strip()),
            }

        # Check for IN / NOT IN with subquery or list
        in_match = re.match(r'(\w+(?:\.\w+)?)\s+(NOT\s+)?IN\s*\((.+)\)', condition, re.IGNORECASE | re.DOTALL)
        if in_match:
            column = in_match.group(1)
            negated = in_match.group(2) is not None
            inner = in_match.group(3).strip()

            # Check if it's a subquery (starts with SELECT)
            if inner.upper().startswith('SELECT'):
                return {
                    'type': 'in_subquery',
                    'column': column,
                    'negated': negated,
                    'subquery': self._parse_subquery(inner)
                }
            else:
                # It's a value list
                values = [self._parse_value(v.strip()) for v in inner.split(',')]
                return {
                    'type': 'in_list',
                    'column': column,
                    'negated': negated,
                    'values': values
                }

        # Check for comparison with subquery
        subq_match = re.match(r'(\w+(?:\.\w+)?)\s*(>=|<=|!=|<>|>|<|=)\s*\(SELECT\s+.+\)', condition, re.IGNORECASE | re.DOTALL)
        if subq_match:
            column = subq_match.group(1)
            operator = '!=' if subq_match.group(2) == '<>' else subq_match.group(2)
            # Extract subquery
            paren_start = condition.find('(')
            subquery_sql = condition[paren_start + 1:-1].strip()
            return {
                'type': 'scalar_subquery',
                'column': column,
                'operator': operator,
                'subquery': self._parse_subquery(subquery_sql)
            }

        # Check for table.column format
        match = re.match(r'(\w+)\.(\w+)\s*(>=|<=|!=|<>|>|<|=)\s*(.+)', condition)
        if match:
            tc_op = '!=' if match.group(3) == '<>' else match.group(3)
            rhs = self._parse_assign_value(match.group(4).strip())
            if isinstance(rhs, dict) and '__expr__' in rhs:
                # a.x = b.y: compare per row (needed for correlated subqueries)
                return {'type': 'expr_compare',
                        'left': {'__expr__': f"{match.group(1)}.{match.group(2)}"},
                        'operator': tc_op, 'right': rhs}
            return {
                'table': match.group(1),
                'column': match.group(2),
                'operator': tc_op,
                'value': rhs
            }

        # Simple column format
        match = re.match(r'(\w+)\s*(>=|<=|!=|<>|>|<|=)\s*(.+)', condition)
        if not match:
            # General comparison between expressions: LENGTH(n) > 2, a * 2 = b
            masked = re.sub(r"'(?:[^']|'')*'", lambda m: 'x' * len(m.group(0)), condition)
            depth, cut = 0, None
            for i, ch in enumerate(masked):
                if ch == '(':
                    depth += 1
                elif ch == ')':
                    depth -= 1
                elif depth == 0 and ch in '<>=!':
                    if ch == '>' and i > 0 and masked[i - 1] in '->':
                        continue  # part of a JSON '->' / '->>' operator
                    cut = i
                    break
            if cut is None:
                raise ValueError(f"Invalid condition: {condition}")
            om = re.match(r'>=|<=|!=|<>|>|<|=', condition[cut:])
            if not om:
                raise ValueError(f"Invalid condition: {condition}")
            op = '!=' if om.group(0) == '<>' else om.group(0)
            return {'type': 'expr_compare',
                    'left': self._parse_assign_value(condition[:cut]),
                    'operator': op,
                    'right': self._parse_assign_value(condition[cut + om.end():])}

        column = match.group(1)
        operator = '!=' if match.group(2) == '<>' else match.group(2)
        rhs = self._parse_assign_value(match.group(3).strip())
        if isinstance(rhs, dict) and '__expr__' in rhs:
            # Right side is a column or expression (WHERE a = b, WHERE a > b * 2):
            # compare per row instead of against the string 'b'.
            return {'type': 'expr_compare', 'left': {'__expr__': column},
                    'operator': operator, 'right': rhs}

        return {
            'column': column,
            'operator': operator,
            'value': rhs
        }

    def _parse_subquery(self, sql: str) -> Dict[str, Any]:
        """Parse a subquery SQL string.

        Args:
            sql: The subquery SQL (without outer parentheses)

        Returns:
            Parsed subquery as dict
        """
        sql = sql.strip()

        # Remove leading/trailing parentheses if present
        if sql.startswith('(') and sql.endswith(')'):
            sql = sql[1:-1].strip()

        # Parse as a SELECT statement
        if sql.upper().startswith('SELECT'):
            return self._parse_select(sql)

        raise ValueError(f"Invalid subquery: {sql}")

    _LITERAL_WORDS = {'NULL', 'TRUE', 'FALSE'}

    def _parse_assign_value(self, text: str) -> Any:
        """Value in INSERT VALUES / UPDATE SET: a literal, or ``{'__expr__': text}``.

        Anything that isn't a quoted string, number, NULL/TRUE/FALSE is an
        expression (``v + 1``, ``NEW.id * 2``) evaluated per row at execution.
        """
        t = text.strip()
        q = t[:1]
        if q in ("'", '"'):
            # AUD33-INS-CONCAT: one literal only if no unescaped quote inside;
            # 'a' || 'zz' starts and ends with a quote but is an expression.
            if len(t) >= 2 and t[-1] == q and q not in t[1:-1].replace(q + q, ''):
                return t[1:-1].replace(q + q, q)
            return {'__expr__': t}
        value = self._parse_value(t)
        if isinstance(value, str):
            return {'__expr__': t}
        return value

    def _parse_value(self, value_str: str) -> Any:
        """Parse a value (string, number, null)."""
        value_str = value_str.strip()

        # NULL
        if value_str.upper() == 'NULL':
            return None

        # String (quoted)
        if len(value_str) >= 2 and value_str[0] == value_str[-1] and value_str[0] in "'\"":
            q = value_str[0]
            return value_str[1:-1].replace(q + q, q)  # SQL escape: '' -> '

        # Boolean
        if value_str.upper() == 'TRUE':
            return True
        if value_str.upper() == 'FALSE':
            return False

        # Number (int or float)
        try:
            if '.' in value_str:
                return float(value_str)
            else:
                return int(value_str)
        except ValueError:
            # If all else fails, treat as unquoted string
            return value_str

    # ------------------------------------------------------------------
    # CASE expression parsing
    # ------------------------------------------------------------------

    _HIDDEN_TAG = uuid.uuid4().hex

    def _parse_case_expression(self, expr_str: str) -> Dict[str, Any]:
        """Parse a CASE WHEN ... THEN ... ELSE ... END expression.

        Format:
            CASE
                WHEN condition1 THEN result1
                WHEN condition2 THEN result2
                ELSE default_result
            END [AS alias]

        Args:
            expr_str: String containing the CASE expression

        Returns:
            Dict representation of the CASE expression
        """
        m = re.match(r'^(CASE\b.*\bEND)(?:\s+AS\s+(\w+))?\s*$',
                     expr_str.strip(), re.IGNORECASE | re.DOTALL)
        if not m:
            raise ValueError(f"Invalid CASE expression: {expr_str}")
        # The text is compiled by sql_expr (``case_text`` -> ``case_ast``
        # in SQLService._prepare); the raw text is dropped once compiled.
        return {
            'type': 'case',
            'case_text': m.group(1),
            'alias': m.group(2),
        }

    # ------------------------------------------------------------------
    # UNION / INTERSECT / EXCEPT
    # ------------------------------------------------------------------

    def _find_set_operation(self, query: str) -> Optional[Dict[str, Any]]:
        """Find a top-level UNION/INTERSECT/EXCEPT in the query.

        Returns None if no set operation found, or a dict with the
        operation type and position.
        """
        upper = query.upper()
        paren_depth = 0
        quote = None  # skip '...' / "..." (doubled-quote escapes reopen harmlessly)

        for i, ch in enumerate(query):
            if quote:
                if ch == quote:
                    quote = None
                continue
            if ch in ("'", '"'):
                quote = ch
                continue
            if ch == '(':
                paren_depth += 1
            elif ch == ')':
                paren_depth -= 1
            elif paren_depth == 0:
                for keyword in ('UNION ALL', 'UNION', 'INTERSECT', 'EXCEPT'):
                    if upper[i:i + len(keyword)] == keyword:
                        # Verify it's a word boundary
                        before_ok = (i == 0 or not upper[i - 1].isalnum())
                        after_pos = i + len(keyword)
                        after_ok = (after_pos >= len(upper) or not upper[after_pos].isalnum())
                        if before_ok and after_ok:
                            return {
                                'op': keyword.strip(),
                                'position': i,
                                'length': len(keyword),
                            }
        return None

    def _parse_set_operation(self, query: str, set_op: Dict[str, Any]) -> Dict[str, Any]:
        """Parse a UNION/INTERSECT/EXCEPT query.

        Args:
            query: Full query string
            set_op: Dict from _find_set_operation with op, position, length

        Returns:
            Parsed set operation plan
        """
        pos = set_op['position']
        length = set_op['length']

        query, order_by, limit, offset = self._split_set_tail(query)
        left_sql = query[:pos].strip()
        right_sql = query[pos + length:].strip()

        plan = {
            'type': 'SET_OPERATION',
            'operation': set_op['op'],
            'left': self.parse(left_sql),
            'right': self.parse(right_sql),
        }
        if order_by:
            plan['order_by'] = order_by
        if limit is not None:
            plan['limit'] = limit
        if offset is not None:
            plan['offset'] = offset
        return plan

    @staticmethod
    def _split_set_tail(query: str) -> tuple:
        """Strip a trailing top-level ``ORDER BY ... [LIMIT n] [OFFSET m]`` (it
        applies to the whole set operation). Returns
        ``(query, order_by_items, limit, offset)`` (see ``_parse_select_tail``)."""
        masked = list(query)
        depth, quote = 0, False
        for i, ch in enumerate(query):
            if ch == "'":
                quote = not quote
            elif not quote and ch == '(':
                depth += 1
            elif not quote and ch == ')':
                depth -= 1
            if quote or depth > 0 or ch in "'()":
                masked[i] = ' '
        m_text = ''.join(masked)
        m = re.search(r'\b(ORDER\s+BY\b|LIMIT\b|OFFSET\b|FETCH\s+(?:FIRST|NEXT)\b)'
                      r'(?!.*\b(?:UNION|INTERSECT|EXCEPT)\b)',
                      m_text, re.IGNORECASE | re.DOTALL)
        if not m:
            return query, [], None, None
        order, limit, offset = SQLParser._parse_select_tail(query[m.start():])
        return query[:m.start()].rstrip(), order, limit, offset

    # ------------------------------------------------------------------
    # ORDER BY / LIMIT / OFFSET / FETCH tail
    # ------------------------------------------------------------------

    _COUNT_RX = r"(\d+|'\x00param\d+\x00')"

    @staticmethod
    def _split_top_level_commas(text: str) -> List[str]:
        """Split ``text`` at commas outside quotes and parentheses."""
        parts, depth, quote, cur = [], 0, None, []
        for ch in text:
            if quote:
                if ch == quote:
                    quote = None
            elif ch in ("'", '"'):
                quote = ch
            elif ch == '(':
                depth += 1
            elif ch == ')':
                depth -= 1
            elif ch == ',' and depth == 0:
                parts.append(''.join(cur))
                cur = []
                continue
            cur.append(ch)
        parts.append(''.join(cur))
        return [p.strip() for p in parts]

    @staticmethod
    def _parse_order_item(item: str) -> Dict[str, Any]:
        """One ORDER BY item -> ``{'expr', 'desc', 'nulls_first'}``.

        ``expr`` is an int (1-based output ordinal), a column/alias name
        (bare, qualified or double-quoted), or ``{'__expr__': text}``.
        ``nulls_first`` is None unless NULLS FIRST/LAST was given.
        """
        nulls_first = None
        m = re.search(r'\s+NULLS\s+(FIRST|LAST)\s*$', item, re.IGNORECASE)
        if m:
            nulls_first = m.group(1).upper() == 'FIRST'
            item = item[:m.start()]
        desc = False
        m = re.search(r'\s+(ASC|DESC)\s*$', item, re.IGNORECASE)
        if m:
            desc = m.group(1).upper() == 'DESC'
            item = item[:m.start()]
        item = item.strip()
        if not item:
            raise ValueError("Empty ORDER BY item")
        if re.fullmatch(r'\d+', item):
            expr: Any = int(item)
        elif re.fullmatch(r'"[^"]+"', item):
            expr = item[1:-1]
        elif re.fullmatch(r'(?:\w+\.)?\w+', item) and item.upper() not in ('NULL', 'TRUE', 'FALSE'):
            expr = item
        else:
            expr = {'__expr__': item}
        return {'expr': expr, 'desc': desc, 'nulls_first': nulls_first}

    @classmethod
    def _parse_select_tail(cls, tail: str) -> tuple:
        """Parse ``[ORDER BY items] [LIMIT n] [OFFSET m [ROW|ROWS]]
        [FETCH FIRST|NEXT n ROW|ROWS ONLY]`` (any order of LIMIT/OFFSET).

        Returns:
            ``(order_items, limit, offset)``; limit/offset are ints, param
            sentinels (bound later), or None.

        Raises:
            ValueError: unparseable tail.
        """
        tail = tail.strip().rstrip(';').strip()
        order: List[Dict[str, Any]] = []
        n = cls._COUNT_RX
        cut = [p for p in (cls._find_top_level(tail, r'LIMIT\b'),
                           cls._find_top_level(tail, r'OFFSET\b'),
                           cls._find_top_level(tail, r'FETCH\s+(?:FIRST|NEXT)\b'))
               if p is not None]
        rest = tail
        om = re.match(r'ORDER\s+BY\s+', tail, re.IGNORECASE)
        if om:
            end = min(cut) if cut else len(tail)
            order = [cls._parse_order_item(it)
                     for it in cls._split_top_level_commas(tail[om.end():end])]
            rest = tail[end:]
        limit = offset = None
        rest = rest.strip()
        while rest:
            m = re.match(r'LIMIT\s+(?:ALL\b|' + n + r')\s*', rest, re.IGNORECASE)
            if m and limit is None:
                limit = cls._count(m.group(1))
                rest = rest[m.end():]
                continue
            m = re.match(r'OFFSET\s+' + n + r'(?:\s+ROWS?\b)?\s*', rest, re.IGNORECASE)
            if m and offset is None:
                offset = cls._count(m.group(1))
                rest = rest[m.end():]
                continue
            m = re.match(r'FETCH\s+(?:FIRST|NEXT)\s+(?:' + n + r'\s+)?ROWS?\s+ONLY\s*',
                         rest, re.IGNORECASE)
            if m and limit is None:
                limit = cls._count(m.group(1)) if m.group(1) else 1
                rest = rest[m.end():]
                continue
            m = re.match(r'(LIMIT|OFFSET|FETCH\s+(?:FIRST|NEXT))\s+-\s*\d', rest, re.IGNORECASE)
            if m:
                word = 'LIMIT' if m.group(1).upper() != 'OFFSET' else 'OFFSET'
                raise ValueError(f"{word} must be a non-negative integer")
            raise ValueError(f"Unsupported ORDER BY / LIMIT / OFFSET clause: {rest!r}")
        return order, limit, offset

    @staticmethod
    def _count(tok: Optional[str]) -> Any:
        """LIMIT/OFFSET token -> int, a param sentinel string, or None (LIMIT ALL)."""
        if tok is None:
            return None
        return int(tok) if tok.isdigit() else tok[1:-1]

    # ------------------------------------------------------------------
    # GROUP BY ROLLUP / CUBE / GROUPING SETS
    # ------------------------------------------------------------------

    def _parse_group_by_extended(self, group_str: str) -> Dict[str, Any]:
        """Parse extended GROUP BY with ROLLUP, CUBE, or GROUPING SETS.

        Formats:
            GROUP BY col1, col2
            GROUP BY ROLLUP(col1, col2)
            GROUP BY CUBE(col1, col2)
            GROUP BY GROUPING SETS((col1), (col1, col2), ())

        Args:
            group_str: The GROUP BY clause content (after 'GROUP BY')

        Returns:
            Dict with 'columns' and optionally 'modifier' (ROLLUP/CUBE/GROUPING_SETS)
        """
        group_str = group_str.strip()

        # ROLLUP(col1, col2)
        rollup_match = re.match(r'ROLLUP\s*\((.+)\)', group_str, re.IGNORECASE)
        if rollup_match:
            cols = [c.strip() for c in rollup_match.group(1).split(',')]
            return {'columns': cols, 'modifier': 'ROLLUP'}

        # CUBE(col1, col2)
        cube_match = re.match(r'CUBE\s*\((.+)\)', group_str, re.IGNORECASE)
        if cube_match:
            cols = [c.strip() for c in cube_match.group(1).split(',')]
            return {'columns': cols, 'modifier': 'CUBE'}

        # GROUPING SETS((col1), (col1, col2), ())
        gs_match = re.match(r'GROUPING\s+SETS\s*\((.+)\)', group_str, re.IGNORECASE)
        if gs_match:
            inner = gs_match.group(1).strip()
            sets = []
            for set_match in re.finditer(r'\(([^)]*)\)', inner):
                cols = [c.strip() for c in set_match.group(1).split(',') if c.strip()]
                sets.append(cols)
            return {'grouping_sets': sets, 'modifier': 'GROUPING_SETS'}

        # Plain GROUP BY (expressions may contain commas: ``IN (1, 2)``)
        cols = [c.strip() for c in self._split_top_level_commas(group_str)]
        return {'columns': cols}

    def validate(self, query: str) -> bool:
        """Validate SQL query syntax.

        Args:
            query: SQL query string

        Returns:
            True if valid

        Raises:
            ValueError: If query is invalid
        """
        try:
            self.parse(query)
            return True
        except Exception as e:
            raise ValueError(f"Invalid SQL: {e}")


def normalize_order_by(order_by: Any) -> List[Dict[str, Any]]:
    """Normalize an ``order_by`` spec to ``[{'expr', 'desc', 'nulls_first'}]``.

    Accepts the parser's list form, a legacy ``{'column', 'direction'|'desc'}``
    dict, a bare column name, or a list of ``(column, desc)`` tuples / names.
    """
    if not order_by:
        return []
    items = order_by if isinstance(order_by, list) else [order_by]
    out = []
    for it in items:
        if isinstance(it, dict) and 'expr' in it:
            out.append({'expr': it['expr'], 'desc': bool(it.get('desc')),
                        'nulls_first': it.get('nulls_first')})
        elif isinstance(it, dict):
            desc = it.get('desc')
            if desc is None:
                desc = str(it.get('direction', 'ASC')).upper() == 'DESC'
            out.append({'expr': it.get('column', ''), 'desc': bool(desc),
                        'nulls_first': it.get('nulls_first')})
        elif isinstance(it, (tuple, list)):
            d = it[1] if len(it) > 1 else False
            out.append({'expr': it[0], 'desc': (str(d).upper() == 'DESC') if isinstance(d, str) else bool(d),
                        'nulls_first': None})
        else:
            out.append({'expr': it, 'desc': False, 'nulls_first': None})
    return out
