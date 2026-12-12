# Query Optimizer
# Phase 8.6: Cost-based query optimization

import datetime
import itertools
import numbers
from dataclasses import dataclass, field
from typing import Any, Dict, FrozenSet, List, Optional, Set, Tuple

from .statistics import TableStatistics, StatisticsCollector
from .cost_model import CostModel, CostEstimate


@dataclass
class QueryPlan:
    """Represents an executable query plan."""
    operation: str  # SCAN, INDEX_SCAN, HASH_JOIN, etc.
    table: Optional[str] = None
    children: List['QueryPlan'] = field(default_factory=list)
    estimated_rows: int = 0
    estimated_cost: float = 0.0
    properties: Dict[str, Any] = field(default_factory=dict)

    def explain(self, indent: int = 0) -> str:
        """Generate a human-readable execution plan.

        Args:
            indent: Indentation level

        Returns:
            Plan explanation string
        """
        prefix = "  " * indent
        lines = []

        # Operation name and cost
        op_line = f"{prefix}-> {self.operation}"
        if self.table:
            op_line += f" on {self.table}"
        op_line += f" (cost={self.estimated_cost:.2f}, rows={self.estimated_rows})"
        lines.append(op_line)

        # Properties
        for key, value in self.properties.items():
            if key not in ('type', 'table'):
                lines.append(f"{prefix}   {key}: {value}")

        # Children
        for child in self.children:
            lines.append(child.explain(indent + 1))

        return "\n".join(lines)

    def explain_tree(self, prefix: str = "", is_last: bool = True) -> str:
        """Generate a graphical ASCII tree visualization of the plan.

        Example output::

            HASH_JOIN (cost=150.00, rows=100)
            +-- join_type: INNER
            |-- SEQ_SCAN on users (cost=50.00, rows=500)
            `-- SEQ_SCAN on orders (cost=80.00, rows=1000)

        Args:
            prefix: Line prefix for indentation (used by recursion).
            is_last: Whether this node is the last child.

        Returns:
            ASCII tree string.
        """
        lines: list = []

        # Node label
        label = self.operation
        if self.table:
            label += f" on {self.table}"
        label += f" (cost={self.estimated_cost:.2f}, rows={self.estimated_rows})"

        connector = "`-- " if is_last else "|-- "
        if prefix == "":
            lines.append(label)
        else:
            lines.append(prefix + connector + label)

        # Properties as sub-items
        child_prefix = prefix + ("    " if is_last else "|   ")
        prop_items = [
            (k, v) for k, v in self.properties.items()
            if k not in ('type', 'table')
        ]
        has_children = len(self.children) > 0

        for i, (key, value) in enumerate(prop_items):
            is_last_prop = (i == len(prop_items) - 1) and not has_children
            prop_connector = "`-- " if is_last_prop else "+-- "
            lines.append(f"{child_prefix}{prop_connector}{key}: {value}")

        # Children
        for i, child in enumerate(self.children):
            is_last_child = (i == len(self.children) - 1)
            lines.append(child.explain_tree(child_prefix, is_last_child))

        return "\n".join(lines)


class QueryOptimizer:
    """Cost-based query optimizer.

    Analyzes queries and selects the best execution plan based on
    table statistics and cost estimates.
    """

    def __init__(self, storage_service, catalog_service, index_service=None):
        self._storage = storage_service
        self._catalog = catalog_service
        self._index_service = index_service
        self._stats_collector = StatisticsCollector(storage_service, catalog_service)
        self._cost_model = CostModel()

    def optimize(self, parsed_query: Dict[str, Any], hints: Optional[Dict[str, Any]] = None) -> QueryPlan:
        """Optimize a parsed query.

        Args:
            parsed_query: Parsed query from SQL parser
            hints: Optional optimizer hints to override cost-based decisions.
                Supported hints:
                - 'force_index': str - Force use of a specific index by name.
                - 'no_index': bool - Disable index scans, force sequential scan.
                - 'force_hash_join': bool - Force hash join algorithm for joins.
                - 'force_merge_join': bool - Force merge join algorithm for joins.
                - 'parallel': bool or int - Enable parallel execution (int = degree).

        Returns:
            Optimized query plan
        """
        query_type = parsed_query.get('type', 'SELECT')

        if query_type == 'SELECT':
            return self._optimize_select(parsed_query, hints=hints)
        else:
            # Non-SELECT queries: simple plan
            plan = QueryPlan(
                operation=query_type,
                table=parsed_query.get('table'),
                properties=parsed_query
            )
            if hints and hints.get('parallel'):
                plan = self._wrap_parallel(plan, hints)
            return plan

    def _optimize_select(self, query: Dict[str, Any], hints: Optional[Dict[str, Any]] = None,
                         _cte_scope: Optional[Dict[str, Any]] = None,
                         _expanding: Optional[FrozenSet[str]] = None,
                         _cte_body_scopes: Optional[Dict[str, Dict[str, Any]]] = None
                         ) -> QueryPlan:
        """Optimize a SELECT query.

        Args:
            query: Parsed SELECT query
            hints: Optional optimizer hints
            _cte_scope: Upper-cased CTE name -> body visible from an enclosing query
            _expanding: CTE names being planned (stops recursive CTEs)

        Returns:
            Optimized query plan
        """
        table = query.get('table')
        joins = query.get('joins', [])

        # AUD15-5: sources that are not catalog tables (no FROM, CTE
        # references, derived tables) get a generic plan instead of a
        # statistics lookup that would raise "Unknown table". Real tables
        # inside them are still planned, so an unknown or hidden one raises
        # the same error as execution.
        ctes: Dict[str, Any] = dict(_cte_scope or {})
        # AUD15-5-F1: bind like execution -- a CTE body sees the enclosing
        # scope plus the CTEs defined BEFORE it, and itself only if RECURSIVE.
        # Inherited CTEs keep the scope they were defined in (lexical binding,
        # so an inner WITH never leaks into an outer CTE's body).
        body_scopes: Dict[str, Dict[str, Any]] = dict(_cte_body_scopes or {})
        for c in (query.get('ctes') or ()):
            if not (isinstance(c, dict) and c.get('name')):
                continue
            key = str(c['name']).upper()
            scope = dict(ctes)
            if c.get('recursive'):
                scope[key] = c.get('query')
            body_scopes[key] = scope
            ctes[key] = c.get('query')
        cte_names = set(ctes)
        if (not table or query.get('no_from_sql') or query.get('derived')
                or str(table).upper() in cte_names
                or any(isinstance(j, dict) and (j.get('derived')
                       or str(j.get('table') or '').upper() in cte_names)
                       for j in joins or ())):
            plan = self._generic_select_plan(query, ctes, cte_names,
                                             _expanding or frozenset(), hints,
                                             body_scopes)
            if hints and hints.get('parallel'):
                plan = self._wrap_parallel(plan, hints)
            return plan

        # Get/collect statistics
        main_stats = self._stats_collector.get_or_collect(table)

        if joins:
            plan = self._optimize_joins(query, main_stats, hints=hints)
        else:
            plan = self._optimize_single_table(query, main_stats, hints=hints)

        # Wrap in parallel node if hinted
        if hints and hints.get('parallel'):
            plan = self._wrap_parallel(plan, hints)

        return plan

    def _generic_select_plan(
        self,
        query: Dict[str, Any],
        ctes: Dict[str, Any],
        cte_names: Set[str],
        expanding: FrozenSet[str],
        hints: Optional[Dict[str, Any]],
        body_scopes: Optional[Dict[str, Dict[str, Any]]] = None,
    ) -> QueryPlan:
        """Plan a SELECT whose sources are not all catalog tables (AUD15-5).

        No FROM -> RESULT; a derived table -> SUBQUERY_SCAN over the planned
        inner query; a CTE reference -> CTE_SCAN over the planned CTE body
        (a recursive reference is a leaf); joins involving such sources ->
        GENERIC_JOIN over one child per source. No statistics are used.
        """
        child_hints = {k: v for k, v in (hints or {}).items() if k != 'parallel'}

        def sub(q: Any, exp: FrozenSet[str],
                scope: Optional[Dict[str, Any]] = None) -> QueryPlan:
            if isinstance(q, dict) and q.get('type', 'SELECT') == 'SELECT':
                return self._optimize_select(
                    q, hints=child_hints,
                    _cte_scope=ctes if scope is None else scope, _expanding=exp,
                    _cte_body_scopes=body_scopes)
            if isinstance(q, dict):
                return self.optimize(q, hints=child_hints)
            return QueryPlan(operation='GENERIC')

        def source(name: Any, derived: Any, alias: Any = None) -> QueryPlan:
            if derived is not None:
                return QueryPlan(operation='SUBQUERY_SCAN', table=alias or name,
                                 children=[sub(derived, expanding)])
            key = str(name).upper()
            if key in cte_names:
                body = ctes.get(key)
                if key in expanding or body is None:
                    return QueryPlan(operation='CTE_SCAN', table=name,
                                     properties={'recursive_ref': True}
                                     if key in expanding else {})
                return QueryPlan(operation='CTE_SCAN', table=name,
                                 children=[sub(body, expanding | {key},
                                               (body_scopes or {}).get(key))])
            return self._optimize_select({'type': 'SELECT', 'table': name},
                                         hints=child_hints)

        table = query.get('table')
        if not table or query.get('no_from_sql'):
            return QueryPlan(operation='RESULT', estimated_rows=1,
                             properties={'source': 'no FROM clause'})
        main = source(table, query.get('derived'), query.get('table_alias'))
        joins = [j for j in (query.get('joins') or ()) if isinstance(j, dict)]
        if not joins:
            if query.get('where') is not None:
                main.properties['filter'] = query.get('where_sql') or 'WHERE'
            return main
        children = [main] + [source(j.get('table'), j.get('derived'), j.get('alias'))
                             for j in joins]
        return QueryPlan(operation='GENERIC_JOIN', children=children,
                         properties={'join_types': [j.get('type', 'INNER') for j in joins]})

    def _optimize_single_table(
        self,
        query: Dict[str, Any],
        table_stats: TableStatistics,
        hints: Optional[Dict[str, Any]] = None
    ) -> QueryPlan:
        """Optimize a single-table SELECT.

        Considers sequential scan, index scan, and index intersection
        strategies, choosing the plan with the lowest estimated cost.
        When hints are provided, they override the normal cost-based selection.

        Args:
            query: Parsed query
            table_stats: Table statistics
            hints: Optional optimizer hints

        Returns:
            Query plan with the lowest estimated cost (or as overridden by hints)
        """
        predicate = query.get('where')
        hints = hints or {}

        # Generate candidate access plans
        candidates: List[QueryPlan] = []

        # Candidate 1: Sequential scan (always available)
        scan_cost = self._cost_model.estimate_scan(table_stats, predicate)
        seq_plan = QueryPlan(
            operation='SEQ_SCAN',
            table=table_stats.table,
            estimated_rows=scan_cost.estimated_rows,
            estimated_cost=scan_cost.total_cost,
            properties={'predicate': predicate}
        )
        candidates.append(seq_plan)

        # Handle 'no_index' hint: skip index plans entirely
        if not hints.get('no_index'):
            # Candidate 2: Single-index scan(s)
            if predicate:
                index_plans = self._find_index_scan_plans(
                    table_stats, predicate
                )
                candidates.extend(index_plans)

            # Candidate 3: Index intersection / union
            if predicate:
                intersection_plan = self._try_index_intersection(
                    table_stats, predicate
                )
                if intersection_plan is not None:
                    candidates.append(intersection_plan)

        # Handle 'force_index' hint: select a specific index plan
        force_index = hints.get('force_index')
        if force_index and not hints.get('no_index'):
            forced_plans = [
                p for p in candidates
                if p.operation == 'INDEX_SCAN' and p.properties.get('index') == force_index
            ]
            if forced_plans:
                plan = forced_plans[0]
                plan.properties['hint'] = f'force_index={force_index}'
            else:
                # Forced index not found; build a synthetic index scan plan
                idx_cost = self._cost_model.estimate_index_scan(
                    table_stats, predicate or {}, index_selectivity=0.1
                )
                plan = QueryPlan(
                    operation='INDEX_SCAN',
                    table=table_stats.table,
                    estimated_rows=idx_cost.estimated_rows,
                    estimated_cost=idx_cost.total_cost,
                    properties={
                        'index': force_index,
                        'predicate': predicate,
                        'hint': f'force_index={force_index}',
                        'warning': 'forced index not found in catalog'
                    }
                )
        elif hints.get('no_index'):
            # no_index hint: force sequential scan
            plan = seq_plan
            plan.properties['hint'] = 'no_index'
        else:
            # Pick the cheapest access plan (normal cost-based selection)
            plan = min(candidates, key=lambda p: p.estimated_cost)

        # Add sort if ORDER BY
        if 'order_by' in query:
            sort_cost = self._cost_model.estimate_sort(plan.estimated_rows)
            plan = QueryPlan(
                operation='SORT',
                estimated_rows=sort_cost.estimated_rows,
                estimated_cost=sort_cost.total_cost + plan.estimated_cost,
                properties={'order_by': query['order_by']},
                children=[plan]
            )

        # Add aggregation if needed
        if 'aggregates' in query or 'group_by' in query:
            group_cols = len(query.get('group_by', []))
            distinct_groups = plan.estimated_rows // 10 if group_cols else 1
            agg_cost = self._cost_model.estimate_aggregate(
                plan.estimated_rows,
                group_cols,
                distinct_groups
            )
            plan = QueryPlan(
                operation='AGGREGATE',
                estimated_rows=agg_cost.estimated_rows,
                estimated_cost=agg_cost.total_cost + plan.estimated_cost,
                properties={
                    'group_by': query.get('group_by'),
                    'aggregates': query.get('aggregates')
                },
                children=[plan]
            )

        return plan

    def _get_available_indexes(self, table_name: str) -> List[Dict[str, Any]]:
        """Retrieve available indexes for a table from the catalog.

        Args:
            table_name: Name of the table.

        Returns:
            List of index metadata dicts with keys like 'name', 'columns', 'unique'.
        """
        indexes: List[Dict[str, Any]] = []
        if self._index_service is None:
            return indexes
        try:
            result = self._index_service.list_indexes(table_name) or []
        except Exception:
            return indexes
        for info in result:
            entry = dict(info)
            if 'columns' not in entry:
                keys = entry.get('keys') or []
                entry['columns'] = [keys] if isinstance(keys, str) else list(keys)
            indexes.append(entry)
        return indexes

    def analyze(self, table: str) -> TableStatistics:
        """Recollect statistics for ``table`` (SQL ANALYZE)."""
        return self._stats_collector.analyze(table)

    def _find_index_scan_plans(
        self,
        table_stats: TableStatistics,
        predicate: Dict[str, Any]
    ) -> List[QueryPlan]:
        """Find index scan plans that satisfy a predicate.

        For each available index whose leading column matches a predicate
        column, estimates cost and builds an INDEX_SCAN plan.

        Args:
            table_stats: Statistics for the table being scanned.
            predicate: Parsed WHERE predicate.

        Returns:
            List of candidate INDEX_SCAN query plans (may be empty).
        """
        plans: List[QueryPlan] = []
        indexes = self._get_available_indexes(table_stats.table)

        # Extract predicate columns for matching
        pred_columns = self._extract_predicate_columns(predicate, table_stats)
        if not pred_columns:
            return plans

        for idx_info in indexes:
            idx_columns = idx_info.get('columns', [])
            if not idx_columns:
                continue

            # Check if leading index column is in the predicate
            leading_col = idx_columns[0] if isinstance(idx_columns[0], str) else str(idx_columns[0])
            if leading_col in pred_columns:
                selectivity = self._info_selectivity(
                    table_stats, leading_col, pred_columns[leading_col])
                idx_cost = self._cost_model.estimate_index_scan(
                    table_stats, predicate, selectivity
                )
                plan = QueryPlan(
                    operation='INDEX_SCAN',
                    table=table_stats.table,
                    estimated_rows=idx_cost.estimated_rows,
                    estimated_cost=idx_cost.total_cost,
                    properties={
                        'index': idx_info.get('name', 'unknown'),
                        'predicate': predicate,
                        'selectivity': selectivity
                    }
                )
                plans.append(plan)

        return plans

    def _try_index_intersection(
        self,
        table_stats: TableStatistics,
        predicate: Dict[str, Any]
    ) -> Optional[QueryPlan]:
        """Attempt to build an index intersection or union plan.

        When a compound predicate (AND/OR) references multiple columns,
        each covered by a separate index, we can scan each index
        independently and merge the resulting row-id sets:
        - AND predicates: intersect the sets (INDEX_INTERSECTION).
        - OR predicates: union the sets (INDEX_UNION).

        This is beneficial when no single index covers all predicate columns
        but several indexes together narrow the result significantly.

        Args:
            table_stats: Statistics for the table being scanned.
            predicate: Parsed compound WHERE predicate.

        Returns:
            An INDEX_INTERSECTION or INDEX_UNION plan, or None if not applicable.
        """
        if 'operator' not in predicate or 'conditions' not in predicate:
            return None

        compound_op = predicate['operator']
        conditions = predicate['conditions']

        if compound_op not in ('AND', 'OR') or len(conditions) < 2:
            return None

        indexes = self._get_available_indexes(table_stats.table)
        if not indexes:
            return None

        # Build a map from column to index info
        col_to_index: Dict[str, Dict[str, Any]] = {}
        for idx_info in indexes:
            idx_columns = idx_info.get('columns', [])
            if idx_columns:
                leading_col = idx_columns[0] if isinstance(idx_columns[0], str) else str(idx_columns[0])
                if leading_col not in col_to_index:
                    col_to_index[leading_col] = idx_info

        # Try to match each condition to an index
        child_plans: List[QueryPlan] = []
        combined_selectivity = 1.0 if compound_op == 'AND' else 0.0

        for cond in conditions:
            cond_columns = self._extract_predicate_columns(cond, table_stats)
            matched = False

            for col_name, col_pred in cond_columns.items():
                if col_name in col_to_index:
                    selectivity = self._info_selectivity(
                        table_stats, col_name, col_pred)
                    # A value absent from the most-common list can estimate
                    # 0 rows; an index probe still costs something, so
                    # floor the child at one row (AUD15-1).
                    if table_stats.row_count > 0:
                        selectivity = max(selectivity,
                                          1.0 / table_stats.row_count)
                    idx_cost = self._cost_model.estimate_index_scan(
                        table_stats, cond, selectivity
                    )
                    child_plan = QueryPlan(
                        operation='INDEX_SCAN',
                        table=table_stats.table,
                        estimated_rows=idx_cost.estimated_rows,
                        estimated_cost=idx_cost.total_cost,
                        properties={
                            'index': col_to_index[col_name].get('name', 'unknown'),
                            'predicate': cond,
                            'selectivity': selectivity
                        }
                    )
                    child_plans.append(child_plan)

                    if compound_op == 'AND':
                        combined_selectivity *= selectivity
                    else:
                        combined_selectivity = combined_selectivity + selectivity - combined_selectivity * selectivity

                    matched = True
                    break

            if not matched:
                # Cannot cover all conditions with indexes
                return None

        if len(child_plans) < 2:
            return None

        # Estimate final row count and cost
        estimated_rows = max(1, int(table_stats.row_count * combined_selectivity))
        child_cost_sum = sum(c.estimated_cost for c in child_plans)
        # Merge cost: proportional to the combined output of the index scans
        merge_cost = sum(c.estimated_rows for c in child_plans) * 0.05

        operation = 'INDEX_INTERSECTION' if compound_op == 'AND' else 'INDEX_UNION'

        return QueryPlan(
            operation=operation,
            table=table_stats.table,
            estimated_rows=estimated_rows,
            estimated_cost=child_cost_sum + merge_cost,
            properties={'predicate': predicate},
            children=child_plans
        )

    # Operators an index lookup can serve directly (AUD15-1). ``!=``, LIKE,
    # IN, IS NULL and anything unrecognised fall back to SEQ_SCAN.
    _INDEXABLE_OPS = frozenset(('=', '==', '<', '<=', '>', '>=', 'BETWEEN'))

    def _extract_predicate_columns(
        self,
        predicate: Dict[str, Any],
        table_stats: Optional[TableStatistics] = None
    ) -> Dict[str, Dict[str, Any]]:
        """Extract index-usable column conditions from a predicate.

        Only top-level AND-conjunctions are walked (AUD15-1): OR and NOT
        subtrees are never descended into, because a condition beneath them
        does not restrict the result set. A leaf is usable only when it is a
        plain comparison (no ``type`` such as is_null/like/in_list) with an
        explicit operator in ``_INDEXABLE_OPS``. When ``table_stats`` is
        given, a value whose type is incomparable with the column's observed
        values (e.g. ``text_col = 3``) is skipped.

        Args:
            predicate: Parsed predicate (simple or compound).
            table_stats: Optional statistics for the type-compatibility check.

        Returns:
            Dict mapping column name to its predicate info (operator, value).
        """
        leaves: Dict[str, List[Dict[str, Any]]] = {}
        self._collect_index_leaves(predicate, table_stats, leaves)
        result: Dict[str, Dict[str, Any]] = {}
        for col, infos in leaves.items():
            merged = self._merge_column_range(infos)
            if merged is not None:
                result[col] = merged
        return result

    def _collect_index_leaves(
        self,
        predicate: Any,
        table_stats: Optional[TableStatistics],
        out: Dict[str, List[Dict[str, Any]]]
    ) -> None:
        """Append every index-usable leaf of an AND-conjunction to ``out``."""
        if not isinstance(predicate, dict):
            return
        if 'conditions' in predicate:
            if str(predicate.get('operator', '')).upper() != 'AND':
                return
            for cond in predicate.get('conditions') or []:
                self._collect_index_leaves(cond, table_stats, out)
            return
        column = predicate.get('column')
        if not isinstance(column, str):
            return
        ptype = predicate.get('type')
        if ptype is not None:
            # Typed nodes: only a non-negated BETWEEN is a plain range.
            # (expr_compare compares expressions, not column vs literal.)
            if str(ptype).lower() != 'between' or predicate.get('negated'):
                return
            op = 'BETWEEN'
            value: Any = [predicate.get('low'), predicate.get('high')]
        else:
            op = predicate.get('operator')
            if not isinstance(op, str) or op.upper() not in self._INDEXABLE_OPS:
                return
            op = op.upper()
            if op == '==':
                op = '='
            value = predicate.get('value')
        if value is None:
            return
        if op == 'BETWEEN':
            if not (isinstance(value, (list, tuple)) and len(value) == 2):
                return
            probe_values = list(value)
            if any(v is None for v in probe_values):
                return
        else:
            probe_values = [value]
        if table_stats is not None and not all(
                self._value_type_compatible(table_stats, column, v)
                for v in probe_values):
            return
        if table_stats is not None:
            op, value = self._normalise_temporal(table_stats, column, op, value)
        out.setdefault(column, []).append({'operator': op, 'value': value})

    @staticmethod
    def _to_column_temporal(sample: Any, v: Any, op: str) -> Tuple[str, Any]:
        """Convert one date/datetime bound to the column's temporal type.

        A plain ``date`` against a datetime column becomes midnight (with the
        column's tzinfo). A ``datetime`` against a plain-date column becomes
        its date; a non-midnight time adjusts the operator so the bound
        stays equivalent on dates (``< d 12:00`` == ``<= d``).
        """
        if isinstance(sample, datetime.datetime):
            if isinstance(v, datetime.date) and not isinstance(v, datetime.datetime):
                return op, datetime.datetime.combine(
                    v, datetime.time(), tzinfo=sample.tzinfo)
            return op, v
        if isinstance(sample, datetime.date) and isinstance(v, datetime.datetime):
            d = v.date()
            if v.time() != datetime.time():
                op = {'<': '<=', '>=': '>'}.get(op, op)
            return op, d
        return op, v

    def _normalise_temporal(
        self,
        table_stats: TableStatistics,
        column: str,
        op: str,
        value: Any
    ) -> Tuple[str, Any]:
        """Normalise date/datetime literals to the column's type (AUD15-1-F1).

        Python cannot order ``date`` against ``datetime``, so without this a
        date bound on a datetime column falls back to a default selectivity.
        """
        col_stats = table_stats.columns.get(column)
        if col_stats is None:
            return op, value
        sample = col_stats.min_value if col_stats.min_value is not None \
            else col_stats.max_value
        if not isinstance(sample, datetime.date):
            return op, value
        if op == 'BETWEEN':
            _, lo = self._to_column_temporal(sample, value[0], '>=')
            _, hi = self._to_column_temporal(sample, value[1], '<=')
            return op, [lo, hi]
        if op == '=' and isinstance(value, datetime.datetime) \
                and not isinstance(sample, datetime.datetime):
            if value.time() != datetime.time():
                return op, value  # matches no plain date; leave as is
        return self._to_column_temporal(sample, value, op)

    @staticmethod
    def _info_selectivity(
        table_stats: TableStatistics,
        column: str,
        info: Dict[str, Any]
    ) -> float:
        """Selectivity of a merged column condition (AUD15-1-F1).

        A strict bound subtracts the endpoint's equality share, so
        ``x>5 AND x<6`` is estimated as the open interval, not ``[5,6]``.
        Incomparable condition groups (``extra``) multiply in as independent
        selectivities.
        """
        def one(i: Dict[str, Any]) -> float:
            op, v = i.get('operator', '='), i.get('value')
            sel = table_stats.get_selectivity(column, op, v)
            col_stats = table_stats.columns.get(column)
            if (op == 'BETWEEN' and col_stats is not None
                    and col_stats.equi_depth_histogram is None
                    and col_stats.min_value is not None
                    and col_stats.max_value is not None):
                # The uniform fallback has no BETWEEN branch (flat 0.1);
                # combine the two one-sided estimates instead.
                sel = (table_stats.get_selectivity(column, '>=', v[0])
                       + table_stats.get_selectivity(column, '<=', v[1]) - 1.0)
            if op == 'BETWEEN':
                low_op, high_op = i.get('low_op', '>='), i.get('high_op', '<=')
                for strict, bound in ((low_op == '>', v[0]), (high_op == '<', v[1])):
                    if strict:
                        sel -= table_stats.get_selectivity(column, '=', bound)
                try:
                    if v[0] == v[1] and (low_op == '>' or high_op == '<'):
                        sel = 0.0
                except TypeError:
                    pass
            elif op in ('>', '<'):
                sel -= table_stats.get_selectivity(column, '=', v)
            return max(0.0, min(1.0, sel))

        sel = one(info)
        for extra in info.get('extra', ()):
            sel *= one(extra)
        return max(0.0, min(1.0, sel))

    @staticmethod
    def _merge_column_range(
        infos: List[Dict[str, Any]]
    ) -> Optional[Dict[str, Any]]:
        """Merge all conditions on one column into a single range (AUD15-1).

        Equality wins (it is the most selective). Otherwise the tightest
        lower and upper bounds are kept, independent of condition order;
        both bounds give ``BETWEEN [low, high]`` with ``low_op``/``high_op``
        recording strictness (AUD15-1-F1). A bound whose type cannot be
        compared with an existing range never raises: it starts its own
        range, returned under ``extra`` and estimated as a separate
        selectivity.
        """
        if not infos:
            return None
        for info in infos:
            if info['operator'] == '=':
                return dict(info)
        # Each range: [low, low_op, high, high_op]
        ranges: List[List[Any]] = []

        def tighter(new: Any, new_op: str, cur: Any, cur_op: str, lower: bool) -> bool:
            if cur is None:
                return True
            if new == cur:
                return new_op in ('>', '<') and cur_op not in ('>', '<')
            return new > cur if lower else new < cur

        def place(bop: str, bv: Any) -> None:
            lower = bop in ('>', '>=')
            for r in ranges:
                try:
                    # Must compare with every bound already in this range.
                    for other in (r[0], r[2]):
                        if other is not None:
                            _ = bv < other
                    if lower:
                        if tighter(bv, bop, r[0], r[1], True):
                            r[0], r[1] = bv, bop
                    else:
                        if tighter(bv, bop, r[2], r[3], False):
                            r[2], r[3] = bv, bop
                    return
                except TypeError:
                    continue
            ranges.append([bv, bop, None, None] if lower else [None, None, bv, bop])

        for info in infos:
            op, v = info['operator'], info['value']
            if op == 'BETWEEN':
                place('>=', v[0])
                place('<=', v[1])
            else:
                place(op, v)

        def as_info(r: List[Any]) -> Dict[str, Any]:
            low, low_op, high, high_op = r
            if low is not None and high is not None:
                return {'operator': 'BETWEEN', 'value': [low, high],
                        'low_op': low_op, 'high_op': high_op}
            if low is not None:
                return {'operator': low_op, 'value': low}
            return {'operator': high_op, 'value': high}

        result = as_info(ranges[0])
        if len(ranges) > 1:
            result['extra'] = [as_info(r) for r in ranges[1:]]
        return result

    @staticmethod
    def _value_type_compatible(
        table_stats: TableStatistics,
        column: str,
        value: Any
    ) -> bool:
        """Return False when ``value`` is incomparable with the column's data.

        Uses the column's observed min/max values. Unknown statistics are
        treated as compatible.
        """
        if value is None:
            return False
        col_stats = table_stats.columns.get(column)
        if col_stats is None:
            return True
        sample = col_stats.min_value if col_stats.min_value is not None \
            else col_stats.max_value
        if sample is None:
            return True
        if isinstance(sample, bool) or isinstance(value, bool):
            return isinstance(sample, bool) == isinstance(value, bool)
        # Any number (int, float, Decimal, Fraction) compares with any
        # other; complex does not order. Decimal is only a numbers.Number.
        if (isinstance(sample, numbers.Number) and isinstance(value, numbers.Number)
                and not isinstance(sample, complex)
                and not isinstance(value, complex)):
            return True
        # date and datetime are one family (datetime subclasses date);
        # bounds are normalised to the column's type before comparison
        # (_normalise_temporal, AUD15-1-F1).
        if isinstance(sample, datetime.date) and isinstance(value, datetime.date):
            return True
        return type(sample) is type(value)

    def _optimize_joins(
        self,
        query: Dict[str, Any],
        main_stats: TableStatistics,
        hints: Optional[Dict[str, Any]] = None
    ) -> QueryPlan:
        """Optimize a multi-table query with JOINs using dynamic programming.

        Uses a bottom-up DP approach to find the optimal join ordering.
        For each subset of tables, the algorithm considers all ways to
        split the subset into two non-empty parts and picks the cheapest
        join plan. This explores all left-deep and bushy tree shapes.

        For queries with more than 10 tables, falls back to a greedy
        heuristic to avoid exponential blowup.

        When hints specify force_hash_join or force_merge_join, those
        override the cost-based join algorithm selection.

        Args:
            query: Parsed query
            main_stats: Statistics for main table
            hints: Optional optimizer hints

        Returns:
            Query plan with optimal join order
        """
        table = query.get('table')
        joins = query.get('joins', [])
        hints = hints or {}

        # Determine forced join algorithm from hints
        forced_algorithm = None
        if hints.get('force_hash_join'):
            forced_algorithm = 'HASH_JOIN'
        elif hints.get('force_merge_join'):
            forced_algorithm = 'MERGE_JOIN'

        # Collect all tables and their statistics
        all_tables: List[str] = [table]
        table_stats_map: Dict[str, TableStatistics] = {table: main_stats}
        join_info_map: Dict[str, Dict[str, Any]] = {}

        for join in joins:
            join_table = join['table']
            all_tables.append(join_table)
            stats = self._stats_collector.get_or_collect(join_table)
            table_stats_map[join_table] = stats
            join_info_map[join_table] = join

        # For very large join counts, use greedy approach
        if len(all_tables) > 10:
            join_plan = self._greedy_join_order(
                all_tables, table_stats_map, join_info_map,
                forced_algorithm=forced_algorithm
            )
        else:
            join_plan = self._dp_join_order(
                all_tables, table_stats_map, join_info_map,
                forced_algorithm=forced_algorithm
            )

        # Apply WHERE after joins
        if 'where' in query:
            current_rows = join_plan.estimated_rows
            selectivity = 0.5  # Default
            filter_rows = int(current_rows * selectivity)
            join_plan = QueryPlan(
                operation='FILTER',
                estimated_rows=filter_rows,
                estimated_cost=join_plan.estimated_cost + current_rows * 0.1,
                properties={'predicate': query['where']},
                children=[join_plan]
            )

        return join_plan

    def _dp_join_order(
        self,
        tables: List[str],
        stats_map: Dict[str, TableStatistics],
        join_info: Dict[str, Dict[str, Any]],
        forced_algorithm: Optional[str] = None
    ) -> QueryPlan:
        """Find optimal join order using dynamic programming.

        Implements the classic System-R style bottom-up DP algorithm.
        Iterates over subsets of increasing size, computing the cheapest
        plan for each subset by trying all binary partitions.

        Args:
            tables: List of table names to join.
            stats_map: Map of table name to TableStatistics.
            join_info: Map of table name to its join clause metadata.
            forced_algorithm: Optional forced join algorithm from hints.

        Returns:
            The cheapest QueryPlan for joining all tables.
        """
        # dp_table maps frozenset of table names -> (best_plan, estimated_rows)
        dp_table: Dict[FrozenSet[str], Tuple[QueryPlan, int]] = {}

        # Base case: single-table scan plans
        for tbl in tables:
            tbl_stats = stats_map[tbl]
            scan_cost = self._cost_model.estimate_scan(tbl_stats)
            plan = QueryPlan(
                operation='SEQ_SCAN',
                table=tbl,
                estimated_rows=scan_cost.estimated_rows,
                estimated_cost=scan_cost.total_cost
            )
            dp_table[frozenset([tbl])] = (plan, scan_cost.estimated_rows)

        # Build plans for subsets of increasing size
        for size in range(2, len(tables) + 1):
            for subset in itertools.combinations(tables, size):
                subset_key = frozenset(subset)
                best_plan: Optional[QueryPlan] = None
                best_rows: int = 0
                best_cost: float = float('inf')

                # Try all ways to split subset into two non-empty parts
                for split_size in range(1, size):
                    for left_combo in itertools.combinations(subset, split_size):
                        left_key = frozenset(left_combo)
                        right_key = subset_key - left_key

                        if not right_key or left_key not in dp_table or right_key not in dp_table:
                            continue

                        left_plan, left_rows = dp_table[left_key]
                        right_plan, right_rows = dp_table[right_key]

                        # Determine join condition from any table in right_key
                        on_condition = None
                        join_type = 'INNER'
                        for rtbl in right_key:
                            if rtbl in join_info:
                                on_condition = join_info[rtbl].get('on')
                                join_type = join_info[rtbl].get('type', 'INNER')
                                break

                        # Choose join algorithm and estimate cost
                        has_equality = (
                            on_condition is not None
                            and on_condition.get('operator') == '='
                        )

                        if forced_algorithm:
                            algorithm = forced_algorithm
                        else:
                            algorithm = self._cost_model.choose_join_algorithm(
                                left_rows, right_rows, has_equality
                            )

                        join_cost = self._estimate_join_cost(
                            algorithm, left_rows, right_rows
                        )

                        total_cost = (
                            left_plan.estimated_cost
                            + right_plan.estimated_cost
                            + join_cost.total_cost
                        )

                        if total_cost < best_cost:
                            best_cost = total_cost
                            best_rows = join_cost.estimated_rows
                            props = {
                                'join_type': join_type,
                                'on': on_condition
                            }
                            if forced_algorithm:
                                props['hint'] = f'forced_algorithm={forced_algorithm}'
                            best_plan = QueryPlan(
                                operation=algorithm,
                                estimated_rows=join_cost.estimated_rows,
                                estimated_cost=total_cost,
                                properties=props,
                                children=[left_plan, right_plan]
                            )

                if best_plan is not None:
                    dp_table[subset_key] = (best_plan, best_rows)

        # Return the plan for the full set of tables
        full_key = frozenset(tables)
        if full_key in dp_table:
            return dp_table[full_key][0]

        # Fallback to greedy if DP didn't produce a result
        return self._greedy_join_order(tables, stats_map, join_info,
                                       forced_algorithm=forced_algorithm)

    def _greedy_join_order(
        self,
        tables: List[str],
        stats_map: Dict[str, TableStatistics],
        join_info: Dict[str, Dict[str, Any]],
        forced_algorithm: Optional[str] = None
    ) -> QueryPlan:
        """Find a good join order using a greedy heuristic.

        At each step, picks the next table that yields the cheapest join
        with the current intermediate result. Used as a fallback for
        queries with many tables where DP would be too expensive.

        Args:
            tables: List of table names to join.
            stats_map: Map of table name to TableStatistics.
            join_info: Map of table name to its join clause metadata.
            forced_algorithm: Optional forced join algorithm from hints.

        Returns:
            A QueryPlan built by greedily joining tables in cost order.
        """
        # Start with the smallest table
        remaining = list(tables)
        remaining.sort(key=lambda t: stats_map[t].row_count)

        first_table = remaining.pop(0)
        first_stats = stats_map[first_table]
        scan_cost = self._cost_model.estimate_scan(first_stats)
        current_plan = QueryPlan(
            operation='SEQ_SCAN',
            table=first_table,
            estimated_rows=scan_cost.estimated_rows,
            estimated_cost=scan_cost.total_cost
        )
        current_rows = scan_cost.estimated_rows

        while remaining:
            best_next: Optional[str] = None
            best_next_plan: Optional[QueryPlan] = None
            best_next_cost: float = float('inf')
            best_next_rows: int = 0

            for candidate in remaining:
                cand_stats = stats_map[candidate]
                cand_scan_cost = self._cost_model.estimate_scan(cand_stats)

                on_condition = join_info.get(candidate, {}).get('on')
                join_type = join_info.get(candidate, {}).get('type', 'INNER')
                has_equality = (
                    on_condition is not None
                    and on_condition.get('operator') == '='
                )

                if forced_algorithm:
                    algorithm = forced_algorithm
                else:
                    algorithm = self._cost_model.choose_join_algorithm(
                        current_rows, cand_stats.row_count, has_equality
                    )

                join_cost = self._estimate_join_cost(
                    algorithm, current_rows, cand_stats.row_count
                )

                total = (
                    current_plan.estimated_cost
                    + cand_scan_cost.total_cost
                    + join_cost.total_cost
                )

                if total < best_next_cost:
                    best_next_cost = total
                    best_next = candidate
                    best_next_rows = join_cost.estimated_rows
                    cand_scan_plan = QueryPlan(
                        operation='SEQ_SCAN',
                        table=candidate,
                        estimated_rows=cand_scan_cost.estimated_rows,
                        estimated_cost=cand_scan_cost.total_cost
                    )
                    props = {
                        'join_type': join_type,
                        'on': on_condition
                    }
                    if forced_algorithm:
                        props['hint'] = f'forced_algorithm={forced_algorithm}'
                    best_next_plan = QueryPlan(
                        operation=algorithm,
                        estimated_rows=join_cost.estimated_rows,
                        estimated_cost=total,
                        properties=props,
                        children=[current_plan, cand_scan_plan]
                    )

            if best_next is not None and best_next_plan is not None:
                remaining.remove(best_next)
                current_plan = best_next_plan
                current_rows = best_next_rows
            else:
                break

        return current_plan

    def analyze(self, table: str) -> TableStatistics:
        """Analyze a table and update statistics.

        Args:
            table: Table name

        Returns:
            Collected statistics
        """
        return self._stats_collector.analyze(table)

    def note_table_modified(self, table: str, n_rows: int = 1) -> None:
        """Engine hook: committed DML changed ``n_rows`` rows of ``table``.

        Advances the table's modification counter so cached statistics are
        recomputed lazily on the next plan. O(1).
        """
        self._stats_collector.note_table_modified(table, n_rows)

    def _estimate_join_cost(self, algorithm: str, left_rows: int, right_rows: int) -> 'CostEstimate':
        """Estimate the cost for a given join algorithm.

        Args:
            algorithm: Join algorithm name ('HASH_JOIN', 'MERGE_JOIN', 'NESTED_LOOP', etc.).
            left_rows: Row count from left side.
            right_rows: Row count from right side.

        Returns:
            CostEstimate for the join operation.
        """
        if algorithm == 'HASH_JOIN':
            return self._cost_model.estimate_hash_join(left_rows, right_rows)
        elif algorithm == 'MERGE_JOIN':
            return self._cost_model.estimate_merge_join(left_rows, right_rows)
        else:
            return self._cost_model.estimate_nested_loop_join(left_rows, right_rows)

    def _wrap_parallel(self, plan: QueryPlan, hints: Dict[str, Any]) -> QueryPlan:
        """Wrap a plan in a PARALLEL_GATHER node when parallel hint is set.

        Args:
            plan: The child query plan to parallelize.
            hints: Optimizer hints dict.

        Returns:
            A new QueryPlan wrapping the child with parallel execution metadata.
        """
        parallel_val = hints.get('parallel', True)
        degree = parallel_val if isinstance(parallel_val, int) else 4

        return QueryPlan(
            operation='PARALLEL_GATHER',
            estimated_rows=plan.estimated_rows,
            estimated_cost=plan.estimated_cost * 0.7,  # Parallel discount
            properties={
                'parallel_degree': degree,
                'hint': f'parallel={degree}'
            },
            children=[plan]
        )

    def explain(self, query: Dict[str, Any], format: str = 'text', hints: Optional[Dict[str, Any]] = None) -> str:
        """Generate an EXPLAIN plan for a query.

        Args:
            query: Parsed query
            format: Output format ('text' for indented, 'tree' for ASCII tree)
            hints: Optional optimizer hints

        Returns:
            Human-readable execution plan
        """
        plan = self.optimize(query, hints=hints)
        if format == 'tree':
            return plan.explain_tree()
        return plan.explain()

    def get_stats(self, table: str) -> Optional[TableStatistics]:
        """Get statistics for a table.

        Args:
            table: Table name

        Returns:
            Table statistics or None
        """
        return self._stats_collector.get_stats(table)


# ---------------------------------------------------------------------------
# Phase 23 — Priority 13a: Adaptive Query Re-Optimization
# ---------------------------------------------------------------------------


class AdaptiveOptimizer:
    """Adaptive query re-optimizer that wraps a QueryOptimizer.

    Monitors actual row counts during execution and compares them to
    estimates.  When the ratio exceeds a configurable threshold (default
    10x), triggers re-planning with corrected cardinalities.

    Args:
        optimizer: The underlying ``QueryOptimizer`` to wrap.
        threshold: Factor beyond which re-optimization is triggered.
    """

    def __init__(self, optimizer: 'QueryOptimizer', threshold: float = 10.0):
        self._optimizer = optimizer
        self._threshold = threshold
        self._actual_rows: Dict[int, int] = {}
        self._stats: Dict[str, Any] = {
            'total_plans': 0,
            'total_recordings': 0,
            'reoptimizations_triggered': 0,
            'reoptimization_events': [],
        }

    # -- public API --------------------------------------------------------

    def optimize(self, parsed_query: Dict[str, Any],
                 hints: Optional[Dict[str, Any]] = None) -> QueryPlan:
        """Optimize a query via the wrapped optimizer."""
        plan = self._optimizer.optimize(parsed_query, hints=hints)
        self._stats['total_plans'] += 1
        return plan

    def record_actual_rows(self, plan: QueryPlan,
                           actual_rows: int) -> Optional[QueryPlan]:
        """Record actual row count and re-optimize if deviation is large.

        Args:
            plan: The query plan node whose output was measured.
            actual_rows: The actual number of rows produced.

        Returns:
            A new QueryPlan if re-optimization was triggered, else None.
        """
        self._actual_rows[id(plan)] = actual_rows
        self._stats['total_recordings'] += 1

        if self._check_deviation(plan, actual_rows):
            return self._reoptimize(plan, actual_rows)
        return None

    def check_and_reoptimize(self, plan: QueryPlan,
                             actual_counts: Dict[str, int]) -> QueryPlan:
        """Check multiple operators and re-optimize if any deviates."""
        deviated = [False]
        self._walk_and_check(plan, actual_counts, deviated)
        if deviated[0]:
            return self._rebuild_with_actuals(plan, actual_counts)
        return plan

    def get_reopt_stats(self) -> Dict[str, Any]:
        """Return adaptive re-optimization statistics."""
        return dict(self._stats)

    def explain(self, query: Dict[str, Any], format: str = 'text',
                hints: Optional[Dict[str, Any]] = None) -> str:
        return self._optimizer.explain(query, format=format, hints=hints)

    def analyze(self, table: str) -> 'TableStatistics':
        return self._optimizer.analyze(table)

    @property
    def threshold(self) -> float:
        return self._threshold

    @threshold.setter
    def threshold(self, value: float) -> None:
        if value <= 1.0:
            raise ValueError("Threshold must be greater than 1.0")
        self._threshold = value

    # -- private helpers ---------------------------------------------------

    def _check_deviation(self, plan: QueryPlan, actual: int) -> bool:
        est = max(plan.estimated_rows, 1)
        act = max(actual, 1)
        return max(act / est, est / act) > self._threshold

    def _reoptimize(self, plan: QueryPlan, actual: int) -> QueryPlan:
        est = max(plan.estimated_rows, 1)
        ratio = max(actual / est, est / actual)
        self._stats['reoptimizations_triggered'] += 1
        self._stats['reoptimization_events'].append({
            'operation': plan.operation,
            'table': plan.table,
            'estimated_rows': plan.estimated_rows,
            'actual_rows': actual,
            'deviation_factor': round(ratio, 2),
        })
        factor = actual / est
        return self._correct_plan(plan, factor)

    def _correct_plan(self, plan: QueryPlan, factor: float) -> QueryPlan:
        corrected_children = [
            self._correct_plan(c, factor) for c in plan.children
        ]
        props = dict(plan.properties)
        props['reoptimized'] = True
        props['correction_factor'] = round(factor, 4)
        return QueryPlan(
            operation=plan.operation,
            table=plan.table,
            children=corrected_children,
            estimated_rows=max(1, int(plan.estimated_rows * factor)),
            estimated_cost=plan.estimated_cost * factor if factor > 0 else plan.estimated_cost,
            properties=props,
        )

    def _walk_and_check(self, plan: QueryPlan,
                        actual_counts: Dict[str, int],
                        deviated: List[bool]) -> None:
        if plan.table and plan.table in actual_counts:
            if self._check_deviation(plan, actual_counts[plan.table]):
                deviated[0] = True
        for child in plan.children:
            self._walk_and_check(child, actual_counts, deviated)

    def _rebuild_with_actuals(self, plan: QueryPlan,
                              actual_counts: Dict[str, int]) -> QueryPlan:
        new_children = [
            self._rebuild_with_actuals(c, actual_counts) for c in plan.children
        ]
        new_rows = plan.estimated_rows
        new_cost = plan.estimated_cost
        props = dict(plan.properties)

        if plan.table and plan.table in actual_counts:
            actual = actual_counts[plan.table]
            est = max(plan.estimated_rows, 1)
            factor = actual / est
            new_rows = actual
            new_cost = plan.estimated_cost * factor
            props['reoptimized'] = True
            props['original_estimate'] = plan.estimated_rows
            props['actual_rows'] = actual
            ratio = max(actual / est, est / actual)
            if ratio > self._threshold:
                self._stats['reoptimizations_triggered'] += 1
                self._stats['reoptimization_events'].append({
                    'operation': plan.operation,
                    'table': plan.table,
                    'estimated_rows': plan.estimated_rows,
                    'actual_rows': actual,
                    'deviation_factor': round(ratio, 2),
                })
        elif new_children:
            total_factor = 0.0
            count = 0
            for orig, corr in zip(plan.children, new_children):
                if orig.estimated_rows > 0 and corr.estimated_rows != orig.estimated_rows:
                    total_factor += corr.estimated_rows / orig.estimated_rows
                    count += 1
            if count:
                avg = total_factor / count
                new_rows = max(1, int(plan.estimated_rows * avg))
                new_cost = plan.estimated_cost * avg
                props['reoptimized'] = True

        return QueryPlan(
            operation=plan.operation,
            table=plan.table,
            children=new_children,
            estimated_rows=new_rows,
            estimated_cost=new_cost,
            properties=props,
        )
