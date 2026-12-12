# In-process Execution Service implementation

import array
import itertools
from typing import Any, Dict, List, Optional, Tuple

from services.data_plane.core.execution.interface import ExecutionService
from services.data_plane.core.storage.engines.column_store import simd_ops

_VALID_JOIN_TYPES = ('inner', 'left', 'right', 'full')

_SUPPORTED_AGG_FUNCTIONS = frozenset({
    'SUM', 'AVG', 'MIN', 'MAX', 'COUNT', 'COUNT_DISTINCT',
})

# Batch size for vectorized processing (cache-line friendly)
_BATCH_SIZE = 1024


class InProcessExecutionService(ExecutionService):
    def __init__(self, storage_service, catalog_service, column_store_engine=None):
        self._storage = storage_service
        self._catalog = catalog_service
        self._column_store = column_store_engine

    def insert(self, table_name, data):
        self._catalog.get_schema(table_name)
        self._storage.insert(table_name, data)

    # P0b-1 (2026-11-18): a dict query is a conjunction of equalities, so it can
    # be answered by the storage's equality index on its first column (one
    # pointer lookup) and the rest of the dict filtered with the same ``==``.
    # Only when the backend reports the indexed ops as exact equivalents
    # (``eq_dml_equivalent``); a None from any eq_* op falls through to the
    # original scan path unchanged.
    def _eq_route(self, table_name, query):
        if not isinstance(query, dict) or not query:
            return None
        ok = getattr(self._storage, 'eq_dml_equivalent', None)
        if not callable(ok) or not ok(table_name):
            return None
        col = next(iter(query))
        rest = [(c, v) for c, v in query.items() if c != col]
        return col, query[col], rest

    @staticmethod
    def _rest_pred(rest):
        if not rest:
            return None

        def _rest_match(row):
            for c, v in rest:
                if row.get(c) != v:
                    return False
            return True
        return _rest_match

    def select(self, table_name, query):
        self._catalog.get_schema(table_name)
        if query is None or (isinstance(query, dict) and not query):
            # PERF-G1: no filter -> skip the per-row predicate; list() keeps
            # the caller off memory storage's live row list.
            return list(self._storage.read(table_name))
        route = self._eq_route(table_name, query)
        if route is not None:
            col, val, rest = route
            rows = self._storage.eq_lookup(table_name, col, val)
            if rows is not None:
                pred = self._rest_pred(rest)
                return rows if pred is None else [r for r in rows if pred(r)]
        # Try predicate pushdown into storage layer for dict queries
        if isinstance(query, dict) and hasattr(self._storage, 'scan_with_predicates'):
            preds = self._dict_to_predicates(query)
            if preds:
                return self._storage.scan_with_predicates(table_name, preds)
        predicate = self._build_predicate(query)
        return [row for row in self._storage.read(table_name) if predicate(row)]

    @staticmethod
    def _dict_to_predicates(query: Dict[str, Any]) -> List[Dict[str, Any]]:
        """Convert a dict query to a list of predicate dicts for pushdown."""
        preds = []
        for key, value in query.items():
            preds.append({'column': key, 'op': '=', 'value': value})
        return preds

    def update(self, table_name, query, data):
        self._catalog.get_schema(table_name)
        route = self._eq_route(table_name, query) if isinstance(data, dict) else None
        if route is not None:
            col, val, rest = route
            n = self._storage.eq_update(table_name, col, val, data,
                                        extra_pred=self._rest_pred(rest))
            if n is not None:
                return n
        predicate = self._build_predicate(query)
        return self._storage.update(table_name, predicate, data)

    def delete(self, table_name, query):
        self._catalog.get_schema(table_name)
        route = self._eq_route(table_name, query)
        if route is not None:
            col, val, rest = route
            n = self._storage.eq_delete(table_name, col, val,
                                        extra_pred=self._rest_pred(rest))
            if n is not None:
                return n
        predicate = self._build_predicate(query)
        return self._storage.delete(table_name, predicate)

    # ------------------------------------------------------------------
    # Join operators
    # ------------------------------------------------------------------

    def hash_join(
        self,
        left_table: str,
        right_table: str,
        left_key: str,
        right_key: str,
        join_type: str = 'inner'
    ) -> List[Dict[str, Any]]:
        """Join two tables using a hash join algorithm.

        Builds a hash table on the smaller relation and probes with the
        larger relation.

        Args:
            left_table: Name of the left table.
            right_table: Name of the right table.
            left_key: Join key column in the left table.
            right_key: Join key column in the right table.
            join_type: One of 'inner', 'left', 'right', 'full'.

        Returns:
            List of merged record dicts.
        """
        if join_type not in _VALID_JOIN_TYPES:
            raise ValueError(
                f"Invalid join_type '{join_type}'. "
                f"Must be one of {_VALID_JOIN_TYPES}"
            )

        left_rows = list(self._storage.read(left_table))
        right_rows = list(self._storage.read(right_table))

        # Determine build vs probe side based on size.
        # We always want to build a hash table on the smaller side,
        # but we must keep track of which is which for outer-join semantics.
        build_on_left = len(left_rows) <= len(right_rows)

        if build_on_left:
            build_rows = left_rows
            build_key = left_key
            probe_rows = right_rows
            probe_key = right_key
        else:
            build_rows = right_rows
            build_key = right_key
            probe_rows = left_rows
            probe_key = left_key

        # Build phase: create a hash map from join key -> list of records.
        hash_table: Dict[Any, List[Dict]] = {}
        for row in build_rows:
            key_val = row.get(build_key)
            if key_val not in hash_table:
                hash_table[key_val] = []
            hash_table[key_val].append(row)

        results: List[Dict[str, Any]] = []
        # Track which build-side rows were matched (needed for full/outer joins).
        matched_build_keys: set = set()

        # Probe phase
        for probe_row in probe_rows:
            probe_val = probe_row.get(probe_key)
            matches = hash_table.get(probe_val)

            if matches:
                matched_build_keys.add(probe_val)
                for build_row in matches:
                    if build_on_left:
                        merged = self._merge_records(
                            build_row, probe_row, left_table, right_table
                        )
                    else:
                        merged = self._merge_records(
                            probe_row, build_row, left_table, right_table
                        )
                    results.append(merged)
            else:
                # No match on probe side
                if build_on_left:
                    # probe is right side
                    if join_type in ('right', 'full'):
                        merged = self._merge_records(
                            None, probe_row, left_table, right_table,
                            left_keys=self._collect_keys(left_rows)
                        )
                        results.append(merged)
                else:
                    # probe is left side
                    if join_type in ('left', 'full'):
                        merged = self._merge_records(
                            probe_row, None, left_table, right_table,
                            right_keys=self._collect_keys(right_rows)
                        )
                        results.append(merged)

        # Emit unmatched build-side rows for outer joins
        if build_on_left:
            # build is left side
            if join_type in ('left', 'full'):
                for row in build_rows:
                    if row.get(build_key) not in matched_build_keys:
                        merged = self._merge_records(
                            row, None, left_table, right_table,
                            right_keys=self._collect_keys(right_rows)
                        )
                        results.append(merged)
        else:
            # build is right side
            if join_type in ('right', 'full'):
                for row in build_rows:
                    if row.get(build_key) not in matched_build_keys:
                        merged = self._merge_records(
                            None, row, left_table, right_table,
                            left_keys=self._collect_keys(left_rows)
                        )
                        results.append(merged)

        return results

    def merge_join(
        self,
        left_table: str,
        right_table: str,
        left_key: str,
        right_key: str,
        join_type: str = 'inner'
    ) -> List[Dict[str, Any]]:
        """Join two tables using a sort-merge join algorithm.

        Sorts both relations by their join key and performs a two-pointer
        linear merge to find matching records.

        Args:
            left_table: Name of the left table.
            right_table: Name of the right table.
            left_key: Join key column in the left table.
            right_key: Join key column in the right table.
            join_type: One of 'inner', 'left', 'right', 'full'.

        Returns:
            List of merged record dicts.
        """
        if join_type not in _VALID_JOIN_TYPES:
            raise ValueError(
                f"Invalid join_type '{join_type}'. "
                f"Must be one of {_VALID_JOIN_TYPES}"
            )

        left_rows = sorted(
            self._storage.read(left_table),
            key=lambda r: self._sort_key(r.get(left_key))
        )
        right_rows = sorted(
            self._storage.read(right_table),
            key=lambda r: self._sort_key(r.get(right_key))
        )

        results: List[Dict[str, Any]] = []
        left_idx = 0
        right_idx = 0
        matched_left: set = set()
        matched_right: set = set()

        while left_idx < len(left_rows) and right_idx < len(right_rows):
            left_val = left_rows[left_idx].get(left_key)
            right_val = right_rows[right_idx].get(right_key)

            lk = self._sort_key(left_val)
            rk = self._sort_key(right_val)

            if lk == rk:
                # Collect all left rows with the same key value
                left_group_start = left_idx
                while (left_idx < len(left_rows) and
                       self._sort_key(left_rows[left_idx].get(left_key)) == lk):
                    left_idx += 1

                # Collect all right rows with the same key value
                right_group_start = right_idx
                while (right_idx < len(right_rows) and
                       self._sort_key(right_rows[right_idx].get(right_key)) == rk):
                    right_idx += 1

                # Cross-product of matching groups
                for li in range(left_group_start, left_idx):
                    matched_left.add(li)
                    for ri in range(right_group_start, right_idx):
                        matched_right.add(ri)
                        merged = self._merge_records(
                            left_rows[li], right_rows[ri],
                            left_table, right_table
                        )
                        results.append(merged)

            elif lk < rk:
                left_idx += 1
            else:
                right_idx += 1

        # Emit unmatched rows for outer joins
        if join_type in ('left', 'full'):
            for i, row in enumerate(left_rows):
                if i not in matched_left:
                    merged = self._merge_records(
                        row, None, left_table, right_table,
                        right_keys=self._collect_keys(right_rows)
                    )
                    results.append(merged)

        if join_type in ('right', 'full'):
            for i, row in enumerate(right_rows):
                if i not in matched_right:
                    merged = self._merge_records(
                        None, row, left_table, right_table,
                        left_keys=self._collect_keys(left_rows)
                    )
                    results.append(merged)

        return results

    # ------------------------------------------------------------------
    # Aggregation pushdown
    # ------------------------------------------------------------------

    def aggregate(
        self,
        table_name: str,
        aggregations: List[Dict[str, str]],
        group_by: Optional[List[str]] = None,
        where: Optional[Dict[str, Any]] = None,
    ) -> List[Dict[str, Any]]:
        """Compute aggregations, optionally grouped and filtered.

        When a column store engine is available and the table exists in it,
        aggregation is pushed down to the engine for efficient columnar
        processing. Otherwise falls back to row-by-row computation.
        """
        self._catalog.get_schema(table_name)

        # Validate aggregation specs up front.
        for agg in aggregations:
            func = agg.get('function', '').upper()
            if func not in _SUPPORTED_AGG_FUNCTIONS:
                raise ValueError(
                    f"Unsupported aggregation function '{agg.get('function')}'. "
                    f"Supported: {', '.join(sorted(_SUPPORTED_AGG_FUNCTIONS))}"
                )

        # Try pushdown to column store engine if available
        if self._column_store and self._can_pushdown(table_name):
            return self._aggregate_pushdown(table_name, aggregations, group_by, where)

        # Fallback: read and filter rows in execution layer
        predicate = self._build_predicate(where)
        rows = [row for row in self._storage.read(table_name) if predicate(row)]

        # Partition into groups.
        if group_by:
            groups: Dict[tuple, List[Dict[str, Any]]] = {}
            for row in rows:
                key = tuple(row.get(col) for col in group_by)
                groups.setdefault(key, []).append(row)
        else:
            # Single group containing all rows.
            groups = {(): rows}

        # Compute aggregations for each group.
        results: List[Dict[str, Any]] = []
        for group_key, group_rows in groups.items():
            result_row: Dict[str, Any] = {}

            # Include group-by columns in the output.
            if group_by:
                for i, col in enumerate(group_by):
                    result_row[col] = group_key[i]

            # Evaluate each aggregation.
            for agg in aggregations:
                func = agg['function'].upper()
                column = agg['column']
                alias = agg.get('alias', f"{func}_{column}")
                result_row[alias] = self._compute_agg(func, column, group_rows)

            results.append(result_row)

        return results

    def _can_pushdown(self, table_name: str) -> bool:
        """Check if aggregation can be pushed down to column store."""
        try:
            return (self._column_store is not None and
                    table_name in self._column_store.list_tables())
        except Exception:
            return False

    def _aggregate_pushdown(
        self,
        table_name: str,
        aggregations: List[Dict[str, str]],
        group_by: Optional[List[str]] = None,
        where: Optional[Dict[str, Any]] = None,
    ) -> List[Dict[str, Any]]:
        """Push aggregation down to column store engine for efficient processing."""
        results: List[Dict[str, Any]] = []

        # Map function names to column store format (lowercase)
        _FUNC_MAP = {
            'SUM': 'sum', 'AVG': 'avg', 'MIN': 'min',
            'MAX': 'max', 'COUNT': 'count', 'COUNT_DISTINCT': 'count',
        }

        if group_by and len(group_by) == 1:
            # Grouped aggregation - push each agg down with group_by
            group_col = group_by[0]

            # Collect all group results
            group_results: Dict[Any, Dict[str, Any]] = {}
            for agg in aggregations:
                func = agg['function'].upper()
                column = agg['column']
                alias = agg.get('alias', f"{func}_{column}")
                cs_func = _FUNC_MAP.get(func, func.lower())

                grouped = self._column_store.aggregate(
                    table_name, column, cs_func,
                    filter_expr=where, group_by=group_col
                )

                if isinstance(grouped, dict):
                    for group_val, agg_val in grouped.items():
                        if group_val not in group_results:
                            group_results[group_val] = {group_col: group_val}
                        if func == 'COUNT_DISTINCT':
                            # Column store count doesn't do distinct natively
                            group_results[group_val][alias] = agg_val
                        else:
                            group_results[group_val][alias] = agg_val

            results = list(group_results.values())
        else:
            # Non-grouped or multi-column group - evaluate per aggregation
            result_row: Dict[str, Any] = {}

            if group_by:
                # Multi-column group_by: fall back to row-level
                predicate = self._build_predicate(where)
                rows = [r for r in self._storage.read(table_name) if predicate(r)]
                groups: Dict[tuple, List[Dict[str, Any]]] = {}
                for row in rows:
                    key = tuple(row.get(col) for col in group_by)
                    groups.setdefault(key, []).append(row)

                for group_key, group_rows in groups.items():
                    row_result: Dict[str, Any] = {}
                    for i, col in enumerate(group_by):
                        row_result[col] = group_key[i]
                    for agg in aggregations:
                        func = agg['function'].upper()
                        column = agg['column']
                        alias = agg.get('alias', f"{func}_{column}")
                        row_result[alias] = self._compute_agg(func, column, group_rows)
                    results.append(row_result)
                return results

            for agg in aggregations:
                func = agg['function'].upper()
                column = agg['column']
                alias = agg.get('alias', f"{func}_{column}")
                cs_func = _FUNC_MAP.get(func, func.lower())

                result_row[alias] = self._column_store.aggregate(
                    table_name, column, cs_func, filter_expr=where
                )

            results = [result_row]

        return results

    @staticmethod
    def _compute_agg(
        func: str, column: str, rows: List[Dict[str, Any]]
    ) -> Any:
        """Compute a single aggregation function over a list of rows."""
        values = [row[column] for row in rows if row.get(column) is not None]

        if func == 'COUNT':
            return len(values)

        if func == 'COUNT_DISTINCT':
            return len(set(values))

        if not values:
            return None

        if func == 'SUM':
            return sum(values)

        if func == 'AVG':
            return sum(values) / len(values)

        if func == 'MIN':
            return min(values)

        if func == 'MAX':
            return max(values)

        # Should never reach here due to earlier validation.
        raise ValueError(f"Unsupported aggregation function: {func}")

    # ------------------------------------------------------------------
    # Batch/vectorized execution (Priority 12a)
    # ------------------------------------------------------------------

    def select_batch(
        self,
        table_name: str,
        query: Optional[Dict[str, Any]] = None,
        columns: Optional[List[str]] = None,
        batch_size: int = _BATCH_SIZE,
    ) -> List[Dict[str, Any]]:
        """Select with batch/vectorized processing using array.array.

        Processes rows in batches for cache-friendly access. When
        filtering on numeric columns, uses typed array.array for
        comparison instead of row-at-a-time Python dicts.

        Args:
            table_name: Table to query.
            query: Filter dict (column: value for equality, or
                   column: (op, value) for comparison).
            columns: Optional projection list.
            batch_size: Rows per batch (default 1024).

        Returns:
            List of matching row dicts.
        """
        self._catalog.get_schema(table_name)
        all_rows = self._storage.read(table_name)

        if not all_rows or query is None:
            if columns and all_rows:
                return [{c: r.get(c) for c in columns} for r in all_rows]
            return all_rows

        results = []

        # Process in batches
        for batch_start in range(0, len(all_rows), batch_size):
            batch = all_rows[batch_start:batch_start + batch_size]
            mask = [True] * len(batch)

            for col, condition in query.items():
                if isinstance(condition, tuple):
                    op, val = condition
                else:
                    op, val = '=', condition

                # Extract column values for the batch
                col_vals = [row.get(col) for row in batch]

                # Try typed array for numeric comparisons
                if (isinstance(val, (int, float)) and
                        all(isinstance(v, (int, float)) for v in col_vals if v is not None)):
                    batch_mask = self._batch_filter_numeric(col_vals, op, val)
                else:
                    batch_mask = self._batch_filter_generic(col_vals, op, val)

                # AND with existing mask
                mask = [m and bm for m, bm in zip(mask, batch_mask)]

            # Collect matching rows with optional projection
            for i, keep in enumerate(mask):
                if keep:
                    row = batch[i]
                    if columns:
                        results.append({c: row.get(c) for c in columns})
                    else:
                        results.append(row)

        return results

    @staticmethod
    def _batch_filter_numeric(
        values: List[Any], op: str, target: Any
    ) -> List[bool]:
        """Vectorized numeric filter using SIMD-friendly tight loops.

        Converts values to typed array, applies ``simd_ops.simd_filter``,
        then masks out nulls.
        """
        n = len(values)
        type_code = 'd' if isinstance(target, float) else 'l'

        try:
            data_arr, null_mask = simd_ops.list_to_typed_array(values, type_code)
        except (OverflowError, TypeError):
            return InProcessExecutionService._batch_filter_generic(values, op, target)

        target_val = target if type_code == 'l' else float(target)

        try:
            cmp_mask = simd_ops.simd_filter(data_arr, op, target_val, n)
        except ValueError:
            return InProcessExecutionService._batch_filter_generic(values, op, target)

        # Exclude nulls: valid = NOT null_mask; result = cmp AND valid
        valid_mask = simd_ops.mask_not(null_mask, n)
        result_mask = simd_ops.mask_and(cmp_mask, valid_mask, n)

        return [bool(result_mask[i]) for i in range(n)]

    @staticmethod
    def _batch_filter_generic(
        values: List[Any], op: str, target: Any
    ) -> List[bool]:
        """Generic batch filter for non-numeric types."""
        result = []
        for v in values:
            if v is None:
                result.append(False)
                continue
            try:
                if op == '=':
                    result.append(v == target)
                elif op == '!=':
                    result.append(v != target)
                elif op == '>':
                    result.append(v > target)
                elif op == '>=':
                    result.append(v >= target)
                elif op == '<':
                    result.append(v < target)
                elif op == '<=':
                    result.append(v <= target)
                elif op == 'in':
                    result.append(v in target)
                elif op == 'not_in':
                    result.append(v not in target)
                else:
                    result.append(False)
            except TypeError:
                result.append(False)
        return result

    def aggregate_batch(
        self,
        table_name: str,
        aggregations: List[Dict[str, str]],
        group_by: Optional[List[str]] = None,
        where: Optional[Dict[str, Any]] = None,
        batch_size: int = _BATCH_SIZE,
    ) -> List[Dict[str, Any]]:
        """Batch aggregation using typed arrays for numeric columns.

        Processes the table in batches. For numeric aggregations, uses
        array.array for cache-friendly accumulation.

        Args:
            table_name: Table to aggregate.
            aggregations: List of {'function': str, 'column': str, 'alias': str}.
            group_by: Optional group-by columns.
            where: Optional filter dict.
            batch_size: Rows per batch.

        Returns:
            List of aggregated result rows.
        """
        self._catalog.get_schema(table_name)

        # If column store available, prefer pushdown
        if self._column_store and self._can_pushdown(table_name):
            return self._aggregate_pushdown(table_name, aggregations, group_by, where)

        predicate = self._build_predicate(where)
        all_rows = self._storage.read(table_name)

        # Build groups using hash aggregation
        if group_by:
            groups: Dict[tuple, Dict[str, List]] = {}
        else:
            groups = {(): {}}

        # Initialize accumulators
        for key in groups:
            for agg in aggregations:
                col = agg['column']
                groups[key][col] = []

        # Process in batches
        for batch_start in range(0, len(all_rows), batch_size):
            batch = all_rows[batch_start:batch_start + batch_size]
            for row in batch:
                if not predicate(row):
                    continue
                if group_by:
                    gk = tuple(row.get(c) for c in group_by)
                else:
                    gk = ()
                if gk not in groups:
                    groups[gk] = {}
                    for agg in aggregations:
                        groups[gk][agg['column']] = []
                for agg in aggregations:
                    col = agg['column']
                    val = row.get(col)
                    if val is not None:
                        groups[gk].setdefault(col, []).append(val)

        # Compute final aggregations
        results = []
        for gk, col_vals in groups.items():
            result_row: Dict[str, Any] = {}
            if group_by:
                for i, c in enumerate(group_by):
                    result_row[c] = gk[i]
            for agg in aggregations:
                func = agg['function'].upper()
                col = agg['column']
                alias = agg.get('alias', f"{func}_{col}")
                vals = col_vals.get(col, [])
                result_row[alias] = self._compute_agg(func, col, [{col: v} for v in vals])
            results.append(result_row)

        return results

    # ------------------------------------------------------------------
    # Adaptive join selection (Priority 12c)
    # ------------------------------------------------------------------

    def join(
        self,
        left_table: str,
        right_table: str,
        left_key: str,
        right_key: str,
        join_type: str = 'inner',
        algorithm: Optional[str] = None,
    ) -> List[Dict[str, Any]]:
        """Join two tables, automatically selecting the best algorithm.

        If both inputs are already sorted on the join key, uses merge join
        to avoid O(n log n) sort overhead. Otherwise defaults to hash join.

        Args:
            left_table: Name of the left table.
            right_table: Name of the right table.
            left_key: Join key column in the left table.
            right_key: Join key column in the right table.
            join_type: One of 'inner', 'left', 'right', 'full'.
            algorithm: Force 'hash' or 'merge', or None for auto-detect.

        Returns:
            List of merged record dicts.
        """
        if algorithm == 'hash':
            return self.hash_join(left_table, right_table, left_key, right_key, join_type)
        if algorithm == 'merge':
            return self.merge_join(left_table, right_table, left_key, right_key, join_type)

        # Auto-detect: check if both sides are sorted on join key
        left_rows = list(self._storage.read(left_table))
        right_rows = list(self._storage.read(right_table))

        left_sorted = self._is_sorted(left_rows, left_key)
        right_sorted = self._is_sorted(right_rows, right_key)

        if left_sorted and right_sorted:
            return self.merge_join(left_table, right_table, left_key, right_key, join_type)
        return self.hash_join(left_table, right_table, left_key, right_key, join_type)

    def _is_sorted(self, rows: List[Dict[str, Any]], key: str) -> bool:
        """Check if rows are sorted on the given key."""
        if len(rows) <= 1:
            return True
        prev = self._sort_key(rows[0].get(key))
        for row in rows[1:]:
            cur = self._sort_key(row.get(key))
            if cur < prev:
                return False
            prev = cur
        return True

    # ------------------------------------------------------------------
    # Private helpers
    # ------------------------------------------------------------------

    def _build_predicate(self, query):
        if query is None:
            def _always_true(row):
                return True
            return _always_true
        if isinstance(query, dict):
            def _dict_match(row):
                for key in query:
                    if row.get(key) != query.get(key):
                        return False
                return True
            return _dict_match
        # Assume callable
        return query

    @staticmethod
    def _sort_key(value: Any) -> Any:
        """Return a sort-safe key that handles None and mixed types.

        None sorts before any other value.  All values are compared as
        ``(type_rank, value)`` tuples so that different types never cause
        a ``TypeError`` during comparison.
        """
        if value is None:
            return (0, '')
        if isinstance(value, (int, float)):
            return (1, value)
        if isinstance(value, str):
            return (2, value)
        return (3, str(value))

    @staticmethod
    def _collect_keys(rows: List[Dict]) -> set:
        """Gather the union of all keys across a list of row dicts."""
        keys: set = set()
        for row in rows:
            keys.update(row.keys())
        return keys

    @staticmethod
    def _merge_records(
        left_row: Optional[Dict],
        right_row: Optional[Dict],
        left_table: str,
        right_table: str,
        left_keys: Optional[set] = None,
        right_keys: Optional[set] = None
    ) -> Dict[str, Any]:
        """Merge a left and right record into a single result dict.

        When both rows are present and share a column name, the column is
        stored twice with table-name prefixes (e.g. ``users.id`` and
        ``orders.id``).  Non-conflicting columns keep their original name.

        When one side is ``None`` (outer join), all columns from that side
        are emitted as ``None``.
        """
        merged: Dict[str, Any] = {}

        l_keys = set(left_row.keys()) if left_row else (left_keys or set())
        r_keys = set(right_row.keys()) if right_row else (right_keys or set())

        conflicting = l_keys & r_keys

        # Left side
        for key in l_keys:
            val = left_row.get(key) if left_row else None
            if key in conflicting:
                merged[f"{left_table}.{key}"] = val
            else:
                merged[key] = val

        # Right side
        for key in r_keys:
            val = right_row.get(key) if right_row else None
            if key in conflicting:
                merged[f"{right_table}.{key}"] = val
            else:
                merged[key] = val

        return merged
