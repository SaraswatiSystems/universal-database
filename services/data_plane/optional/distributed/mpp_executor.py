# MPP (Massively Parallel Processing) Distributed Query Execution
# Phase 23 — Priority 16a
#
# Splits a query into stages, executes each stage across multiple
# workers in parallel, and merges partial results.

import logging
import threading
import time
from concurrent.futures import ThreadPoolExecutor, Future
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Callable, Dict, List, Optional, Tuple

_log = logging.getLogger(__name__)

#: Deadline is re-checked every this many iterations inside long loops.
_TICK = 1024


class StageType(Enum):
    """Types of MPP query stages."""
    SCAN = "SCAN"
    FILTER = "FILTER"
    AGGREGATE = "AGGREGATE"
    JOIN = "JOIN"
    SORT = "SORT"
    GATHER = "GATHER"


@dataclass
class QueryStage:
    """A single stage in an MPP query execution plan."""
    stage_id: int
    stage_type: StageType
    table: Optional[str] = None
    properties: Dict[str, Any] = field(default_factory=dict)
    children: List['QueryStage'] = field(default_factory=list)
    parallelism: int = 1


@dataclass
class StageResult:
    """Result of executing a single query stage."""
    stage_id: int
    worker_id: str
    rows: List[Dict[str, Any]] = field(default_factory=list)
    row_count: int = 0
    elapsed_ms: float = 0.0
    error: Optional[str] = None
    exception: Optional[BaseException] = None

    @property
    def success(self) -> bool:
        return self.error is None


_WHERE_OPS = ('=', '>', '<', '>=', '<=', '!=', 'IS NULL', 'IS NOT NULL')


class MPPWorkerError(RuntimeError):
    """A worker failed; the original exception is chained as __cause__."""


class MPPWorkerValueError(MPPWorkerError, ValueError):
    """A worker raised ValueError; both RuntimeError and ValueError."""


class MPPPredicateError(MPPWorkerValueError):
    """A predicate could not be evaluated (e.g. comparing str with int).

    Message is clean (column, operator, types); no raw internals."""


#: Fixed error texts for worker failures (no worker id, partition, row
#: counts or raw exception text; details go to the server log only).
MSG_WORKER_FAILED = "MPP worker failed"
MSG_WORKER_VALUE = "MPP worker failed: invalid value"


class MPPLimitError(MPPPredicateError):
    """A DoS bound (``max_rows`` or ``deadline_s``) was exceeded (AR-3).

    The message is fixed (one of the ``MSG_*`` constants); it carries no
    row counts, table names or data."""

    MSG_ROWS = "MPP query exceeded max_rows"
    MSG_DEADLINE = "MPP query exceeded deadline"


#: Every key ``mpp_query`` understands; anything else is rejected.
_QUERY_KEYS = frozenset({'table', 'where', 'group_by', 'order_by', 'aggregates',
                         'columns', 'distinct', 'limit', 'offset', 'parallelism'})
_AGG_KEYS = frozenset({'function', 'func', 'column', 'alias', 'distinct'})
_WHERE_KEYS = frozenset({'column', 'operator', 'value'})


class _NaNKey:
    """Equality key for one NaN occurrence (AUD32-1).

    Identity equality: every NaN value is its own key, so NaN groups, DISTINCT
    rows and COUNT(DISTINCT) entries stay separate, matching execute_sql."""
    __slots__ = ()

    def __repr__(self) -> str:
        return 'NaN'


def _eq_key(v: Any) -> Any:
    """Canonical equality key shared by GROUP BY, DISTINCT and COUNT(DISTINCT).

    Rules (AUD32-1/2):
      * numbers compare by value: ``1``, ``True`` and ``1.0`` are one key,
        ``-0.0`` equals ``0`` (Python's numeric equality and hash);
      * every NaN occurrence is a distinct key (NaN != NaN, as in execute_sql);
      * lists, tuples, dicts and sets get a tagged recursive form, so equal
        unhashable values compare equal (``[1]`` == ``[True]``, ``[1]`` !=
        ``(1,)``, dict key order is ignored);
      * any other unhashable value raises ``ValueError`` (clear message).
    """
    if v is None or isinstance(v, (str, bytes, bool, int)):
        return v
    if isinstance(v, float):
        return _NaNKey() if v != v else v
    if isinstance(v, list):
        return ('\x00list', tuple(_eq_key(x) for x in v))
    if isinstance(v, tuple):
        return ('\x00tuple', tuple(_eq_key(x) for x in v))
    if isinstance(v, dict):
        return ('\x00dict', frozenset((_eq_key(k), _eq_key(x)) for k, x in v.items()))
    if isinstance(v, (set, frozenset)):
        return ('\x00set', frozenset(_eq_key(x) for x in v))
    try:
        hash(v)
    except TypeError:
        raise ValueError(
            f"MPP cannot compare values of type {type(v).__name__} for "
            f"equality (GROUP BY / DISTINCT)") from None
    return v


def _row_key(row: Dict[str, Any], cols: List[str]) -> tuple:
    """Equality key of a row restricted to ``cols``."""
    return tuple(_eq_key(row.get(c)) for c in cols)


def _is_nan(v: Any) -> bool:
    return isinstance(v, float) and v != v


def _minmax(func: str, vals: List[Any]) -> Any:
    """MIN/MAX of non-NULL values with NaN greater than every number (AUD32-3).

    Matches Postgres: MAX is NaN when any NaN is present, MIN ignores NaN
    unless every value is NaN. The answer does not depend on partition or
    row order. Incomparable types raise ``ValueError``."""
    if not vals:
        return None
    nums = [v for v in vals if not _is_nan(v)]
    if len(nums) != len(vals) and (func == 'MAX' or not nums):
        return next(v for v in vals if _is_nan(v))
    try:
        return min(nums) if func == 'MIN' else max(nums)
    except TypeError as e:
        types = sorted({type(v).__name__ for v in nums})
        raise ValueError(f"{func} has incomparable types {types}") from e


def _sum(func: str, vals: List[Any]) -> Any:
    try:
        return sum(vals)
    except TypeError:
        types = sorted({type(v).__name__ for v in vals})
        raise ValueError(f"{func} needs numeric values, got {types}") from None


def _as_list(v: Any) -> List[Any]:
    if v is None:
        return []
    return list(v) if isinstance(v, (list, tuple)) else [v]


class MPPQueryPlanner:
    """Plans MPP query execution by splitting into parallel stages.

    Converts a simple query description into a set of stages that can
    be executed across multiple workers.
    """

    def __init__(self, num_workers: int = 4):
        self._num_workers = num_workers

    def plan(self, query: Dict[str, Any]) -> QueryStage:
        """Create an MPP execution plan from a query description.

        Args:
            query: Dictionary with 'table', optional 'where', 'group_by',
                'order_by', 'aggregates'.

        Returns:
            Root QueryStage of the plan tree.
        """
        stage_counter = [0]

        def next_id() -> int:
            stage_counter[0] += 1
            return stage_counter[0]

        table = query.get('table', '')
        parallelism = min(self._num_workers, max(1, query.get('parallelism', self._num_workers)))

        # Leaf: parallel scan
        scan_stage = QueryStage(
            stage_id=next_id(),
            stage_type=StageType.SCAN,
            table=table,
            parallelism=parallelism,
            properties={'columns': query.get('columns', ['*'])},
        )

        current = scan_stage

        # Filter
        if 'where' in query:
            filter_stage = QueryStage(
                stage_id=next_id(),
                stage_type=StageType.FILTER,
                parallelism=parallelism,
                properties={'predicate': query['where']},
                children=[current],
            )
            current = filter_stage

        # Aggregate
        if 'aggregates' in query or 'group_by' in query:
            agg_stage = QueryStage(
                stage_id=next_id(),
                stage_type=StageType.AGGREGATE,
                parallelism=parallelism,
                properties={
                    'group_by': query.get('group_by', []),
                    'aggregates': query.get('aggregates', []),
                },
                children=[current],
            )
            current = agg_stage

        # Sort
        if 'order_by' in query:
            sort_stage = QueryStage(
                stage_id=next_id(),
                stage_type=StageType.SORT,
                parallelism=1,  # Final sort is single-threaded
                properties={'order_by': query['order_by']},
                children=[current],
            )
            current = sort_stage

        # Gather
        gather = QueryStage(
            stage_id=next_id(),
            stage_type=StageType.GATHER,
            parallelism=1,
            properties={'source_parallelism': parallelism},
            children=[current],
        )

        return gather


def _agg_alias(agg: Dict[str, Any]) -> str:
    """Return the output alias of an aggregate spec."""
    func = str(agg.get('function', agg.get('func', 'COUNT'))).upper()
    return agg.get('alias', f"{func}_{agg.get('column', '*')}")


def _agg_kind(agg: Dict[str, Any]) -> Tuple[str, bool]:
    """Return (function, distinct) for an aggregate spec.

    ``COUNT_DISTINCT`` is accepted as shorthand for COUNT with distinct=True.
    """
    func = str(agg.get('function', agg.get('func', 'COUNT'))).upper()
    distinct = bool(agg.get('distinct', False))
    if func == 'COUNT_DISTINCT':
        func, distinct = 'COUNT', True
    if func not in ('COUNT', 'SUM', 'AVG', 'MIN', 'MAX'):
        raise ValueError(f"Unsupported aggregate function: {func}")
    return func, distinct


class PartialAggregateMerger:
    """Merges partial aggregate results from multiple workers.

    Partial state shipped per worker and alias:
      - COUNT: int; SUM/AVG: (sum, non_null_count); MIN/MAX: value or None
      - any DISTINCT aggregate: set of non-null values (unioned on merge)

    Empty inputs follow SQL: COUNT -> 0, SUM/AVG/MIN/MAX -> None, and a
    scalar (no GROUP BY) aggregate always returns exactly one row.
    """

    @staticmethod
    def merge(partials: List[Dict[str, Any]],
              group_by: List[str],
              aggregates: List[Dict[str, str]]) -> List[Dict[str, Any]]:
        """Merge partial aggregation results.

        Args:
            partials: List of partial result rows from workers.
            group_by: Group-by columns.
            aggregates: List of {'function', 'column', 'alias', 'distinct'}.

        Returns:
            Merged aggregation results.
        """
        if not group_by:
            return [PartialAggregateMerger._merge_scalar(partials, aggregates)]

        # Canonical equality key (AUD32-1); the first partial row's values
        # are the group's output values.
        groups: Dict[tuple, List[Dict[str, Any]]] = {}
        for row in partials:
            groups.setdefault(_row_key(row, group_by), []).append(row)

        result = []
        for rows in groups.values():
            merged_row = {c: rows[0].get(c) for c in group_by}
            merged_row.update(PartialAggregateMerger._merge_scalar(rows, aggregates))
            result.append(merged_row)
        return result

    @staticmethod
    def _merge_scalar(partials: List[Dict[str, Any]],
                      aggregates: List[Dict[str, str]]) -> Dict[str, Any]:
        merged = {}
        for agg in aggregates:
            alias = _agg_alias(agg)
            func, distinct = _agg_kind(agg)
            values = [r[alias] for r in partials if alias in r]
            merged[alias] = PartialAggregateMerger._merge_agg_values(
                func, values, distinct)
        return merged

    @staticmethod
    def _merge_agg_values(func: str, values: list, distinct: bool = False) -> Any:
        func = func.upper()
        if func == 'COUNT_DISTINCT':
            func, distinct = 'COUNT', True
        if distinct:
            # partial state: {equality key: (scan position, value)}; the
            # earliest occurrence represents each key, whatever the partitioning
            union: Dict[Any, Tuple[int, Any]] = {}
            for v in values:
                for k, pv in (v.items() if isinstance(v, dict)
                              else ((_eq_key(x), (0, x)) for x in v)):
                    cur = union.get(k)
                    if cur is None or pv[0] < cur[0]:
                        union[k] = pv
            if func == 'COUNT':
                return len(union)
            if not union:
                return None
            vals = [pv[1] for pv in sorted(union.values(), key=lambda pv: pv[0])]
            if func == 'SUM':
                return _sum(func, vals)
            if func == 'AVG':
                return _sum(func, vals) / len(vals)
            return _minmax(func, vals)
        if func == 'COUNT':
            return sum(values)
        if func in ('SUM', 'AVG'):
            total = _sum(func, [v[0] for v in values])
            n = sum(v[1] for v in values)
            if n == 0:
                return None
            return total if func == 'SUM' else total / n
        return _minmax(func, [v for v in values if v is not None])


class MPPExecutor:
    """Executes MPP query plans across a thread pool.

    Partitions data across workers, executes stages in parallel,
    and gathers/merges results.

    Args:
        num_workers: Number of parallel worker threads.
        data_source: Callable(table_name) -> List[Dict] that reads data.
        max_rows: Optional cap (AR-3) on the source scan row count and on
            every intermediate result (filtered/partial rows per worker, total
            gathered rows, merged groups). ``None`` (default) is unbounded.
        deadline_s: Optional wall-clock budget in seconds (AR-3) for the whole
            query, checked after the source scan, inside workers and before
            the merge. ``None`` (default) is unbounded.

        clock: Monotonic clock used for the deadline (injectable for tests).

    Exceeding either raises :class:`MPPLimitError` with a fixed message.
    The source callable still materialises the table before ``max_rows`` can
    be checked; a bounded scan needs the data source itself to stop early.
    """

    def __init__(self, num_workers: int = 4,
                 data_source: Optional[Callable[[str], List[Dict[str, Any]]]] = None,
                 schema_source: Optional[Callable[[str], Optional[List[str]]]] = None,
                 max_rows: Optional[int] = None,
                 deadline_s: Optional[float] = None,
                 clock: Callable[[], float] = time.monotonic):
        self._clock = clock
        self._max_rows = self._check_max_rows(max_rows)
        self._deadline_s = self._check_deadline(deadline_s)
        self._num_workers = num_workers
        self._data_source = data_source
        if schema_source is None:
            # Engine-bound data source: use the facade's visible-columns call
            # (same answer as SELECT; hidden == missing).
            eng = getattr(data_source, '__self__', None)
            fn = getattr(eng, 'security_visible_columns_for', None)
            if callable(fn):
                schema_source = fn
        self._schema_source = schema_source
        self._planner = MPPQueryPlanner(num_workers)
        self._merger = PartialAggregateMerger()
        self._stats: Dict[str, Any] = {
            'queries_executed': 0,
            'total_stages': 0,
            'total_workers_used': 0,
        }
        self._lock = threading.Lock()

    @staticmethod
    def _check_max_rows(v: Optional[int]) -> Optional[int]:
        if v is not None and (isinstance(v, bool) or not isinstance(v, int) or v < 0):
            raise ValueError("max_rows must be a non-negative int or None")
        return v

    @staticmethod
    def _check_deadline(v: Optional[float]) -> Optional[float]:
        if v is not None and (isinstance(v, bool) or not isinstance(v, (int, float))
                              or not v > 0 or v != v or v == float('inf')):
            raise ValueError("deadline_s must be a positive finite number or None")
        return v

    def _check_bounds(self, n: int, max_rows: Optional[int],
                      deadline: Optional[float]) -> None:
        if max_rows is not None and n > max_rows:
            raise MPPLimitError(MPPLimitError.MSG_ROWS)
        if deadline is not None and self._clock() > deadline:
            raise MPPLimitError(MPPLimitError.MSG_DEADLINE)

    def _tick(self, i: int, deadline: Optional[float]) -> None:
        """Deadline check every ``_TICK`` iterations of a long loop."""
        if deadline is not None and not (i % _TICK) and self._clock() > deadline:
            raise MPPLimitError(MPPLimitError.MSG_DEADLINE)

    def execute(self, query: Dict[str, Any], max_rows: Optional[int] = None,
                deadline_s: Optional[float] = None) -> Dict[str, Any]:
        """Execute a query using MPP.

        Args:
            query: Query description dict.
            max_rows: Per-call override of the constructor ``max_rows``
                (``None`` = use the constructor value).
            deadline_s: Per-call override of the constructor ``deadline_s``.

        Returns:
            Dict with 'rows', 'row_count', 'stages_executed',
            'elapsed_ms', 'workers_used'.

        Raises:
            MPPWorkerError (RuntimeError): if any worker fails (first failure,
                with partition; original exception chained as __cause__). A
                worker ValueError surfaces as MPPWorkerValueError (also ValueError).
            ValueError: unknown WHERE operator / aggregate (validated before
                execution, even on empty tables), order_by or DISTINCT MIN/MAX
                over mixed non-NULL types.
            MPPLimitError: ``max_rows`` / ``deadline_s`` exceeded (fixed message).

        Rows come back in scan order; ORDER BY ties keep scan order and
        groups follow first appearance, matching execute_sql (AR-4).
        With 'order_by', NULLs sort last ascending and first descending.
        """
        start = self._clock()
        max_rows = (self._check_max_rows(max_rows) if max_rows is not None
                    else self._max_rows)
        budget = (self._check_deadline(deadline_s) if deadline_s is not None
                  else self._deadline_s)
        deadline = start + budget if budget is not None else None
        self._validate(query)
        plan = self._planner.plan(query)
        self._validate_columns(query)

        # Get source data
        table = query.get('table', '')
        if self._data_source and table:
            all_data = self._data_source(table)
        else:
            all_data = []
        self._check_bounds(len(all_data), max_rows, deadline)

        # Partition data across workers
        partitions = self._partition_data(all_data, self._num_workers)

        # Execute scan + filter in parallel
        results = []
        with ThreadPoolExecutor(max_workers=self._num_workers) as pool:
            futures: List[Future] = []
            for i, partition in enumerate(partitions):
                worker_id = f"worker_{i}"
                futures.append(pool.submit(
                    self._execute_partition, worker_id, partition, query,
                    max_rows, deadline
                ))

            for future in futures:
                results.append(future.result())

        for i, r in enumerate(results):
            if r.error is not None:
                if isinstance(r.exception, MPPLimitError):
                    raise MPPLimitError(str(r.exception)) from None
                # Internals (worker, partition, size, raw text) are logged
                # server-side only; the raised text is fixed.
                _log.warning("MPP worker %s failed on partition %d (%d rows): %s",
                             r.worker_id, i, len(partitions[i]), type(r.exception).__name__)
                if isinstance(r.exception, MPPPredicateError):
                    # message is built by _matches from column/operator/type
                    # names only (AR-5), never raw exception text
                    raise MPPPredicateError(str(r.exception)) from None
                if isinstance(r.exception, ValueError):
                    raise MPPWorkerValueError(MSG_WORKER_VALUE) from r.exception
                raise MPPWorkerError(MSG_WORKER_FAILED) from r.exception

        # Merge results. Workers return (scan position, row) pairs; restoring
        # scan order here makes ORDER BY ties (stable sort) and group order
        # (first appearance) identical to execute_sql (AR-4).
        pairs: List[Tuple[int, Dict[str, Any]]] = []
        for r in results:
            pairs.extend(r.rows)
        self._check_bounds(len(pairs), max_rows, deadline)
        pairs.sort(key=lambda pr: pr[0])
        all_rows: List[Dict[str, Any]] = [row for _, row in pairs]

        if 'aggregates' in query or 'group_by' in query:
            gb = _as_list(query.get('group_by'))
            # pairs are in scan order, so the merger's first-appearance group
            # order is the scan order (NaN keys never collide, so no lookup)
            all_rows = self._merger.merge(all_rows, gb, query.get('aggregates', []))
            self._check_bounds(len(all_rows), max_rows, deadline)

        # Apply final sort (before projection: ORDER BY may name any column)
        if query.get('order_by'):
            from services.data_plane.optional.query.sql_parser import normalize_order_by
            # Stable multi-key sort: apply keys last-to-first.
            for item in reversed(normalize_order_by(query['order_by'])):
                self._check_bounds(0, None, deadline)
                all_rows = self._sort_rows(all_rows, item['expr'], item['desc'],
                                           item.get('nulls_first'))
        self._check_bounds(0, None, deadline)

        # Projection, DISTINCT (keeps first occurrence, so order holds), then
        # OFFSET / LIMIT -- the SQL evaluation order.
        all_rows = self._project(all_rows, query, deadline)
        if query.get('distinct'):
            seen = set()
            uniq = []
            for i, r in enumerate(all_rows):
                self._tick(i, deadline)
                k = tuple(sorted(((c, _eq_key(v)) for c, v in r.items()),
                                 key=lambda cv: cv[0]))
                if k not in seen:
                    seen.add(k)
                    uniq.append(r)
            all_rows = uniq
        self._check_bounds(0, None, deadline)
        off = query.get('offset') or 0
        if off:
            all_rows = all_rows[off:]
        if query.get('limit') is not None:
            all_rows = all_rows[:query['limit']]

        elapsed = (self._clock() - start) * 1000

        with self._lock:
            self._stats['queries_executed'] += 1
            self._stats['total_workers_used'] += len(partitions)

        return {
            'rows': all_rows,
            'row_count': len(all_rows),
            'stages_executed': self._count_stages(plan),
            'elapsed_ms': round(elapsed, 2),
            'workers_used': len(partitions),
        }

    def get_stats(self) -> Dict[str, Any]:
        """Return executor statistics."""
        with self._lock:
            return dict(self._stats)

    # -- private -----------------------------------------------------------

    @staticmethod
    def _output_columns(query: Dict[str, Any]) -> Optional[List[str]]:
        """Requested projection, or None for all columns."""
        cols = query.get('columns')
        if cols is None or list(cols) == ['*']:
            return None
        return list(cols)

    def _project(self, rows: List[Dict[str, Any]],
                 query: Dict[str, Any],
                 deadline: Optional[float] = None) -> List[Dict[str, Any]]:
        cols = self._output_columns(query)
        if cols is None:
            return rows
        if 'aggregates' in query or 'group_by' in query:
            cols = cols + [_agg_alias(a) for a in query.get('aggregates') or []]
        out = []
        for i, r in enumerate(rows):
            self._tick(i, deadline)
            out.append({c: r.get(c) for c in cols})
        return out

    def _referenced_columns(self, query: Dict[str, Any]) -> List[str]:
        refs: List[str] = []
        where = query.get('where')
        if isinstance(where, dict) and where:
            refs.append(where.get('column', ''))
        refs.extend(_as_list(query.get('group_by')))
        for agg in query.get('aggregates') or []:
            if agg.get('column', '*') != '*':
                refs.append(agg['column'])
        refs.extend(self._output_columns(query) or [])
        return refs

    def _validate_columns(self, query: Dict[str, Any]) -> None:
        """Every referenced column must exist and be visible to the viewer.

        Lax tables (no declared schema) skip the check, as SQL does.
        Hidden columns give the same error as unknown ones.
        """
        from services.data_plane.optional.query.sql_parser import normalize_order_by
        table = query.get('table')
        visible: Optional[List[str]] = None
        if self._schema_source is not None and table:
            try:
                visible = self._schema_source(table)
            except KeyError:
                visible = None
            # None (missing / unreadable): the data source decides (KeyError,
            # or default-deny with no rows), so table visibility stays there.
        known = set(visible) if visible else None
        grouped = 'aggregates' in query or 'group_by' in query
        out_cols = self._output_columns(query)
        group_by = _as_list(query.get('group_by'))
        if known is not None:
            for c in self._referenced_columns(query):
                if c not in known:
                    raise ValueError(f"Unknown column: {c!r} in table {table!r}")
        if grouped and out_cols is not None:
            for c in out_cols:
                if c not in group_by:
                    raise ValueError(
                        f"column {c!r} must appear in group_by or be aggregated")
        aliases = {_agg_alias(a) for a in query.get('aggregates') or []}
        for item in normalize_order_by(query.get('order_by')):
            c = item['expr']
            if not isinstance(c, str) or not c:
                raise ValueError(f"order_by must name a column, got {c!r}")
            if grouped:
                if c not in group_by and c not in aliases:
                    raise ValueError(
                        f"order_by column {c!r} must be a group_by column or aggregate alias")
            elif known is not None and c not in known:
                raise ValueError(f"Unknown column: {c!r} in table {table!r}")
            if query.get('distinct') and not grouped and out_cols is not None \
                    and c not in out_cols:
                raise ValueError(
                    f"with distinct, order_by column {c!r} must be in columns")

    @staticmethod
    def _validate(query: Dict[str, Any]) -> None:
        """Reject unknown keys / WHERE operators / aggregates before any rows run."""
        unknown = sorted(set(query) - _QUERY_KEYS, key=str)
        if unknown:
            raise ValueError(f"Unknown mpp_query key(s): {unknown}; "
                             f"allowed: {sorted(_QUERY_KEYS)}")
        for k in ('limit', 'offset'):
            v = query.get(k)
            if v is not None and (isinstance(v, bool) or not isinstance(v, int) or v < 0):
                raise ValueError(f"{k} must be a non-negative int")
        if 'distinct' in query and not isinstance(query['distinct'], bool):
            raise ValueError("distinct must be a bool")
        cols = query.get('columns')
        if cols is not None and (not isinstance(cols, (list, tuple)) or not cols
                                 or not all(isinstance(c, str) and c for c in cols)
                                 or ('*' in cols and len(cols) > 1)):
            raise ValueError("columns must be a non-empty list of column names")
        gb = query.get('group_by')
        if gb is not None and not all(isinstance(c, str) and c for c in _as_list(gb)):
            raise ValueError("group_by must be a column name or list of names")
        aggs = query.get('aggregates')
        if aggs is not None and (not isinstance(aggs, (list, tuple))
                                 or not all(isinstance(a, dict) for a in aggs)):
            raise ValueError("aggregates must be a list of dicts")
        for agg in aggs or []:
            bad = sorted(set(agg) - _AGG_KEYS, key=str)
            if bad:
                raise ValueError(f"Unknown aggregate key(s): {bad}")
        where = query.get('where')
        if where is not None and not isinstance(where, dict):
            raise ValueError("where must be a dict {'column','operator','value'}")
        if where:
            bad = sorted(set(where) - _WHERE_KEYS, key=str)
            if bad:
                raise ValueError(f"Unknown where key(s): {bad}")
            if not isinstance(where.get('column'), str) or not where.get('column'):
                raise ValueError("where needs a 'column'")
        if where and isinstance(where, dict):
            op = where.get('operator', '=')
            if op not in _WHERE_OPS:
                raise ValueError(f"Unsupported WHERE operator: {op!r}")
        for agg in query.get('aggregates', []) or []:
            func, distinct = _agg_kind(agg)
            if distinct and agg.get('column', '*') == '*':
                raise ValueError(f"{func}(DISTINCT *) is not supported")

    @staticmethod
    def _sort_rows(rows: List[Dict[str, Any]], col: str, reverse: bool,
                   nulls_first: Optional[bool] = None) -> List[Dict[str, Any]]:
        """Sort rows by col with SQL NULL ordering.

        NULLs (missing or None) sort last ascending and first descending,
        unless ``nulls_first`` (NULLS FIRST / LAST) says otherwise.
        Mixed non-comparable types fall back to a deterministic key:
        numbers, then strings, then other types grouped by type name.
        """
        nulls = [r for r in rows if r.get(col) is None]
        rest = [r for r in rows if r.get(col) is not None]
        try:
            # NaN sorts after every number (Postgres), whatever the row order
            rest.sort(key=lambda r: (1, 0) if _is_nan(r[col]) else (0, r[col]),
                      reverse=reverse)
        except TypeError:
            rest.sort(key=lambda r: MPPExecutor._fallback_key(r[col]),
                      reverse=reverse)
        if nulls_first is None:
            nulls_first = reverse
        return nulls + rest if nulls_first else rest + nulls

    @staticmethod
    def _fallback_key(v: Any) -> Tuple[int, str, Any]:
        """Total-order key across mixed types (numbers < strings < others)."""
        if isinstance(v, (int, float)):
            return (0, '~', 0) if _is_nan(v) else (0, '', v)
        if isinstance(v, str):
            return (1, '', v)
        return (2, type(v).__name__, repr(v))

    def _partition_data(self, data: List[Dict[str, Any]],
                        n: int) -> List[List[Dict[str, Any]]]:
        """Split data into n partitions of (scan position, row) pairs."""
        if n <= 0:
            return [list(enumerate(data))]
        partitions: List[List[Dict[str, Any]]] = [[] for _ in range(n)]
        for i, row in enumerate(data):
            partitions[i % n].append((i, row))
        return partitions

    def _execute_partition(self, worker_id: str,
                           data: List[Dict[str, Any]],
                           query: Dict[str, Any],
                           max_rows: Optional[int] = None,
                           deadline: Optional[float] = None) -> StageResult:
        """Execute query on a single data partition."""
        start = time.monotonic()
        try:
            pairs = data  # (scan position, row)
            self._check_bounds(0, None, deadline)

            # Filter (deadline checked every 1024 rows)
            where = query.get('where')
            if where and isinstance(where, dict):
                kept = []
                for i, pr in enumerate(pairs):
                    self._tick(i, deadline)
                    if self._matches(pr[1], where):
                        kept.append(pr)
                pairs = kept
            self._check_bounds(len(pairs), max_rows, deadline)

            # Partial aggregate; each group carries its first scan position
            if 'aggregates' in query or 'group_by' in query:
                pairs = self._partial_aggregate(pairs, query, deadline)
                self._check_bounds(len(pairs), max_rows, deadline)
            rows = pairs

            elapsed = (time.monotonic() - start) * 1000
            return StageResult(
                stage_id=0, worker_id=worker_id,
                rows=rows, row_count=len(rows),
                elapsed_ms=round(elapsed, 2),
            )
        except Exception as e:
            return StageResult(
                stage_id=0, worker_id=worker_id,
                error=str(e), exception=e,
                elapsed_ms=round((time.monotonic() - start) * 1000, 2),
            )

    def _matches(self, row: Dict[str, Any], where: Dict[str, Any]) -> bool:
        """Simple predicate evaluation."""
        col = where.get('column', '')
        op = where.get('operator', '=')
        val = where.get('value')
        row_val = row.get(col)

        if op not in _WHERE_OPS:
            raise ValueError(f"Unsupported WHERE operator: {op!r}")
        if op == 'IS NULL':
            return row_val is None
        if op == 'IS NOT NULL':
            return row_val is not None
        # SQL 3VL: any comparison with NULL on either side is unknown -> no match
        if row_val is None or val is None:
            return False
        if op == '=':
            return row_val == val
        if op == '!=':
            return row_val != val
        try:
            if op == '>':
                return row_val > val
            elif op == '<':
                return row_val < val
            elif op == '>=':
                return row_val >= val
            elif op == '<=':
                return row_val <= val
        except TypeError:
            raise MPPPredicateError(
                f"cannot compare column {col!r} ({type(row_val).__name__}) "
                f"{op} {type(val).__name__} value") from None
        raise ValueError(f"Unsupported WHERE operator: {op!r}")

    def _partial_aggregate(self, pairs: List[Tuple[int, Dict[str, Any]]],
                           query: Dict[str, Any],
                           deadline: Optional[float] = None
                           ) -> List[Tuple[int, Dict[str, Any]]]:
        """Partial aggregates for a partition of (scan position, row) pairs.

        Returns (first scan position of the group, partial row) pairs. Groups
        use the canonical equality key ``_eq_key`` (AUD32-1/2)."""
        group_by = _as_list(query.get('group_by'))
        aggregates = query.get('aggregates', [])

        groups: Dict[tuple, Tuple[int, List[Tuple[int, Dict[str, Any]]]]] = {}
        for i, (pos, row) in enumerate(pairs):
            self._tick(i, deadline)
            key = _row_key(row, group_by) if group_by else ()
            g = groups.get(key)
            if g is None:
                groups[key] = (pos, [(pos, row)])
            else:
                g[1].append((pos, row))

        result = []
        for gi, (first, members) in enumerate(groups.values()):
            self._tick(gi, deadline)
            merged = {c: members[0][1].get(c) for c in group_by}
            for agg in aggregates:
                func, distinct = _agg_kind(agg)
                col = agg.get('column', '*')
                alias = _agg_alias(agg)
                vals = [(p, r.get(col)) for p, r in members if r.get(col) is not None]

                if distinct:
                    if col == '*':
                        raise ValueError(f"{func}(DISTINCT *) is not supported")
                    seen: Dict[Any, Tuple[int, Any]] = {}
                    for p, v in vals:
                        seen.setdefault(_eq_key(v), (p, v))
                    merged[alias] = seen
                elif func == 'COUNT':
                    merged[alias] = len(members) if col == '*' else len(vals)
                elif func in ('SUM', 'AVG'):
                    merged[alias] = (_sum(func, [v for _, v in vals]), len(vals))
                else:
                    merged[alias] = _minmax(func, [v for _, v in vals])

            result.append((first, merged))
        return result

    def _count_stages(self, stage: QueryStage) -> int:
        """Count total stages in a plan tree."""
        count = 1
        for child in stage.children:
            count += self._count_stages(child)
        return count
