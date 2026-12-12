# SQL Query Service Implementation
# Phase 8: Extended with GROUP BY, aggregates, JOINs, subqueries, CTEs, window functions

import copy
import datetime as _dt
import operator as _operator
import functools
import re
import math
import time as _time
from contextvars import ContextVar
from typing import Any, Callable, Dict, List, Optional
from services.data_plane.core.data_model.local import (
    _as_type as _dm_as_type, _check_type as _dm_check_type,
    _convert_value as _dm_convert_value)
from services.data_plane.optional.query.interface import QueryService
from services.data_plane.optional.query.sql_parser import SQLParser
from services.data_plane.optional.query.aggregates import (
    AggregateFunction, AggregateExecutor, GroupByExecutor
)
from services.data_plane.optional.query.cte_executor import CTEExecutor
from services.data_plane.optional.query.window_executor import (
    WindowFunction, WindowSpec, WindowFunctionExecutor
)
from services.data_plane.optional.query import sql_expr as _x
from services.data_plane.optional.query import fn_limits as _fl


# ---------------------------------------------------------------------------
# SQL-TIMEOUT-a: cooperative per-statement deadline.
#
# ``SQLQueryService.execute(..., timeout_s=)`` stores a ``time.monotonic()``
# deadline in a ContextVar (per thread / per task; nested executes inherit it).
# Long data loops tick every 1024 iterations and raise SQLTimeoutError once it
# has passed. No thread is killed. Writes never time out mid-apply: DML checks
# the deadline once right before applying and then runs the apply with the
# deadline suspended, so a timed-out statement applies nothing and trigger SQL
# fired by a write always completes.
# Declared gap (SQL-TIMEOUT-b): WHERE matching inside the facade UPDATE/DELETE
# fast path (incl. WHERE subqueries) and the O(n*m) upsert loop run under the
# suspended deadline and are not interruptible yet.
# ---------------------------------------------------------------------------
_DEADLINE: "ContextVar[Optional[float]]" = ContextVar("sql_deadline", default=None)
# AUD30-UNSET-F3d-F1: set by PL/SQL SELECT INTO; the SELECT then refuses any
# column masked for the bound principal (the value would land in a variable and
# could be written back as real data).
_SELECT_INTO_SOURCE: "ContextVar[bool]" = ContextVar("sql_select_into_source", default=False)
_mono = _time.monotonic
_TIMEOUT_MSG = "SQL statement exceeded its timeout"
MAX_TIMEOUT_S = 3600.0



_DK_TAG = object()  # private sentinel: user values cannot forge it


def _distinct_key(value: Any) -> Any:
    """Return a hashable canonical form of a column value for DISTINCT.

    Hashable values are returned unchanged (so 1, 1.0 and True still
    dedupe). Unhashable containers become sentinel-tagged tuples, recursively:
    list -> (TAG, 'L', ...), tuple -> (TAG, 'T', ...), dict ->
    (TAG, 'D', sorted items), set -> (TAG, 'S', frozenset). Equal values map
    to equal keys, and values of different container types stay distinct.
    """
    try:
        hash(value)
        return value
    except TypeError:
        pass
    return _canon(value)


def _canon(value: Any) -> Any:
    """Recursively tag containers (see ``_distinct_key``)."""
    if isinstance(value, dict):
        return (_DK_TAG, 'D', tuple(sorted(
            ((k, _canon(v)) for k, v in value.items()),
            key=lambda kv: repr(kv[0]))))
    if isinstance(value, list):
        return (_DK_TAG, 'L') + tuple(_canon(v) for v in value)
    if isinstance(value, tuple):
        return (_DK_TAG, 'T') + tuple(_canon(v) for v in value)
    if isinstance(value, (set, frozenset)):
        return (_DK_TAG, 'S', frozenset(_canon(v) for v in value))
    return value

class SQLTimeoutError(TimeoutError):
    """A SQL statement ran past its ``timeout_s`` deadline (nothing written)."""


def _timeout_error() -> SQLTimeoutError:
    return SQLTimeoutError(_TIMEOUT_MSG)


def _check_deadline() -> None:
    """Raise SQLTimeoutError when the current statement's deadline passed."""
    dl = _DEADLINE.get()
    if dl is not None and _mono() > dl:
        raise _timeout_error()


def _tick_gen(it: Any) -> Any:
    # The ContextVar is re-read at each tick so a suspended deadline (write
    # apply) is honoured even by loops/closures created before suspension.
    for i, x in enumerate(it):
        if not (i & 1023):
            _check_deadline()
        yield x


def _tick(it: Any) -> Any:
    """``it`` unchanged when no deadline is active (zero cost), else a
    generator that checks the deadline every 1024 items."""
    dl = _DEADLINE.get()
    return it if dl is None else _tick_gen(it)


def _tick_fn(fn: Any) -> Any:
    """Wrap a per-row callable (predicate, evaluator) with a deadline tick
    every 1024 calls; returned unchanged when no deadline is active."""
    dl = _DEADLINE.get()
    if dl is None or fn is None:
        return fn
    n = [0]

    def ticked(*a: Any, **k: Any) -> Any:
        n[0] += 1
        if not (n[0] & 1023):
            _check_deadline()
        return fn(*a, **k)
    return ticked


def _row_tick_fn(fn: Any) -> Any:
    """SQL-TIMEOUT-APPLY: wrap a DML per-row callable (predicate) with a
    deadline check on every call, i.e. at a row boundary, before that row is
    written. Unchanged when no deadline is active. A timeout raised here
    undoes the statement through the facade's statement undo. ``None``
    (every row) becomes a ticking match-all while a deadline is active."""
    if _DEADLINE.get() is None:
        return fn

    def ticked(*a: Any, **k: Any) -> Any:
        _check_deadline()
        return True if fn is None else fn(*a, **k)
    return ticked


class _suspend_deadline:
    """Context manager: no deadline (undo / rollback / journal writes only)."""

    def __enter__(self) -> None:
        self._tok = _DEADLINE.set(None)

    def __exit__(self, *exc: Any) -> None:
        _DEADLINE.reset(self._tok)


def _validate_timeout(timeout_s: Any) -> Optional[float]:
    """None/0 = no timeout; bool, NaN, negative and non-numbers refused;
    clamped at MAX_TIMEOUT_S."""
    if timeout_s is None:
        return None
    if isinstance(timeout_s, bool) or not isinstance(timeout_s, (int, float)):
        raise ValueError("timeout_s must be a number of seconds or None")
    t = float(timeout_s)
    if t != t or t < 0:
        raise ValueError("timeout_s must be a non-negative number")
    if t == 0:
        return None
    return min(t, MAX_TIMEOUT_S)


def _depth_guarded(fn: Callable[..., Any]) -> Callable[..., Any]:
    """SQL-FN-DOS: public SQL entry points (execute/parse/validate) map a
    RecursionError from any recursive parser/compiler/evaluator walk to
    ``ValueError("expression too deeply nested")``."""
    @functools.wraps(fn)
    def wrapper(*args: Any, **kwargs: Any) -> Any:
        try:
            return fn(*args, **kwargs)
        except RecursionError:
            raise ValueError("expression too deeply nested") from None
    return wrapper


def _upsert_mul_guard(a: Any, b: Any) -> None:
    """SQL-FN-DOS: refuse an oversized ``*`` result before computing it."""
    ints = [x for x in (a, b) if isinstance(x, int) and not isinstance(x, bool)]
    if len(ints) == 2 and a.bit_length() + b.bit_length() > _fl.MAX_INT_BITS:
        raise ValueError("integer result too large")
    for seq, n in ((a, b), (b, a)):
        if isinstance(seq, (str, bytes, list, tuple)) and isinstance(n, int) \
                and len(seq) * max(n, 0) > _fl.MAX_RESULT_CHARS:
            raise ValueError("result string too long")


class _LitStr(str):
    """A string literal or bound str parameter: untyped text, so the compare
    hook may coerce it to the other side's type (date, datetime, number).
    Plain ``str`` values (column data) are never coerced."""


class _JoinHelpers:
    """Static helpers for the join executor."""

    @staticmethod
    def split(node: Any) -> List[Any]:
        """Flatten a tree of top-level ANDs into its conjuncts."""
        out: List[Any] = []
        stack = [node]
        while stack:
            cur = stack.pop()
            if isinstance(cur, _x.BinOp) and cur.op.upper() == 'AND':
                stack.append(cur.right)
                stack.append(cur.left)
            else:
                out.append(cur)
        return out


class _FnProxy:
    """Function registry for sql_expr: every call goes to ``_call_function``
    (UDFs first, then built-ins), like the legacy expression path."""

    def __init__(self, svc: "SQLQueryService") -> None:
        self._svc = svc

    def get(self, name: str):
        return lambda *args: self._svc._call_function(name, list(args))



# NETC-6-F1: set while ``result_columns`` evaluates a phantom row; function
# dispatch then refuses anything that is not a built-in function.
_PHANTOM: ContextVar = ContextVar('sql_phantom', default=False)
_BUILTIN_FN_MODULE = 'services.data_plane.optional.query.functions'


class _PhantomRefused(Exception):
    """A phantom (column-name) evaluation reached user code; names unknown."""


# SQL-DOC-HIDDEN-KEY: per-statement lax-table memo and WITH names
# ({'memo': {...}, 'with': set()}); None outside a statement (no caching).
_STMT_LAX: ContextVar = ContextVar('_sql_stmt_lax', default=None)


class _JoinFrame(tuple):
    """``(alias, table, labels, columns)`` of a joined FROM plus
    ``open_labels``: the lax relations whose absent keys read as NULL."""

    def __new__(cls, t: tuple, open_labels: frozenset) -> "_JoinFrame":
        obj = super().__new__(cls, t)
        obj.open_labels = open_labels
        return obj

class SQLQueryService(QueryService):
    """SQL query service that executes SQL statements.

    Phase 8 additions:
    - GROUP BY with aggregate functions
    - HAVING clause filtering
    - JOIN operations (INNER, LEFT, RIGHT, FULL, CROSS)
    """

    def __init__(self, storage_service, catalog_service, execution_service):
        self._storage = storage_service
        self._catalog = catalog_service
        self._execution = execution_service
        self._parser = SQLParser()
        self._group_by_executor = GroupByExecutor()
        self._cte_executor = CTEExecutor(self._execute_select)
        self._cte_cache: Dict[str, List[Dict[str, Any]]] = {}
        self._window_executor = WindowFunctionExecutor()

    _PARAM_SENTINEL = '\x00param{}\x00'

    @staticmethod
    def _reject_internal_tables(plan: Any) -> None:
        """Raise KeyError if any table referenced by ``plan`` is engine-internal.

        Internal tables (e.g. ``__fts_docs``) are unknown to user SQL, matching
        ``DatabaseEngine.select``.  Row literals (``data``/``values``) are skipped.
        """
        from engine.database_engine import is_internal_table
        stack = [plan]
        while stack:
            node = stack.pop()
            if isinstance(node, dict):
                t = node.get('table')
                if is_internal_table(t):
                    raise KeyError(f"Unknown table: {t}")
                stack.extend(v for k, v in node.items() if k not in ('data', 'values'))
            elif isinstance(node, list):
                stack.extend(node)

    _VACUUM_RE = re.compile(r'VACUUM(?:\s+(?:FULL\s+)?("(?:[^"]|"")+"|\w+))?\s*$',
                            re.IGNORECASE)

    @classmethod
    def is_vacuum(cls, query: str) -> bool:
        """True if ``query`` is a ``VACUUM [table]`` statement."""
        return re.match(r'\s*VACUUM\b', query, re.IGNORECASE) is not None

    def execute_vacuum(self, query: str, vacuum: Callable[[str], Dict[str, Any]],
                       list_tables: Callable[[], List[str]],
                       txn_id: Optional[str] = None) -> List[Dict[str, Any]]:
        """Run ``VACUUM [table]`` through the engine's ``vacuum`` callback.

        Args:
            query: ``VACUUM`` (every table) or ``VACUUM t``.
            vacuum: Facade ``vacuum(table)``.
            list_tables: Facade ``list_tables()`` (user tables only).
            txn_id: Explicit transaction, if any; VACUUM inside one is refused.

        Returns:
            One row per table: ``{'table': name, **vacuum(name)}``.

        Raises:
            ValueError: Inside an explicit transaction, bad syntax, or unknown table.
        """
        if txn_id is not None:
            raise ValueError("VACUUM not allowed inside an explicit transaction")
        m = self._VACUUM_RE.match(query.strip().rstrip(';').strip())
        if not m:
            raise ValueError(f"Invalid VACUUM statement: {query}")
        name = m.group(1)
        tables = list(list_tables())
        if name is not None:
            if name.startswith('"'):
                name = name[1:-1].replace('""', '"')
            if name not in tables:
                raise ValueError(f"Unknown table: {name}")
            tables = [name]
        return [{'table': t, **(vacuum(t) or {})} for t in tables]

    @staticmethod
    def _statement_count(query: str) -> int:
        """Number of non-empty statements separated by top-level ``;``
        (ignoring ``;`` inside quotes, parentheses and comments)."""
        count, has_text, depth, i, n = 0, False, 0, 0, len(query)
        while i < n:
            ch = query[i]
            if ch in ("'", '"', '`'):
                j = i + 1
                while j < n:
                    if query[j] == ch:
                        if j + 1 < n and query[j + 1] == ch:
                            j += 2
                            continue
                        break
                    j += 1
                has_text, i = True, j + 1
                continue
            if query.startswith('--', i):
                j = query.find('\n', i)
                i = n if j < 0 else j + 1
                continue
            if query.startswith('/*', i):
                j = query.find('*/', i + 2)
                i = n if j < 0 else j + 2
                continue
            if ch == '(':
                depth += 1
            elif ch == ')':
                depth = max(0, depth - 1)
            elif ch == ';' and depth == 0:
                count += has_text
                has_text = False
                i += 1
                continue
            if not ch.isspace():
                has_text = True
            i += 1
        return count + has_text

    @_depth_guarded
    def execute(self, query: str, params: Optional[Any] = None,
                timeout_s: Optional[float] = None) -> Any:
        """Execute SQL query.

        Args:
            query: SQL query string; ``?`` marks a positional parameter.
            params: Sequence of values bound to the ``?`` placeholders in order.
                Values are bound into the parsed plan, never spliced into the SQL
                text, so quotes or SQL fragments inside them are inert.

        Returns:
            Query results (list for SELECT, count for INSERT/UPDATE/DELETE)

        Raises:
            ValueError: If the number of params doesn't match the placeholders,
                or the statement nests too deeply for the recursive parser /
                evaluator (SQL-FN-DOS: one mapping covers every walker),
                or ``timeout_s`` is a bool, NaN or negative.
            SQLTimeoutError: the statement ran past ``timeout_s`` seconds
                (cooperative check; a timed-out DML statement writes nothing).

        ``timeout_s``: None (or 0) inherits the enclosing statement's deadline
        if any; a value sets ``min(enclosing, now + timeout_s)``, capped at
        3600 s.
        """
        t = _validate_timeout(timeout_s)
        cur = _DEADLINE.get()
        dl = cur
        if t is not None:
            dl = _mono() + t
            if cur is not None:
                dl = min(cur, dl)
        if dl is cur:
            return self._execute_statement(query, params)
        tok = _DEADLINE.set(dl)
        try:
            return self._execute_statement(query, params)
        finally:
            _DEADLINE.reset(tok)

    def _execute_statement(self, query: str, params: Optional[Any]) -> Any:
        """Run one statement; error messages never carry the internal
        ``?`` placeholder sentinel (shown as ``$N`` instead)."""
        # Per-statement lax-table state (contextvar: per thread, and a nested
        # execute such as trigger SQL gets its own and restores the outer one).
        stok = _STMT_LAX.set({'memo': {}, 'with': set()})
        try:
            try:
                return self._execute_statement_inner(query, params)
            except Exception as e:
                if any(isinstance(a, str) and ('\x00param' in a or '\\x00param' in a)
                       for a in e.args):
                    e.args = tuple(self._redact_sentinels(a) if isinstance(a, str) else a
                                   for a in e.args)
                raise
        finally:
            _STMT_LAX.reset(stok)

    def _execute_statement_inner(self, query: str, params: Optional[Any]) -> Any:
        """Body of ``execute`` (see there)."""
        if self._statement_count(query) > 1:
            raise ValueError("Multiple SQL statements are not supported in one call")
        if self._VACUUM_RE.match(query.strip().rstrip(';').strip()):
            raise ValueError("VACUUM must run through DatabaseEngine.execute_sql "
                             "(it needs the engine's vacuum(); see execute_vacuum)")
        no_from = self._select_without_from(query, params)
        if no_from is not None:
            return no_from
        if params is not None:
            plan = self._parse_with_params(query, list(params))
        else:
            plan = self._parse(query)
        self._reject_internal_tables(plan)
        self._bind_check(plan)
        query_type = plan['type']

        if _SELECT_INTO_SOURCE.get():
            # AUD30-UNSET-F3d-F1 round 2: gate before any dispatch / early
            # return. A PL/SQL SELECT INTO source may only be a query, and every
            # operand of a set operation is checked for masked reads.
            if query_type not in ('SELECT', 'SET_OPERATION') \
                    or plan.get('returning') is not None:
                raise PermissionError("SELECT INTO source must be a query")
            self._check_read_refs(plan)

        if plan.get('returning') is not None:
            return self._execute_returning(plan)

        if query_type == 'SELECT':
            return self._detach(self._execute_select(plan), self._projects_fresh(plan))
        elif query_type == 'INSERT':
            return self._execute_insert(plan)
        elif query_type == 'UPDATE':
            return self._execute_update(plan)
        elif query_type == 'DELETE':
            return self._execute_delete(plan)
        elif query_type == 'SET_OPERATION':
            return self._detach(self._execute_set_operation(plan))
        else:
            raise ValueError(f"Unknown query type: {query_type}")

    _MUTABLE_VALUES = (list, dict, set, bytearray)
    # Exact types that are never instances of _MUTABLE_VALUES (fast path).
    _IMMUTABLE_TYPES = frozenset((int, float, str, bool, type(None), bytes,
                                  _LitStr, _dt.date, _dt.datetime, _dt.time))

    @staticmethod
    def _projects_fresh(plan: Dict[str, Any]) -> bool:
        """True when a SELECT's result rows are new dicts built by
        ``_project_columns`` (explicit column list, no aggregates/CTEs)."""
        cols = plan.get('columns', '*')
        return bool(cols) and cols != '*' and not plan.get('ctes') \
            and not SQLQueryService._is_grouped(plan)

    def _is_udf(self, name: str) -> bool:
        """True if ``name`` resolves to a user-defined function (never called)."""
        probe = getattr(self, 'udf_is_registered', None)
        if probe is not None:
            try:
                return bool(probe(name))
            except Exception:  # noqa: BLE001 - unknown: treat as user code
                return True
        return self.udf_caller is not None  # cannot tell: assume user code

    _PHANTOM_DROP = frozenset(('where', 'where_ast', 'where_sql', 'having',
                               'having_ast', 'having_sql', 'limit', 'offset'))

    @classmethod
    def _phantom_plan(cls, node: Any) -> Any:
        """Copy of a parsed plan with every row filter removed (WHERE, HAVING,
        LIMIT/OFFSET) and inner/cross joins turned into LEFT joins, so one
        all-NULL row per relation reaches the projection (NETC-6-F1)."""
        if isinstance(node, dict):
            out = {}
            for k, v in node.items():
                if k in cls._PHANTOM_DROP:
                    continue
                out[k] = cls._phantom_plan(v)
            if 'on' in out and isinstance(out.get('type'), str) \
                    and out['type'].upper() in ('INNER', 'JOIN', 'CROSS'):
                out['type'] = 'LEFT'
            return out
        if isinstance(node, list):
            return [cls._phantom_plan(v) for v in node]
        return node

    def result_columns(self, query: str, params: Optional[Any] = None) -> List[str]:
        """Output column names of a SELECT, also when it returns no rows.

        The caller supplies each base table as one all-NULL row of its
        *visible* columns in ``self._cte_cache`` (use a private service
        instance); the statement then runs without its row filters, and the
        keys of the first result row are the result's column names, exactly
        as a non-empty result would label them. Returns [] when the names
        cannot be derived (not a SELECT, or evaluation fails).
        """
        stok = _STMT_LAX.set({'memo': {}, 'with': set()})
        ptok = _PHANTOM.set(True)
        try:
            plan = (self._parse_with_params(query, list(params)) if params is not None
                    else self._parse(query))
            if plan.get('type') not in ('SELECT', 'SET_OPERATION') \
                    or plan.get('returning') is not None:
                return []
            plan = self._phantom_plan(plan)
            rows = (self._execute_select(plan) if plan['type'] == 'SELECT'
                    else self._execute_set_operation(plan))
            if rows and isinstance(rows[0], dict):
                return list(rows[0].keys())
            return []
        except Exception:  # noqa: BLE001 - names are best effort (incl. _PhantomRefused)
            return []
        finally:
            _PHANTOM.reset(ptok)
            _STMT_LAX.reset(stok)

    @classmethod
    def _detach(cls, rows: Any, fresh: bool = False) -> Any:
        """Copy result rows so callers can't mutate stored rows (SELECT * returns the
        storage dicts). Shallow per row; values that are themselves mutable are deep-copied.
        ``fresh``: the row dicts are already new (projection), so only mutable
        values are copied, in place."""
        if not isinstance(rows, list):
            return rows
        import copy as _copy
        safe = cls._IMMUTABLE_TYPES
        mutable = cls._MUTABLE_VALUES
        from itertools import chain
        if fresh and all(type(d) is dict for d in rows):
            if safe.issuperset(map(type, chain.from_iterable(map(dict.values, rows)))):
                return rows
            for d in rows:
                if type(d) is dict and not safe.issuperset(map(type, d.values())):
                    for k, v in d.items():
                        if isinstance(v, mutable):
                            d[k] = _copy.deepcopy(v)
                elif type(d) is not dict:
                    return cls._detach(rows, False)
            return rows
        if all(type(r) is dict for r in rows) and \
                safe.issuperset(map(type, chain.from_iterable(map(dict.values, rows)))):
            return list(map(dict, rows))
        out = []
        for r in rows:
            if type(r) is not dict and not isinstance(r, dict):
                out.append(r)
                continue
            d = dict(r)
            if not safe.issuperset(map(type, d.values())):
                for k, v in d.items():
                    if isinstance(v, mutable):
                        d[k] = _copy.deepcopy(v)
            out.append(d)
        return out

    def _execute_set_operation(self, plan: Dict[str, Any],
                               outer: Optional[Any] = None) -> List[Dict[str, Any]]:
        """Execute UNION [ALL] / INTERSECT / EXCEPT (columns matched by position).

        ``outer`` is the enclosing query's scope when the set operation is a
        correlated subquery; every branch sees it."""
        def run(side: Dict[str, Any]) -> List[Dict[str, Any]]:
            if side['type'] == 'SET_OPERATION':
                return self._execute_set_operation(side, outer)
            return self._execute_select(side, outer)

        rows = self._set_operation_rows(plan, run)
        if plan.get('order_by'):
            rows = self._order_rows(rows, plan['order_by'])
        plan = dict(plan)
        plan['limit'], plan['offset'] = self._limit_offset(plan)
        start = plan.get('offset') or 0
        if start or plan.get('limit') is not None:
            end = None if plan.get('limit') is None else start + plan['limit']
            rows = rows[start:end]
        return rows

    def _set_operation_rows(self, plan: Dict[str, Any], run: Any) -> List[Dict[str, Any]]:
        """Combined rows of a set operation, before ORDER BY / LIMIT."""
        left, right = run(plan['left']), run(plan['right'])
        names = list(left[0].keys()) if left else (list(right[0].keys()) if right else [])

        def key(row: Dict[str, Any]) -> tuple:
            return tuple(repr(v) for v in row.values())

        def rename(row: Dict[str, Any]) -> Dict[str, Any]:
            return dict(zip(names, row.values()))

        op = plan['operation'].upper()
        if op == 'UNION ALL':
            return left + [rename(r) for r in _tick(right)]
        right_keys = {key(r) for r in right}
        out, seen = [], set()
        if op == 'UNION':
            candidates = left + [rename(r) for r in right]
            keep = lambda r: True  # noqa: E731
        elif op == 'INTERSECT':
            candidates, keep = left, (lambda r: key(r) in right_keys)
        elif op == 'EXCEPT':
            candidates, keep = left, (lambda r: key(r) not in right_keys)
        else:
            raise ValueError(f"Unknown set operation: {op}")
        for r in _tick(candidates):
            k = key(r)
            if k not in seen and keep(r):
                seen.add(k)
                out.append(r)
        return out

    @staticmethod
    def _sql_literal(v: Any) -> str:
        """SQL literal text for a bound parameter value."""
        if v is None:
            return 'NULL'
        if isinstance(v, bool):
            return 'TRUE' if v else 'FALSE'
        if isinstance(v, (int, float)):
            return repr(v)
        return "'" + str(v).replace("'", "''") + "'"

    def _parse_with_params(self, query: str, params: List[Any]) -> Dict[str, Any]:
        """Parse ``query`` with ``?`` placeholders bound to ``params``."""
        out, count, quote = [], 0, None
        for ch in query:
            if quote:
                out.append(ch)
                if ch == quote:
                    quote = None
            elif ch in ("'", '"'):
                quote = ch
                out.append(ch)
            elif ch == '?':
                out.append("'" + self._PARAM_SENTINEL.format(count) + "'")
                count += 1
            else:
                out.append(ch)
        if count != len(params):
            raise ValueError(f"Query has {count} placeholder(s) but {len(params)} param(s) given")
        sentinels = {self._PARAM_SENTINEL.format(i): v for i, v in enumerate(params)}

        sql_literal = self._sql_literal

        def bind(node: Any) -> Any:
            if isinstance(node, str):
                return sentinels.get(node, node)
            if isinstance(node, dict) and set(node) == {'__expr__'}:
                text = node['__expr__']
                for sent, v in sentinels.items():
                    text = text.replace("'" + sent + "'", sql_literal(v))
                return {'__expr__': text}
            if isinstance(node, dict) and set(node) == {'expr', 'alias'}:
                # SELECT column expression: bind params inside the expression text
                expr, alias = node['expr'], node['alias']
                for sent, v in sentinels.items():
                    expr = expr.replace("'" + sent + "'", sql_literal(v))
                    alias = alias.replace("'" + sent + "'", sql_literal(v))
                return {'expr': expr, 'alias': alias}
            if isinstance(node, dict):
                return {k: bind(v) for k, v in node.items()}
            if isinstance(node, list):
                return [bind(v) for v in node]
            if isinstance(node, tuple):
                return tuple(bind(v) for v in node)
            if isinstance(node, set):
                return {bind(v) for v in node}
            return node

        plan = bind(self._prepare(self._parser.parse(''.join(out)), sentinels, bind))
        leftover = repr(plan)
        if '\\x00param' in leftover:
            raise ValueError("Placeholder used where a value is not allowed (e.g. a column name)")
        return plan

    _NO_FROM_STOP = frozenset({'FROM', 'WHERE', 'GROUP', 'HAVING', 'ORDER', 'LIMIT',
                               'OFFSET', 'UNION', 'INTERSECT', 'EXCEPT', 'INTO'})

    def _select_without_from(self, query: str,
                             params: Optional[Any]) -> Optional[List[Dict[str, Any]]]:
        """Evaluate ``SELECT expr [AS alias], ...`` with no FROM clause against
        a single empty row. Returns None when ``query`` is not of that shape
        (``IS [NOT] DISTINCT FROM`` is not a FROM clause)."""
        text = query.strip().rstrip(';').strip()
        if not text[:6].upper() == 'SELECT' or (len(text) > 6 and (text[6].isalnum() or text[6] == '_')):
            return None
        try:
            text = self._rewrite_cast(text)
            toks = _x.tokenize(text)
        except _x.SqlExprError:
            return None
        toks = [t for t in toks if t.kind != 'EOF'][1:]
        if not toks:
            return None
        items: List[List[Any]] = [[]]
        depth = 0
        for i, t in enumerate(toks):
            if t.kind == 'OP' and t.value == '(':
                depth += 1
            elif t.kind == 'OP' and t.value == ')':
                depth -= 1
            if depth == 0:
                word = str(t.value).upper() if t.kind in ('IDENT', 'KW') else None
                if word in self._NO_FROM_STOP:
                    after_distinct = (word == 'FROM' and i > 0 and toks[i - 1].kind == 'KW'
                                      and toks[i - 1].value == 'DISTINCT' and i > 1)
                    if not after_distinct:
                        return None
                if t.kind == 'OP' and t.value == ',':
                    items.append([])
                    continue
            items[-1].append(t)
        if toks[0].kind == 'KW' and toks[0].value in ('DISTINCT', 'ALL'):
            return None
        row: Dict[str, Any] = {}
        ctx = self._expr_ctx()
        if params is not None:
            ctx.params = list(params)

        def sub(sql: str) -> Dict[str, Any]:
            return self._parse(sql)
        scope = _x.Scope().push(_x.Frame(None, None, {}, (), frozenset()))
        for idx, item in enumerate(items):
            if not item:
                raise ValueError("Invalid SELECT syntax")
            alias = None
            if len(item) >= 3 and item[-2].kind in ('IDENT', 'KW') and str(item[-2].value).upper() == 'AS':
                alias, item = item[-1].value, item[:-2]
            elif len(item) >= 2 and item[-1].kind == 'IDENT' and not (
                    item[-2].kind == 'OP' and item[-2].value == '.'):
                alias, item = item[-1].value, item[:-1]
            if len(item) == 1 and item[0].kind == 'OP' and item[0].value == '*':
                return None
            try:
                node = self._fix_ast(_x.parse_expr(item, subquery_parser=sub), None)
            except _x.SqlExprError as exc:
                raise ValueError(f"Invalid SELECT syntax: {exc}") from None
            name = alias if alias is not None else (
                text[item[0].start:item[-1].end].strip() if item[0].text else f"col{idx + 1}")
            row[name] = _x.evaluate(node, scope, ctx)
        return [row]

    @_depth_guarded
    def parse(self, query: str) -> Dict[str, Any]:
        """Parse SQL query into a bound execution plan (public entry, used by
        EXPLAIN). SQL-EXPLAIN-BIND: the plan is bind-checked like ``execute``,
        so an unknown or viewer-hidden column raises the identical
        ``Unknown column '...'`` error instead of returning a plan.

        Raises:
            SqlExprError: ``Unknown column '...'``.
        """
        plan = self._parse(query)
        self._reject_internal_tables(plan)
        self._bind_tables(plan)
        self._bind_check(plan)
        return plan

    def _bind_tables(self, plan: Any) -> None:
        """EXPLAIN unknown table: every relation the plan reads must exist
        (CTE names, derived tables and views excepted), raising the same
        ``KeyError('Unknown table: t')`` as executing the statement. Only
        the first table (statement order) that is missing or unreadable by
        the bound principal raises, so hidden == missing and the error
        matches plain execution; denied reads are audited."""
        engine = getattr(self._catalog, '_engine', None)
        raw = getattr(self._catalog, '_catalog', self._catalog)
        storage = getattr(getattr(engine, '_registry', None), 'storage', None)
        views = getattr(getattr(engine, '_registry', None), 'views', None)
        names: List[str] = []
        ctes: set = {k.upper() for k in self._cte_cache}
        seen: set = set()

        def walk(node: Any) -> None:
            # Statement order (target/FROM table before joins/subqueries).
            if id(node) in seen:
                return
            seen.add(id(node))
            if isinstance(node, dict):
                for c in node.get('ctes') or ():
                    if isinstance(c, dict) and c.get('name'):
                        ctes.add(str(c['name']).upper())
                    walk(c)  # execution materialises CTEs first
                if node.get('type') == 'INSERT':
                    walk(node.get('select'))  # execution reads the source first
                t = node.get('table')
                if isinstance(t, str) and not node.get('derived'):
                    names.append(t)
                for k, v in node.items():
                    if k not in ('data', 'values'):
                        walk(v)
            elif isinstance(node, (list, tuple)):
                for v in node:
                    walk(v)
        walk(plan)
        hidden_of = getattr(self._catalog, '_hidden', None)
        for t in names:
            if t.upper() in ctes:
                continue
            try:
                if views is not None and (views.get_view(t) or views.get_view(t.lower())):
                    continue
            except Exception:  # noqa: BLE001 - not a view
                pass
            exists = False
            try:
                exists = bool(storage is not None and storage.table_exists(t))
            except Exception:  # noqa: BLE001
                pass
            if not exists:
                try:
                    raw.get_schema(t)
                    exists = True
                except Exception:  # noqa: BLE001 - unknown relation
                    pass
            if not exists:
                raise KeyError(f"Unknown table: {t}")
            # Hidden == missing: same predicate (and audit) as execution.
            if hidden_of is not None:
                p, hidden = hidden_of(t)
                if p is not None and hidden is None:
                    unknown = getattr(engine, '_sec_unknown_table', None)
                    if unknown is not None:
                        unknown(t, p)
                    raise KeyError(f"Unknown table: {t}")

    @_depth_guarded
    def _parse(self, query: str) -> Dict[str, Any]:
        """Parse SQL into an execution plan without the bind check (internal:
        ``execute`` binds itself; subqueries are bound against their outer
        scope by the caller)."""
        # SQL-TIMEOUT-a: parse runs no data loops, so it takes no deadline.
        return self._prepare(self._parser.parse(query), None, lambda p: p)

    # ------------------------------------------------------------------
    # WHERE through the sql_expr evaluator
    # ------------------------------------------------------------------

    def _prepare(self, plan: Any, sentinels: Optional[Dict[str, Any]], bind: Any) -> Any:
        """Compile every ``where_sql`` in ``plan`` (nested plans included) to an
        sql_expr AST stored as ``where_ast``. Param sentinels become values."""
        if isinstance(plan, list):
            for p in plan:
                self._prepare(p, sentinels, bind)
        elif isinstance(plan, dict):
            if 'where_sql' in plan:
                text = plan.pop('where_sql')
                self._reject_window_call(text, 'WHERE')
                try:
                    plan['where_ast'] = self._compile_where(text, sentinels, bind)
                except _x.SqlExprError as exc:
                    if 'where' not in plan:
                        raise ValueError(f"Invalid WHERE clause: {exc}") from None
            if 'case_text' in plan:
                try:
                    plan['case_ast'] = self._compile_where(plan.pop('case_text'), sentinels, bind)
                except _x.SqlExprError as exc:
                    raise ValueError(f"Invalid CASE expression: {exc}") from None
            if plan.get('type') == 'SELECT':
                self._prepare_grouping(plan, sentinels, bind)
            if plan.get('type') == 'SELECT' and isinstance(plan.get('columns'), list):
                for col in plan['columns']:
                    if isinstance(col, dict) and isinstance(col.get('expr'), str):
                        text = col.pop('expr')
                        try:
                            col['expr_ast'] = self._compile_where(text, sentinels, bind)
                        except _x.SqlExprError as exc:
                            raise ValueError(f"Unsupported SQL expression {text!r}: {exc}") from None
                        if self._has_aggregate(col['expr_ast']):
                            plan['agg_expr'] = True
                        if sentinels and isinstance(col.get('alias'), str):
                            for sent, v in sentinels.items():
                                col['alias'] = col['alias'].replace(
                                    "'" + sent + "'", self._sql_literal(v))
            if 'on_text' in plan and 'on_ast' not in plan:
                self._reject_window_call(plan['on_text'], 'JOIN conditions')
                try:
                    plan['on_ast'] = self._compile_where(plan['on_text'], sentinels, bind)
                except _x.SqlExprError as exc:
                    raise ValueError(f"Invalid JOIN condition: {exc}") from None
                if sentinels:
                    # The raw text still holds placeholder markers; on_ast
                    # carries the bound values, so drop the text.
                    plan.pop('on_text', None)
            for k, v in plan.items():
                if k not in ('where_ast', 'on_ast', 'case_ast', 'expr_ast', 'arg_ast',
                             'group_ast', 'having_ast', 'partition_ast', 'order_ast') \
                        and isinstance(v, (dict, list)):
                    self._prepare(v, sentinels, bind)
        return plan

    @staticmethod
    def _reject_window_call(text: str, what: str) -> None:
        """Raise ``ValueError("window functions are not allowed in <what>")``
        when ``text`` has a window call (``f(...) OVER (`` / ``OVER name``) at
        its own level (SQLX-6). Works on sql_expr tokens, so string literals
        and quoted identifiers never match; nested subqueries are skipped
        (a window in a subquery's select list is legal)."""
        try:
            toks = _x.tokenize(text)
        except _x.SqlExprError:
            return  # the compile step reports the real syntax error
        stack: List[bool] = []  # True = this paren opened a subquery
        for i, t in enumerate(toks):
            if t.kind == 'OP' and t.value == '(':
                nxt = toks[i + 1] if i + 1 < len(toks) else None
                stack.append(bool(stack and stack[-1]) or bool(
                    nxt is not None and nxt.kind == 'KW' and nxt.value in ('SELECT', 'WITH')))
            elif t.kind == 'OP' and t.value == ')':
                if stack:
                    stack.pop()
            elif (t.kind == 'IDENT' and t.text.upper() == 'OVER'
                  and not (stack and stack[-1]) and i > 0
                  and toks[i - 1].kind == 'OP' and toks[i - 1].value == ')'
                  and i + 1 < len(toks)
                  and ((toks[i + 1].kind == 'OP' and toks[i + 1].value == '(')
                       or (toks[i + 1].kind == 'IDENT'
                           and toks[i + 1].text[:1] not in ('"', '`', '[')))):
                raise ValueError(f"window functions are not allowed in {what}")

    def _compile_clause(self, text: str, what: str, sentinels: Optional[Dict[str, Any]],
                        bind: Any) -> _x.Node:
        """Compile one clause expression; ``ValueError`` names the clause."""
        if what in ('GROUP BY', 'HAVING'):
            self._reject_window_call(text, what)
        try:
            return self._compile_where(text, sentinels, bind)
        except _x.SqlExprError as exc:
            raise ValueError(f"Invalid {what} expression "
                             f"{self._redact_sentinels(text)!r}: {exc}") from None

    def _prepare_grouping(self, plan: Dict[str, Any], sentinels: Optional[Dict[str, Any]],
                          bind: Any) -> None:
        """Compile GROUP BY items (``group_ast``), HAVING (``having_ast``),
        CASE columns, window arguments and window PARTITION BY / ORDER BY
        items (``partition_ast`` / ``order_ast``). Sets ``agg_expr`` when an
        aggregate call appears inside an expression (the query is grouped)."""
        def unparam(text: str) -> str:
            for sent, v in (sentinels or {}).items():
                text = text.replace("'" + sent + "'", self._sql_literal(v))
            return text

        gb = plan.get('group_by')
        if isinstance(gb, list) and 'group_ast' not in plan:
            plan['group_ast'] = [self._compile_clause(g, 'GROUP BY', sentinels, bind)
                                 if isinstance(g, str) else g for g in gb]
            if sentinels:
                plan['group_by'] = [unparam(g) if isinstance(g, str) else g for g in gb]
        if 'having_text' in plan:
            plan['having_ast'] = self._compile_clause(plan.pop('having_text'), 'HAVING',
                                                      sentinels, bind)
            plan['agg_expr'] = True  # HAVING makes the query grouped
        for col in plan.get('columns') if isinstance(plan.get('columns'), list) else ():
            if isinstance(col, dict) and 'case_text' in col:
                col['case_ast'] = self._compile_clause(col.pop('case_text'), 'CASE',
                                                       sentinels, bind)
            if isinstance(col, dict) and col.get('case_ast') is not None \
                    and self._has_aggregate(col['case_ast']):
                plan['agg_expr'] = True
        for wf in plan.get('window_functions') or []:
            if not isinstance(wf, dict):
                continue
            if 'arg_text' in wf:
                try:
                    wf['arg_ast'] = self._compile_where(wf.pop('arg_text'), sentinels, bind)
                except _x.SqlExprError as exc:
                    raise ValueError(f"Unsupported window function argument: {exc}") from None
            if 'offset_text' in wf:
                wf['offset'] = self._window_offset(wf, wf.pop('offset_text'), sentinels, bind)
            if 'default_text' in wf:
                try:
                    wf['default_ast'] = self._compile_where(wf.pop('default_text'), sentinels, bind)
                except _x.SqlExprError as exc:
                    raise ValueError(f"Unsupported window function argument: {exc}") from None
            w = wf.get('window')
            if not isinstance(w, dict) or 'partition_ast' in w:
                continue
            w['partition_ast'] = [self._compile_clause(p, 'PARTITION BY', sentinels, bind)
                                  for p in w.get('partition_by') or [] if isinstance(p, str)]
            w['order_ast'] = [(self._compile_clause(o[0], 'window ORDER BY', sentinels, bind),
                               o[1] if len(o) > 1 else 'ASC',
                               o[2] if len(o) > 2 else None)
                              for o in w.get('order_by') or []
                              if isinstance(o, (tuple, list)) and isinstance(o[0], str)]
            if sentinels:
                w['partition_by'] = [unparam(p) for p in w.get('partition_by') or []
                                     if isinstance(p, str)]
                w['order_by'] = [(unparam(o[0]),) + tuple(o[1:])
                                 for o in w.get('order_by') or []
                                 if isinstance(o, (tuple, list)) and isinstance(o[0], str)]
            nodes = [wf.get('arg_ast'), wf.get('default_ast')] + w['partition_ast'] + [o[0] for o in w['order_ast']]
            if any(self._has_aggregate(n) for n in nodes if n is not None):
                plan['agg_expr'] = True

    def _window_offset(self, wf: Dict[str, Any], text: str,
                       sentinels: Optional[Dict[str, Any]], bind: Any) -> int:
        """LAG/LEAD offset (integer >= 0) or NTH_VALUE n (integer >= 1):
        an integer literal or a bound parameter, else ``ValueError``."""
        name = wf.get('function')
        try:
            node = self._compile_where(text, sentinels, bind)
        except _x.SqlExprError:
            node = None
        if isinstance(node, _x.Unary) and getattr(node, 'op', None) == '-' \
                and isinstance(getattr(node, 'operand', None), _x.Literal):
            node = _x.Literal(-node.operand.value) \
                if isinstance(node.operand.value, int) else None
        v = node.value if isinstance(node, _x.Literal) else None
        if not isinstance(v, int) or isinstance(v, bool):
            if '\x00param' in text:
                kind = 'n' if name == 'NTH_VALUE' else 'offset'
                raise ValueError(f"{name} {kind} parameter {self._redact_sentinels(text)} "
                                 f"must be a {'positive' if kind == 'n' else 'non-negative'} integer")
            raise ValueError(f"{name} offset must be an integer literal or parameter, "
                             f"got {text!r}")
        low = 1 if name == 'NTH_VALUE' else 0
        if v < low:
            raise ValueError(f"{name} {'n' if low else 'offset'} must be >= {low}, got {v}")
        return v

    _SENTINEL_RX = re.compile(r"'?(?:\x00|\\x00)param(\d+)(?:\x00|\\x00)'?")

    @classmethod
    def _redact_sentinels(cls, text: str) -> str:
        """Replace internal ``?`` placeholder sentinels with ``$N`` (1-based)
        so error messages never leak the internal marker."""
        return cls._SENTINEL_RX.sub(lambda m: f"${int(m.group(1)) + 1}", str(text))

    @staticmethod
    def _is_agg_func(node: Any) -> bool:
        """An aggregate call (``COUNT(*)``, ``SUM(DISTINCT x)``, ``STDDEV(x)``)."""
        return isinstance(node, _x.Func) and (
            node.name in _x.AGGREGATES or node.name in AggregateExecutor._functions)

    @classmethod
    def _has_aggregate(cls, node: Any) -> bool:
        """True if ``node`` holds an aggregate call outside any subquery."""
        if cls._is_agg_func(node):
            return True
        if isinstance(node, (list, tuple)):
            return any(cls._has_aggregate(n) for n in node)
        if isinstance(node, _x.Node):
            return any(cls._has_aggregate(getattr(node, f)) for f in node.__dataclass_fields__)
        return False

    @staticmethod
    def _is_grouped(plan: Dict[str, Any]) -> bool:
        """A grouped SELECT: aggregates, GROUP BY, HAVING or an aggregate in
        an expression."""
        return bool(plan.get('aggregates')) or 'group_by' in plan or bool(plan.get('agg_expr'))

    def _compile_where(self, text: str, sentinels: Optional[Dict[str, Any]], bind: Any) -> _x.Node:
        def sub(sql: str) -> Dict[str, Any]:
            return bind(self._prepare(self._parser.parse(sql), sentinels, bind))
        node = _x.parse_expr(self._rewrite_cast(text), subquery_parser=sub)
        return self._fix_ast(node, sentinels)

    def _fix_ast(self, node: Any, sentinels: Optional[Dict[str, Any]]) -> Any:
        """Bind param sentinels, mark string literals as untyped (``_LitStr``),
        and let EXISTS subqueries skip projection."""
        if isinstance(node, _x.Literal):
            v = node.value
            if isinstance(v, str):
                if sentinels and v in sentinels:
                    v = sentinels[v]
                if isinstance(v, str):
                    v = _LitStr(v)
                return _x.Literal(v)
            return node
        if isinstance(node, _x.Subquery):
            if sentinels:
                for sent in sentinels:
                    node.sql = node.sql.replace("'" + sent + "'", '?')
            return node
        if isinstance(node, list):
            return [self._fix_ast(n, sentinels) for n in node]
        if isinstance(node, tuple):
            return tuple(self._fix_ast(n, sentinels) for n in node)
        if isinstance(node, _x.Node):
            for f in node.__dataclass_fields__:
                setattr(node, f, self._fix_ast(getattr(node, f), sentinels))
            if isinstance(node, _x.Exists):
                sp = node.subquery.plan
                if isinstance(sp, dict) and sp.get('type') == 'SELECT' \
                        and not self._is_grouped(sp) \
                        and not sp.get('window_functions'):
                    sp['columns'] = '*'
        return node

    def _where_of(self, plan: Dict[str, Any]) -> Any:
        """The plan's WHERE: an sql_expr AST, else the legacy dict, else None."""
        if 'where_ast' in plan:
            return plan['where_ast']
        if 'where_sql' in plan:
            self._prepare(plan, None, lambda p: p)
            if 'where_ast' in plan:
                return plan['where_ast']
        return plan.get('where')

    def _expr_ctx(self) -> _x.EvalContext:
        """Evaluation hooks for one predicate. Subqueries that never read an
        outer frame are run once and cached; correlated ones run per row."""
        cache: Dict[int, List[Dict[str, Any]]] = {}

        def run(sq: _x.Subquery, scope: _x.Scope) -> List[Dict[str, Any]]:
            _check_deadline()
            key = id(sq)
            if key in cache:
                return cache[key]
            plan = sq.plan if sq.plan is not None else self._parse(sq.sql)
            tracked, hits = scope.tracked()
            if plan.get('type') == 'SET_OPERATION':
                rows = self._execute_set_operation(plan, tracked)
            else:
                rows = self._execute_select(plan, tracked)
            if not hits:
                cache[key] = rows
            return rows

        from services.data_plane.optional.query.functions import json_arrow
        return _x.EvalContext(run_subquery=run, functions=_FnProxy(self),
                              compare=self._expr_compare, json_arrow=json_arrow)

    def _table_columns(self, table: Optional[str]) -> Optional[frozenset]:
        """Lower-cased column names of a stored table or CTE, or None if unknown."""
        if not table:
            return None
        if table.upper() in self._cte_cache:
            rows = self._cte_cache[table.upper()]
            return frozenset(k.lower() for r in rows for k in r) if rows else None
        try:
            schema = self._catalog.get_schema(table)
        except Exception:  # noqa: BLE001 - unknown relation: no column list
            return None
        return frozenset(k.lower() for k in schema) if schema else None

    def _is_lax_table(self, table: Any) -> bool:
        """True when ``table`` is a real table whose data model accepts extra
        fields (document / lax): a key a row lacks reads as NULL
        (SQL-DOC-SPARSE). CTEs, derived tables, unknown tables and strict
        (typed) tables are not lax, so unknown names there still raise."""
        if not isinstance(table, str) or table.upper() in self._cte_cache:
            return False
        strict = getattr(getattr(self._catalog, '_engine', None), '_strict_fields', None)
        if strict is None:
            return False
        try:
            self._catalog.get_schema(table)  # unknown / hidden relation: not lax
            return strict(table) is None
        except Exception:  # noqa: BLE001
            return False

    def _lax(self, table: Any) -> bool:
        """``_is_lax_table`` memoised for the current top-level statement
        (cleared by ``execute``); CTE names are never lax."""
        if not isinstance(table, str):
            return False
        state = _STMT_LAX.get()
        up = table.upper()
        in_cte = up in self._cte_cache
        if in_cte and state is not None and up in state['with']:
            return False  # a WITH relation: closed column list
        key = (up, in_cte)
        memo = state['memo'] if state is not None else {}
        hit = memo.get(key)
        if hit is None:
            hit = memo[key] = (self._view_lax(table) if in_cte
                               else self._is_lax_table(table))
        return hit

    def _view_lax(self, name: str, depth: int = 0) -> bool:
        """A view is lax when its definition is ``SELECT * FROM <lax relation>``
        (no joins, grouping or aggregates): it passes every key of the lax
        table through, so an absent key is NULL as on the table. A view with
        an explicit column list has a closed column set and raises, like a CTE."""
        views = getattr(getattr(getattr(self._catalog, '_engine', None),
                                '_registry', None), 'views', None)
        if views is None or depth >= 16:
            return False
        try:
            v = views.get_view(name) or views.get_view(name.lower())
            if v is None:
                return False
            plan = self._parser.parse(v.definition.query)
        except Exception:  # noqa: BLE001 - not a view / unparsable: closed
            return False
        if not isinstance(plan, dict) or plan.get('type') != 'SELECT':
            return False
        if any(plan.get(k) for k in ('joins', 'derived', 'ctes', 'group_by', 'aggregates',
                                     'window_functions', 'having', 'distinct')):
            return False
        cols = plan.get('columns')
        if cols not in ('*', ['*']):
            return False
        t = plan.get('table')
        if not isinstance(t, str):
            return False
        try:
            if views.get_view(t) or views.get_view(t.lower()):
                return self._view_lax(t, depth + 1)
        except Exception:  # noqa: BLE001
            return False
        return self._is_lax_table(t)

    def _open_frame(self, frame: Optional[tuple]) -> Any:
        """``sql_expr.Frame.open`` for ``frame`` = ``(alias, table, labels,
        columns)``: True for one lax relation, the frozenset of lax labels for
        a joined frame (``_JoinFrame``), else False."""
        if not frame:
            return False
        if frame[2]:
            return getattr(frame, 'open_labels', None) or False
        return self._lax(frame[1])

    _BIND_IDENT = re.compile(r'^\s*(?:([A-Za-z_]\w*)\.)?([A-Za-z_]\w*)\s*$')
    _BIND_AS = re.compile(r'^(.*?)\s+AS\s+[A-Za-z_]\w*\s*$', re.I | re.S)

    def _bind_check(self, plan: Any, outer: Optional[_x.Scope] = None) -> None:
        """SQL-UNKNOWN-COL: resolve every column reference of ``plan`` once,
        before any row is read, against dry frames of the viewer-visible
        columns (``self._catalog`` is ``_SecCatalogView``, so a hidden column
        raises exactly like an unknown one). Relations with no declared schema
        (lax / document tables, CTEs, derived tables) keep the per-row
        missing-key-is-NULL semantics: a miss there is not reported.

        Raises:
            SqlExprError: ``Unknown column '...'``.
        """
        if not isinstance(plan, dict) or plan.get('type') not in ('SELECT', 'UPDATE', 'DELETE', 'INSERT'):
            return
        for cte in plan.get('ctes') or ():
            if isinstance(cte, dict):
                self._bind_check(cte.get('query'))
        if plan['type'] == 'INSERT':
            self._bind_check(plan.get('select'))
            return
        table = plan.get('table')
        if not isinstance(table, str) or plan.get('derived'):
            return
        strict = getattr(getattr(self._catalog, '_engine', None), '_strict_fields', None)

        def cols(t: Any) -> Optional[frozenset]:
            if not isinstance(t, str):
                return None
            if strict is not None and t.upper() not in self._cte_cache:
                try:
                    if strict(t) is None:  # lax data model: missing key is NULL
                        return None
                except Exception:  # noqa: BLE001
                    return None
            return self._table_columns(t)

        def frame(alias: Any, t: Any) -> _x.Frame:
            # A lax relation keeps its declared columns and is ``open``: an
            # absent key is NULL, but a qualified typo on a typed relation of
            # the same join still raises (SQL-DOC-HIDDEN-KEY).
            if self._lax(t):
                return _x.Frame(alias, t, {}, (), self._table_columns(t) or frozenset(), True)
            return _x.Frame(alias, t if isinstance(t, str) else None, {}, (), cols(t))

        frames = [frame(plan.get('table_alias'), table)]
        for j in plan.get('joins') or ():
            frames.append(frame(j.get('alias'), j.get('table')))
        for n, j in enumerate(plan.get('joins') or (), 1):
            if j.get('using'):
                self._bind_using(frames, n, j['using'])
        base = outer if outer is not None else _x.Scope()
        scope = base.push(*frames)
        lax = any(f.columns is None and not f.open for lvl in scope.levels for f in lvl)
        aliases = set()
        for c in plan.get('columns') or ():
            if isinstance(c, dict) and c.get('alias'):
                aliases.add(str(c['alias']).lower())
        for key in ('aggregates', 'window_functions'):
            for a in plan.get(key) or ():
                if isinstance(a, dict) and a.get('alias'):
                    aliases.add(str(a['alias']).lower())

        def ref(qual: Optional[str], name: str, alias_ok: bool = False) -> None:
            if name == '*' or (alias_ok and qual is None and name.lower() in aliases):
                return
            try:
                scope.resolve(qual, name)
            except _x.SqlExprError as exc:
                if not lax and str(exc).startswith('Unknown column'):
                    raise

        def walk(node: Any, alias_ok: bool = False) -> None:
            if isinstance(node, _x.ColumnRef):
                ref(node.qual, node.name, alias_ok)
            elif isinstance(node, _x.Subquery):
                sub = node.plan
                if isinstance(sub, dict):
                    self._bind_check(sub, scope)
            elif isinstance(node, (list, tuple)):
                for n in node:
                    walk(n, alias_ok)
            elif isinstance(node, _x.Node):
                for v in vars(node).values():
                    walk(v, alias_ok)

        def text(t: Any, alias_ok: bool = False) -> None:
            if not isinstance(t, str):
                return
            m = self._BIND_AS.match(t)
            if m:
                t = m.group(1)
            m = self._BIND_IDENT.match(t)
            if m:
                ref(m.group(1), m.group(2), alias_ok)
                return
            if t.strip() in ('*', '') or t.strip().endswith('.*'):
                return
            try:
                node = self._compile_where(t, None, lambda p: p)
            except Exception:  # noqa: BLE001 - the executor reports syntax errors
                return
            walk(node, alias_ok)

        walk(plan.get('where_ast'))
        for j in plan.get('joins') or ():
            walk(j.get('on_ast'))
        for c in plan.get('columns') or ():
            if isinstance(c, dict):
                if 'expr_ast' in c or 'case_ast' in c:
                    walk(c.get('expr_ast'))
                    walk(c.get('case_ast'))
                else:
                    text(c.get('name'))
            else:
                text(c)
        for a in plan.get('aggregates') or ():
            if isinstance(a, dict):
                text(a.get('column'))
        walk(plan.get('group_ast'), True)
        walk(plan.get('having_ast'), True)
        for wf in plan.get('window_functions') or ():
            if isinstance(wf, dict):
                text(wf.get('column'))
                w = wf.get('window') or {}
                walk(w.get('partition_ast'))
                walk(w.get('order_ast'), True)
        for o in plan.get('order_by') or ():
            if isinstance(o, dict) and not str(o.get('expr', '')).strip().isdigit():
                text(o.get('expr'), True)
        if plan['type'] == 'UPDATE':
            for v in (plan.get('data') or {}).values():
                if isinstance(v, dict) and '__expr__' in v:
                    text(v['__expr__'])
        for r in plan.get('returning') or ():
            text(r)

    @staticmethod
    def _bind_using(frames: List[_x.Frame], n: int, using: List[str]) -> None:
        """Check ``JOIN ... USING`` of join ``n`` against the dry frames of
        ``_bind_check`` and shadow the right side's copies (an unqualified
        name then means the merged column). Frames with no column list
        (CTE before materialisation, derived) are not checked here; lax
        relations accept any name (absent key is NULL), each judged on its
        own relation.

        Raises:
            SqlExprError: ``Unknown column`` / ``Ambiguous column``.
        """
        right = frames[n]
        shadow = set(right.shadow)
        for c in using:
            lc = c.lower()
            if right.columns is not None and not right.open and lc not in right.columns:
                raise _x.SqlExprError(f"Unknown column '{c}'")
            left = [f for f in frames[:n]
                    if f.columns is not None and lc in f.columns and lc not in f.shadow]
            if len(left) > 1:
                raise _x.SqlExprError(f"Ambiguous column '{c}'")
            if not left and not any(f.columns is None or f.open for f in frames[:n]):
                raise _x.SqlExprError(f"Unknown column '{c}'")
            shadow.add(lc)
        right.shadow = frozenset(shadow)

    def _build_predicate(self, where: Any, frame: Optional[tuple] = None,
                         outer: Optional[_x.Scope] = None) -> callable:
        """Predicate for a WHERE, compiled once per statement.

        The AST becomes a closure (``_fast_expr``); nodes it does not cover
        (subqueries, functions, CASE, ...) are evaluated by ``sql_expr.eval``
        against one scope whose innermost frame is reused (its ``row`` is
        rebound per row). Same semantics as ``eval`` on a fresh scope.

        Args:
            where: sql_expr AST (a legacy dict tree falls back to the old path).
            frame: ``(alias, table, labels, columns)`` of the relation the row
                belongs to; it becomes the innermost scope level.
            outer: enclosing scope chain (correlated subqueries).
        """
        if not isinstance(where, _x.Node):
            return self._legacy_predicate(where)
        alias, table, labels, columns = frame or (None, None, (), None)
        base = outer if outer is not None else _x.Scope()
        ctx = self._expr_ctx()
        own = _x.Frame(alias, table, {}, labels, columns, self._open_frame(frame))
        scope = base.push(own)
        fast = self._fast_expr(where, alias or table, labels, columns, ctx, own, scope)
        direct = getattr(fast, 'as_predicate', None)
        if direct is not None:  # `col op number`: comparison bound in the closure
            return _tick_fn(direct)

        def predicate(row: Dict[str, Any]) -> bool:
            return fast(row) is True
        return _tick_fn(predicate)

    @staticmethod
    def _own_column(node: Any, label: Optional[str], labels: tuple) -> Optional[str]:
        """Name of a ColumnRef that ``_fast_expr`` reads straight from the row
        (unqualified or qualified by the own label, no join labels), else None."""
        if not isinstance(node, _x.ColumnRef) or labels or node.name == '*':
            return None
        q = node.qual
        if q is not None and (label is None or q.lower() != label.lower()):
            return None
        return node.name

    def _fast_expr(self, node: Any, label: Optional[str], labels: tuple,
                   columns: Optional[frozenset], ctx: _x.EvalContext,
                   own_frame: _x.Frame, scope: _x.Scope) -> Any:
        """Compile ``node`` to ``f(row)`` with ``sql_expr.eval``
        semantics (three-valued logic, same evaluation order and errors).
        Covers literals, own-row columns, comparisons, AND/OR/NOT, IN lists,
        LIKE, BETWEEN, IS NULL, arithmetic; anything else (subqueries,
        functions, CASE, params) calls ``eval`` on ``scope``."""
        X = _x
        ev = X.evaluate

        def sub(n: Any) -> Any:
            return self._fast_expr(n, label, labels, columns, ctx, own_frame, scope)

        def fb(row: Dict[str, Any]) -> Any:
            own_frame.row = row
            return ev(node, scope, ctx)

        def const(n: Any) -> bool:
            return isinstance(n, X.Literal)

        if isinstance(node, X.Literal):
            v = node.value
            return lambda row: v
        if isinstance(node, X.ColumnRef) and not labels and node.name != '*':
            name, qual = node.name, node.qual
            if qual is not None and (label is None or qual.lower() != label.lower()):
                return lambda row: fb(row)

            def col(row: Dict[str, Any]) -> Any:
                if name in row:
                    return row[name]
                return fb(row)
            return col
        if isinstance(node, X.BinOp) and node.op in ('AND', 'OR'):
            l, r = sub(node.left), sub(node.right)
            truth = X._truth
            if node.op == 'AND':
                def f_and(row: Dict[str, Any]) -> Optional[bool]:
                    a = truth(l(row))
                    if a is False:
                        return False
                    b = truth(r(row))
                    if b is False:
                        return False
                    return None if (a is None or b is None) else True
                return f_and

            def f_or(row: Dict[str, Any]) -> Optional[bool]:
                a = truth(l(row))
                if a is True:
                    return True
                b = truth(r(row))
                if b is True:
                    return True
                return None if (a is None or b is None) else False
            return f_or
        if isinstance(node, X.BinOp) and node.op in X._CMP_OPS:
            op, cmp = node.op, ctx.compare
            l = sub(node.left)
            if const(node.right):
                rv = node.right.value
                pyop = self._PY_CMP.get(op)
                own = self._own_column(node.left, label, labels)
                if pyop is not None and type(rv) in (int, float, bool) and rv == rv:
                    # Number/bool literal: numeric/bool row values compare
                    # directly (what _expr_compare does); others go through it.
                    num = (int, float, bool)
                    if own is not None:
                        def f_numc(row: Dict[str, Any]) -> Optional[bool]:
                            v = row[own] if own in row else l(row)
                            if type(v) in num:
                                return pyop(v, rv)
                            return cmp(v, op, rv)
                        f_numc.as_predicate = self._num_cmp_predicate(
                            op, own, rv, l, cmp)
                        return f_numc

                    def f_num(row: Dict[str, Any]) -> Optional[bool]:
                        v = l(row)
                        if type(v) in num:
                            return pyop(v, rv)
                        return cmp(v, op, rv)
                    return f_num
                if pyop is not None and type(rv) is _LitStr:
                    def f_str(row: Dict[str, Any]) -> Optional[bool]:
                        v = l(row)
                        if type(v) is str:
                            return pyop(v, rv)
                        return cmp(v, op, rv)
                    return f_str
                return lambda row: cmp(l(row), op, rv)
            r = sub(node.right)
            return lambda row: cmp(l(row), op, r(row))
        if isinstance(node, X.BinOp) and node.op in ('+', '-', '*', '/', '%', '||'):
            op, arith = node.op, X._arith
            l, r = sub(node.left), sub(node.right)
            return lambda row: arith(op, l(row), r(row))
        if isinstance(node, X.Unary) and node.op == 'NOT':
            inner = sub(node.operand)
            truth = X._truth

            def f_not(row: Dict[str, Any]) -> Optional[bool]:
                t = truth(inner(row))
                return None if t is None else not t
            return f_not
        if isinstance(node, X.IsNull):
            inner = sub(node.expr)
            if node.negated:
                return lambda row: inner(row) is not None
            return lambda row: inner(row) is None
        if isinstance(node, X.IsDistinct):
            l, r = sub(node.left), sub(node.right)
            neg, isd = node.negated, X.is_distinct
            return lambda row: isd(l(row), r(row), neg, ctx)
        if isinstance(node, X.Between):
            e, lo, hi = sub(node.expr), sub(node.low), sub(node.high)
            cmp, neg = ctx.compare, node.negated
            num = (int, float, bool)
            if const(node.low) and const(node.high) and \
                    type(node.low.value) in num and type(node.high.value) in num \
                    and node.low.value == node.low.value \
                    and node.high.value == node.high.value:
                lv, hv = node.low.value, node.high.value

                def f_between_num(row: Dict[str, Any]) -> Optional[bool]:
                    v = e(row)
                    if type(v) in num:
                        res = lv <= v <= hv
                        return not res if neg else res
                    a = cmp(v, ">=", lv)
                    b = cmp(v, "<=", hv)
                    if a is False or b is False:
                        res = False
                    elif a is None or b is None:
                        return None
                    else:
                        res = True
                    return not res if neg else res
                return f_between_num

            def f_between(row: Dict[str, Any]) -> Optional[bool]:
                v, a0, b0 = e(row), lo(row), hi(row)
                a = cmp(v, ">=", a0)
                b = cmp(v, "<=", b0)
                if a is False or b is False:
                    res: Optional[bool] = False
                elif a is None or b is None:
                    return None
                else:
                    res = True
                return not res if neg else res
            return f_between
        if isinstance(node, X.InList):
            e = sub(node.expr)
            neg, in_values = node.negated, X._in_values
            if all(const(i) for i in node.items):
                vals = [i.value for i in node.items]
                kinds = {type(x) for x in vals}
                if vals and all(x == x for x in vals) and (kinds <= {int, float} or kinds <= {str, _LitStr}):
                    # Hashable, never NULL: membership equals compare('=').
                    members = frozenset(vals)
                    ok = (int, float, bool) if kinds <= {int, float} else (str,)
                    hit, miss = (False, True) if neg else (True, False)

                    def f_in(row: Dict[str, Any]) -> Optional[bool]:
                        v = e(row)
                        if v is None:
                            return None
                        if type(v) in ok:
                            return hit if v in members else miss
                        return in_values(v, vals, neg, ctx)
                    return f_in
                return lambda row: in_values(e(row), vals, neg, ctx)
            items = [sub(i) for i in node.items]
            return lambda row: in_values(
                e(row), [f(row) for f in items], neg, ctx)
        if isinstance(node, X.Like):
            e, neg = sub(node.expr), node.negated
            if const(node.pattern) and (node.escape is None or const(node.escape)):
                pat = node.pattern.value
                esc = node.escape.value if node.escape is not None else None
                if pat is None:
                    return lambda row: (e(row), None)[1]
                match = X._like_regex(str(pat), esc).fullmatch

                def f_like(row: Dict[str, Any]) -> Optional[bool]:
                    v = e(row)
                    if v is None:
                        return None
                    res = match(str(v)) is not None
                    return not res if neg else res
                return f_like
            return lambda row: fb(row)
        return lambda row: fb(row)

    _PLAIN = frozenset((int, float, str, bool))
    @staticmethod
    def _num_cmp_predicate(op: str, own: str, rv: Any, l: Any, cmp: Any) -> Any:
        """WHERE predicate (``f(row) is True``) for ``own op <number literal>`` with
        the Python comparison inlined; non-numeric values go through ``cmp``."""
        num = (int, float, bool)

        def slow(row: Dict[str, Any], v: Any) -> bool:
            return cmp(v, op, rv) is True
        if op == '>':
            def p(row: Dict[str, Any]) -> bool:
                v = row[own] if own in row else l(row)
                return v > rv if type(v) in num else slow(row, v)
        elif op == '>=':
            def p(row: Dict[str, Any]) -> bool:
                v = row[own] if own in row else l(row)
                return v >= rv if type(v) in num else slow(row, v)
        elif op == '<':
            def p(row: Dict[str, Any]) -> bool:
                v = row[own] if own in row else l(row)
                return v < rv if type(v) in num else slow(row, v)
        elif op == '<=':
            def p(row: Dict[str, Any]) -> bool:
                v = row[own] if own in row else l(row)
                return v <= rv if type(v) in num else slow(row, v)
        elif op == '=':
            def p(row: Dict[str, Any]) -> bool:
                v = row[own] if own in row else l(row)
                return v == rv if type(v) in num else slow(row, v)
        else:  # '!=' / '<>'
            def p(row: Dict[str, Any]) -> bool:
                v = row[own] if own in row else l(row)
                return v != rv if type(v) in num else slow(row, v)
        return p

    _PY_CMP = {'=': _operator.eq, '!=': _operator.ne, '<>': _operator.ne,
               '<': _operator.lt, '>': _operator.gt, '<=': _operator.le,
               '>=': _operator.ge}
    _NUM = frozenset((int, float))

    @classmethod
    def _expr_compare(cls, a: Any, op: str, b: Any) -> Optional[bool]:
        """Compare hook for sql_expr: three-valued, strictly typed.

        - NULL on either side: unknown (None).
        - date/datetime: an untyped string literal/param is parsed as ISO-8601
          (``_coerce_temporal``); a date meets a datetime as midnight; naive vs
          aware raises. A str column value is never coerced.
        - number vs untyped numeric string literal: compared numerically.
        - any other type mismatch raises.
        """
        if a is None or b is None:
            return None
        ta, tb = type(a), type(b)
        if not ((ta is tb and ta in cls._PLAIN) or (ta in cls._NUM and tb in cls._NUM)):
            a, b = cls._coerce_pair(a, b)
        try:
            if op == '=':
                return a == b
            if op in ('!=', '<>'):
                return a != b
            if op == '<':
                return a < b
            if op == '>':
                return a > b
            if op == '<=':
                return a <= b
            if op == '>=':
                return a >= b
        except TypeError:
            raise _x.SqlExprError(
                f"Cannot compare {type(a).__name__} with {type(b).__name__}") from None
        raise _x.SqlExprError(f"Unknown comparison operator {op}")

    @classmethod
    def _coerce_pair(cls, a: Any, b: Any) -> tuple:
        def mismatch() -> _x.SqlExprError:
            ta = 'str' if isinstance(a, str) else type(a).__name__
            tb = 'str' if isinstance(b, str) else type(b).__name__
            return _x.SqlExprError(f"Cannot compare {ta} with {tb}")
        if isinstance(a, _dt.date) or isinstance(b, _dt.date):
            for v in (a, b):
                if isinstance(v, str) and not isinstance(v, _LitStr):
                    raise mismatch()
            b2 = cls._coerce_temporal(a, b)
            a2 = cls._coerce_temporal(b2, a)
            if not (isinstance(a2, _dt.date) and isinstance(b2, _dt.date)):
                raise mismatch()
            cls._check_tz(a2, b2)
            return a2, b2
        num = (int, float)
        a_num, b_num = isinstance(a, num), isinstance(b, num)
        if a_num and isinstance(b, str):
            return a, cls._numeric_literal(b, mismatch)
        if b_num and isinstance(a, str):
            return cls._numeric_literal(a, mismatch), b
        if isinstance(a, str) != isinstance(b, str):
            raise mismatch()
        return a, b

    @staticmethod
    def _numeric_literal(v: str, mismatch: Any) -> Any:
        if not isinstance(v, _LitStr):
            raise mismatch()
        try:
            return int(v)
        except ValueError:
            try:
                return float(v)
            except ValueError:
                raise mismatch() from None

    @_depth_guarded
    def validate(self, query: str) -> bool:
        """Validate SQL query."""
        return self._parser.validate(query)

    def _execute_select(self, plan: Dict[str, Any],
                        outer: Optional[_x.Scope] = None) -> List[Dict[str, Any]]:
        """Execute SELECT query.

        ``outer`` is the enclosing scope chain when this SELECT is a
        (possibly correlated) subquery; its WHERE sees those frames.

        Handles:
        - Simple SELECT
        - JOIN operations
        - GROUP BY with aggregates
        - HAVING clause
        - ORDER BY, LIMIT, OFFSET
        - CTEs (WITH clause)
        """
        if 'no_from_sql' in plan:
            rows = self._select_without_from(plan['no_from_sql'], None)
            if rows is None:
                raise ValueError("Invalid SELECT syntax")
            return rows
        # Handle CTEs first
        if 'ctes' in plan and plan['ctes']:
            return self._execute_with_ctes(plan)

        table = plan['table']
        alias = plan.get('table_alias')
        where = self._where_of(plan)
        has_joins = 'joins' in plan

        if plan.get('derived'):
            # Derived table: FROM (SELECT ...) alias
            rows = self._relation_rows(self._execute_select(plan['derived']))
            if where is not None and not has_joins:
                cols = frozenset(k.lower() for r in rows for k in r) or None
                predicate = self._build_predicate(where, (alias, table, (), cols), outer)
                rows = [row for row in rows if predicate(row)]
        # Check if table is a CTE reference
        elif table.upper() in self._cte_cache:
            rows = list(self._cte_cache[table.upper()])
            # Apply WHERE filter for CTE
            if where is not None and not has_joins:
                predicate = self._build_predicate(
                    where, (alias, table, (), self._table_columns(table)), outer)
                rows = [row for row in rows if predicate(row)]
        elif where is not None and not has_joins:
            # Get rows from primary table with WHERE
            predicate = self._build_predicate(
                where, (alias, table, (), self._table_columns(table)), outer)
            rows = self._execution.select(table, predicate)
        else:
            rows = self._execution.select(table, None)

        # Execute JOINs if present
        using_hidden: set = set()
        if has_joins:
            rows = self._execute_joins(rows, plan['joins'], plan.get('table_alias') or table,
                                       table, outer, using_hidden)
            # Apply WHERE after joins
            if where is not None:
                predicate = self._build_predicate(
                    where, self._source_frame(plan, rows, True), outer)
                rows = [row for row in rows if predicate(row)]

        # Check if this is an aggregate query
        grouped = self._is_grouped(plan)
        window_funcs = plan.get('window_functions') or []

        frame = self._source_frame(plan, rows, has_joins)
        cols0 = plan.get('columns')
        if has_joins and isinstance(cols0, list) \
                and any(isinstance(c, str) and c.endswith('.*') for c in cols0):
            plan = dict(plan, columns=self._expand_join_star(plan, cols0))
        if grouped:
            # Groups, HAVING, projection in SELECT order, window functions
            # over the group rows and ORDER BY all happen in one pass.
            rows = self._execute_grouped(rows, plan, frame, outer)
            plan = {k: v for k, v in plan.items() if k != 'order_by'}
        else:
            if window_funcs:
                rows = self._execute_window_functions(rows, window_funcs, frame, outer)
            # Project columns (non-aggregate query)
            columns = plan.get('columns', '*')
            # A SELECT list of only window functions parses to columns == []:
            # still project (to just the window columns), not SELECT *.
            if columns != '*' and (columns or window_funcs):
                # Add window function aliases to column list
                if '*' in columns:
                    # `SELECT *, <window> ...`: expand * to the source columns
                    # (window outputs are appended below).
                    win_names = {wf.get('alias') or wf['function'].lower()
                                 for wf in window_funcs}
                    src = [k for k in (rows[0] if rows else {})
                           if k not in win_names and k not in using_hidden]
                    expanded: List[Any] = []
                    for c in columns:
                        expanded.extend(src if c == '*' else [c])
                    columns = expanded
                if 'window_functions' in plan:
                    for wf in plan['window_functions']:
                        alias = wf.get('alias') or wf['function'].lower()
                        columns = list(columns) + [alias]
                projected = self._project_columns(rows, columns, frame, outer)
                if plan.get('order_by') and len(projected) == len(rows):
                    # Keys may name output aliases or source columns not in
                    # the SELECT list: sort (projected, source) pairs together.
                    pairs = self._order_rows(
                        projected, plan['order_by'], sources=rows,
                        alias=plan.get('table_alias'), table=self._order_table(plan))
                    rows = pairs
                    plan = {k: v for k, v in plan.items() if k != 'order_by'}
                else:
                    rows = projected

        # Order by
        if plan.get('order_by'):
            rows = self._order_rows(rows, plan['order_by'], alias=plan.get('table_alias'),
                                    table=self._order_table(plan))
        if using_hidden and not grouped and plan.get('columns', '*') == '*':
            # SELECT * over JOIN ... USING: each shared column appears once.
            rows = [{k: v for k, v in r.items() if k not in using_hidden} for r in rows]

        # DISTINCT runs before OFFSET/LIMIT (SQL order). Rows are already
        # sorted, and dedupe keeps the first-seen row, so order is kept.
        if plan.get('distinct'):
            seen: set = set()
            unique_rows = []
            for row in _tick(rows):
                key = tuple(sorted(row.items()))
                try:
                    hash(key)
                except TypeError:
                    # Canonicalise per value so a hashable value gets the
                    # same key whether or not another column is unhashable.
                    key = tuple((k, _distinct_key(v)) for k, v in key)
                if key not in seen:
                    seen.add(key)
                    unique_rows.append(row)
            rows = unique_rows

        # Limit/Offset
        limit, offset = self._limit_offset(plan)
        if offset or limit is not None:
            rows = rows[offset:None if limit is None else offset + limit]

        return rows

    def _execute_with_ctes(self, plan: Dict[str, Any]) -> List[Dict[str, Any]]:
        """Execute query with CTEs (WITH clause).

        Args:
            plan: Parsed query plan with CTEs

        Returns:
            Query results
        """
        ctes = plan['ctes']

        # Save (not clear) the CTE cache: relations injected by the caller
        # (e.g. views, outer CTEs) stay visible to this query's WITH.
        saved = dict(self._cte_cache)

        try:
            # Execute each CTE and cache results
            for cte in ctes:
                _check_deadline()
                cte_name = cte['name'].upper()
                st = _STMT_LAX.get()
                if st is not None:
                    st['with'].add(cte_name)
                cte_query = cte['query']

                # Execute CTE query (may reference earlier CTEs)
                if cte.get('recursive'):
                    cte_results = self._execute_recursive_cte(cte_name, cte_query,
                                                              cte.get('columns'))
                else:
                    cte_results = self._execute_select(cte_query)
                    if cte.get('columns'):
                        cte_results = self._rename_positional(cte_results, cte['columns'])
                self._cte_cache[cte_name] = cte_results

            # Execute main query (without CTEs key to avoid recursion)
            main_plan = {k: v for k, v in plan.items() if k != 'ctes'}
            return self._execute_select(main_plan)
        finally:
            self._cte_cache.clear()
            self._cte_cache.update(saved)

    @staticmethod
    def _rename_positional(rows: List[Dict[str, Any]], names: List[str]) -> List[Dict[str, Any]]:
        """Rename row columns by position (``WITH cte (a, b) AS ...``)."""
        return [dict(zip(names, r.values())) for r in rows]

    def _execute_recursive_cte(self, name: str, query: Dict[str, Any],
                               columns: Optional[List[str]]) -> List[Dict[str, Any]]:
        """``WITH RECURSIVE name AS (anchor UNION [ALL] recursive)`` through
        extended_sql's fixed-point ``CTEExecutor`` (the working set is exposed
        to the recursive member as ``name``)."""
        from services.data_plane.optional.extended_sql.cte import (
            CTEDefinition, CTEContext, CTEExecutor as _RecExec)

        def run(sub: Dict[str, Any], tables: Dict[str, List[Dict[str, Any]]]) -> List[Dict[str, Any]]:
            _check_deadline()
            saved = dict(self._cte_cache)
            try:
                st = _STMT_LAX.get()
                for k, v in tables.items():
                    if st is not None:
                        st["with"].add(k.upper())
                    self._cte_cache[k] = v
                rows = (self._execute_set_operation(sub) if sub.get('type') == 'SET_OPERATION'
                        else self._execute_select(sub))
            finally:
                self._cte_cache.clear()
                self._cte_cache.update(saved)
            return self._rename_positional(rows, columns) if columns else rows

        op = str(query.get('operation', '')).upper() if query.get('type') == 'SET_OPERATION' else ''
        if op not in ('UNION', 'UNION ALL'):
            return run(query, {})
        if any(k in query for k in ('order_by', 'limit', 'offset')):
            raise ValueError("ORDER BY / LIMIT inside a recursive CTE is not supported")
        definition = CTEDefinition(name=name, query={
            'union': True, 'anchor': query['left'], 'recursive': query['right'],
            'union_all': op == 'UNION ALL'}, is_recursive=True)
        ctx = CTEContext()
        ctx.results.update(self._cte_cache)
        return _RecExec(run)._execute_recursive_cte(definition, ctx)

    def _execute_window_functions(
        self,
        rows: List[Dict[str, Any]],
        window_funcs: List[Dict],
        frame: Optional[tuple] = None,
        outer: Optional[_x.Scope] = None
    ) -> List[Dict[str, Any]]:
        """Execute window functions on rows.

        Args:
            rows: Input rows (source rows, or group rows of a grouped query)
            window_funcs: List of window function dicts from parser
            frame: ``(alias, table, labels, columns)`` the rows answer to;
                used to evaluate expression arguments (``arg_ast``)
            outer: Enclosing scope (correlated subqueries)

        Returns:
            Rows with window function results added
        """
        # Expression arguments (``SUM(v*2)``, ``SUM(COUNT(*))`` with the
        # aggregate hoisted to a hidden group column) are evaluated per row
        # into a hidden column the window function then reads.
        arg_cols: List[str] = []
        sample = rows[0] if rows else None
        if any(wf.get('arg_ast') is not None or wf.get('default_ast') is not None
               or 'partition_ast' in (wf.get('window') or {})
               for wf in window_funcs):
            ctx = self._expr_ctx()
            window_funcs = [dict(wf) for wf in window_funcs]
            evals = []

            def hidden(node: Any, name: str) -> str:
                # A plain column the rows carry is read directly; any other
                # expression is evaluated per row into a hidden column.
                if isinstance(node, _x.ColumnRef) and sample is not None:
                    for k in ((f"{node.qual}.{node.name}",) if node.qual else ()) + (node.name,):
                        if k in sample:
                            return k
                evals.append((name, node))
                arg_cols.append(name)
                return name
            for i, wf in enumerate(window_funcs):
                if wf.get('arg_ast') is not None:
                    wf['column'] = hidden(wf['arg_ast'], f"__win_arg_{self._HIDDEN_TAG}_{i}")
                if wf.get('default_ast') is not None:
                    wf['default_column'] = hidden(wf['default_ast'],
                                                  f"__win_def_{self._HIDDEN_TAG}_{i}")
                w = wf.get('window') or {}
                if 'partition_ast' in w:
                    w = dict(w)
                    w['partition_by'] = [hidden(n, f"__win_p_{self._HIDDEN_TAG}_{i}_{j}")
                                         for j, n in enumerate(w['partition_ast'])]
                    w['order_by'] = [(hidden(n, f"__win_o_{self._HIDDEN_TAG}_{i}_{j}"), d, *rest)
                                     for j, (n, d, *rest) in enumerate(w.get('order_ast') or [])]
                    wf['window'] = w
            new_rows = []
            for r in rows:
                d = dict(r)
                for name, node in evals:
                    d[name] = self._eval_select_expr(node, r, frame, ctx, outer)
                new_rows.append(d)
            rows = new_rows
            if not rows:
                return rows
        # Row keys: exact name first, else the bare name after the dot
        # (``x.k`` -> ``k``); joined rows may carry ``alias.col`` keys.
        keys = set()
        for r in rows:
            keys.update(r)

        def key(name: Any) -> Any:
            if not isinstance(name, str) or name in keys or '.' not in name:
                return name
            bare = name.split('.', 1)[1]
            return bare if bare in keys else name

        # Convert parser dicts to WindowFunction objects
        wf_objects = []
        for wf in window_funcs:
            window_spec = wf.get('window', {})
            order_by = window_spec.get('order_by', [])
            # Ensure order_by is list of tuples
            if order_by and isinstance(order_by[0], str):
                order_by = [(col, 'ASC') for col in order_by]
            order_by = [(key(o[0]),) + tuple(o[1:]) for o in order_by]

            spec = WindowSpec(
                partition_by=[key(p) for p in window_spec.get('partition_by', [])],
                order_by=order_by,
                frame_start=window_spec.get('frame_start'),
                frame_end=window_spec.get('frame_end'),
                frame_type=window_spec.get('frame_type') or 'ROWS'
            )
            wf_objects.append(WindowFunction(
                name=wf['function'],
                column=key(wf.get('column')),
                alias=wf.get('alias'),
                window=spec,
                offset=wf.get('offset', 1),
                default_column=key(wf.get('default_column'))
            ))

        out = self._window_executor.execute(rows, wf_objects)
        for r in out:
            for name in arg_cols:
                r.pop(name, None)
        return out

    _HIDDEN_TAG = __import__('uuid').uuid4().hex[:12]

    def _join_open_labels(self, plan: Dict[str, Any]) -> frozenset:
        """Lower-cased labels of the lax relations of a joined FROM."""
        rels = [(plan.get('table_alias') or plan.get('table'), plan.get('table'))]
        if plan.get('derived'):
            rels = []
        rels += [(j.get('alias') or j.get('table'), j.get('table')) for j in plan.get('joins') or ()]
        return frozenset(l.lower() for l, t in rels
                         if isinstance(l, str) and isinstance(t, str) and self._lax(t))

    def _source_frame(self, plan: Dict[str, Any], rows: List[Dict[str, Any]],
                      has_joins: bool) -> tuple:
        """``(alias, table, labels, columns)`` for expressions evaluated on
        the FROM rows of ``plan`` (joined rows answer to every relation)."""
        table = plan.get('table')
        alias = plan.get('table_alias')
        if has_joins:
            labels = tuple(l for l in [alias or table] + [
                j.get('alias') or j.get('table') for j in plan['joins']] if l)
            cols: set = set()
            for name in [table] + [j.get('table') for j in plan['joins']]:
                cols |= self._table_columns(name) or set()
            cols |= {k.lower() for r in rows[:1] for k in r}
            return _JoinFrame((None, None, labels, frozenset(cols) or None),
                              self._join_open_labels(plan))
        if plan.get('derived'):
            cols = frozenset(k.lower() for r in rows for k in r) or None
            return (alias, table, (), cols)
        return (alias, table, (), self._table_columns(table))

    def _eval_select_expr(self, node: Any, row: Dict[str, Any], frame: Optional[tuple],
                          ctx: _x.EvalContext, outer: Optional[_x.Scope] = None) -> Any:
        """Evaluate a compiled SELECT-list / window-argument expression on one
        row. ``frame`` is ``(alias, table, labels, columns)``; scalar
        subqueries see this row (and ``outer``) as enclosing frames.

        Raises:
            ValueError: unknown column, aggregate where none is allowed, ...
        """
        alias, table, labels, cols = frame if frame is not None else (None, None, (), None)
        base = outer if outer is not None else _x.Scope()
        try:
            return _x.evaluate(node, base.push(_x.Frame(
                alias, table, row, labels, cols, self._open_frame(frame))), ctx)
        except _x.SqlExprError as exc:
            raise ValueError(f"Cannot evaluate SQL expression: {exc}") from None

    @classmethod
    def _subst_nodes(cls, node: Any, mapping: List[tuple]) -> Any:
        """Copy of ``node`` with every subtree equal to a mapped expression
        replaced by a reference to its column (GROUP BY expressions)."""
        for expr, name in mapping:
            if node == expr:
                return _x.ColumnRef(None, name)
        if isinstance(node, list):
            return [cls._subst_nodes(n, mapping) for n in node]
        if isinstance(node, tuple):
            return tuple(cls._subst_nodes(n, mapping) for n in node)
        if isinstance(node, _x.Node):
            import dataclasses
            changes = {}
            for f in node.__dataclass_fields__:
                v = getattr(node, f)
                nv = cls._subst_nodes(v, mapping)
                if nv is not v:
                    changes[f] = nv
            return dataclasses.replace(node, **changes) if changes else node
        return node

    def _hoist_aggregates(self, node: Any, hoisted: Dict[str, tuple]) -> Any:
        """Copy of ``node`` with each aggregate call (outside subqueries)
        replaced by a reference to a hidden column ``__agg_<tag>_<n>``;
        identical calls share one column. ``hoisted``: repr -> (name, call)."""
        if self._is_agg_func(node):
            key = repr(node)
            if key not in hoisted:
                hoisted[key] = (f"__agg_{self._HIDDEN_TAG}_{len(hoisted)}", node)
            return _x.ColumnRef(None, hoisted[key][0])
        if isinstance(node, list):
            return [self._hoist_aggregates(n, hoisted) for n in node]
        if isinstance(node, tuple):
            return tuple(self._hoist_aggregates(n, hoisted) for n in node)
        if isinstance(node, _x.Node):
            import dataclasses
            changes = {}
            for f in node.__dataclass_fields__:
                v = getattr(node, f)
                nv = self._hoist_aggregates(v, hoisted)
                if nv is not v:
                    changes[f] = nv
            return dataclasses.replace(node, **changes) if changes else node
        return node

    @staticmethod
    def _ref_getter(node: Any, sample: Optional[Dict[str, Any]]) -> Optional[Callable]:
        """Direct row-key getter for a column reference present in ``sample``."""
        if not isinstance(node, _x.ColumnRef) or sample is None:
            return None
        if node.qual is not None:
            q = f"{node.qual}.{node.name}"
            if q in sample:
                return lambda r: r.get(q)
        if node.name in sample:
            n = node.name
            return lambda r: r.get(n)
        return None

    def _agg_value(self, fn: _x.Func, rows: List[Dict[str, Any]], frame: Optional[tuple],
                   ctx: _x.EvalContext, outer: Optional[_x.Scope]) -> Any:
        """Value of aggregate call ``fn`` over the source ``rows`` of one group."""
        if fn.name == 'COUNT' and len(fn.args) == 1 and isinstance(fn.args[0], _x.Star):
            return len(rows)
        if len(fn.args) != 1 or isinstance(fn.args[0], _x.Star):
            raise ValueError(f"Aggregate {fn.name} takes exactly one argument")
        arg = fn.args[0]
        if self._has_aggregate(arg):
            raise ValueError(f"Aggregate calls cannot be nested ({fn.name})")
        get = self._ref_getter(arg, rows[0] if rows else None)
        if get is not None:
            vals = [get(r) for r in rows]
        else:
            vals = [self._eval_select_expr(arg, r, frame, ctx, outer) for r in rows]
        return AggregateExecutor.execute(fn.name, vals, fn.distinct)

    def _execute_grouped(self, rows: List[Dict[str, Any]], plan: Dict[str, Any],
                         frame: Optional[tuple], outer: Optional[_x.Scope]) -> List[Dict[str, Any]]:
        """Grouped SELECT: GROUP BY keys evaluated per source row; per group the
        hoisted aggregates, HAVING, SELECT items, window functions (over the
        group rows) and ORDER BY keys are evaluated with sql_expr. Returns the
        ordered output rows in SELECT-list order, hidden columns stripped.

        Raises:
            ValueError: bad ordinal, aggregate in GROUP BY, unknown column, ...
            NotImplementedError: ROLLUP / CUBE / GROUPING SETS.
        """
        gb = plan.get('group_by')
        if isinstance(gb, dict):
            raise NotImplementedError(f"GROUP BY {gb.get('modifier')} is not supported")
        if any(isinstance(c, dict) and ('expr' in c or 'case_text' in c)
               for c in plan.get('columns') or [] if isinstance(c, dict)) \
                or (gb and 'group_ast' not in plan) or 'having_text' in plan:
            self._prepare(plan, None, lambda p: p)
        tag = self._HIDDEN_TAG
        ctx = self._expr_ctx()
        sample = rows[0] if rows else None
        cols = plan.get('columns')
        aggs = plan.get('aggregates') or []
        wfs = plan.get('window_functions') or []
        src_cols = set(k.lower() for k in sample) if sample else set()
        if frame is not None and frame[3]:
            src_cols |= set(frame[3])

        def col_key(name: str) -> str:
            if '.' in name and not (sample is not None and name in sample):
                return name.split('.', 1)[1]
            return name

        def ref(name: str) -> _x.Node:
            q, _, n = name.rpartition('.')
            return _x.ColumnRef(q or None, n)

        # SELECT items: (kind, output key, node | index)
        items: List[tuple] = []
        order = plan.get('select_order')
        if order is None:
            order = ([('c', i) for i in range(len(cols))] if isinstance(cols, list) else []) \
                + [('a', i) for i in range(len(aggs)) if not aggs[i].get('hidden')] \
                + [('w', i) for i in range(len(wfs))]
        for kind, i in order:
            if kind == 'c':
                c = cols[i]
                if isinstance(c, str):
                    items.append(('c', col_key(c), ref(c)))
                elif isinstance(c, dict) and c.get('expr_ast') is not None:
                    items.append(('c', c.get('alias') or 'expr', c['expr_ast']))
                elif isinstance(c, dict) and c.get('case_ast') is not None:
                    items.append(('c', c.get('alias') or 'case', c['case_ast']))
                elif isinstance(c, dict) and c.get('name'):
                    items.append(('c', c.get('alias') or col_key(c['name']), ref(c['name'])))
            elif kind == 'a':
                a = aggs[i]
                items.append(('a', a.get('alias') or f"{a['function']}({a.get('column') or '*'})", i))
            else:
                wf = wfs[i]
                items.append(('w', wf.get('alias') or wf['function'].lower(), i))

        # GROUP BY items: ordinals and SELECT aliases resolve to SELECT items.
        gnodes = []
        for g in plan.get('group_ast') or []:
            if isinstance(g, _x.Literal) and isinstance(g.value, int) \
                    and not isinstance(g.value, bool):
                if not 1 <= g.value <= len(items):
                    raise ValueError(f"GROUP BY position {g.value} is out of range")
                kind, _, node = items[g.value - 1]
                if kind != 'c':
                    raise ValueError("Aggregate functions are not allowed in GROUP BY")
                g = node
            elif isinstance(g, _x.ColumnRef) and g.qual is None \
                    and g.name.lower() not in src_cols:
                for kind, key, node in items:
                    if kind == 'c' and key.lower() == g.name.lower() \
                            and not isinstance(node, _x.ColumnRef):
                        g = node
                        break
            if self._has_aggregate(g):
                raise ValueError("Aggregate functions are not allowed in GROUP BY")
            gnodes.append(g)
        if not isinstance(cols, list):  # SELECT * ... GROUP BY: the group columns
            items = [('c', n.name, n) for n in gnodes if isinstance(n, _x.ColumnRef)] + items
        gmap = [(n, f"__gk_{tag}_{i}") for i, n in enumerate(gnodes)]

        hoisted: Dict[str, tuple] = {}

        def bind(node: Any) -> Any:
            node = self._hoist_aggregates(node, hoisted)
            return self._subst_nodes(node, gmap) if gmap else node

        sel = [(kind, key, bind(x) if kind == 'c' else x) for kind, key, x in items]
        having = bind(plan['having_ast']) if plan.get('having_ast') is not None else None
        out_keys = [key for _, key, _ in sel]
        sort_specs = []
        from services.data_plane.optional.query.sql_parser import normalize_order_by
        for it in normalize_order_by(plan.get('order_by')):
            e = it['expr']
            if isinstance(e, int) and not isinstance(e, bool):
                if not 1 <= e <= len(sel):
                    raise ValueError(f"ORDER BY position {e} is out of range")
                spec: Any = e - 1
            else:
                text = e if isinstance(e, str) else e['__expr__']
                spec = None
                for cand in (text, text.split('.', 1)[-1] if isinstance(e, str) else text):
                    if cand in out_keys:
                        spec = out_keys.index(cand)
                        break
                if spec is None:
                    spec = bind(self._compile_clause(self._rewrite_cast(text), 'ORDER BY',
                                                     None, lambda p: p))
            sort_specs.append((spec, it['desc'], it['nulls_first']))
        win = []
        for kind, key, i in sel:
            if kind == 'w':
                wf = dict(wfs[i], alias=f"__w_{tag}_{i}")
                if wf.get('arg_ast') is not None:
                    wf['arg_ast'] = bind(wf['arg_ast'])
                if wf.get('default_ast') is not None:
                    wf['default_ast'] = bind(wf['default_ast'])
                w = dict(wf.get('window') or {})
                if 'partition_ast' in w:
                    w['partition_ast'] = [bind(n) for n in w['partition_ast']]
                    w['order_ast'] = [(bind(n), d, *rest) for n, d, *rest in w.get('order_ast') or []]
                wf['window'] = w
                win.append(wf)

        # A source column outside GROUP BY and aggregates (PostgreSQL 42803).
        allowed = {name.lower() for _, name in gmap}
        for n in gnodes:
            if isinstance(n, _x.ColumnRef):
                allowed.add(n.name.lower())
        late = allowed | {k.lower() for k in out_keys if isinstance(k, str)}
        checks = [(x, allowed) for kind, _, x in sel if kind == 'c']
        checks += [(having, late)] + [(s, late) for s, _, _ in sort_specs]
        for wf in win:
            w = wf.get('window') or {}
            checks += [(wf.get('arg_ast'), allowed), (wf.get('default_ast'), allowed)] \
                + [(n, allowed) for n in w.get('partition_ast') or []] \
                + [(n, allowed) for n, *_ in w.get('order_ast') or []]
        for node, ok in checks:
            bad = self._ungrouped_ref(node, ok, src_cols)
            if bad is not None:
                raise ValueError(f"column '{bad}' must appear in the GROUP BY clause "
                                 f"or be used in an aggregate function")

        # Group the source rows.
        getters = []
        for node in gnodes:
            get = self._ref_getter(node, sample)
            getters.append(get or (lambda r, n=node: self._eval_select_expr(n, r, frame, ctx, outer)))
        groups: Dict[Any, List[Dict[str, Any]]] = {}
        keys: Dict[Any, tuple] = {}
        for r in _tick(rows):
            k = tuple(g(r) for g in getters)
            try:
                hk: Any = k
                groups.setdefault(hk, []).append(r)
            except TypeError:
                hk = repr(k)
                groups.setdefault(hk, []).append(r)
            keys.setdefault(hk, k)
        if not gnodes and not groups:
            groups[()] = []
            keys[()] = ()
        gframe = None
        if frame is not None:
            gframe = (frame[0], frame[1], frame[2], None)
            if getattr(frame, 'open_labels', None) is not None:
                gframe = _JoinFrame(gframe, frame.open_labels)
        pure = [(i, a) for i, a in enumerate(aggs) if not a.get('hidden')]

        def unq(c: Optional[str], grows: List[Dict[str, Any]]) -> Optional[str]:
            if not c or c == '*' or '.' not in c or any(c in r for r in grows[:1]):
                return None if c == '*' else c
            return c.split('.', 1)[1]

        evrows = []
        outs = []
        for hk, grows in groups.items():
            # The group row holds only group keys and aggregates: a source
            # column that is not grouped is an unknown column here.
            grow = {}
            for (node, name), v in zip(gmap, keys[hk]):
                grow[name] = v
                if isinstance(node, _x.ColumnRef):
                    grow[node.name] = v
                    if node.qual:
                        grow[f"{node.qual}.{node.name}"] = v
            for i, a in pure:
                grow[f"__pa_{tag}_{i}"] = self._group_by_executor._compute_aggregate(
                    AggregateFunction(name=a['function'], column=unq(a.get('column'), grows),
                                      alias=None, distinct=a.get('distinct', False)), grows)
            for name, fn in hoisted.values():
                grow[name] = self._agg_value(fn, grows, frame, ctx, outer)
            vals = []
            for kind, key, x in sel:
                if kind == 'c':
                    vals.append(self._eval_select_expr(x, grow, gframe, ctx, outer))
                elif kind == 'a':
                    vals.append(grow[f"__pa_{tag}_{x}"])
                else:
                    vals.append(None)
            ev = {**dict(zip(out_keys, vals)), **grow}
            if having is not None and _x._truth(
                    self._eval_select_expr(having, ev, gframe, ctx, outer)) is not True:
                continue
            ev[f"__gi_{tag}"] = len(outs)
            outs.append(vals)
            evrows.append(ev)
        if win and evrows:
            done = self._execute_window_functions(evrows, win, gframe, outer)
            by_gi = {r[f"__gi_{tag}"]: r for r in done}
            for n, (kind, key, i) in enumerate(sel):
                if kind == 'w':
                    for gi, vals in enumerate(outs):
                        v = by_gi[gi].get(f"__w_{tag}_{i}")
                        vals[n] = v
                        evrows[gi][key] = v
        if sort_specs and outs:
            srows = []
            for gi, vals in enumerate(outs):
                d = {'__gi': gi}
                for j, (spec, _, _) in enumerate(sort_specs):
                    d[f"__s{j}"] = vals[spec] if isinstance(spec, int) else \
                        self._eval_select_expr(spec, evrows[gi], gframe, ctx, outer)
                srows.append(d)
            srows = self._order_rows(srows, [{'expr': f"__s{j}", 'desc': d, 'nulls_first': nf}
                                             for j, (_, d, nf) in enumerate(sort_specs)])
            outs = [outs[d['__gi']] for d in srows]
        return [dict(zip(out_keys, vals)) for vals in outs]

    def _expand_join_star(self, plan: Dict[str, Any], columns: List[Any]) -> List[Any]:
        """``q.*`` in a joined SELECT -> ``q.col`` for each column of relation
        ``q`` (keyed like any other qualified join column).

        Raises:
            ValueError: unknown relation, or one whose columns are not known.
        """
        rels = [(plan.get('table_alias') or plan.get('table'), plan.get('table'))] + [
            (j.get('alias') or j.get('table'), j.get('table')) for j in plan['joins']]
        out: List[Any] = []
        for c in columns:
            if not (isinstance(c, str) and c.endswith('.*')):
                out.append(c)
                continue
            q = c[:-2]
            match = [t for label, t in rels if label and label.lower() == q.lower()]
            if not match:
                raise ValueError(f"Unknown relation in SELECT list: {c}")
            names = self._relation_columns(match[0], []) if match[0] else []
            if not names:
                raise ValueError(f"{c} is not supported for relation '{q}' "
                                 f"(columns unknown)")
            out.extend(f"{q}.{n}" for n in names)
        return out

    @staticmethod
    def _expand_qualified_star(rows: List[Dict[str, Any]], columns: List[Any],
                               frame: Optional[tuple]) -> List[Any]:
        """Replace each ``q.*`` with relation ``q``'s columns: its ``q.col``
        row keys (joins), or every column when ``q`` names the single
        relation. Raises ValueError for an unknown qualifier."""
        out: List[Any] = []
        keys = list(rows[0].keys()) if rows else []
        for c in columns:
            if not (isinstance(c, str) and c.endswith('.*')):
                out.append(c)
                continue
            q = c[:-2]
            mine = [k for k in keys if k.startswith(q + '.')]
            if mine:
                out.extend(mine)
            elif frame is not None and q in (frame[0], frame[1]) and not frame[2]:
                out.extend(k for k in keys if not k.startswith('__'))
            elif rows:
                raise ValueError(f"Unknown relation in SELECT list: {c}")
        return out

    @classmethod
    def _ungrouped_ref(cls, node: Any, allowed: set, src_cols: set) -> Optional[str]:
        """First column reference in ``node`` (outside subqueries) naming a
        source column not in ``allowed`` (lower-case names), else None."""
        if isinstance(node, _x.ColumnRef):
            n = node.name.lower()
            if n.startswith('__') or n in allowed or n not in src_cols:
                return None
            return f"{node.qual}.{node.name}" if node.qual else node.name
        if isinstance(node, (list, tuple)):
            items = node
        elif isinstance(node, _x.Node):
            items = [getattr(node, f) for f in node.__dataclass_fields__]
        else:
            return None
        for v in items:
            bad = cls._ungrouped_ref(v, allowed, src_cols)
            if bad is not None:
                return bad
        return None

    def _relation_columns(self, table: Optional[str],
                          rows: List[Dict[str, Any]]) -> List[str]:
        """Column names of a join relation, in order: the stored schema, else
        the union of the rows' keys (CTE / derived table)."""
        names: List[str] = []
        if table and table.upper() not in self._cte_cache:
            try:
                schema = self._catalog.get_schema(table)
            except Exception:  # noqa: BLE001 - CTE / derived / unknown
                schema = None
            if schema:
                names = list(schema)
        elif table and not rows:
            rows = self._cte_cache[table.upper()]  # CTE / supplied relation
        keys: Dict[Any, None] = {}
        for r in rows:
            if len(r) != len(keys) or not keys.keys() >= r.keys():
                keys.update(dict.fromkeys(r))
        seen = {n.lower() for n in names}
        for k in keys:
            if isinstance(k, str) and k.lower() not in seen:
                seen.add(k.lower())
                names.append(k)
        return names

    def _execute_joins(
        self,
        left_rows: List[Dict[str, Any]],
        joins: List[Dict],
        left_alias: str,
        left_table: Optional[str] = None,
        outer: Optional[_x.Scope] = None,
        hidden: Optional[set] = None
    ) -> List[Dict[str, Any]]:
        """Execute the JOIN chain as a left fold.

        Intermediate rows are tuples with one source row per relation (None
        when null-extended) so every ON condition sees each relation as its
        own frame; rows are merged to the output shape only at the end.
        ``JOIN ... USING`` columns are merged into one output column (first
        non-NULL of the group, left to right); each relation's own copy is
        kept as a ``label.col`` key, added to ``hidden`` so ``SELECT *``
        leaves it out.
        """
        # relations: (label, table, column names, lower-cased column set,
        # lower-cased USING names an unqualified reference skips here)
        cols0 = self._relation_columns(left_table, left_rows)
        relations = [(left_alias, left_table, cols0, frozenset(c.lower() for c in cols0),
                      frozenset())]
        groups: Dict[str, List[int]] = {}  # USING name -> relation indexes
        tuples: List[tuple] = [(r,) for r in left_rows]
        for join in joins:
            right_table = join['table']
            right_alias = join.get('alias') or right_table
            if join.get('derived'):
                right_rows = self._relation_rows(self._execute_select(join['derived']))
                src_table = None
            elif right_table.upper() in self._cte_cache:
                right_rows = list(self._cte_cache[right_table.upper()])
                src_table = right_table
            else:
                right_rows = self._execution.select(right_table, None)
                src_table = right_table
            rcols = self._relation_columns(src_table, right_rows)
            relations.append((right_alias, right_table, rcols,
                              frozenset(c.lower() for c in rcols), frozenset()))
            tuples = self._execute_single_join(tuples, right_rows, join, relations, outer,
                                               groups)
        if not groups:
            return [self._merge_tuple(t, relations) for t in _tick(tuples)]
        gcols = [frozenset(lc for lc, idx in groups.items() if i in idx)
                 for i in range(len(relations))]
        out = [self._merge_using(t, relations, gcols, hidden) for t in _tick(tuples)]
        return out

    def _merge_tuple(self, t: tuple, relations: List[tuple]) -> Dict[str, Any]:
        """Output row: bare keys, ``alias.col`` for a key already present."""
        merged: Dict[str, Any] = {}
        for i, rel in enumerate(relations):
            label, cols = rel[0], rel[2]
            row = t[i]
            src = row if row is not None else {c: None for c in cols}
            if i == 0:
                merged.update(src)
                continue
            for k, v in src.items():
                if k in merged:
                    merged[f"{label}.{k}"] = v
                else:
                    merged[k] = v
        return merged

    @staticmethod
    def _merge_using(t: tuple, relations: List[tuple], gcols: List[frozenset],
                     hidden: Optional[set]) -> Dict[str, Any]:
        """``_merge_tuple`` for a chain with USING joins: a USING column
        appears once (the first relation of its group that has the key places
        it; later NULL-free values fill a NULL, so RIGHT/FULL coalesce), and
        every group member's own value is kept as ``label.col`` (``hidden``)."""
        merged: Dict[str, Any] = {}
        placed: Dict[str, str] = {}
        for i, rel in enumerate(relations):
            label, cols = rel[0], rel[2]
            row = t[i]
            src = row if row is not None else {c: None for c in cols}
            mine = gcols[i]
            for k, v in src.items():
                lk = k.lower() if mine and isinstance(k, str) else None
                if lk is not None and lk in mine:
                    own = f"{label}.{k}"
                    at = placed.get(lk)
                    if at is None:
                        at = k if k not in merged else own
                        placed[lk] = at
                        merged[at] = v
                    elif merged[at] is None and v is not None:
                        merged[at] = v
                    if own != at:
                        merged[own] = v
                        if hidden is not None:
                            hidden.add(own)
                elif i and k in merged:
                    merged[f"{label}.{k}"] = v
                else:
                    merged[k] = v
        return merged

    @staticmethod
    def _split_and(node: Any) -> List[Any]:
        if isinstance(node, _x.BinOp) and node.op.upper() == 'AND':
            return _JoinHelpers.split(node)
        return [node]

    def _ref_relations(self, ref: Any, relations: List[tuple]) -> Optional[List[int]]:
        """Indexes of the relations a ColumnRef can name; None when some
        relation's columns are unknown (cannot decide statically)."""
        name = ref.name.lower()
        if ref.qual is not None:
            q = ref.qual.lower()
            return [i for i, r in enumerate(relations) if (r[0] or r[1] or '').lower() == q]
        if any(not r[3] for r in relations):
            return None
        return [i for i, r in enumerate(relations) if name in r[3] and name not in r[4]]

    def _using_keys(self, using: List[str], relations: List[tuple],
                    groups: Dict[str, List[int]]) -> List[tuple]:
        """Hash keys ``(left, col, col)`` for ``JOIN ... USING`` of the last
        relation; ``left`` is a relation index, or a tuple of indexes (an
        earlier USING group, read as its first non-NULL value). Records the
        new group members and shadows the right side's copies.

        Raises:
            SqlExprError: ``Unknown column`` (missing on either side, also a
                hidden column) or ``Ambiguous column`` (several left copies).
        """
        n = len(relations) - 1
        right = relations[n]
        keys: List[tuple] = []
        for c in using:
            lc = c.lower()
            if right[3] and lc not in right[3] and not self._lax(right[1]):
                raise _x.SqlExprError(f"Unknown column '{c}'")
            left = [i for i, r in enumerate(relations[:n]) if lc in r[3] and lc not in r[4]]
            if len(left) > 1:
                raise _x.SqlExprError(f"Ambiguous column '{c}'")
            if not left:
                left = [i for i, r in enumerate(relations[:n])
                        if not r[3] or (lc not in r[4] and self._lax(r[1]))][:1]
            if not left:
                raise _x.SqlExprError(f"Unknown column '{c}'")
            group = groups.get(lc)
            if group and group[0] == left[0]:
                keys.append((tuple(group), c, c))
                groups[lc] = group + [n]
            else:
                keys.append((left[0], c, c))
                groups[lc] = [left[0], n]
        relations[n] = right[:4] + (right[4] | {c.lower() for c in using},)
        return keys

    @staticmethod
    def _group_of(i: int, ref: Any, groups: Optional[Dict[str, List[int]]]) -> Any:
        """An unqualified ON reference to a merged USING column reads the
        whole group (first non-NULL), else relation ``i``."""
        if groups and ref.qual is None:
            g = groups.get(ref.name.lower())
            if g and g[0] == i and len(g) > 1:
                return tuple(g)
        return i

    def _execute_single_join(
        self,
        left: List[tuple],
        right_rows: List[Dict[str, Any]],
        join: Dict[str, Any],
        relations: List[tuple],
        outer: Optional[_x.Scope] = None,
        groups: Optional[Dict[str, List[int]]] = None
    ) -> List[tuple]:
        """Join tuples of the relations so far with ``right_rows``.

        The ON condition is split on top-level AND; ``col = col`` conjuncts
        with one side on each input become hash keys (NULL keys never match),
        the rest is evaluated per candidate pair (kept only when TRUE).
        """
        join_type = join['type']
        if join_type not in ('INNER', 'LEFT', 'RIGHT', 'FULL', 'CROSS'):
            raise ValueError(f"Unknown JOIN type: {join_type}")
        on = join.get('on_ast')
        if on is None and join.get('on_text'):
            self._prepare(join, None, lambda p: p)
            on = join.get('on_ast')
        if join_type == 'CROSS':
            if on is not None:
                raise ValueError("CROSS JOIN does not take an ON condition")
            dl = _DEADLINE.get()
            if dl is None:
                return [t + (r,) for t in left for r in right_rows]
            out_x: List[tuple] = []
            for t in left:  # per-left-row deadline check (rows can be wide)
                if _mono() > dl:
                    raise _timeout_error()
                out_x.extend([t + (r,) for r in right_rows])
            return out_x
        if groups is None:
            groups = {}
        using = join.get('using')
        if on is None and not using:
            raise ValueError(f"{join_type} JOIN requires ON condition")

        n = len(relations) - 1  # index of the right relation
        # (left relation idx | tuple of USING-group idxs, left col, right col)
        keys: List[tuple] = []
        residual: List[Any] = []
        if using:
            keys = self._using_keys(using, relations, groups)
        for conj in (self._split_and(on) if on is not None else ()):
            pair = None
            if (isinstance(conj, _x.BinOp) and conj.op == '='
                    and isinstance(conj.left, _x.ColumnRef)
                    and isinstance(conj.right, _x.ColumnRef)):
                a = self._ref_relations(conj.left, relations)
                b = self._ref_relations(conj.right, relations)
                for ref, rel in ((conj.left, a), (conj.right, b)):
                    if rel is not None and len(rel) > 1:
                        shown = f"{ref.qual}.{ref.name}" if ref.qual else ref.name
                        raise _x.SqlExprError(f"Ambiguous column '{shown}'")
                if a and b and len(a) == 1 and len(b) == 1:
                    if a[0] < n and b[0] == n:
                        pair = (self._group_of(a[0], conj.left, groups),
                                conj.left.name, conj.right.name)
                    elif b[0] < n and a[0] == n:
                        pair = (self._group_of(b[0], conj.right, groups),
                                conj.right.name, conj.left.name)
            if pair is not None:
                keys.append(pair)
            else:
                residual.append(conj)

        res_pred = None
        if residual:
            res_node = residual[0]
            for c in residual[1:]:
                res_node = _x.BinOp('AND', res_node, c)
            ctx = self._expr_ctx()
            base = outer if outer is not None else _x.Scope()
            frames = [_x.Frame(r[0], r[1] if r[0] is None else None, {}, (), r[3] or None,
                               self._lax(r[1]), r[4])
                      for r in relations]
            scope = base.push(*frames)

            def res_pred(t: tuple, r: Dict[str, Any]) -> bool:
                for f, row in zip(frames, t + (r,)):
                    f.row = row if row is not None else {}
                return _x.evaluate(res_node, scope, ctx) is True

        def getter(name: str) -> Callable[[Optional[Dict[str, Any]]], Any]:
            lname = name.lower()

            def get(row: Optional[Dict[str, Any]]) -> Any:
                if row is None:
                    return None
                if name in row:
                    return row[name]
                return _x._row_get(row, name, lname)[1]
            return get

        candidates: Callable[[tuple], Any]
        index: Optional[Dict[Any, List[int]]] = None
        def lkey(i: Any, lc: str) -> tuple:
            # (relation idx, getter(row)) or (-1, getter(tuple)) for a group.
            g = getter(lc)
            if not isinstance(i, tuple):
                return i, g

            def coalesce(t: tuple, _i: tuple = i) -> Any:
                for x in _i:
                    v = g(t[x])
                    if v is not None:
                        return v
                return None
            return -1, coalesce

        if keys:
            lget = [lkey(i, lc) for i, lc, _rc in keys]
            rget = [getter(rc) for _i, _lc, rc in keys]
            try:
                index = {}
                for j, r in enumerate(_tick(right_rows)):
                    k = tuple(g(r) for g in rget)
                    if any(v is None for v in k):
                        continue
                    index.setdefault(k, []).append(j)
            except TypeError:  # unhashable key values: compare pairwise
                index = None
        if keys and index is not None:
            empty: List[int] = []
            if len(lget) == 1:
                (li, lg1), = lget
                idx1 = {k[0]: v for k, v in index.items()}

                def candidates(t: tuple) -> List[int]:
                    v = lg1(t[li] if li >= 0 else t)
                    if v is None:
                        return empty
                    try:
                        return idx1.get(v, empty)
                    except TypeError:
                        return empty
            else:
                def candidates(t: tuple) -> List[int]:
                    k = tuple(g(t[i] if i >= 0 else t) for i, g in lget)
                    if any(v is None for v in k):
                        return empty
                    try:
                        return index.get(k, empty)
                    except TypeError:
                        return empty
        else:
            if keys:  # fold the key equalities back into the residual
                eqs = [lkey(i, lc) + (getter(rc),) for i, lc, rc in keys]
                prev = res_pred

                def res_pred(t: tuple, r: Dict[str, Any], _p=prev) -> bool:
                    for i, lg, rg in eqs:
                        a, b = lg(t[i] if i >= 0 else t), rg(r)
                        if a is None or b is None or a != b:
                            return False
                    return _p is None or _p(t, r)
            every = list(range(len(right_rows)))

            def candidates(t: tuple) -> List[int]:
                return every

        out: List[tuple] = []
        right_matched = [False] * len(right_rows) if join_type in ('RIGHT', 'FULL') else None
        keep_left = join_type in ('LEFT', 'FULL')
        res_pred = _tick_fn(res_pred)  # nested-loop pairs
        for t in _tick(left):
            hit = False
            for j in candidates(t):
                r = right_rows[j]
                if res_pred is not None and not res_pred(t, r):
                    continue
                hit = True
                out.append(t + (r,))
                if right_matched is not None:
                    right_matched[j] = True
            if keep_left and not hit:
                out.append(t + (None,))
        if right_matched is not None:
            pad = (None,) * n
            for j, r in enumerate(_tick(right_rows)):
                if not right_matched[j]:
                    out.append(pad + (r,))
        return out

    def _project_columns(
        self,
        rows: List[Dict[str, Any]],
        columns: List[Any],
        frame: Optional[tuple] = None,
        outer: Optional[_x.Scope] = None
    ) -> List[Dict[str, Any]]:
        """Project specific columns from rows.

        ``frame`` is ``(alias, table, labels, columns)`` of the rows' relation
        (outer frame for scalar subqueries in the SELECT list). Unaliased
        qualified columns are keyed by their bare name unless two output
        columns would collide.

        Raises:
            ValueError: if a named column exists in none of the rows (unknown column).
        """
        if any(isinstance(c, str) and c.endswith('.*') for c in columns):
            columns = self._expand_qualified_star(rows, columns, frame)
        if rows:
            lax = self._open_frame(frame)
            joined = bool(frame and frame[2])
            fixed = []
            for col in columns:
                fixed.append(col)
                if isinstance(col, dict) and ('expr_ast' in col or 'name' not in col):
                    continue
                name = col['name'] if isinstance(col, dict) else col
                if not isinstance(name, str) or name == '*':
                    continue
                short = name.split('.', 1)[1] if '.' in name else name
                if not any(name in r or short in r for r in rows):
                    m = self._BIND_IDENT.match(name) if lax else None
                    if m is not None and m.group(1) is not None and lax is not True \
                            and m.group(1).lower() not in lax:
                        m = None  # qualified by a typed relation of the join
                    if m is None:
                        raise ValueError(f"Unknown column: {name}")
                    # SQL-DOC-HIDDEN-KEY: a key no row has is resolved like
                    # any expression (outer columns win, else NULL).
                    alias = col.get('alias') if isinstance(col, dict) else None
                    fixed[-1] = {'name': name, 'alias': alias or (name if joined else short),
                                 'expr_ast': _x.ColumnRef(m.group(1), m.group(2))}
            columns = fixed
        # Classify each column once, outside the per-row loop.
        resolve = self._resolve_column
        getters = []
        sub_ctx: List[Any] = []
        if any(isinstance(c, dict) and ('expr' in c or 'case_text' in c) for c in columns):
            self._prepare({'type': 'SELECT', 'columns': columns}, None, lambda p: p)
        out_keys = [c.get('alias') or c.get('name') if isinstance(c, dict) else c
                    for c in columns]
        bare_count: Dict[str, int] = {}
        for k in out_keys:
            if isinstance(k, str):
                b = k.split('.', 1)[-1].lower()
                bare_count[b] = bare_count.get(b, 0) + 1

        def out_key(name: str) -> str:
            # Single relation only: joined results keep ``q.col`` keys.
            if '.' in name and not (frame and frame[2]) \
                    and bare_count.get(name.split('.', 1)[1].lower()) == 1:
                return name.split('.', 1)[1]
            return name
        for col in columns:
            node = col.get('expr_ast') if isinstance(col, dict) else None
            if node is None and isinstance(col, dict) and col.get('type') == 'case':
                node = col['case_ast']
            if node is not None:
                if not sub_ctx:
                    sub_ctx.append(self._expr_ctx())
                getters.append((col.get('alias') or 'case',
                                lambda row, n=node, c=sub_ctx[0]:
                                self._eval_select_expr(n, row, frame, c, outer)))
            elif isinstance(col, dict) and 'name' not in col:
                continue
            elif isinstance(col, dict):
                getters.append((col.get('alias') or out_key(col['name']), col['name']))
            else:
                getters.append((out_key(col), col))
        # Duplicate output names: later ones get ``name:1``, ``name:2``...
        # (sqlite's CREATE TABLE AS labels) so rows stay positional.
        # SQL-DUP-LABEL-COLLIDE: a suffix is never one already used by any
        # output label (real column names included), so existing labels stay.
        used = {key for key, _ in getters}
        seen_keys: Dict[Any, int] = {}
        for i, (key, g) in enumerate(getters):
            if key in seen_keys:
                n = seen_keys[key]
                cand = f"{key}:{n}"
                while cand in used:
                    n += 1
                    cand = f"{key}:{n}"
                seen_keys[key] = n + 1
                used.add(cand)
                getters[i] = (cand, g)
            else:
                seen_keys[key] = 1
        if all(isinstance(g, str) for _, g in getters):
            pairs = tuple(getters)
            try:
                return [{key: row[name] for key, name in pairs} for row in _tick(rows)]
            except KeyError:
                pass  # some row lacks a key: resolve per column below
            result = []
            for row in rows:
                projected = {}
                for key, name in pairs:
                    projected[key] = row[name] if name in row else resolve(row, name)
                result.append(projected)
            return result
        result = []
        for row in _tick(rows):
            projected = {}
            for key, g in getters:
                projected[key] = resolve(row, g) if isinstance(g, str) else g(row)
            result.append(projected)
        return result

    def _execute_insert(self, plan: Dict[str, Any]) -> int:
        """Execute INSERT query."""
        table = plan['table']
        if plan.get('on_conflict'):
            return self._execute_upsert(plan)

        if 'data' in plan:
            # Direct column-value mapping
            data = self._coerce_row(table, self._resolve_values(plan['data'], {}))
            _check_deadline()
            self._execution.insert(table, data)
        elif 'values' in plan:
            # Need schema to map values to columns
            columns = self._positional_columns(table)
            values = plan['values']

            if len(columns) != len(values):
                raise ValueError(f"Expected {len(columns)} values, got {len(values)}")

            data = self._coerce_row(table, self._resolve_values(dict(zip(columns, values)), {}))
            _check_deadline()
            self._execution.insert(table, data)
        else:
            # INSERT ... SELECT: the source runs fully under the deadline,
            # then one check, then the whole apply runs with it suspended.
            rows = [self._coerce_row(table, self._resolve_values(r, {}))
                    for r in self._insert_rows(plan)]
            self._rows_hint(table, len(rows))
            for row in rows:
                _check_deadline()  # row boundary (SQL-TIMEOUT-APPLY)
                self._execution.insert(table, row)
            return len(rows)

        return 1  # Number of rows inserted

    def _rows_hint(self, table: str, n: int) -> None:
        """Tell the engine facade (if any) how many rows an INSERT will write, so a
        multi-row autocommit statement opens its crash journal before row 1."""
        hint = getattr(self._execution, 'stmt_rows_hint', None)
        if hint is not None and n > 1:
            hint(table, n)

    def _execute_returning(self, plan: Dict[str, Any]) -> List[Dict[str, Any]]:
        """Run INSERT/UPDATE/DELETE and return the affected rows, projected."""
        table, kind = plan['table'], plan['type']
        if kind == 'INSERT' and plan.get('on_conflict'):
            raise NotImplementedError("RETURNING together with ON CONFLICT is not supported yet")
        if kind == 'INSERT':
            if 'data' in plan:
                rows = [dict(plan['data'])]
            elif 'values' in plan:
                cols = self._positional_columns(table)
                rows = [dict(zip(cols, plan['values']))]
            else:
                rows = self._insert_rows(plan)
            rows = [self._coerce_row(table, self._resolve_values(r, {})) for r in rows]
            self._rows_hint(table, len(rows))
            for row in rows:
                _check_deadline()  # row boundary (SQL-TIMEOUT-APPLY)
                self._execution.insert(table, row)
            affected = rows
        else:
            # Same direct predicate as plain DML; affected rows are captured
            # inside the locked apply, never from a pre-lock snapshot.
            predicate = self._dml_predicate(plan)
            affected = []
            if kind == 'UPDATE':
                data = self._set_data(plan['data'], table, plan.get('table_alias'))

                def capture(old, _d=data):
                    new = dict(_d(old) if callable(_d) else _d)
                    affected.append({**old, **new})
                    return new
                frame_rows = self._stmt_rows(table, 'UPDATE')
                mark = len(frame_rows) if frame_rows is not None else 0
                _check_deadline()
                n = self._execution.update(table, _row_tick_fn(predicate), capture)
                # BEFORE triggers may rewrite NEW: the facade records each row's
                # final image in the statement frame; prefer that when present.
                frame_rows = self._stmt_rows(table, 'UPDATE')
                if n and frame_rows is not None and len(frame_rows) - mark == n:
                    affected = [dict(r) for r in frame_rows[mark:]]
            elif kind == 'DELETE':
                base = predicate

                def predicate(r, _p=base):
                    hit = _p is None or _p(r)
                    if hit:
                        affected.append(dict(r))
                    return hit
                # The facade may pre-scan (triggers/undo) before the locked
                # storage pass; that pass runs last and deletes exactly n hits.
                _check_deadline()
                n = self._execution.delete(table, _row_tick_fn(predicate))
                affected[:] = affected[len(affected) - n:] if n else []
            else:
                raise ValueError(f"RETURNING not supported for {kind}")
        cols = plan['returning']
        if cols == '*':
            return [{k: v for k, v in r.items() if not (k.startswith('__') and k.endswith('__'))}
                    for r in affected]
        items = []
        for c in cols:
            m = re.match(r'^(.*\S)\s+AS\s+("?)([A-Za-z_]\w*)\2$', c, re.IGNORECASE | re.DOTALL)
            if m:
                expr, name = m.group(1).strip(), m.group(3)
            else:
                expr, name = _x.split_implicit_alias(c)
                name = name or c
            if re.fullmatch(r'[A-Za-z_]\w*', expr):
                items.append((name, lambda r, _c=expr: r.get(_c)))
            else:
                items.append((name, self._row_eval(expr, table, plan.get('table_alias'))))
        return [{name: fn(r) for name, fn in items} for r in affected]

    def _stmt_rows(self, table: str, event: str) -> Optional[List[Dict[str, Any]]]:
        """Rows the engine facade recorded for (table, event) in the current
        statement frame, or None when there is no facade / frame entry."""
        engine = getattr(self._execution, '_engine', None)
        frame = getattr(getattr(engine, '_sql_ctx', None), 'stmt_frame', None)
        if not isinstance(frame, dict):
            return None
        return frame.get((table, event))

    def _all_insert_rows(self, plan: Dict[str, Any]) -> List[Dict[str, Any]]:
        """Every row an INSERT plan would write, as column dicts (expressions evaluated)."""
        return [self._coerce_row(plan['table'], self._resolve_values(r, {}))
                for r in self._raw_insert_rows(plan)]

    def _raw_insert_rows(self, plan: Dict[str, Any]) -> List[Dict[str, Any]]:
        if 'data' in plan:
            return [plan['data']]
        if 'values' in plan:
            cols = self._positional_columns(plan['table'])
            if len(cols) != len(plan['values']):
                raise ValueError(f"Expected {len(cols)} values, got {len(plan['values'])}")
            return [dict(zip(cols, plan['values']))]
        return self._insert_rows(plan)

    def _execute_upsert(self, plan: Dict[str, Any]) -> int:
        """INSERT ... ON CONFLICT: returns rows inserted + rows updated.

        With a conflict target, a row conflicts when an existing row has equal
        values in every target column (rows with a NULL target value never
        conflict). Without a target (DO NOTHING only), any constraint violation
        on insert counts as a conflict and the row is skipped.
        """
        table, spec = plan['table'], plan['on_conflict']
        target, count = spec['target'], 0
        declare = getattr(self._execution, 'declare_statement_events', None)
        if declare is not None:
            # Like Postgres: always an INSERT statement (BEFORE INSERT first), plus an
            # UPDATE statement for DO UPDATE — regardless of which rows conflict.
            declare(table, ['INSERT', 'UPDATE'] if spec['action'] == 'update' else ['INSERT'])
        # AUD30-UNSET-F3c: the conflict target is read for DO NOTHING too.
        self._check_write_refs(table, plan.get('table_alias'), [
            _x.ColumnRef(None, c) for c in (target or ())])
        if spec['action'] == 'update':
            self._check_set_targets(table, spec['set'])
            # AUD30-UNSET-F3 (b): DO UPDATE SET expressions.
            self._check_write_refs(table, plan.get('table_alias'), [
                self._expr_refs_node(e) for e in spec['set'].values()])
        rows = self._all_insert_rows(plan)
        if target is not None:
            seen = set()
            for row in rows:
                key = tuple(row.get(c) for c in target)
                if None in key:
                    continue
                if key in seen:
                    raise ValueError(f"ON CONFLICT command cannot affect row a second time: "
                                     f"duplicate {dict(zip(target, key))} in one statement")
                seen.add(key)
        _check_deadline()
        return self._upsert_apply(table, spec, target, rows)

    def _upsert_apply(self, table: str, spec: Dict[str, Any], target: Any,
                      rows: List[Dict[str, Any]]) -> int:
        """Per-row apply of ``_execute_upsert``; the statement deadline is
        checked once per row, before that row is written (SQL-TIMEOUT-APPLY)."""
        count = 0
        self._rows_hint(table, len(rows))
        for row in rows:
            _check_deadline()
            if target is None:
                try:
                    self._execution.insert(table, row)
                    count += 1
                except ValueError as exc:
                    # Only uniqueness conflicts are skipped; NOT NULL / CHECK / FK still raise.
                    violations = getattr(exc, 'violations', None)
                    if not violations or any(
                            getattr(getattr(v, 'constraint_type', None), 'name', '') not in ('UNIQUE', 'PRIMARY_KEY')
                            for v in violations):
                        raise
                continue
            missing = [c for c in target if c not in row]
            if missing:
                raise ValueError(f"ON CONFLICT target column(s) {missing} not in inserted row")
            key = {c: row[c] for c in target}
            pred = (lambda r, key=key: all(r.get(c) == v for c, v in key.items()))
            existing = ([] if any(v is None for v in key.values())
                        else self._execution.select(table, pred))
            if len(existing) > 1:
                raise ValueError(f"ON CONFLICT target {target} is not unique in '{table}' "
                                 f"({len(existing)} rows match); use a UNIQUE/PRIMARY KEY column")
            if not existing:
                self._execution.insert(table, row)
                count += 1
            elif spec['action'] == 'update':
                cur = existing[0]
                changes = self._coerce_row(table, {col: self._eval_upsert_expr(expr, cur, row)
                                                   for col, expr in spec['set'].items()})
                count += 1 if self._execution.update(table, pred, changes) else 0
        return count

    _UPSERT_TOKEN = re.compile(r"\s*(?:(?P<num>" + _x.NUMBER_PATTERN + r")|(?P<str>'(?:[^']|'')*')"
                               r"|(?P<ref>(?:\w+\.)?\w+)|(?P<op>->>|->|\|\||[-+*/(),]))")

    # Set by DatabaseEngine: callable(name, args) for user-defined functions;
    # raises LookupError when no UDF has that name.
    udf_caller: Any = None

    _TOKEN_CACHE: Dict[str, tuple] = {}

    def _tokenize_expr(self, expr: str) -> tuple:
        """Tokenize once per distinct expression text (column refs stay symbolic)."""
        cached = self._TOKEN_CACHE.get(expr)
        if cached is not None:
            return cached
        tokens, pos, text = [], 0, self._rewrite_cast(expr.strip())
        while pos < len(text):
            m = self._UPSERT_TOKEN.match(text, pos)
            if not m or m.end() == pos:
                raise ValueError(f"Unsupported SQL expression: {expr!r}")
            pos = m.end()
            if m.group('num') is not None:
                n = m.group('num')
                tokens.append(('val', _x.number_value(n)))
            elif m.group('str') is not None:
                tokens.append(('val', m.group('str')[1:-1].replace("''", "'")))
            elif m.group('ref') is not None:
                ref = m.group('ref')
                up = ref.upper()
                if re.match(r'\s*\(', text[pos:]):
                    tokens.append(('fn', ref))
                elif up in ('NULL', 'TRUE', 'FALSE'):
                    tokens.append(('val', None if up == 'NULL' else up == 'TRUE'))
                else:
                    tokens.append(('ref', ref))
            else:
                tokens.append(('op', m.group('op')))
        result = tuple(tokens)
        if len(self._TOKEN_CACHE) > 4096:
            self._TOKEN_CACHE.clear()
        self._TOKEN_CACHE[expr] = result
        return result

    @staticmethod
    def _rewrite_cast(text: str) -> str:
        """``CAST(x AS T)`` -> ``CAST(x, 'T')`` (nested parentheses in x allowed)."""
        out, i, up = [], 0, text.upper()
        while True:
            m = re.search(r'\bCAST\s*\(', up[i:])
            if not m:
                out.append(text[i:])
                return ''.join(out)
            start = i + m.end()
            depth, j, quote = 1, start, False
            while j < len(text) and depth:
                ch = text[j]
                if ch == "'":
                    quote = not quote
                elif not quote:
                    depth += ch == '('
                    depth -= ch == ')'
                j += 1
            inner = text[start:j - 1]
            am = re.match(r'^(.*)\s+AS\s+(\w+(?:\s*\(\s*\d+(?:\s*,\s*\d+)?\s*\))?)\s*$',
                          inner, re.IGNORECASE | re.DOTALL)
            if am:
                inner = f"{SQLQueryService._rewrite_cast(am.group(1))}, '{am.group(2).split('(')[0]}'"
            out.append(text[i:start] + inner + ')')
            i = j

    def _call_function(self, name: str, args: List[Any]) -> Any:
        """Call a UDF (if registered) or a built-in SQL function."""
        if _PHANTOM.get():
            # NETC-6-F1: the column-name probe never runs user code. Only
            # functions defined by the built-in function module may run.
            from services.data_plane.optional.query.functions import FunctionRegistry
            fn = FunctionRegistry._functions.get(name.upper()) \
                if isinstance(name, str) else None
            if fn is None or getattr(fn, '__module__', '') != _BUILTIN_FN_MODULE \
                    or self._is_udf(name):
                raise _PhantomRefused(name)
            return FunctionRegistry.evaluate(name, *args)
        if self.udf_caller is not None:
            if getattr(self, 'udf_is_registered', None) is None:
                # Standalone service: no separate registration probe.
                try:
                    return self.udf_caller(name, args)
                except LookupError:
                    pass
            elif self._is_udf(name):
                # AUD33-16: body errors never escape raw and never fall back
                # to a same-named builtin. No str(exc): it may echo values.
                try:
                    return self.udf_caller(name, args)
                except (ArithmeticError, LookupError, TypeError, AttributeError) as exc:
                    from services.data_plane.core.procedures.plsql_executor import PLSQLException
                    raise PLSQLException(
                        'UDF_ERROR', f"function {name} failed: {type(exc).__name__}") from exc
        from services.data_plane.optional.query.functions import FunctionRegistry
        if not FunctionRegistry.exists(name):
            raise ValueError(f"Unknown function: {name}")
        return FunctionRegistry.evaluate(name, *args)

    def _eval_upsert_expr(self, expr: str, current: Dict[str, Any],
                          excluded: Dict[str, Any]) -> Any:
        """Evaluate a SQL value expression against a row.

        Supports literals, NULL/TRUE/FALSE, ``col`` / ``t.col`` (``current``),
        ``excluded.col`` (``excluded``), ``+ - * / ||``, parentheses, function
        calls (UDFs, then built-ins) and ``CAST(x AS T)``. Used by VALUES, SET,
        ON CONFLICT, SELECT columns and WHERE comparisons.
        """
        raw = self._tokenize_expr(expr)
        tokens = []
        for kind, v in raw:
            if kind != 'ref':
                tokens.append((kind, v))
                continue
            src, _, col = v.rpartition('.')
            if src.lower() == 'excluded':
                row, key = excluded, col
            elif v in current:
                row, key = current, v
            else:
                row, key = current, col
            if key not in row:
                raise ValueError(f"Unknown column in SQL expression: {v}")
            tokens.append(('val', row[key]))
        try:
            result, i = self._upsert_sum(tokens, 0)
        except (ZeroDivisionError, TypeError, ArithmeticError) as exc:
            raise ValueError(f"Cannot evaluate SQL expression {expr!r}: {exc}") from exc
        if i != len(tokens):
            raise ValueError(f"Unsupported SQL expression: {expr!r}")
        return result

    def _upsert_sum(self, toks: List[tuple], i: int):
        val, i = self._upsert_term(toks, i)
        while i < len(toks) and toks[i] in (('op', '+'), ('op', '-'), ('op', '||')):
            op = toks[i][1]
            rhs, i = self._upsert_term(toks, i + 1)
            if val is None or rhs is None:
                val = None
            elif op == '||':
                val = _fl.check_result(f"{val}{rhs}")
            else:
                val = _fl.check_result(val + rhs if op == '+' else val - rhs)
        return val, i

    def _upsert_postfix(self, toks: List[tuple], i: int):
        """atom followed by any number of JSON ``->`` / ``->>`` accessors."""
        val, i = self._upsert_atom(toks, i)
        while i < len(toks) and toks[i] in (('op', '->'), ('op', '->>')):
            as_text = toks[i][1] == '->>'
            key, i = self._upsert_atom(toks, i + 1)
            from services.data_plane.optional.query.functions import json_arrow
            val = json_arrow(val, key, as_text)
        return val, i

    def _upsert_term(self, toks: List[tuple], i: int):
        val, i = self._upsert_postfix(toks, i)
        while i < len(toks) and toks[i] in (('op', '*'), ('op', '/')):
            op = toks[i][1]
            rhs, i = self._upsert_postfix(toks, i + 1)
            if val is None or rhs is None:
                val = None
            elif op == '*':
                _upsert_mul_guard(val, rhs)
                val = _fl.check_result(val * rhs)
            else:
                val = val / rhs
        return val, i

    def _upsert_atom(self, toks: List[tuple], i: int):
        if i >= len(toks):
            raise ValueError("Incomplete SQL expression")
        kind, v = toks[i]
        if kind == 'val':
            return v, i + 1
        if kind == 'fn':
            if i + 1 >= len(toks) or toks[i + 1] != ('op', '('):
                raise ValueError(f"Expected '(' after function {v}")
            i += 2
            args: List[Any] = []
            if i < len(toks) and toks[i] == ('op', ')'):
                return self._call_function(v, args), i + 1
            while True:
                arg, i = self._upsert_sum(toks, i)
                args.append(arg)
                if i < len(toks) and toks[i] == ('op', ','):
                    i += 1
                    continue
                if i < len(toks) and toks[i] == ('op', ')'):
                    return self._call_function(v, args), i + 1
                raise ValueError(f"Unbalanced parentheses in call to {v}")
        if v == '(':
            val, i = self._upsert_sum(toks, i + 1)
            if i >= len(toks) or toks[i] != ('op', ')'):
                raise ValueError("Unbalanced parentheses in SQL expression")
            return val, i + 1
        if v == '-':
            val, i = self._upsert_atom(toks, i + 1)
            return (None if val is None else -val), i
        raise ValueError(f"Unexpected '{v}' in SQL expression")

    def _insert_rows(self, plan: Dict[str, Any]) -> List[Dict[str, Any]]:
        """Rows for multi-row VALUES or INSERT ... SELECT."""
        table = plan['table']
        if 'rows' in plan:
            return plan['rows']
        if 'values_rows' in plan:
            schema_cols = self._positional_columns(table)
            out = []
            for values in plan['values_rows']:
                if len(values) != len(schema_cols):
                    raise ValueError(f"Expected {len(schema_cols)} values, got {len(values)}")
                out.append(dict(zip(schema_cols, values)))
            return out
        if 'select' in plan:
            # AUD30-UNSET-F3b: static, before execution (an empty source raises too).
            self._check_read_refs(plan['select'])
            source = self._execute_select(plan['select'])
            target = plan.get('columns') or self._positional_columns(table)
            out = []
            for r in source:
                vals = list(r.values())
                if len(vals) != len(target):
                    raise ValueError(f"INSERT ... SELECT: {len(vals)} columns for {len(target)} targets")
                out.append(dict(zip(target, vals)))
            return out
        raise ValueError("Invalid INSERT plan")

    @staticmethod
    def _is_expr(v: Any) -> bool:
        return isinstance(v, dict) and set(v) == {'__expr__'}

    def _resolve_values(self, data: Dict[str, Any], current: Dict[str, Any],
                        table: Optional[str] = None, alias: Optional[str] = None) -> Dict[str, Any]:
        """Evaluate ``{'__expr__': ...}`` values against ``current`` (the row being updated).

        The simple expression evaluator runs first; anything it does not
        support (subqueries, CASE, IS DISTINCT FROM, ...) goes through
        ``sql_expr.evaluate`` with ``current`` as the innermost frame.
        """
        if table is None and not current:
            # AUD30-UNSET-F3d: INSERT VALUES context (UPDATE passes a table and
            # is checked in _set_data). Static, before anything is evaluated.
            self._check_value_refs([data])
        out = {}
        for k, v in data.items():
            if self._is_expr(v):
                try:
                    v = self._eval_upsert_expr(v['__expr__'], current, {})
                except ValueError:
                    v = self._row_eval(v['__expr__'], table, alias)(current)
            out[k] = v
        return out

    def _row_eval(self, text: str, table: Optional[str], alias: Optional[str] = None,
                  opened: Any = False) -> Any:
        """Compile ``text`` once; return fn(row) evaluating it with the row in scope.

        Raises:
            ValueError: the text is not a valid expression.
        """
        cache = self.__dict__.setdefault('_row_eval_cache', {})
        key = (text, table, alias)
        node = cache.get(key)
        # SQL-DOC-HIDDEN-KEY: on a lax table (``table`` itself, or
        # ``opened`` = a Frame.open value for ORDER BY over output rows) a
        # name no frame resolves reads as NULL.
        opened = self._lax(table) or opened
        if node is None:
            try:
                node = self._compile_where(text, None, lambda p: p)
            except _x.SqlExprError as exc:
                raise ValueError(f"Unsupported SQL expression {text!r}: {exc}") from None
            if len(cache) > 256:
                cache.clear()
            cache[key] = node
        cols = self._table_columns(table)

        def fn(row: Dict[str, Any]) -> Any:
            scope = _x.Scope().push(_x.Frame(alias, table, row, (), cols, opened))
            try:
                return _x.evaluate(node, scope, self._expr_ctx())
            except _x.SqlExprError as exc:
                raise ValueError(f"Cannot evaluate SQL expression {text!r}: {exc}") from None
        return _tick_fn(fn)

    def _positional_columns(self, table: str) -> List[str]:
        """Target columns of a positional INSERT (no column list), in schema order.

        A catalog may refuse (``positional_columns`` hook): the engine's
        security view does so when the caller has hidden columns (SEC-META-B D3).
        """
        hook = getattr(self._catalog, 'positional_columns', None)
        if hook is not None:
            return hook(table)
        return list(self._catalog.get_schema(table).keys())

    def _check_set_targets(self, table: Optional[str], cols: Any) -> None:
        """Single choke point for every SET target (UPDATE, RETURNING UPDATE,
        ON CONFLICT DO UPDATE): a column outside the table's (caller-visible)
        schema raises ``Unknown column`` -- so a hidden column == a missing one.

        Raises:
            ValueError: a target is not a known column.
        """
        known = self._table_columns(table)
        if known is None or (table or '').upper() in self._cte_cache:
            return
        if self._lax(table):
            return  # SQL-DOC-SPARSE-2: a lax table takes new keys (model decides)
        for k in cols:
            if isinstance(k, str) and k.rsplit('.', 1)[-1].lower() not in known:
                raise ValueError(f"Unknown column: {k}")

    def _set_data(self, data: Dict[str, Any], table: Optional[str] = None,
                  alias: Optional[str] = None) -> Any:
        """Constant dict, or a per-row function when any SET value is an expression.

        Raises:
            ValueError: a SET target is not a column of a table with a known schema.
        """
        self._check_set_targets(table, data)
        if any(self._is_expr(v) for v in data.values()):
            # AUD30-UNSET-F3 (a): a masked column on the SET right-hand side.
            self._check_write_refs(table, alias, [self._expr_refs_node(v['__expr__'])
                                                  for v in data.values() if self._is_expr(v)])
            return lambda old: self._coerce_row(
                table, self._resolve_values(data, old, table, alias))
        return self._coerce_row(table, data)

    def _coerce_row(self, table: Optional[str], row: Dict[str, Any]) -> Dict[str, Any]:
        """SQL-layer value coercion before the data model validates a write.

        Mirrors sqlite3 (SQL-BOOL-INT): integer 0/1 into a BOOLEAN column
        becomes False/True, TRUE/FALSE into an INTEGER column becomes 1/0;
        any other int into BOOLEAN raises TypeError (INSERT and UPDATE).
        SQL-UPDATE-TYPECHECK: any other value not of a typed column's type
        is converted with the data_model lossless rules (numeric strings,
        integral floats, int -> float/str) or raises the same TypeError as
        INSERT; untyped (object / non-type spec) and unknown columns pass.
        SQL-INF-REAL: a non-finite float (inf, NaN) into a REAL or INTEGER
        column raises TypeError for INSERT and UPDATE alike, before anything
        is written (fail closed).

        Raises:
            TypeError: a non-finite float targets a numeric column, or an int
                other than 0/1 targets a BOOLEAN column.
        """
        if not table or not row or table.upper() in self._cte_cache:
            return row
        try:
            schema = self._catalog.get_schema(table)
        except Exception:  # noqa: BLE001 - unknown relation: storage decides
            return row
        if not isinstance(schema, dict) or not schema:
            return row
        lower = None
        out = None
        for k, v in row.items():
            if v is None or not isinstance(k, str):
                continue
            t = schema.get(k)
            if t is None:
                if lower is None:
                    lower = {c.lower(): ct for c, ct in schema.items() if isinstance(c, str)}
                t = lower.get(k.rsplit('.', 1)[-1].lower())
            nv = v
            if t is bool:
                if type(v) is int:
                    if v not in (0, 1):
                        # UPDATE does not reach data_model type validation; fail closed here.
                        raise TypeError(f"Field '{k}' expects bool, got int: {v}")
                    nv = bool(v)
            elif t is int or t is float:
                if type(v) is bool:
                    nv = int(v) if t is int else float(v)
                elif t is float and type(v) is int:
                    try:
                        nv = float(v)  # INSERT's int -> float widening (data_model)
                    except OverflowError:
                        raise TypeError(f"Field '{k}' expects float, got int out of float range") from None
                elif isinstance(v, float) and not math.isfinite(v):
                    raise TypeError(f"Field '{k}' expects {t.__name__}, got non-finite float: {v}")
            if t is not None and not isinstance(t, type):
                t = _dm_as_type(t)
            if (nv is v and t is not None and t is not object
                    and not _dm_check_type(v, t)):
                # SQL-UPDATE-TYPECHECK: the INSERT validator's rules and message
                # (data_model _validate_row); UPDATE never reaches it otherwise.
                nv = _dm_convert_value(v, t)
                if nv is None:
                    raise TypeError(f"Field '{k}' expects {t.__name__}, "
                                    f"got {type(v).__name__}: {v!r}")
            if nv is not v:
                if out is None:
                    out = dict(row)
                out[k] = nv
        return row if out is None else out

    def _execute_update(self, plan: Dict[str, Any]) -> int:
        """Execute UPDATE query."""
        table = plan['table']
        data = self._set_data(plan['data'], table, plan.get('table_alias'))

        predicate = self._prematch(table, plan, self._dml_predicate(plan))
        _check_deadline()
        # SQL-TIMEOUT-APPLY: deadline stays active; checked per row in the
        # predicate (a row boundary), a timeout undoes the whole statement.
        return self._execution.update(table, _row_tick_fn(predicate), data)

    def _execute_delete(self, plan: Dict[str, Any]) -> int:
        """Execute DELETE query."""
        table = plan['table']

        predicate = self._prematch(table, plan, self._dml_predicate(plan))
        _check_deadline()
        # SQL-TIMEOUT-APPLY: deadline stays active; checked per row in the
        # predicate (a row boundary), a timeout undoes the whole statement.
        return self._execution.delete(table, _row_tick_fn(predicate))

    def _prematch(self, table: str, plan: Dict[str, Any],
                  predicate: Optional[callable]) -> Optional[callable]:
        """SQL-TIMEOUT-SUBQ: evaluate a subquery-bearing DML WHERE once under
        the statement deadline, before any write (the write phase runs with
        the deadline suspended). Results are memoised by row identity; a row
        that changed since (or is new) is evaluated again as before."""
        if predicate is None or _DEADLINE.get() is None:
            return predicate
        where = self._where_of(plan)
        r = repr(where)
        if 'Subquery(' not in r and "'subquery'" not in r:
            return predicate
        memo: Dict[str, bool] = {}
        rk = self._row_key
        for row in _tick(self._execution.select(table, None)):
            memo[rk(row)] = bool(predicate(row))

        def memo_predicate(row: Dict[str, Any]) -> bool:
            hit = memo.get(rk(row))
            return predicate(row) if hit is None else hit
        return memo_predicate

    @staticmethod
    def _row_key(row: Dict[str, Any]) -> str:
        return repr(sorted(row.items(), key=lambda kv: kv[0]))

    def _snapshot_predicate(self, table: str, predicate: Optional[callable]) -> tuple:
        """Evaluate a DML WHERE over select() copies, outside any write lock.

        Returns (lookup_predicate, matched_rows). The lookup predicate is a pure
        set membership test on row identity, so no subquery runs while storage
        holds the table write lock (Halloween / self-deadlock fix), and the rows
        affected are exactly those matched in the pre-statement snapshot.
        """
        if predicate is None:
            return None, [dict(r) for r in self._execution.select(table, None)]
        matched = [dict(r) for r in self._execution.select(table, predicate)]
        keys = {self._row_key(r) for r in matched}
        if not keys:
            return (lambda r: False), matched
        return (lambda r: self._row_key(r) in keys), matched

    def _frame_cols(self, table: str, cache: Dict[str, Any]) -> Any:
        """Lower-cased (caller-visible) column names of ``table`` (None if unknown)."""
        if table not in cache:
            try:
                cache[table] = {c.lower() for c in self._catalog.get_schema(table)
                                if isinstance(c, str)}
            except Exception:  # noqa: BLE001 - CTE / derived / hidden relation / view
                rel = getattr(self._catalog, 'relation_columns', None)
                try:
                    cache[table] = rel(table) if rel is not None else None
                except Exception:  # noqa: BLE001
                    cache[table] = None
        return cache[table]

    @staticmethod
    def _plan_frame(plan: Dict[str, Any]) -> Dict[str, str]:
        """``{NAME/ALIAS (upper): table}`` of a SELECT plan's FROM and JOINs."""
        fr: Dict[str, str] = {}
        t = plan.get('table')
        if isinstance(t, str) and not plan.get('derived'):
            fr[(plan.get('table_alias') or t).upper()] = t
        for j in plan.get('joins') or ():
            jt = j.get('table') if isinstance(j, dict) else None
            if isinstance(jt, str) and not j.get('derived'):
                fr[(j.get('alias') or jt).upper()] = jt
        return fr

    def _collect_refs(self, node: Any, scopes: List[Dict[str, str]],
                      out: Dict[str, List[str]], seen: set, cache: Dict[str, Any]) -> None:
        """AUD30-UNSET-F3: resolve every ColumnRef (top level and every subquery
        frame, correlated refs through outer frames) to ``out[table] += [col]``."""
        if isinstance(node, _x.ColumnRef):
            if node.name == '*':
                return
            if node.qual is not None:
                q = node.qual.upper()
                for fr in reversed(scopes):
                    if q in fr:
                        out.setdefault(fr[q], []).append(node.name)
                        return
                return
            low = node.name.lower()
            unknown = None
            for fr in reversed(scopes):
                for t in dict.fromkeys(fr.values()):
                    cols = self._frame_cols(t, cache)
                    if cols is not None and low in cols:
                        out.setdefault(t, []).append(node.name)
                        return
                    if cols is None and unknown is None:
                        unknown = t
            if unknown is not None:
                # Round 3: unresolved ref in a frame of unknown shape (e.g. a view
                # whose lineage cannot be derived): the hook decides (fail closed).
                out.setdefault(unknown, []).append(node.name)
            return
        if isinstance(node, _x.Subquery):
            if id(node) in seen:
                return
            seen.add(id(node))
            plan = node.plan
            if plan is None and isinstance(node.sql, str):
                try:
                    plan = self._parse(node.sql)
                except Exception:  # noqa: BLE001 - execution reports it
                    plan = None
            if isinstance(plan, dict):
                self._collect_plan(plan, scopes + [self._plan_frame(plan)], out, seen, cache)
            return
        if isinstance(node, dict):
            for v in node.values():
                self._collect_refs(v, scopes, out, seen, cache)
        elif isinstance(node, (list, tuple)):
            for v in node:
                self._collect_refs(v, scopes, out, seen, cache)
        elif isinstance(node, _x.Node) and hasattr(node, '__dataclass_fields__'):
            for f in node.__dataclass_fields__:
                self._collect_refs(getattr(node, f), scopes, out, seen, cache)

    # Plan keys whose string values are column expressions (subquery frames).
    _REF_TEXT_KEYS = frozenset({'columns', 'column', 'expr', 'aggregates', 'group_by',
                                'order_by', 'having', 'having_sql', 'where_sql'})

    def _collect_plan(self, plan: Any, scopes: List[Dict[str, str]],
                      out: Dict[str, List[str]], seen: set, cache: Dict[str, Any],
                      text_ok: bool = False) -> None:
        """Refs of a subquery plan: AST parts plus projected / aggregated /
        grouped / ordered column texts."""
        if isinstance(plan, dict):
            if plan.get('type') == 'SET_OPERATION' and 'left' in plan and 'right' in plan:
                # A set-operation subquery: each operand resolves in its own
                # frame (outer frames stay visible for correlated refs).
                base = scopes[:-1] if scopes and not scopes[-1] else scopes
                for side in (plan['left'], plan['right']):
                    if isinstance(side, dict):
                        self._collect_plan(side, base + [self._plan_frame(side)],
                                           out, seen, cache)
                return
            for k, v in plan.items():
                if k == 'where_sql' and 'where_ast' in plan:
                    continue
                if k == 'derived' and isinstance(v, dict):
                    # AUD30-UNSET-F3b: a derived table resolves in its own frame.
                    self._collect_plan(v, scopes + [self._plan_frame(v)], out, seen, cache)
                    continue
                if k == 'columns' and cache.get(self._STAR) and scopes:
                    self._expand_star(v, scopes[-1], out, cache)
                self._collect_plan(v, scopes, out, seen, cache, k in self._REF_TEXT_KEYS
                                   or (text_ok and k not in ('alias', 'function', 'table',
                                                             'direction', 'distinct')))
        elif isinstance(plan, (list, tuple)):
            for v in plan:
                self._collect_plan(v, scopes, out, seen, cache, text_ok)
        elif isinstance(plan, str):
            if text_ok and plan.strip() not in ('', '*') and not plan.isdigit():
                text = re.sub(r'\s+AS\s+\w+\s*$', '', plan, flags=re.IGNORECASE)
                self._collect_refs(self._expr_refs_node(text), scopes, out, seen, cache)
        else:
            self._collect_refs(plan, scopes, out, seen, cache)

    _STAR = '\x00star'  # cache flag: expand projected '*' / 'X.*' (INSERT source only)

    def _expand_star(self, cols: Any, frame: Dict[str, str],
                     out: Dict[str, List[str]], cache: Dict[str, Any]) -> None:
        """Projected ``*`` / ``X.*`` of a SELECT reads every column of the frame
        (or of X); an unknown-shape relation sends ``*`` so the hook fails closed."""
        if isinstance(cols, str):
            cols = [cols]
        for c in cols if isinstance(cols, (list, tuple)) else ():
            if not isinstance(c, str):
                continue
            c = c.strip()
            if c == '*':
                tables = list(dict.fromkeys(frame.values()))
            else:
                m = re.fullmatch(r'(\w+)\s*\.\s*\*', c)
                if not m:
                    continue
                t = frame.get(m.group(1).upper())
                tables = [t] if t else []
            for t in tables:
                names = self._frame_cols(t, cache)
                out.setdefault(t, []).extend(sorted(names) if names is not None else ['*'])

    def _check_read_refs(self, sel: Any) -> None:
        """AUD30-UNSET-F3b: an INSERT ... SELECT source must not read a column
        masked for the bound principal (it would copy the mask into real data).
        Every column the SELECT reads, ``*`` / ``X.*`` expanded, nested and
        derived frames included, goes to the catalog ``check_write_refs`` hook."""
        hook = getattr(self._catalog, 'check_write_refs', None)
        if hook is None or not isinstance(sel, dict):
            return
        if sel.get('type') == 'SET_OPERATION':
            # Round 2: every operand (nested set operations too) in its own frame.
            for side in ('left', 'right'):
                if side not in sel:
                    raise PermissionError("set operation operand missing")
                self._check_read_refs(sel[side])
            return
        out: Dict[str, List[str]] = {}
        self._collect_plan(sel, [self._plan_frame(sel)], out, set(), {self._STAR: True})
        for t, cols in out.items():
            hook(t, cols)

    def _check_write_refs(self, table: Optional[str], alias: Optional[str],
                          nodes: Any) -> None:
        """AUD30-UNSET-F3: every column a write predicate / SET expression reads
        (target row, subquery frames, correlated refs) goes to the catalog hook,
        per table it resolves to (raises PermissionError for a masked column)."""
        hook = getattr(self._catalog, 'check_write_refs', None)
        if hook is None or not table:
            return
        top = {table.upper(): table}
        if alias:
            top[alias.upper()] = table
        out: Dict[str, List[str]] = {}
        self._collect_refs(nodes, [top], out, set(), {})
        for t, cols in out.items():
            hook(t, cols)

    def _check_value_refs(self, rows: List[Dict[str, Any]]) -> None:
        """AUD30-UNSET-F3d: every column an INSERT VALUES expression reads
        (scalar subqueries included) goes to the catalog ``check_write_refs``
        hook before any value is evaluated, so a masked value is never stored."""
        hook = getattr(self._catalog, 'check_write_refs', None)
        if hook is None:
            return
        nodes = [self._expr_refs_node(v['__expr__'])
                 for r in rows for v in r.values() if self._is_expr(v)]
        if not nodes:
            return
        out: Dict[str, List[str]] = {}
        self._collect_refs(nodes, [{}], out, set(), {self._STAR: True})
        for t, cols in out.items():
            hook(t, cols)

    def _expr_refs_node(self, text: Any) -> Any:
        """Parsed AST of a SET / ON CONFLICT expression text (None if unparsable)."""
        if not isinstance(text, str):
            return None
        try:
            return self._compile_where(text, None, lambda p: p)
        except Exception:  # noqa: BLE001 - evaluation reports the syntax error
            return None

    def _dml_predicate(self, plan: Dict[str, Any]) -> Optional[callable]:
        """WHERE predicate of an UPDATE/DELETE: the target row is the innermost frame."""
        where = self._where_of(plan)
        if where is None:
            return None
        table = plan['table']
        if isinstance(where, _x.Node):
            self._check_write_refs(table, plan.get('table_alias'), where)
        return self._build_predicate(
            where, (plan.get('table_alias'), table, (), self._table_columns(table)))

    @staticmethod
    def _frame_name(plan: Dict[str, Any]) -> str:
        """Name a SELECT's own FROM frame is referenced by: its alias, else its table."""
        return (plan.get('table_alias') or plan.get('table') or '').upper()

    def _bind_outer(self, node: Any, chain: tuple, shadow: tuple) -> Any:
        """Replace outer-scope column refs (``a.col``) in a subquery tree with values.

        Args:
            node: Parsed WHERE (sub)tree of a subquery.
            chain: Outer frames ``((alias, table, row), ...)``, innermost last.
            shadow: Upper-cased frame names of the subquery and any nested
                subqueries between here and the reference; a reference whose
                prefix is in ``shadow`` belongs to an inner FROM and stays unbound.

        Raises:
            ValueError: if an outer reference names a column the frame row lacks.
        """
        if isinstance(node, list):
            return [self._bind_outer(n, chain, shadow) for n in node]
        if not isinstance(node, dict):
            return node
        if '__expr__' in node and len(node) == 1 and isinstance(node['__expr__'], str):
            m = re.fullmatch(r'\s*(\w+)\.(\w+)\s*', node['__expr__'])
            if m and m.group(1).upper() not in shadow:
                prefix, col = m.group(1), m.group(2)
                for alias, table, row in reversed(chain):
                    if (alias or table or '').upper() == prefix.upper():
                        if col not in row:
                            raise ValueError(f"Unknown column: {prefix}.{col}")
                        return row[col]
            return node
        if node.get('type') == 'SELECT':
            # Nested subquery: its own FROM shadows outer names for its WHERE.
            inner = dict(node)
            if 'where' in node:
                inner['where'] = self._bind_outer(node['where'], chain,
                                                  shadow + (self._frame_name(node),))
            return inner
        return {k: self._bind_outer(v, chain, shadow) for k, v in node.items()}

    @staticmethod
    def _dml_scope(plan: Dict[str, Any]) -> tuple:
        """Outer frame (alias, table) a DML WHERE's correlated subqueries bind against."""
        return (plan.get('table_alias'), plan['table'])

    @staticmethod
    def _relation_rows(rows: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """Rows of a derived relation keyed by bare column names.

        A derived table's output (``SELECT e.id ...``) is a new relation whose
        columns are referenced through the outer alias, so a qualifier from
        the inner query (``e.id``) is dropped unless that would collide.
        """
        out = []
        for row in rows:
            new: Dict[str, Any] = {}
            for k, v in row.items():
                short = k.split('.', 1)[1] if '.' in k else k
                if short != k and (short in row or short in new):
                    new[k] = v
                else:
                    new[short] = v
            out.append(new)
        return out

    def _bound_subquery(self, subquery: Dict[str, Any], scope: Optional[tuple],
                        outer_chain: tuple, row: Dict[str, Any]) -> Dict[str, Any]:
        """Copy of ``subquery`` with outer references bound against ``row``'s frame chain."""
        sub = dict(subquery)
        if scope and 'where' in subquery:
            chain = (*outer_chain, (scope[0], scope[1], row))
            sub['where'] = self._bind_outer(copy.deepcopy(subquery['where']), chain,
                                            (self._frame_name(subquery),))
        return sub

    def _subquery_runner(self, subquery: Dict[str, Any], scope: Optional[tuple],
                         outer_chain: tuple) -> callable:
        """Per-row subquery executor; results are cached by the bound WHERE."""
        cache: Dict[str, List[Dict[str, Any]]] = {}

        def run(row: Dict[str, Any]) -> List[Dict[str, Any]]:
            sub = self._bound_subquery(subquery, scope, outer_chain, row)
            key = repr(sub.get('where'))
            if key not in cache:
                cache[key] = self._execute_select(sub)
            return cache[key]
        return run

    def _legacy_predicate(self, where_clause: Dict[str, Any],
                          scope: Optional[tuple] = None,
                          outer_chain: tuple = ()) -> callable:
        """Legacy dict-tree predicate; still used by CASE (replaced in step 4).

        Args:
            where_clause: Parsed WHERE tree.
            scope: This query's own (alias, table); with the current row it
                becomes the innermost frame for correlated subqueries.
            outer_chain: Frames ``((alias, table, row), ...)`` enclosing this query.
        """
        if where_clause.get('type') == 'expr_compare':
            left, op, right = where_clause['left'], where_clause['operator'], where_clause['right']

            def side(node: Any, row: Dict[str, Any]) -> Any:
                return self._eval_upsert_expr(node['__expr__'], row, {}) if self._is_expr(node) else node
            def expr_pred(row):
                a, b = side(left, row), side(right, row)
                a = self._coerce_temporal(b, a)
                b = self._coerce_temporal(a, b)
                return self._compare3(a, op, b)
            return expr_pred
        # Check if it's a compound condition (AND/OR)
        if 'operator' in where_clause and 'conditions' in where_clause:
            # Compound condition (AND/OR)
            op = where_clause['operator']
            conditions = where_clause['conditions']
            predicates = [self._legacy_predicate(c, scope, outer_chain) for c in conditions]

            # SQL three-valued logic: predicates return True, False or None (unknown).
            if op == 'AND':
                def _and_pred(row):
                    unknown = False
                    for p in predicates:
                        r = p(row)
                        if r is False:
                            return False
                        if r is None:
                            unknown = True
                    return None if unknown else True
                return _and_pred
            elif op == 'OR':
                def _or_pred(row):
                    unknown = False
                    for p in predicates:
                        r = p(row)
                        if r is True:
                            return True
                        if r is None:
                            unknown = True
                    return None if unknown else False
                return _or_pred
            elif op == 'NOT':
                inner = predicates[0]

                def _not_pred(row):
                    r = inner(row)
                    return None if r is None else (not r)
                return _not_pred
            else:
                raise ValueError(f"Unknown operator: {op}")

        # Check for subquery types
        cond_type = where_clause.get('type')

        if cond_type == 'exists':
            # EXISTS / NOT EXISTS
            subquery = where_clause['subquery']
            negated = where_clause.get('negated', False)

            def exists_predicate(row):
                # Bind outer column references, then run the subquery
                # EXISTS only needs the row count: skip projection (SELECT 1)
                sub = self._bound_subquery(subquery, scope, outer_chain, row)
                if not self._is_grouped(sub):
                    sub['columns'] = '*'
                results = self._execute_select(sub)
                has_results = len(results) > 0
                return not has_results if negated else has_results

            return exists_predicate

        elif cond_type == 'in_subquery':
            # col IN (SELECT ...) / col NOT IN (SELECT ...)
            column = where_clause['column']
            subquery = where_clause['subquery']
            negated = where_clause.get('negated', False)

            run = self._subquery_runner(subquery, scope, outer_chain)

            def in_subquery_predicate(row):
                values = [list(r.values())[0] for r in run(row) if r]
                val = self._col(row, column)
                if val is None:
                    return None if values else bool(negated)
                is_in = val in values
                if not is_in and None in values:
                    return None
                return not is_in if negated else is_in

            return in_subquery_predicate

        elif cond_type == 'in_list':
            # col IN (val1, val2, ...) / col NOT IN (...)
            column = where_clause['column']
            values = set(where_clause['values'])
            negated = where_clause.get('negated', False)

            def in_list_predicate(row):
                val = row.get(column)
                if isinstance(val, (_dt.date, _dt.datetime)):
                    cands = {self._coerce_temporal(val, v) for v in values}
                    for c in cands:
                        self._check_tz(val, c)
                    is_in = val in cands
                else:
                    is_in = val in values
                return not is_in if negated else is_in

            return in_list_predicate

        elif cond_type == 'scalar_subquery':
            # col op (SELECT single_value ...)
            column = where_clause['column']
            operator = where_clause['operator']
            subquery = where_clause['subquery']

            run = self._subquery_runner(subquery, scope, outer_chain)

            def scalar_subquery_predicate(row):
                results = run(row)
                if len(results) > 1:
                    raise ValueError("Scalar subquery returned more than one row")
                scalar_value = list(results[0].values())[0] if results and results[0] else None
                return self._compare3(self._col(row, column), operator, scalar_value)

            return scalar_subquery_predicate

        elif cond_type == 'is_null':
            column, negated = where_clause['column'], where_clause.get('negated', False)
            return lambda row: (self._col(row, column) is not None) if negated \
                else (self._col(row, column) is None)

        elif cond_type == 'between':
            column, negated = where_clause['column'], where_clause.get('negated', False)
            low, high = where_clause['low'], where_clause['high']

            def between_predicate(row):
                val = self._col(row, column)
                if val is None or low is None or high is None:
                    return None
                lo = self._coerce_temporal(val, low)
                hi = self._coerce_temporal(val, high)
                self._check_tz(val, lo)
                self._check_tz(val, hi)
                try:
                    inside = lo <= val <= hi
                except TypeError:
                    return None
                return (not inside) if negated else inside
            return between_predicate

        elif cond_type == 'like':
            column, negated = where_clause['column'], where_clause.get('negated', False)
            regex = self._like_regex(where_clause['pattern'])

            def like_predicate(row):
                val = self._col(row, column)
                if val is None:
                    return None
                hit = regex.fullmatch(str(val)) is not None
                return (not hit) if negated else hit
            return like_predicate

        elif 'column' in where_clause:
            # Simple condition
            column = where_clause['column']
            table_prefix = where_clause.get('table')
            operator = where_clause['operator']
            value = where_clause['value']

            # Handle table.column format
            if table_prefix:
                full_column = f"{table_prefix}.{column}"
                # Try both formats
                def check_with_prefix(row):
                    val = row.get(full_column, row.get(column))
                    return self._compare3(val, operator, value)
                return check_with_prefix

            if operator not in ('=', '!=', '<>', '>', '<', '>=', '<='):
                raise ValueError(f"Unknown operator: {operator}")
            return lambda row: self._compare3(row.get(column), operator, value)
        else:
            raise ValueError(f"Invalid WHERE clause: {where_clause}")

    @staticmethod
    def _resolve_column(row: Dict[str, Any], name: str) -> Any:
        """Look up a projected column, resolving ``t.col`` against joined rows.

        Joined rows keep left-table columns unprefixed and prefix right-table
        collisions (``o.id``); so ``t.col`` falls back to ``col``.
        """
        if name in row:
            return row[name]
        if '.' in name:
            return row.get(name.split('.', 1)[1])
        return None

    @staticmethod
    def _col(row: Dict[str, Any], column: str) -> Any:
        """Read ``column`` (``t.col`` falls back to ``col``)."""
        if column in row:
            return row[column]
        if '.' in column:
            return row.get(column.split('.', 1)[1])
        return None

    @staticmethod
    def _like_regex(pattern: Any):
        """Compile a SQL LIKE pattern (``%`` any run, ``_`` one char); non-backtracking, ``.fullmatch`` -> True/None."""
        from services.data_plane.optional.query.fn_limits import like_matcher
        return like_matcher(str(pattern))

    @staticmethod
    def _limit_offset(plan: Dict[str, Any]) -> tuple:
        """``(limit, offset)`` from ``plan`` as validated ints (limit may be None).

        Raises:
            ValueError: a negative or non-integer LIMIT / OFFSET.
        """
        out = []
        for key in ('limit', 'offset'):
            v = plan.get(key)
            if v is None:
                out.append(None if key == 'limit' else 0)
                continue
            if isinstance(v, bool) or not isinstance(v, int):
                if isinstance(v, float) and v.is_integer():
                    v = int(v)
                else:
                    raise ValueError(f"{key.upper()} must be a non-negative integer, got {v!r}")
            if v < 0:
                raise ValueError(f"{key.upper()} must be a non-negative integer, got {v}")
            out.append(v)
        return out[0], out[1]

    def _order_table(self, plan: Dict[str, Any]) -> Any:
        """``Frame.open`` for ORDER BY expressions over output rows: True for
        one lax table, the lax labels of a join, else False (derived tables,
        CTEs, typed tables keep raising)."""
        if plan.get('joins'):
            return self._join_open_labels(plan) or False
        if plan.get('derived'):
            return False
        return self._lax(plan.get('table'))

    def _order_rows(self, rows: List[Dict[str, Any]], order_by: Any,
                    sources: Optional[List[Dict[str, Any]]] = None,
                    alias: Optional[str] = None,
                    table: Any = False) -> List[Dict[str, Any]]:
        """Stable multi-key ORDER BY over output ``rows``.

        Each key is an output ordinal, a name (output column/alias first,
        then the matching ``sources`` row, then a qualified suffix), or an
        expression evaluated with ``sql_expr`` over the source row (output
        names visible too). NULLs sort last for ASC and first for DESC
        unless NULLS FIRST / LAST is given.

        Raises:
            ValueError: ordinal out of range, unknown column, bad expression.
        """
        from services.data_plane.optional.query.sql_parser import normalize_order_by
        items = normalize_order_by(order_by)
        if not rows or not items:
            return rows
        idx = list(range(len(rows)))
        names = list(rows[0].keys())

        def getter(expr: Any) -> Any:
            if isinstance(expr, int) and not isinstance(expr, bool):
                if not 1 <= expr <= len(names):
                    raise ValueError(f"ORDER BY position {expr} is out of range")
                name = names[expr - 1]
                return lambda i: rows[i].get(name)
            if isinstance(expr, str):
                short = expr.split('.', 1)[1] if '.' in expr else expr
                for cand in (expr, short):
                    if cand in rows[0]:
                        return lambda i, c=cand: rows[i].get(c)
                    if sources is not None and any(cand in r for r in sources):
                        return lambda i, c=cand: sources[i].get(c)
                text = expr
            else:
                text = expr['__expr__']
                if text in rows[0]:
                    return lambda i: rows[i].get(text)
            fn = self._row_eval(text, None, alias, opened=table)
            if sources is None:
                return lambda i: fn(rows[i])
            return lambda i: fn({**rows[i], **sources[i]})

        for it in reversed(items):
            get = getter(it['expr'])
            desc = it['desc']
            nf = desc if it['nulls_first'] is None else it['nulls_first']
            keyed = [(i, get(i)) for i in _tick(idx)]
            nulls = [i for i, v in keyed if v is None]
            vals = [i for i, _ in self._sorted_values(
                [(i, v) for i, v in keyed if v is not None], desc)]
            idx = nulls + vals if nf else vals + nulls
        _check_deadline()
        return [rows[i] for i in idx]

    @staticmethod
    def _sort_rows(rows: List[Dict[str, Any]], col: str, reverse: bool,
                   nulls_first: Optional[bool] = None) -> List[Dict[str, Any]]:
        """Sort rows by ``col``. NULLs: last for ASC, first for DESC (PostgreSQL),
        unless ``nulls_first`` (NULLS FIRST / LAST) says otherwise."""
        if nulls_first is None:
            nulls_first = reverse
        nulls = [r for r in rows if r.get(col) is None]
        vals = [r for _, r in SQLQueryService._sorted_values(
            [(r, r[col]) for r in rows if r.get(col) is not None], reverse)]
        return nulls + vals if nulls_first else vals + nulls

    @staticmethod
    def _sorted_values(pairs: List[tuple], reverse: bool) -> List[tuple]:
        """Stable sort of ``(item, value)`` pairs by value.

        Raises:
            ValueError: values of incomparable types (e.g. text and integer).
        """
        try:
            from services.data_plane.optional.query.aggregates import _nan_last_key
            return sorted(pairs, key=lambda t: _nan_last_key(t[1]), reverse=reverse)
        except TypeError:
            kinds = sorted({'str' if isinstance(v, str) else type(v).__name__ for _, v in pairs})
            raise ValueError("ORDER BY cannot compare values of different types: "
                             + ", ".join(kinds)) from None

    @staticmethod
    def _coerce_temporal(other: Any, value: Any) -> Any:
        """Coerce an ISO-8601 string ``value`` to the temporal type of ``other``.

        Rules (fail closed; a str is never compared to a datetime/date):
        - other is ``datetime``: ``value`` parsed with ``datetime.fromisoformat``
          (a date-only string means midnight). A ``date`` value is promoted to
          midnight of that day.
        - other is ``date``: ``value`` parsed with ``date.fromisoformat``; a
          string carrying a time part is rejected.
        - date vs datetime: the date is treated as midnight (00:00) of that day,
          naive, so ``date(2020,1,1) == datetime(2020,1,1)``.
        - naive vs aware datetimes raise ValueError (see ``_check_tz``).

        Raises:
            ValueError: ``value`` is a string that is not valid ISO-8601.
        """
        if isinstance(other, _dt.datetime):
            if isinstance(value, str):
                try:
                    return _dt.datetime.fromisoformat(value.strip())
                except ValueError:
                    raise ValueError(
                        f"Cannot compare datetime with {value!r}: not an ISO-8601 datetime") from None
            if isinstance(value, _dt.date) and not isinstance(value, _dt.datetime):
                return _dt.datetime(value.year, value.month, value.day)
        elif isinstance(other, _dt.date):
            if isinstance(value, str):
                try:
                    return _dt.date.fromisoformat(value.strip())
                except ValueError:
                    raise ValueError(
                        f"Cannot compare date with {value!r}: not an ISO-8601 date") from None
        return value

    @staticmethod
    def _check_tz(a: Any, b: Any) -> None:
        """Raise ValueError when comparing a naive datetime with an aware one."""
        if isinstance(a, _dt.datetime) and isinstance(b, _dt.datetime):
            if (a.tzinfo is None) != (b.tzinfo is None):
                raise ValueError("Cannot compare naive and timezone-aware datetimes")

    @staticmethod
    def _compare3(val: Any, operator: str, value: Any) -> Optional[bool]:
        """SQL comparison: None (unknown) if either side is NULL or types don't compare."""
        if val is None or value is None:
            return None
        value = SQLQueryService._coerce_temporal(val, value)
        val = SQLQueryService._coerce_temporal(value, val)
        SQLQueryService._check_tz(val, value)
        try:
            if operator == '=':
                return val == value
            if operator in ('!=', '<>'):
                return val != value
            if operator == '>':
                return val > value
            if operator == '<':
                return val < value
            if operator == '>=':
                return val >= value
            if operator == '<=':
                return val <= value
        except TypeError:
            return None
        raise ValueError(f"Unknown operator: {operator}")

    def _compare(self, val: Any, operator: str, value: Any) -> bool:
        """Compare values with given operator."""
        if val is None:
            return False
        if operator == '=':
            return val == value
        elif operator == '!=':
            return val != value
        elif operator == '>':
            return val > value
        elif operator == '<':
            return val < value
        elif operator == '>=':
            return val >= value
        elif operator == '<=':
            return val <= value
        return False
