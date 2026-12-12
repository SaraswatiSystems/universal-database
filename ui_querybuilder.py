"""Pure query-builder helper for the Web UI (UI2-2b).

``compile_spec(spec, schema) -> (sql, params)`` turns a structured,
JSON-shaped query spec into one SELECT for ``DatabaseEngine.execute_sql(q,
params)``. No engine access, no I/O.

Spec keys (anything else is refused, fail closed)::

    table      str, required
    columns    [col, ...]                         plain projected columns
    aggregates [{"fn": fn, "col": col}, ...]      fn in AGG_FNS; col may be
                                                  omitted / "*" for count only
    filters    [{"col": c, "op": op, "value": v}] op in FILTER_OPS, ANDed,
                                                  at most MAX_FILTERS
    group_by   [col, ...]
    order_by   [col | alias | {"col": x, "dir": "asc"|"desc"}, ...]
    limit      int, 0 < limit <= MAX_LIMIT

At least one of ``columns`` / ``aggregates`` is required.

Identifiers: the engine's SQL dialect accepts double-quoted column names but
NOT a double-quoted table name (``FROM "t"`` is a syntax error), so quoting
cannot be applied uniformly. Instead every identifier must (1) exist in the
passed schema and (2) match ``\\A[A-Za-z_][A-Za-z0-9_]*\\Z`` and not be a keyword of
any engine SQL parser (see KEYWORD_SOURCES), and be <= 128 chars; it is then emitted bare. Together these make quoting unnecessary:
no identifier can contain a quote, space, operator or comment marker.

Values: never interpolated; every value becomes a ``?`` parameter.

Aggregate aliases are ``<fn>_<col>`` (``count_all`` for COUNT(*)). An alias
that collides with a schema column of the table is refused. ``count_distinct``
compiles to ``COUNT(DISTINCT col)`` (supported by the engine).

Semantics notes for callers: NULLs sort as the largest value (ASC -> last,
DESC -> first, PostgreSQL style) and LIKE is case-sensitive.
"""
import re
from typing import Any, Dict, Iterable, List, Mapping, Tuple

AGG_FNS = {
    "count": "COUNT", "sum": "SUM", "avg": "AVG", "min": "MIN", "max": "MAX",
    "count_distinct": "COUNT",
}
FILTER_OPS = {"=", "!=", "<", "<=", ">", ">=", "in", "like", "is_null",
              "is_not_null"}
SPEC_KEYS = {"table", "columns", "aggregates", "filters", "group_by",
             "order_by", "limit"}
MAX_LIMIT = 10000
MAX_FILTERS = 20
MAX_IN_ITEMS = 100
MAX_ITEMS = 100  # columns / aggregates / group_by / order_by entries each
MAX_STR_VALUE = 4096
MAX_IDENT_LEN = 128

_IDENT_RE = re.compile(r"\A[A-Za-z_][A-Za-z0-9_]*\Z")
_FLOOR_KEYWORDS = {
    "select", "from", "where", "group", "by", "order", "limit", "offset",
    "and", "or", "not", "in", "is", "null", "like", "as", "asc", "desc",
    "distinct", "having", "join", "on", "union", "insert", "update",
    "delete", "drop", "create", "table", "into", "values", "set", "all",
    "case", "when", "then", "else", "end", "between", "exists", "true",
    "false", "count", "sum", "avg", "min", "max", "returning", "with",
    "intersect", "except", "any", "some", "escape", "window", "rollup",
    "cube", "grouping", "sets", "over", "partition",
}

# Engine parser keyword sources: (module, attribute). The reserved set is
# their union plus the floor, so a word any engine parser treats as a keyword
# can never be emitted as a bare identifier.
KEYWORD_SOURCES = (
    ("services.data_plane.optional.query.sql_expr", "KEYWORDS"),
    ("services.data_plane.optional.query.sql_parser", "SQLParser.JOIN_KEYWORDS"),
    ("services.data_plane.optional.query.recursive_descent_parser", "_KEYWORDS"),
    ("engine.sql_ddl", "_RESERVED"),
)
KEYWORD_IMPORT_ERRORS: List[str] = []


def _load_keywords() -> frozenset:
    """Union of the engine parser keyword sets and the floor list (lower-case).

    Missing modules fall back to the floor and are recorded in
    KEYWORD_IMPORT_ERRORS (the test suite asserts it is empty)."""
    import importlib
    words = set(_FLOOR_KEYWORDS)
    for mod_name, attr in KEYWORD_SOURCES:
        try:
            obj: Any = importlib.import_module(mod_name)
            for part in attr.split("."):
                obj = getattr(obj, part)
            words.update(str(w).lower() for w in obj)
        except Exception as e:  # pragma: no cover - defensive fallback
            KEYWORD_IMPORT_ERRORS.append(f"{mod_name}.{attr}: {type(e).__name__}: {e}")
    return frozenset(words)


_KEYWORDS: frozenset = frozenset()


def reserved_words() -> frozenset:
    """The reserved identifier set (loaded lazily on first use)."""
    global _KEYWORDS
    if not _KEYWORDS:
        _KEYWORDS = _load_keywords()
    return _KEYWORDS


class QuerySpecError(ValueError):
    """Raised for any spec that is not accepted."""


def _ident(name: Any, what: str) -> str:
    if not isinstance(name, str) or not _IDENT_RE.match(name):
        raise QuerySpecError(f"invalid {what} identifier")
    if len(name) > MAX_IDENT_LEN:
        raise QuerySpecError(f"{what} identifier longer than {MAX_IDENT_LEN}")
    if name.lower() in reserved_words():
        raise QuerySpecError(f"reserved word not allowed in {what} identifier")
    return name


def _list(spec: Mapping[str, Any], key: str) -> List[Any]:
    val = spec.get(key)
    if val is None:
        return []
    if not isinstance(val, list):
        raise QuerySpecError(f"'{key}' must be a list")
    if len(val) > MAX_ITEMS:
        raise QuerySpecError(f"'{key}' has more than {MAX_ITEMS} entries")
    return val


def _scalar(v: Any, where: str) -> Any:
    if isinstance(v, bool) or v is None or not isinstance(v, (int, float, str)):
        raise QuerySpecError(f"{where}: value must be a number or string")
    if isinstance(v, float) and (v != v or v in (float('inf'), float('-inf'))):
        raise QuerySpecError(f"{where}: NaN/Infinity is not allowed")
    if isinstance(v, str) and len(v) > MAX_STR_VALUE:
        raise QuerySpecError(f"{where}: string value too long")
    return v


def compile_spec(spec: Mapping[str, Any],
                 schema: Mapping[str, Iterable[str]]) -> Tuple[str, List[Any]]:
    """Compile a query spec into ``(sql, params)``.

    Args:
        spec: the query spec (see module docstring).
        schema: ``{table: columns}`` where columns is any iterable of column
            names (a list, or a ``{col: type}`` dict). Only tables/columns the
            caller may see should be passed; nothing else is accepted.

    Returns:
        ``(sql, params)`` for ``execute_sql(sql, params)``.

    Raises:
        QuerySpecError: on any unknown key, op, fn, identifier or bad value.
    """
    if not isinstance(spec, Mapping):
        raise QuerySpecError("spec must be an object")
    if not isinstance(schema, Mapping):
        raise QuerySpecError("schema must be a mapping")
    unknown = set(spec) - SPEC_KEYS
    if unknown:
        raise QuerySpecError("unknown spec keys")

    table = _ident(spec.get("table"), "table")
    if table not in schema:
        raise QuerySpecError("unknown table")
    cols_raw = schema[table]
    if isinstance(cols_raw, (str, bytes)):
        raise QuerySpecError("schema columns must be a collection")
    table_cols = set(cols_raw)

    def col(name: Any, what: str) -> str:
        c = _ident(name, what)
        if c not in table_cols:
            raise QuerySpecError(f"unknown {what}")
        return c

    params: List[Any] = []
    columns = [col(c, "column") for c in _list(spec, "columns")]
    if len(set(columns)) != len(columns):
        raise QuerySpecError("duplicate column in 'columns'")

    select: List[str] = list(columns)
    aliases: List[str] = []
    for i, agg in enumerate(_list(spec, "aggregates")):
        if not isinstance(agg, Mapping):
            raise QuerySpecError(f"aggregate #{i} must be an object")
        extra = set(agg) - {"fn", "col"}
        if extra:
            raise QuerySpecError(f"aggregate #{i}: unknown keys")
        fn = agg.get("fn")
        if not isinstance(fn, str) or fn not in AGG_FNS:
            raise QuerySpecError(f"aggregate #{i}: unknown fn")
        c = agg.get("col")
        if c is None or c == "*":
            if fn != "count":
                raise QuerySpecError(f"aggregate #{i}: '{fn}' needs a column")
            expr, alias = "COUNT(*)", "count_all"
        else:
            c = col(c, "aggregate column")
            inner = f"DISTINCT {c}" if fn == "count_distinct" else c
            expr, alias = f"{AGG_FNS[fn]}({inner})", f"{fn}_{c}"
        if alias in table_cols:
            raise QuerySpecError(f"aggregate #{i}: alias collides with a column")
        if alias in aliases:
            raise QuerySpecError(f"aggregate #{i}: duplicate aggregate")
        aliases.append(alias)
        select.append(f"{expr} AS {alias}")
    if not select:
        raise QuerySpecError("spec needs 'columns' or 'aggregates'")

    group_by = [col(c, "group_by column") for c in _list(spec, "group_by")]
    if len(set(group_by)) != len(group_by):
        raise QuerySpecError("duplicate column in 'group_by'")
    if aliases and columns:
        missing = [c for c in columns if c not in group_by]
        if missing:
            raise QuerySpecError(
                "selected columns must be in group_by when aggregating")
    if group_by and not aliases:
        missing = [c for c in columns if c not in group_by]
        if missing:
            raise QuerySpecError("selected columns are not in group_by")

    where: List[str] = []
    filters = _list(spec, "filters")
    if len(filters) > MAX_FILTERS:
        raise QuerySpecError(f"more than {MAX_FILTERS} filters")
    for i, f in enumerate(filters):
        if not isinstance(f, Mapping):
            raise QuerySpecError(f"filter #{i} must be an object")
        extra = set(f) - {"col", "op", "value"}
        if extra:
            raise QuerySpecError(f"filter #{i}: unknown keys")
        c = col(f.get("col"), "filter column")
        op = f.get("op")
        if not isinstance(op, str) or op not in FILTER_OPS:
            raise QuerySpecError(f"filter #{i}: unknown op")
        where_i = f"filter #{i}"
        if op in ("is_null", "is_not_null"):
            if f.get("value") is not None:
                raise QuerySpecError(f"{where_i}: '{op}' takes no value")
            where.append(f"{c} IS {'NOT ' if op == 'is_not_null' else ''}NULL")
        elif op == "in":
            vals = f.get("value")
            if not isinstance(vals, list) or not vals:
                raise QuerySpecError(f"{where_i}: 'in' needs a non-empty list")
            if len(vals) > MAX_IN_ITEMS:
                raise QuerySpecError(f"{where_i}: 'in' list over {MAX_IN_ITEMS} items")
            vals = [_scalar(v, where_i) for v in vals]
            if len({isinstance(v, str) for v in vals}) > 1:
                # the engine refuses str-vs-number comparisons at run time
                raise QuerySpecError(f"{where_i}: 'in' list mixes strings and numbers")
            params.extend(vals)
            where.append(f"{c} IN ({', '.join('?' * len(vals))})")
        else:
            v = _scalar(f.get("value"), where_i)
            if op == "like" and not isinstance(v, str):
                raise QuerySpecError(f"{where_i}: 'like' needs a string")
            params.append(v)
            where.append(f"{c} {'LIKE' if op == 'like' else op} ?")

    order: List[str] = []
    orderable = set(columns) | set(aliases)
    for i, o in enumerate(_list(spec, "order_by")):
        direction = "ASC"
        if isinstance(o, Mapping):
            extra = set(o) - {"col", "dir"}
            if extra:
                raise QuerySpecError(f"order_by #{i}: unknown keys")
            d = o.get("dir", "asc")
            if not isinstance(d, str) or d.lower() not in ("asc", "desc"):
                raise QuerySpecError(f"order_by #{i}: bad dir")
            direction, o = d.upper(), o.get("col")
        name = _ident(o, "order_by")
        if name not in orderable:
            raise QuerySpecError(
                "order_by column must be a selected column or aggregate alias")
        order.append(f"{name} {direction}")

    sql = f"SELECT {', '.join(select)} FROM {table}"
    if where:
        sql += " WHERE " + " AND ".join(where)
    if group_by:
        sql += " GROUP BY " + ", ".join(group_by)
    if order:
        sql += " ORDER BY " + ", ".join(order)
    if "limit" in spec and spec["limit"] is not None:
        lim = spec["limit"]
        if isinstance(lim, bool) or not isinstance(lim, int) or not 0 < lim <= MAX_LIMIT:
            raise QuerySpecError(f"limit must be an integer in 1..{MAX_LIMIT}")
        sql += f" LIMIT {int(lim)}"
    return sql, params
