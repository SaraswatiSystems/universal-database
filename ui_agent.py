"""Agent policy helpers (UI2-8a): scope, guardrails, statement checks, rate limit.

Pure module: no engine instance, no storage, no I/O. The gateway calls these
BEFORE the facade (WEB_UI_V2.md section 11, agent token model). Everything is
a closed list and fails closed: anything this module cannot tokenise strictly,
classify or attribute to an allowed table is denied with a reason code.

The tokenizer follows ``ui_observe.tables_in_pattern``: ASCII identifiers,
single-quoted strings, numbers, ``?``/``:name`` params and a fixed operator
set; anything else (comments, quoted identifiers, non-ASCII, backslashes)
makes the statement unparseable. The reserved-word set is the engine parsers'
own keyword sets (``ui_querybuilder.reserved_words``, FAILED_ATTEMPTS UI2-2b),
never a hand-written list. Table detection over-matches on purpose (like the
UI2-4c slow-query extractor): every identifier that names a known table or
starts with ``__`` counts as referenced, so a string-free mention of a denied
table anywhere denies.
"""

import math
import re
import time
from typing import Any, Callable, Dict, Iterable, List, Mapping, Optional, Set, Tuple

from ui_querybuilder import reserved_words

__all__ = [
    "AgentPolicyError", "REASONS", "OPS", "SCOPE_FIELDS", "TABLE_SCOPE_FIELDS",
    "GUARDRAIL_FIELDS", "validate_scope", "validate_guardrails",
    "check_statement", "TokenBucket", "mcp_tool_catalog",
]

MAX_IDENT_LEN = 128
MAX_TABLES = 256
MAX_COLUMNS = 1024
HARD_MAX_STATEMENT_LEN = 16384
MAX_PAREN_DEPTH = 64
MAX_PARAMS = 1000
MAX_PARAM_STR = 65536

OPS = ("select", "insert", "update", "delete")
WRITE_OPS = frozenset({"insert", "update", "delete"})

REASONS = frozenset({
    "ok", "invalid_scope", "invalid_guardrails", "invalid_schema_info",
    "not_a_string", "empty", "too_long", "unparseable", "multi_statement",
    "forbidden_statement", "write_not_allowed", "op_not_allowed",
    "table_not_allowed", "internal_table", "schema_qualified",
    "cte_shadows_table", "column_denied", "star_denied", "require_where",
    "bad_params", "function_not_allowed",
})

SCOPE_FIELDS = frozenset({"tables", "read_only", "functions"})
SCHEMA_INFO_FIELDS = frozenset({"tables", "views", "udfs"})
MAX_VIEW_DEPTH = 32

# Removed after a CPU audit (fix-verifier fv8a2): ROUND (int ** huge
# decimals: round(5, -10**7) takes seconds), TRUNC/TRUNCATE (10**decimals
# unbounded). Kept entries are O(input) or float-only (POW/POWER use
# math.pow, which raises OverflowError instead of growing). No regex, repeat,
# pad or date-arithmetic functions are listed.
# Read-only, pure built-ins (subset of sql_expr.DEFAULT_FUNCTIONS, the
# execution aggregates and functions.FunctionRegistry). Anything else,
# including every UDF name, is denied. Scope ``functions`` can only narrow it.
SAFE_FUNCTIONS = frozenset({
    # aggregates
    "count", "sum", "avg", "min", "max",
    # sql_expr.DEFAULT_FUNCTIONS
    "upper", "lower", "length", "abs", "substr", "coalesce", "ifnull", "nullif",
    # FunctionRegistry string / math / date / conditional
    "len", "substring", "trim", "ltrim", "rtrim", "concat", "reverse",
    "ceil", "ceiling", "floor", "mod", "pow", "power", "sqrt", "sign",
    "greatest", "least", "nvl", "iif", "cast",
    "year", "month", "day", "dayofmonth", "hour", "minute", "second",
})
# Keywords that may legitimately be followed by "(" without being a call.
_PAREN_KEYWORDS = frozenset({
    "in", "exists", "values", "any", "some", "all", "as", "over", "using", "on",
    "and", "or", "not", "when", "then", "else", "from", "join", "select", "where",
    "by", "having", "case", "is", "like", "between", "returning",
    "set", "union", "intersect", "except", "distinct", "limit", "offset", "end",
    "with", "recursive", "into", "update", "delete", "insert", "escape",
})
TABLE_SCOPE_FIELDS = frozenset({"ops", "columns", "deny_columns"})

# name -> (kind, lo, hi, default)
GUARDRAIL_FIELDS: Dict[str, Tuple[str, float, float, Any]] = {
    "max_rows": ("int", 1, 100000, 1000),
    "max_affected_rows": ("int", 0, 10000, 100),
    "require_where": ("bool", 0, 0, True),
    "rate_per_minute": ("num", 0.001, 6000, 60),
    "burst": ("int", 1, 1000, 10),
    "statement_timeout_ms": ("int", 1, 60000, 5000),
    "max_statement_len": ("int", 1, HARD_MAX_STATEMENT_LEN, 8192),
}

_IDENT_RE = re.compile(r"\A[A-Za-z_][A-Za-z0-9_]*\Z")
_TOKEN_RE = re.compile(
    r"(?P<ws>[ \t\r\n]+)"
    r"|(?P<comment>--|/\*|\*/|#)"
    r"|(?P<str>'(?:[^'\\]|'')*')"
    r"|(?P<num>[0-9]+(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?)"
    r"|(?P<ident>[A-Za-z_][A-Za-z0-9_]*)"
    r"|(?P<param>\?|:[A-Za-z_][A-Za-z0-9_]*)"
    r"|(?P<op><=|>=|<>|!=|\|\||==|[-+*/%<>=(),.;])")

# Words that classify a statement as something other than plain DML/SELECT.
# Any occurrence anywhere (outside string literals) denies.
_FORBIDDEN = frozenset({
    "create", "drop", "alter", "truncate", "rename", "pragma", "vacuum",
    "explain", "analyze", "reindex", "begin", "commit", "rollback",
    "savepoint", "release", "start", "end_transaction", "transaction",
    "attach", "detach", "grant", "revoke", "replace", "merge", "upsert",
    "call", "exec", "execute", "copy", "load", "import", "export", "lock",
    "unlock", "show", "describe", "use", "declare", "do", "conflict",
    "into_outfile", "outfile", "dumpfile",
})
_DML = ("insert", "update", "delete")
_STAR_PREV = frozenset({"select", "distinct", "all", ",", ".", "returning"})


class AgentPolicyError(ValueError):
    """Invalid scope or guardrails; ``code`` is a member of REASONS."""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code


# --------------------------------------------------------------------------
# scope / guardrails
# --------------------------------------------------------------------------

def _ident_ok(name: Any) -> bool:
    return isinstance(name, str) and len(name) <= MAX_IDENT_LEN and bool(_IDENT_RE.match(name))


def _name_list(raw: Any, what: str) -> List[str]:
    if not isinstance(raw, (list, tuple)) or len(raw) > MAX_COLUMNS:
        raise AgentPolicyError("invalid_scope", f"{what} must be a list")
    out: List[str] = []
    for c in raw:
        if not _ident_ok(c):
            raise AgentPolicyError("invalid_scope", f"invalid {what} entry: {c!r}")
        if c.lower() not in {x.lower() for x in out}:
            out.append(c)
    return out


def validate_scope(scope: Any) -> Dict[str, Any]:
    """Validate an agent scope and return a normalised copy.

    Shape (closed; unknown fields refused)::

        {"tables": {name: {"ops": [select|insert|update|delete, ...],
                           "columns": [...]        # optional allowlist
                           "deny_columns": [...]}}, # optional
         "read_only": bool}                         # default True

    Raises:
        AgentPolicyError: code ``invalid_scope``.
    """
    if not isinstance(scope, Mapping):
        raise AgentPolicyError("invalid_scope", "scope must be an object")
    unknown = set(scope) - SCOPE_FIELDS
    if unknown:
        raise AgentPolicyError("invalid_scope", f"unknown scope field(s): {sorted(map(str, unknown))}")
    tables = scope.get("tables")
    if not isinstance(tables, Mapping) or len(tables) > MAX_TABLES:
        raise AgentPolicyError("invalid_scope", "scope.tables must be an object")
    read_only = scope.get("read_only", True)
    if not isinstance(read_only, bool):
        raise AgentPolicyError("invalid_scope", "scope.read_only must be a boolean")
    out_tables: Dict[str, Dict[str, Any]] = {}
    seen: Set[str] = set()
    for name, spec in tables.items():
        if not _ident_ok(name) or name.startswith("__"):
            raise AgentPolicyError("invalid_scope", f"invalid table name: {name!r}")
        if name.lower() in seen:
            raise AgentPolicyError("invalid_scope", f"duplicate table: {name!r}")
        seen.add(name.lower())
        if not isinstance(spec, Mapping):
            raise AgentPolicyError("invalid_scope", f"table {name!r} spec must be an object")
        unknown = set(spec) - TABLE_SCOPE_FIELDS
        if unknown:
            raise AgentPolicyError("invalid_scope", f"unknown table field(s): {sorted(map(str, unknown))}")
        ops = spec.get("ops")
        if not isinstance(ops, (list, tuple)) or not ops:
            raise AgentPolicyError("invalid_scope", f"table {name!r} ops must be a non-empty list")
        norm_ops: List[str] = []
        for op in ops:
            if not isinstance(op, str) or op not in OPS:
                raise AgentPolicyError("invalid_scope", f"unknown op: {op!r}")
            if op not in norm_ops:
                norm_ops.append(op)
        if read_only and any(o in WRITE_OPS for o in norm_ops):
            raise AgentPolicyError("invalid_scope", "write op in a read-only scope")
        entry: Dict[str, Any] = {"ops": norm_ops}
        if "columns" in spec:
            entry["columns"] = _name_list(spec["columns"], "columns")
        entry["deny_columns"] = _name_list(spec.get("deny_columns", []), "deny_columns")
        out_tables[name] = entry
    funcs = sorted(SAFE_FUNCTIONS)
    if "functions" in scope:
        raw = scope["functions"]
        if not isinstance(raw, (list, tuple)) or len(raw) > len(SAFE_FUNCTIONS):
            raise AgentPolicyError("invalid_scope", "scope.functions must be a list")
        funcs = []
        for f in raw:
            if not isinstance(f, str) or f.lower() not in SAFE_FUNCTIONS:
                raise AgentPolicyError("invalid_scope", f"function not allowed in scope: {f!r}")
            if f.lower() not in funcs:
                funcs.append(f.lower())
    return {"tables": out_tables, "read_only": read_only, "functions": funcs}


def validate_guardrails(g: Any) -> Dict[str, Any]:
    """Validate guardrails and return a copy with defaults filled in.

    Closed field list (GUARDRAIL_FIELDS); unknown fields, wrong types
    (bool is not a number), non-finite or out-of-range values are refused.

    Raises:
        AgentPolicyError: code ``invalid_guardrails``.
    """
    if g is None:
        g = {}
    if not isinstance(g, Mapping):
        raise AgentPolicyError("invalid_guardrails", "guardrails must be an object")
    unknown = set(g) - set(GUARDRAIL_FIELDS)
    if unknown:
        raise AgentPolicyError("invalid_guardrails", f"unknown guardrail field(s): {sorted(map(str, unknown))}")
    out: Dict[str, Any] = {}
    for key, (kind, lo, hi, default) in GUARDRAIL_FIELDS.items():
        val = g.get(key, default)
        if kind == "bool":
            if not isinstance(val, bool):
                raise AgentPolicyError("invalid_guardrails", f"{key} must be a boolean")
        else:
            if isinstance(val, bool) or not isinstance(val, (int, float)):
                raise AgentPolicyError("invalid_guardrails", f"{key} must be a number")
            if isinstance(val, float) and not math.isfinite(val):
                raise AgentPolicyError("invalid_guardrails", f"{key} must be finite")
            if kind == "int" and not isinstance(val, int):
                if not float(val).is_integer():
                    raise AgentPolicyError("invalid_guardrails", f"{key} must be an integer")
                val = int(val)
            if not (lo <= val <= hi):
                raise AgentPolicyError("invalid_guardrails", f"{key} out of range [{lo}, {hi}]")
        out[key] = val
    return out


# --------------------------------------------------------------------------
# statement check
# --------------------------------------------------------------------------

def _tokenize(sql: str) -> Optional[List[Tuple[str, str]]]:
    out: List[Tuple[str, str]] = []
    pos, n = 0, len(sql)
    while pos < n:
        m = _TOKEN_RE.match(sql, pos)
        if m is None:
            return None
        pos = m.end()
        kind = m.lastgroup or ""
        if kind == "comment":
            return None
        if kind != "ws":
            tok = m.group()
            if kind == "ident" and len(tok) > MAX_IDENT_LEN:
                return None
            out.append((kind, tok))
    return out


def _deny(code: str, **extra: Any) -> Dict[str, Any]:
    res = {"allow": False, "reason": code}
    res.update(extra)
    return res


def _check_params(params: Any, n_qmarks: int, names: Set[str]) -> bool:
    def scalar(v: Any) -> bool:
        if v is None or isinstance(v, (bool, int)):
            return True
        if isinstance(v, float):
            return math.isfinite(v)
        return isinstance(v, str) and len(v) <= MAX_PARAM_STR
    if params is None:
        return n_qmarks == 0 and not names
    if isinstance(params, (list, tuple)):
        return (not names and len(params) == n_qmarks and len(params) <= MAX_PARAMS
                and all(scalar(v) for v in params))
    if isinstance(params, Mapping):
        return (n_qmarks == 0 and len(params) <= MAX_PARAMS
                and all(isinstance(k, str) for k in params)
                and set(params) == names and all(scalar(v) for v in params.values()))
    return False


def _parse_ctes(toks: List[Tuple[str, str]],
                low: List[str]) -> Optional[Tuple[List[str], int, Set[int]]]:
    """Names defined by a leading WITH clause and the index after it."""
    i = 1
    if i < len(low) and low[i] == "recursive":
        i += 1
    names: List[str] = []
    positions: Set[int] = set()
    while True:
        if i >= len(toks) or toks[i][0] != "ident" or low[i] in reserved_words():
            return None
        names.append(toks[i][1])
        positions.add(i)
        i += 1
        if i < len(toks) and toks[i][1] == "(":  # column list
            while i < len(toks) and toks[i][1] != ")":
                i += 1
            i += 1
        if i >= len(low) or low[i] != "as":
            return None
        i += 1
        if i >= len(toks) or toks[i][1] != "(":
            return None
        depth = 0
        while i < len(toks):
            if toks[i][1] == "(":
                depth += 1
            elif toks[i][1] == ")":
                depth -= 1
                if depth == 0:
                    break
            i += 1
        if depth != 0:
            return None
        i += 1
        if i < len(toks) and toks[i][1] == ",":
            i += 1
            continue
        return names, i, positions


def _parse_schema_info(info: Any) -> Optional[Tuple[Dict[str, Tuple[str, List[str]]],
                                                    Dict[str, List[str]], Set[str]]]:
    if not isinstance(info, Mapping) or set(info) - SCHEMA_INFO_FIELDS \
            or not isinstance(info.get("tables"), Mapping):
        return None
    schema: Dict[str, Tuple[str, List[str]]] = {}
    views: Dict[str, List[str]] = {}
    udfs: Set[str] = set()
    try:
        tables = info["tables"]
        if len(tables) > 100000:
            return None
        for t, cols in tables.items():
            if not isinstance(t, str) or isinstance(cols, (str, bytes)):
                return None
            col_list = list(cols)
            if not all(isinstance(c, str) for c in col_list):
                return None
            schema[t.lower()] = (t, col_list)
        raw_views = info.get("views", {})
        if not isinstance(raw_views, Mapping):
            return None
        for v, bases in raw_views.items():
            if not isinstance(v, str) or isinstance(bases, (str, bytes)):
                return None
            b = list(bases)
            if not b or not all(isinstance(x, str) for x in b):
                return None
            views[v.lower()] = [x.lower() for x in b]
        raw_udfs = info.get("udfs", [])
        if isinstance(raw_udfs, (str, bytes, Mapping)):
            return None
        for u in raw_udfs:
            if not isinstance(u, str):
                return None
            udfs.add(u.lower())
    except TypeError:
        return None
    return schema, views, udfs


def _expand_view(name: str, views: Mapping[str, List[str]]) -> Optional[Set[str]]:
    """All base tables and views under ``name``; None on a cycle or too deep."""
    out: Set[str] = set()

    def walk(v: str, path: Tuple[str, ...]) -> bool:
        if v in path or len(path) > MAX_VIEW_DEPTH:
            return False
        for b in views[v]:
            out.add(b)
            if b in views and not walk(b, path + (v,)):
                return False
        return True
    return out if walk(name, ()) else None


def check_statement(sql: Any, params: Any, scope: Any, guardrails: Any,
                    schema_info: Any) -> Dict[str, Any]:
    """Decide whether an agent may run ``sql`` (fail closed).

    Args:
        sql: one SQL statement (a single trailing ``;`` is tolerated).
        params: None, a list (``?`` placeholders) or a dict (``:name``).
        scope: see validate_scope.
        guardrails: see validate_guardrails.
        schema_info: ``{"tables": {name: [column, ...]},   # tables AND views
                        "views": {view: [base table/view, ...]},
                        "udfs": [registered UDF name, ...]}``
            (closed fields). A view is allowed only if every base (expanded
            recursively) is in scope with select and has no denied columns.

    Returns:
        ``{"allow": bool, "reason": code, ...}``. On allow also ``op``
        (select|insert|update|delete), ``tables`` (sorted canonical names),
        ``max_rows`` and ``max_affected_rows`` for the caller to enforce.
    """
    try:
        sc = validate_scope(scope)
    except AgentPolicyError:
        return _deny("invalid_scope")
    try:
        gr = validate_guardrails(guardrails)
    except AgentPolicyError:
        return _deny("invalid_guardrails")
    parsed_schema = _parse_schema_info(schema_info)
    if parsed_schema is None:
        return _deny("invalid_schema_info")
    schema, views, udfs = parsed_schema

    if not isinstance(sql, str):
        return _deny("not_a_string")
    if len(sql) > gr["max_statement_len"]:
        return _deny("too_long")
    toks = _tokenize(sql)
    if toks is None:
        return _deny("unparseable")
    if toks and toks[-1][1] == ";":
        toks = toks[:-1]
    if not toks:
        return _deny("empty")
    if any(v == ";" for _, v in toks):
        return _deny("multi_statement")
    low = [v.lower() if k == "ident" else v for k, v in toks]
    idents = [(i, low[i]) for i, (k, _) in enumerate(toks) if k == "ident"]

    # paren balance
    depth = 0
    for v in low:
        depth += (v == "(") - (v == ")")
        if depth < 0 or depth > MAX_PAREN_DEPTH:
            return _deny("unparseable")
    if depth:
        return _deny("unparseable")

    if any(w in _FORBIDDEN for _, w in idents):
        return _deny("forbidden_statement")

    # classify
    ctes: List[str] = []
    cte_pos: Set[int] = set()
    body = 0
    if low[0] == "with":
        parsed = _parse_ctes(toks, low)
        if parsed is None:
            return _deny("unparseable")
        ctes, body, cte_pos = parsed
        if body >= len(low):
            return _deny("unparseable")
    # function calls: identifier followed by "(" (UDFs shadow built-ins).
    # Defence in depth: a UDF name followed by "(" denies in ANY position.
    for i, w in idents:
        if i + 1 < len(toks) and toks[i + 1][1] == "(" and w in udfs:
            return _deny("function_not_allowed")
    allowed_funcs = set(sc["functions"])
    for i, w in idents:
        if i + 1 >= len(toks) or toks[i + 1][1] != "(":
            continue
        if i in cte_pos or (i > 0 and low[i - 1] == "into"):
            continue  # exact: CTE name at its definition / INSERT INTO t (cols)
        if i > 0 and low[i - 1] == ".":
            return _deny("function_not_allowed")  # qualified call p.f(...)
        if w == "filter":
            return _deny("forbidden_statement")
        if w in _PAREN_KEYWORDS:
            continue
        if w not in allowed_funcs:
            return _deny("function_not_allowed")

    lead = low[body]
    if lead == "select":
        op = "select"
    elif lead in _DML:
        op = lead
    else:
        return _deny("forbidden_statement")
    dml_count = sum(1 for _, w in idents if w in _DML)
    if dml_count != (0 if op == "select" else 1):
        return _deny("forbidden_statement")
    if op in WRITE_OPS and sc["read_only"]:
        return _deny("write_not_allowed")

    cte_low = {c.lower() for c in ctes}
    for c in cte_low:
        if c in schema or c.startswith("__") or c in reserved_words():
            return _deny("cte_shadows_table")

    # table references
    referenced: Set[str] = set()
    target: Optional[str] = None
    intro = {"from", "join", "into", "update"}
    for i, w in idents:
        if w not in intro:
            continue
        if i + 1 >= len(toks):
            return _deny("unparseable")
        j = i + 1
        if toks[j][1] == "(":
            continue  # derived table / subquery: its own FROM is scanned
        if toks[j][0] != "ident" or low[j] in reserved_words():
            return _deny("unparseable")
        if j + 1 < len(toks) and toks[j + 1][1] == ".":
            return _deny("schema_qualified")
        if j + 1 < len(toks) and toks[j + 1][1] == "(" and w != "into":
            return _deny("table_not_allowed")  # table function
        referenced.add(low[j])
        if target is None and op in WRITE_OPS and (
                (op == "insert" and w == "into") or (op == "update" and w == "update")
                or (op == "delete" and w == "from")):
            target = low[j]
        if w == "from":  # FROM a, b x, c AS y
            k, d = j + 1, 0
            while k < len(toks):
                v = low[k]
                if v == "(":
                    d += 1
                elif v == ")":
                    if d == 0:
                        break
                    d -= 1
                elif d == 0 and v == ",":
                    if k + 1 < len(toks) and toks[k + 1][0] == "ident" \
                            and low[k + 1] not in reserved_words():
                        if k + 2 < len(toks) and toks[k + 2][1] == ".":
                            return _deny("schema_qualified")
                        referenced.add(low[k + 1])
                elif d == 0 and toks[k][0] == "ident" and v in reserved_words() \
                        and v not in ("as",):
                    break
                k += 1
    if op in WRITE_OPS and target is None:
        return _deny("unparseable")
    if op == "select" and not referenced:
        # SELECT without FROM: still check over-matched identifiers below
        pass
    # over-match: any identifier naming a known table or starting with "__"
    for i, w in idents:
        if w.startswith("__") or w in schema:
            referenced.add(w)
    if any(t.startswith("__") for t in referenced):
        return _deny("internal_table")

    allowed = {t.lower(): (t, spec) for t, spec in sc["tables"].items()}
    real: Set[str] = set()
    for t in referenced:
        if t in cte_low:
            continue
        if t not in schema or t not in allowed:
            return _deny("table_not_allowed")
        real.add(t)
    if target is not None and target in cte_low:
        return _deny("table_not_allowed")
    if target is not None and target in views:
        return _deny("table_not_allowed")  # DML on a view

    # views: every base (recursively) must be readable and fully allowed
    view_bases: Set[str] = set()
    for t in list(real):
        if t in views:
            bases = _expand_view(t, views)
            if bases is None:
                return _deny("table_not_allowed")
            view_bases |= bases
    for b in view_bases:
        if b.startswith("__"):
            return _deny("internal_table")
        if b not in schema or b not in allowed or "select" not in allowed[b][1]["ops"]:
            return _deny("table_not_allowed")

    # ops
    for t in real:
        ops = allowed[t][1]["ops"]
        need = op if t == target else "select"
        if t == target and op in WRITE_OPS and need not in ops:
            return _deny("op_not_allowed")
        if t != target and "select" not in ops:
            # a write target referenced again (e.g. in a subquery) still needs select
            return _deny("op_not_allowed")
        if t == target and op in ("update", "delete") and "select" not in ops \
                and any(w == "where" for _, w in idents):
            return _deny("op_not_allowed")

    # columns
    for b in view_bases:
        spec = allowed[b][1]
        if spec["deny_columns"] or ("columns" in spec and {
                c.lower() for c in schema[b][1]} - {c.lower() for c in spec["columns"]}):
            return _deny("column_denied")  # a view could expose them
    denied: Set[str] = set()
    for t in real:
        spec = allowed[t][1]
        cols = schema[t][1]
        d = {c.lower() for c in spec["deny_columns"]}
        if "columns" in spec:
            allow_cols = {c.lower() for c in spec["columns"]}
            d |= {c.lower() for c in cols if c.lower() not in allow_cols}
        denied |= d
    if denied:
        for _, w in idents:
            if w in denied:
                return _deny("column_denied")
        for i, (k, v) in enumerate(toks):
            if v == "*" and i > 0 and low[i - 1] in _STAR_PREV:
                return _deny("star_denied")
    # INSERT without a column list implicitly writes every column
    if op == "insert" and target is not None:
        ti = next(i for i, w in idents if w == "into")
        nxt = toks[ti + 2][1] if ti + 2 < len(toks) else ""
        if nxt != "(" and denied:
            return _deny("column_denied")

    if op in ("update", "delete") and gr["require_where"]:
        depth = 0
        has_where = False
        for v in low:
            depth += (v == "(") - (v == ")")
            if depth == 0 and v == "where":
                has_where = True
        if not has_where:
            return _deny("require_where")

    n_q = sum(1 for k, v in toks if k == "param" and v == "?")
    names = {v[1:] for k, v in toks if k == "param" and v != "?"}
    if not _check_params(params, n_q, names):
        return _deny("bad_params")

    return {"allow": True, "reason": "ok", "op": op,
            "tables": sorted(schema[t][0] for t in real),
            "max_rows": gr["max_rows"],
            "max_affected_rows": gr["max_affected_rows"] if op in WRITE_OPS else 0,
            "statement_timeout_ms": gr["statement_timeout_ms"]}


# --------------------------------------------------------------------------
# rate limiter
# --------------------------------------------------------------------------

class TokenBucket:
    """Classic token bucket; ``clock`` is injectable for tests.

    Args:
        rate_per_sec: refill rate (finite, > 0).
        capacity: bucket size (finite, >= 1). Starts full.
        clock: monotonic seconds source.
    """

    def __init__(self, rate_per_sec: float, capacity: float,
                 clock: Callable[[], float] = time.monotonic) -> None:
        for name, v, lo in (("rate_per_sec", rate_per_sec, 0.0), ("capacity", capacity, 1.0)):
            if isinstance(v, bool) or not isinstance(v, (int, float)) \
                    or not math.isfinite(v) or v < lo or (name == "rate_per_sec" and v <= 0):
                raise ValueError(f"invalid {name}: {v!r}")
        self._rate = float(rate_per_sec)
        self._cap = float(capacity)
        self._clock = clock
        self._tokens = self._cap
        self._last = clock()

    @classmethod
    def from_guardrails(cls, g: Mapping[str, Any],
                        clock: Callable[[], float] = time.monotonic) -> "TokenBucket":
        """Build from validated guardrails (rate_per_minute, burst)."""
        gr = validate_guardrails(g)
        return cls(gr["rate_per_minute"] / 60.0, gr["burst"], clock)

    def _refill(self) -> None:
        now = self._clock()
        elapsed = now - self._last
        if elapsed > 0:  # clock going backwards never adds tokens
            self._tokens = min(self._cap, self._tokens + elapsed * self._rate)
            self._last = now
        elif elapsed < 0:
            self._last = now

    def available(self) -> float:
        """Tokens currently available."""
        self._refill()
        return self._tokens

    def try_acquire(self, n: float = 1) -> bool:
        """Take ``n`` tokens if available; never blocks."""
        if isinstance(n, bool) or not isinstance(n, (int, float)) or not math.isfinite(n) \
                or n <= 0 or n > self._cap:
            return False
        self._refill()
        if self._tokens + 1e-9 >= n:
            self._tokens = max(0.0, self._tokens - n)
            return True
        return False

    def retry_after(self, n: float = 1) -> float:
        """Seconds until ``n`` tokens are available (0 if now; inf if never)."""
        if isinstance(n, bool) or not isinstance(n, (int, float)) \
                or not math.isfinite(n) or n > self._cap or n <= 0:
            return math.inf
        self._refill()
        return max(0.0, (n - self._tokens) / self._rate)


# --------------------------------------------------------------------------
# MCP catalog
# --------------------------------------------------------------------------

def mcp_tool_catalog() -> List[Dict[str, Any]]:
    """JSON-schema descriptions of the MCP tools (read tools only)."""
    ro = {"readOnlyHint": True, "destructiveHint": False, "idempotentHint": True,
          "openWorldHint": False}
    table = {"type": "string", "pattern": "^[A-Za-z_][A-Za-z0-9_]*$", "maxLength": MAX_IDENT_LEN}
    return [
        {"name": "describe_schema",
         "description": "List the tables and columns this agent may read.",
         "inputSchema": {"type": "object", "properties": {"table": table},
                         "additionalProperties": False},
         "annotations": dict(ro)},
        {"name": "run_select",
         "description": "Run one read-only SELECT within the agent scope; rows are capped.",
         "inputSchema": {"type": "object",
                         "properties": {
                             "sql": {"type": "string", "maxLength": HARD_MAX_STATEMENT_LEN},
                             "params": {"type": ["array", "object", "null"]},
                             "max_rows": {"type": "integer", "minimum": 1, "maximum": 100000}},
                         "required": ["sql"], "additionalProperties": False},
         "annotations": dict(ro)},
        {"name": "fts_search",
         "description": "Full-text search over an allowed indexed table.",
         "inputSchema": {"type": "object",
                         "properties": {"table": table,
                                        "query": {"type": "string", "maxLength": 4096},
                                        "limit": {"type": "integer", "minimum": 1, "maximum": 1000}},
                         "required": ["table", "query"], "additionalProperties": False},
         "annotations": dict(ro)},
        {"name": "vector_search",
         "description": "Nearest-neighbour search over an allowed vector-indexed table.",
         "inputSchema": {"type": "object",
                         "properties": {"table": table,
                                        "vector": {"type": "array", "items": {"type": "number"},
                                                   "minItems": 1, "maxItems": 4096},
                                        "k": {"type": "integer", "minimum": 1, "maximum": 1000}},
                         "required": ["table", "vector"], "additionalProperties": False},
         "annotations": dict(ro)},
    ]
