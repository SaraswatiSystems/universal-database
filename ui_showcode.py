"""Show-code generator for the Web UI (TODO UI2-0c, docs/design/WEB_UI_V2.md).

Pure helper: turns a UI action into equivalent snippets a user can copy:

* ``sql``    -- parameterized SQL (when one exists for the action)
* ``python`` -- ``DatabaseEngine`` facade code plus a stdlib ``urllib`` HTTP variant
* ``curl``   -- shell command with ``-H "Authorization: Bearer $TOKEN"``
* ``fetch``  -- browser JavaScript with a ``TOKEN`` placeholder

The ``mcp`` kind renders a JSON-RPC 2.0 ``tools/call`` (or ``tools/list``)
request to ``POST /mcp`` (docs/design/AGENT_MCP.md); its placeholder is
``$AGENT_TOKEN`` / ``AGENT_TOKEN`` because agent tokens are accepted only on
``/mcp`` and ``/agent-api/*``. Tool names and argument names are checked
against ``ui_agent.mcp_tool_catalog()`` (closed input schemas).

Security rules: a real token is never embedded (only ``$TOKEN`` / ``TOKEN`` /
``os.environ["TOKEN"]``); values are escaped per target language (shell
single quotes, Python ``repr``, JS via ``json.dumps``); user values only ever
appear as bound parameters, and identifiers spliced into SQL must match
``[A-Za-z_][A-Za-z0-9_]*`` or the SQL is omitted.

No route wiring lives here; ``http_gateway.py`` will call :func:`render`.
"""

import json
import re
from typing import Any, Collection, Dict, List, Optional, Tuple

BASE_URL = "http://127.0.0.1:8080"
MAX_ACTION_BYTES = 64 * 1024

_IDENT_RE = re.compile(r"\A[A-Za-z_][A-Za-z0-9_]*\Z")
_ROWS_OPS = {"=": "=", "!=": "!=", "<": "<", "<=": "<=", ">": ">", ">=": ">=",
             "like": "LIKE", "is_null": "IS NULL", "not_null": "IS NOT NULL"}
# Mirrors http_gateway.py (_ROWS_OPS, UI_ROWS_DEFAULT_LIMIT, UI_ROWS_MAX_LIMIT,
# _UI_MAX_SORT, _UI_MAX_FILTERS and _ui_rows validation). Copied, not imported,
# so the gateway can import this module without a cycle; keep them in sync
# (tests/test_ui_showcode.py has a differential test against the live gateway).
_ROWS_DEFAULT_LIMIT = 100
_ROWS_MAX_LIMIT = 1000
_ROWS_MAX_SORT = 8
_ROWS_MAX_FILTERS = 32
_KINDS = ("sql", "rows", "method", "http", "mcp")
MCP_PATH = "/mcp"
_MCP_METHODS = ("tools/call", "tools/list")


# ── escaping helpers ────────────────────────────────────────────────────

def shell_quote(s: str) -> str:
    """Return ``s`` as one inert single-quoted shell word (' -> '\\'')."""
    return "'" + s.replace("'", "'\\''") + "'"


def _js(value: Any) -> str:
    """JSON.stringify-equivalent JS literal (ASCII-only, so U+2028 is safe)."""
    return json.dumps(value, ensure_ascii=True).replace("<", "\\u003c")


def _json_body(body: Any) -> str:
    return json.dumps(body, ensure_ascii=True, separators=(",", ":"))


def _is_ident(name: Any) -> bool:
    return isinstance(name, str) and bool(_IDENT_RE.match(name))


# ── per-target generators ───────────────────────────────────────────────

def _curl(method: str, path: str, body: Optional[Any], tok: str = "TOKEN") -> str:
    parts = ["curl -sS", "-X " + method, '-H "Authorization: Bearer $%s"' % tok]
    if body is not None:
        parts.append("-H 'Content-Type: application/json'")
        parts.append("--data " + shell_quote(_json_body(body)))
    parts.append(shell_quote(BASE_URL + path))
    return " \\\n  ".join(parts)


def _fetch(method: str, path: str, body: Optional[Any], tok: str = "TOKEN") -> str:
    lines = [
        'const %s = "%s"; // replace with your bearer token; never commit it' % (tok, tok),
        "const res = await fetch(" + _js(BASE_URL + path) + ", {",
        "  method: " + _js(method) + ",",
        "  headers: {",
        '    "Authorization": "Bearer " + %s,' % tok,
    ]
    if body is not None:
        lines.append('    "Content-Type": "application/json",')
    lines.append("  },")
    if body is not None:
        lines.append("  body: JSON.stringify(" + _js(body) + "),")
    lines += ["});", "console.log(await res.json());"]
    return "\n".join(lines)


def _py_http(method: str, path: str, body: Optional[Any], tok: str = "TOKEN") -> str:
    """urllib variant, wrapped in a function so the snippet runs offline."""
    lines = [
        "import json",
        "import os",
        "import urllib.request",
        "",
        "",
        "def call_gateway() -> object:",
        '    """Same call over HTTP; the token comes from $%s, never the code."""' % tok,
        "    req = urllib.request.Request(",
        "        " + repr(BASE_URL + path) + ",",
        "        method=" + repr(method) + ",",
    ]
    if body is not None:
        lines.append("        data=json.dumps(" + repr(body) + ").encode('utf-8'),")
    lines += [
        "        headers={'Authorization': 'Bearer ' + os.environ[%r]," % tok,
        "                 'Content-Type': 'application/json'},",
        "    )",
        "    with urllib.request.urlopen(req) as resp:",
        "        return json.loads(resp.read().decode('utf-8'))",
    ]
    return "\n".join(lines)


def _py_engine(call: str) -> str:
    return "\n".join([
        "from engine.database_engine import DatabaseEngine",
        "",
        "db = DatabaseEngine(storage_type='memory')  # or storage_type='file', data_dir=...",
        "result = " + call,
        "print(result)",
    ])


# ── action kinds ────────────────────────────────────────────────────────

def _sql_action(action: Dict[str, Any]) -> Tuple[Optional[str], str, str, Dict[str, Any]]:
    query = action.get("query")
    if not isinstance(query, str) or not query.strip():
        raise ValueError("sql: 'query' must be a non-empty string")
    params = action.get("params")
    if params is not None and not isinstance(params, list):
        raise ValueError("sql: 'params' must be a list")
    call = "db.execute_sql(" + repr(query) + (", params=" + repr(params) if params else "") + ")"
    body: Dict[str, Any] = {"query": query}
    if params:
        body["params"] = params
    return query, call, "/sql", body


def _rows_sql(action: Dict[str, Any],
              columns: Optional[Collection[str]] = None) -> Optional[Tuple[str, List[Any]]]:
    """Equivalent parameterized SQL for a /ui-api/rows request, or None.

    Returns None exactly when the gateway's ``_ui_rows`` would answer 400 on
    request validation. Column existence is schema-dependent: pass ``columns``
    (the table's schema keys) to mirror that check too; without it only the
    identifier shape is checked. Errors raised while executing valid SQL (e.g.
    a type-mismatched comparison) are not predicted.
    """
    def col_ok(c: Any) -> bool:
        return _is_ident(c) and (columns is None or c in columns)

    table = action.get("table")
    if not _is_ident(table):
        return None
    limit = action.get("limit", _ROWS_DEFAULT_LIMIT)
    offset = action.get("offset", 0)
    limit = _ROWS_DEFAULT_LIMIT if limit is None else limit
    offset = 0 if offset is None else offset
    for v in (limit, offset):
        if not isinstance(v, int) or isinstance(v, bool):
            return None
    if limit < 1 or limit > _ROWS_MAX_LIMIT or offset < 0:
        return None
    sort = action.get("sort") or []
    if not isinstance(sort, list) or len(sort) > _ROWS_MAX_SORT:
        return None
    filters = action.get("filters") or []
    if not isinstance(filters, list) or len(filters) > _ROWS_MAX_FILTERS:
        return None
    combine = action.get("combine", "and")
    if not isinstance(combine, str) or combine.lower() not in ("and", "or"):
        return None
    conds: List[str] = []
    params: List[Any] = []
    for f in filters:
        if not isinstance(f, dict) or not col_ok(f.get("col")):
            return None
        op = f.get("op")
        if not isinstance(op, str) or op.lower() not in _ROWS_OPS:
            return None
        op = op.lower()
        if op in ("is_null", "not_null"):
            conds.append("(%s %s)" % (f["col"], _ROWS_OPS[op]))
            continue
        val = f.get("value")
        if val is None or not isinstance(val, (str, int, float, bool)):
            return None
        if op == "like" and not isinstance(val, str):
            return None
        conds.append("(%s %s ?)" % (f["col"], _ROWS_OPS[op]))
        params.append(val)
    order: List[str] = []
    for s in sort:
        if not isinstance(s, dict) or not col_ok(s.get("col")):
            return None
        d = s.get("dir", "asc")
        if not isinstance(d, str) or d.lower() not in ("asc", "desc"):
            return None
        order.append("%s %s" % (s["col"], d.upper()))
    q = "SELECT * FROM " + table
    if conds:
        q += " WHERE " + (" %s " % combine.upper()).join(conds)
    if order:
        q += " ORDER BY " + ", ".join(order)
    q += " LIMIT ? OFFSET ?"
    return q, params + [limit, offset]


def _rows_action(action: Dict[str, Any], columns: Optional[Collection[str]] = None
                 ) -> Tuple[Optional[str], Optional[str], str, Dict[str, Any]]:
    body = {k: action[k] for k in ("table", "limit", "offset", "sort", "filters", "combine")
            if k in action}
    built = _rows_sql(action, columns)
    if built is None:
        return None, None, "/ui-api/rows", body
    q, params = built
    return q, "db.execute_sql(" + repr(q) + ", params=" + repr(params) + ")", "/ui-api/rows", body


def _method_action(action: Dict[str, Any]) -> Tuple[None, str, str, Dict[str, Any]]:
    name = action.get("name")
    if not _is_ident(name) or name.startswith("_"):
        raise ValueError("method: 'name' must be a public identifier")
    args = action.get("args") or {}
    if not isinstance(args, dict):
        raise ValueError("method: 'args' must be an object")
    for k in args:
        if not _is_ident(k):
            raise ValueError("method: argument names must be identifiers")
    call = "db.%s(%s)" % (name, ", ".join("%s=%r" % (k, v) for k, v in args.items()))
    return None, call, "/ui-api/explorer/call", {"name": name, "args": args}


def _check_schema_value(name: str, val: Any, spec: Dict[str, Any]) -> None:
    """Minimal check of one argument against its catalog JSON schema."""
    t = spec.get("type")
    types = t if isinstance(t, list) else [t]
    ok = False
    for ty in types:
        if ty == "string" and isinstance(val, str):
            ok = len(val) <= spec.get("maxLength", len(val)) and (
                "pattern" not in spec or bool(re.fullmatch(spec["pattern"], val)))
        elif ty == "integer" and isinstance(val, int) and not isinstance(val, bool):
            ok = spec.get("minimum", val) <= val <= spec.get("maximum", val)
        elif ty == "array" and isinstance(val, list):
            items = spec.get("items")
            ok = (spec.get("minItems", 0) <= len(val) <= spec.get("maxItems", len(val))
                  and (items is None or all(
                      isinstance(x, (int, float)) and not isinstance(x, bool) for x in val)))
        elif ty == "object" and isinstance(val, dict):
            ok = True
        elif ty == "null" and val is None:
            ok = True
        if ok:
            return
    raise ValueError("mcp: argument %r does not match the tool schema" % name)


def _mcp_action(action: Dict[str, Any]) -> Tuple[Optional[str], Dict[str, Any]]:
    """Build the JSON-RPC body for an mcp action; returns (sql, body)."""
    from ui_agent import mcp_tool_catalog  # pure module; imported lazily
    rpc = action.get("method", "tools/call")
    if rpc not in _MCP_METHODS:
        raise ValueError("mcp: 'method' must be tools/call or tools/list")
    rid = action.get("id", 1)
    if isinstance(rid, bool) or not isinstance(rid, (int, str)):
        raise ValueError("mcp: 'id' must be an integer or string")
    body: Dict[str, Any] = {"jsonrpc": "2.0", "id": rid, "method": rpc}
    if rpc == "tools/list":
        if "tool" in action or "arguments" in action:
            raise ValueError("mcp: tools/list takes no tool or arguments")
        body["params"] = {}
        return None, body
    tools = {t["name"]: t for t in mcp_tool_catalog()}
    name = action.get("tool")
    if name not in tools:
        raise ValueError("mcp: unknown tool %r" % (name,))
    args = action.get("arguments") or {}
    if not isinstance(args, dict):
        raise ValueError("mcp: 'arguments' must be an object")
    schema = tools[name]["inputSchema"]
    props = schema.get("properties", {})
    unknown = [k for k in args if k not in props]
    if unknown:
        raise ValueError("mcp: unknown argument(s) for %s: %r" % (name, sorted(map(str, unknown))))
    missing = [k for k in schema.get("required", []) if k not in args]
    if missing:
        raise ValueError("mcp: missing argument(s) for %s: %r" % (name, missing))
    for k, v in args.items():
        _check_schema_value(k, v, props[k])
    body["params"] = {"name": name, "arguments": args}
    sql = args["sql"] if name == "run_select" else None
    return sql, body


def _check_path(path: Any) -> str:
    if not isinstance(path, str) or not path.startswith("/"):
        raise ValueError("http: 'path' must start with '/'")
    if any(c.isspace() for c in path) or any(ord(c) < 0x20 or ord(c) == 0x7f for c in path):
        raise ValueError("http: 'path' must not contain whitespace or control characters")
    return path


# ── public API ──────────────────────────────────────────────────────────

def render(action: Dict[str, Any],
           columns: Optional[Collection[str]] = None) -> Dict[str, str]:
    """Render copyable code for a UI action.

    Args:
        action: one of ``{"kind": "sql", "query", "params"?}``,
            ``{"kind": "rows", ...}`` (same shape as POST /ui-api/rows),
            ``{"kind": "method", "name", "args"}`` or
            ``{"kind": "http", "method": "GET"|"POST", "path", "body"?}`` or
            ``{"kind": "mcp", "tool", "arguments"?, "id"?}`` /
            ``{"kind": "mcp", "method": "tools/list"}`` (JSON-RPC to /mcp,
            ``$AGENT_TOKEN`` placeholder; ``sql`` present for run_select).
        columns: for ``rows``, the table's column names (the gateway should
            pass ``db.get_schema(table)`` keys); unknown columns then omit SQL.

    Returns:
        ``{"sql"?, "python", "curl", "fetch"}``. ``sql`` is present only when an
        equivalent parameterized statement exists.

    Raises:
        ValueError: unknown kind, malformed fields, non-JSON values, or an
            action larger than 64 KiB.
    """
    if not isinstance(action, dict):
        raise ValueError("action must be an object")
    try:
        size = len(json.dumps(action, ensure_ascii=False,
                              allow_nan=False).encode("utf-8"))
    except (TypeError, ValueError) as e:
        raise ValueError("action must be JSON-serialisable (no NaN/Infinity)") from e
    if size > MAX_ACTION_BYTES:
        raise ValueError("action exceeds 64 KiB")
    kind = action.get("kind")
    if kind not in _KINDS:
        raise ValueError("unknown action kind: %r" % (kind,))

    sql: Optional[str] = None
    engine_call: Optional[str] = None
    if kind == "mcp":
        sql, mbody = _mcp_action(action)
        tok = "AGENT_TOKEN"
        out_mcp: Dict[str, str] = {
            "python": _py_http("POST", MCP_PATH, mbody, tok) + "\n",
            "curl": _curl("POST", MCP_PATH, mbody, tok),
            "fetch": _fetch("POST", MCP_PATH, mbody, tok),
        }
        if sql is not None:
            out_mcp["sql"] = sql
        return out_mcp
    if kind == "http":
        method = action.get("method")
        if method not in ("GET", "POST"):
            raise ValueError("http: 'method' must be GET or POST")
        path = _check_path(action.get("path"))
        body = action.get("body")
        if body is not None and not isinstance(body, dict):
            raise ValueError("http: 'body' must be an object")
        if method == "GET":
            body = None
        elif body is None:
            body = {}
    else:
        method = "POST"
        if kind == "sql":
            sql, engine_call, path, body = _sql_action(action)
        elif kind == "rows":
            sql, engine_call, path, body = _rows_action(action, columns)
        else:
            sql, engine_call, path, body = _method_action(action)

    python = _py_http(method, path, body)
    if engine_call is not None:
        python = _py_engine(engine_call) + "\n\n\n# Over HTTP (stdlib only):\n" + python
    out: Dict[str, str] = {
        "python": python + "\n",
        "curl": _curl(method, path, body),
        "fetch": _fetch(method, path, body),
    }
    if sql is not None:
        out["sql"] = sql
    return out
