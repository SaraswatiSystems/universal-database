"""Data-quality helpers for the Web UI gateway (UI2-3c freshness).

Pure helpers: the gateway route calls them inside its bound handler (engine
lock held, viewer principal bound), so every SQL statement here runs as the
VIEWER and RLS / masking / ACL apply. ``rules``/``scorecard`` (3e/3f) will
also live here.

Freshness contract (matches ``ui/views/quality.js``)::

    {table, status: fresh|stale|unknown, reason?, column?, last_write?,
     age_s?, max_age_s, row_count?, row_growth?, growth_label?,
     ttl: {enabled, column?}}

``status`` is never ``fresh`` without a readable, unmasked timestamp
column: no column / masked / hidden / unparseable => ``unknown``.
"""

import math
import re
import threading
import time
from datetime import date, datetime, timezone
from typing import Any, Callable, Dict, List, Optional, Tuple

_IDENT_RE = re.compile(r"\A[A-Za-z_][A-Za-z0-9_]*\Z")
TS_NAMES = ("updated_at", "modified_at", "created_at", "ts", "timestamp")
DEFAULT_MAX_AGE_S = 86400
MAX_MAX_AGE_S = 10 * 365 * 86400
GROWTH_LABEL = "since process start"

# In-memory row-count snapshots: (viewer, table) -> (count, monotonic, wall).
# Keyed by viewer so an RLS-filtered count never leaks to another principal.
_snap_lock = threading.Lock()
_snapshots: Dict[Tuple[str, str], Tuple[int, float, float]] = {}
_SNAP_MAX = 4096


def _type_ok(t: Any) -> bool:
    return t in (int, float, datetime, date) or getattr(t, "__name__", "") in (
        "datetime", "date", "timestamp")


def detect_ts_column(schema: Dict[str, Any]) -> Optional[str]:
    """Pick the timestamp column from a (viewer-visible) schema by name, then type.

    Preference: exact names in ``TS_NAMES`` order, then any ``*_at`` column;
    the column type must be datetime/date or int/float (epoch). Returns None
    when nothing qualifies.
    """
    for n in TS_NAMES:
        if n in schema and _type_ok(schema[n]):
            return n
    for n, t in schema.items():
        if isinstance(n, str) and n.endswith("_at") and _type_ok(t):
            return n
    return None


def to_epoch(v: Any) -> Optional[float]:
    """Epoch seconds from a datetime/date/number/ISO string, else None.

    Numbers > 1e11 are taken as epoch milliseconds."""
    if v is None or isinstance(v, bool):
        return None
    if isinstance(v, datetime):
        if v.tzinfo is None:
            v = v.replace(tzinfo=timezone.utc)
        return v.timestamp()
    if isinstance(v, date):
        return datetime(v.year, v.month, v.day, tzinfo=timezone.utc).timestamp()
    if isinstance(v, (int, float)):
        f = float(v)
        if not math.isfinite(f):
            return None
        return f / 1000.0 if abs(f) > 1e11 else f
    if isinstance(v, str):
        try:
            return to_epoch(datetime.fromisoformat(v.strip().replace("Z", "+00:00")))
        except ValueError:
            return None
    return None


def record_count(viewer: str, table: str, count: Optional[int]) -> Optional[Tuple[int, float]]:
    """Store ``count`` for (viewer, table); return the FIRST snapshot (count, wall) if any.

    The first snapshot of the process is the growth baseline."""
    if not isinstance(count, int) or isinstance(count, bool):
        return None
    key = (viewer, table)
    with _snap_lock:
        prev = _snapshots.get(key)
        if prev is None:
            if len(_snapshots) >= _SNAP_MAX:
                _snapshots.pop(next(iter(_snapshots)))
            _snapshots[key] = (count, time.monotonic(), time.time())
            return None
    return prev[0], prev[2]


def _scalar(rows: Any, key: str) -> Any:
    if isinstance(rows, list) and rows and isinstance(rows[0], dict):
        return rows[0].get(key)
    return None


def freshness(table: str, schema: Dict[str, Any], sql: Callable[[str, List[Any]], Any],
              *, masked: Callable[[str], bool], ttl_map: Dict[str, str],
              viewer: str, max_age_s: int = DEFAULT_MAX_AGE_S,
              now: Optional[float] = None,
              classify: Optional[Callable[[str], Optional[str]]] = None) -> Dict[str, Any]:
    """Freshness of ``table`` as the viewer sees it.

    Args:
        table: validated table name (identifier).
        schema: viewer-visible schema ``{col: type}`` (hidden columns absent).
        sql: ``sql(query, params)`` executing as the viewer.
        masked: ``masked(col)`` -> True if the column is masked for the viewer.
        ttl_map: ``get_row_ttl()`` output.
        viewer: principal name (growth snapshot key).
        max_age_s: age above which the table is ``stale``.
        classify: optional ``classify(col)`` -> classification (the gateway
            passes ``ui_profile._classification``). a class in
            ``ui_profile._CLASSIFIED`` => ``unknown`` with reason = that class;
            an exception => ``unknown``/``pii`` with no timestamp read (fail closed).

    Returns:
        The freshness dict (see module docstring). Never raises for data
        problems; PermissionError / KeyError propagate for the caller to map.
    """
    if not _IDENT_RE.match(table):
        raise KeyError(f"Unknown table: {table[:100]}")
    now = time.time() if now is None else now
    out: Dict[str, Any] = {"table": table, "status": "unknown", "max_age_s": max_age_s}

    ttl_col = ttl_map.get(table) if isinstance(ttl_map, dict) else None
    ttl: Dict[str, Any] = {"enabled": ttl_col is not None}
    if ttl_col is not None and ttl_col in schema:
        ttl["column"] = ttl_col
    out["ttl"] = ttl

    count = _scalar(sql(f"SELECT COUNT(*) AS n FROM {table}", []), "n")
    if isinstance(count, int) and not isinstance(count, bool):
        out["row_count"] = count
        base = record_count(viewer, table, count)
        if base is not None:
            out["row_growth"] = count - base[0]
            out["growth_label"] = f"{count - base[0]:+d} rows {GROWTH_LABEL}"
        else:
            out["row_growth"] = 0
            out["growth_label"] = f"+0 rows {GROWTH_LABEL} (baseline recorded now)"

    col = detect_ts_column(schema)
    if col is None or not _IDENT_RE.match(col):
        out["reason"] = "no_timestamp_column"
        return out
    out["column"] = col
    if masked(col):
        out["reason"] = "masked"
        return out
    if classify is not None:
        try:
            cls = classify(col)
        except Exception:  # noqa: BLE001 - fail closed
            cls = "pii"
        from ui_profile import _CLASSIFIED  # single source (profile route)
        if cls in _CLASSIFIED:
            out["reason"] = cls
            return out
    m = _scalar(sql(f"SELECT MAX({col}) AS m FROM {table}", []), "m")
    if m is not None and type(m).__name__ == "MaskedValue":
        out["reason"] = "masked"
        return out
    if m is None:
        out["reason"] = "no_rows" if count == 0 else "no_values"
        return out
    ep = to_epoch(m)
    if ep is None:
        out["reason"] = "unparseable"
        return out
    try:
        last = datetime.fromtimestamp(ep, tz=timezone.utc).isoformat()
    except (OverflowError, OSError, ValueError):
        out["reason"] = "unparseable"
        return out
    age = max(0.0, now - ep)
    out["last_write"] = last
    out["age_s"] = round(age, 3)
    out["status"] = "fresh" if age <= max_age_s else "stale"
    return out


def _reset_for_tests() -> None:
    with _snap_lock:
        _snapshots.clear()


# ---------------------------------------------------------------------------
# UI2-3e: data-quality rules (structured specs only; never SQL or regex text)
# ---------------------------------------------------------------------------

RULE_TYPES = ("null_pct_max", "unique", "distinct_min", "range", "allowed_values",
              "row_count_min", "freshness", "drift")
SEVERITIES = ("critical", "warn")
MAX_ALLOWED_VALUES = 50
MAX_VALUE_LEN = 200
MAX_NAME_LEN = 100
MAX_DESC_LEN = 500
MAX_IDENT_LEN = 128
MAX_RESULTS = 50
MAX_COUNT = 10 ** 12
_COMMON = ("type", "table", "severity", "name", "description")
_FIELDS: Dict[str, Tuple[str, ...]] = {
    "null_pct_max": ("column", "max_pct"),
    "unique": ("column",),
    "distinct_min": ("column", "min"),
    "range": ("column", "min", "max"),
    "allowed_values": ("column", "values"),
    "row_count_min": ("min",),
    "freshness": ("column", "max_age_s"),
    "drift": ("column", "max_shift_pct", "baseline_id"),
}
MAX_SHIFT_PCT = 1e6
_BASELINE_ID_RE = re.compile(r"\A[A-Za-z0-9_-]+\Z")
BASELINE_PREFIX = "baseline:"


class RuleError(ValueError):
    """Invalid data-quality rule body (message is safe to show the viewer)."""


def _num(v: Any, field: str, lo: float, hi: float, integer: bool = False) -> Any:
    if isinstance(v, bool) or not isinstance(v, (int, float)):
        raise RuleError(f"{field} must be a number")
    if isinstance(v, float) and not math.isfinite(v):
        raise RuleError(f"{field} must be finite")
    if integer and not isinstance(v, int):
        if not (isinstance(v, float) and v.is_integer()):
            raise RuleError(f"{field} must be an integer")
        v = int(v)
    if not (lo <= v <= hi):
        raise RuleError(f"{field} out of range")
    return v


def _text(v: Any, field: str, cap: int) -> str:
    if not isinstance(v, str):
        raise RuleError(f"{field} must be a string")
    if len(v) > cap or "\x00" in v:
        raise RuleError(f"{field} too long or invalid")
    return v


def _rule_ident(v: Any, what: str) -> str:
    if not isinstance(v, str) or len(v) > MAX_IDENT_LEN or not _IDENT_RE.match(v):
        raise RuleError(f"invalid {what}")
    try:
        from ui_querybuilder import reserved_words
        if v.casefold() in {w.casefold() for w in reserved_words()}:
            raise RuleError(f"invalid {what}")
    except ImportError:  # pragma: no cover - module ships with the gateway
        pass
    return v


def validate_rule(body: Any, visible_schema: Dict[str, Dict[str, Any]]) -> Dict[str, Any]:
    """Validate a data-quality rule body against the viewer-visible schema.

    Args:
        body: the JSON rule body (dict). Unknown fields are refused.
        visible_schema: ``{table: {col: type}}`` as the VIEWER sees it; a
            hidden table/column is absent and gets the same error as a
            missing one ("unknown table" / "unknown column").

    Returns:
        A normalised rule dict (only known fields).

    Raises:
        RuleError: any validation failure.
    """
    if not isinstance(body, dict):
        raise RuleError("rule must be an object")
    rtype = body.get("type")
    if not isinstance(rtype, str) or rtype not in RULE_TYPES:
        raise RuleError("unknown rule type")
    allowed = set(_COMMON) | set(_FIELDS[rtype])
    for k in body:
        if not isinstance(k, str) or k not in allowed:
            raise RuleError("unknown field")
    sev = body.get("severity", "warn")
    if not isinstance(sev, str) or sev not in SEVERITIES:
        raise RuleError("severity must be critical or warn")
    table = _rule_ident(body.get("table"), "table")
    schema = visible_schema.get(table) if isinstance(visible_schema, dict) else None
    if not isinstance(schema, dict):
        raise RuleError("unknown table")
    out: Dict[str, Any] = {"type": rtype, "table": table, "severity": sev}
    if "name" in body:
        out["name"] = _text(body["name"], "name", MAX_NAME_LEN)
    if "description" in body:
        out["description"] = _text(body["description"], "description", MAX_DESC_LEN)
    if "column" in _FIELDS[rtype]:
        col = _rule_ident(body.get("column"), "column")
        if col not in schema:
            raise RuleError("unknown column")
        out["column"] = col
    if rtype == "null_pct_max":
        out["max_pct"] = _num(body.get("max_pct"), "max_pct", 0, 100)
    elif rtype in ("distinct_min", "row_count_min"):
        out["min"] = _num(body.get("min"), "min", 0, MAX_COUNT, integer=True)
    elif rtype == "range":
        if body.get("min") is None and body.get("max") is None:
            raise RuleError("range needs min or max")
        for k in ("min", "max"):
            if body.get(k) is not None:
                out[k] = _num(body[k], k, -1e300, 1e300)
        if "min" in out and "max" in out and out["min"] > out["max"]:
            raise RuleError("min > max")
    elif rtype == "allowed_values":
        vals = body.get("values")
        if not isinstance(vals, list) or not vals:
            raise RuleError("values must be a non-empty list")
        if len(vals) > MAX_ALLOWED_VALUES:
            raise RuleError(f"at most {MAX_ALLOWED_VALUES} values")
        clean: List[Any] = []
        for v in vals:
            if isinstance(v, str):
                clean.append(_text(v, "value", MAX_VALUE_LEN))
            elif isinstance(v, (int, float)) and not isinstance(v, bool):
                clean.append(_num(v, "value", -1e300, 1e300))
            else:
                raise RuleError("values must be strings or numbers")
        out["values"] = clean
    elif rtype == "freshness":
        out["max_age_s"] = _num(body.get("max_age_s"), "max_age_s", 1, MAX_MAX_AGE_S,
                                integer=True)
    elif rtype == "drift":
        out["max_shift_pct"] = _num(body.get("max_shift_pct"), "max_shift_pct", 0,
                                    MAX_SHIFT_PCT)
        bid = _text(body.get("baseline_id"), "baseline_id", MAX_IDENT_LEN)
        if not _BASELINE_ID_RE.match(bid):
            raise RuleError("invalid baseline_id")
        out["baseline_id"] = bid
    return out


RESULT_KEYS = frozenset({"rule_id", "status", "observed", "threshold", "at", "runner",
                         "table", "rows"})
RESULT_STATUSES = ("pass", "fail", "not_evaluable", "not_visible", "error")


class _Masked(Exception):
    pass


def _agg(rows: Any, key: str) -> Any:
    v = _scalar(rows, key)
    if v is not None and (type(v).__name__ == "MaskedValue" or v == "***"):
        raise _Masked()
    return v


def _int_obs(v: Any) -> int:
    if isinstance(v, bool) or not isinstance(v, int):
        raise _Masked()  # unexpected (non-aggregate) shape: never echo it
    return v


def _column_state(db: Any, table: str, col: Optional[str]) -> Optional[str]:
    """Resolve visibility/masking for the BOUND viewer from the engine.

    Returns None (evaluable), ``"not_visible"`` (table unreadable or column
    hidden or missing: same answer) or ``"not_evaluable"`` (masked, pii /
    confidential classified, or any lookup error: fail closed).
    """
    try:
        if not db.security_can_read(table):
            return "not_visible"
        vis = db.security_visible_columns_for(table)
        if vis is None:
            return "not_visible"
        if col is None:
            return None
        if col not in vis:
            return "not_visible"
    except Exception:  # noqa: BLE001 - fail closed, but never as an oracle
        return "not_visible"
    try:
        from ui_profile import _CLASSIFIED, _classification, _policy_masked
        if col in _policy_masked(db, table, [col]):
            return "not_evaluable"
        if _classification(db, table, col) in _CLASSIFIED:
            return "not_evaluable"
    except Exception:  # noqa: BLE001
        return "not_evaluable"
    return None


def run_rule(rule: Dict[str, Any], db: Any, *, rule_id: str = "", runner: str = "",
             now: Optional[float] = None,
             sql_fn: Optional[Callable[[str, List[Any]], Any]] = None) -> Dict[str, Any]:
    """Evaluate one rule as the viewer currently bound on ``db``.

    Visibility, masking and classification are resolved from the engine for
    the bound principal at run time (never trusted from the caller): an
    unreadable table or hidden/missing column => ``not_visible``; a masked or
    pii/confidential column, or a lookup error => ``not_evaluable``. Only
    aggregate SQL (COUNT / COUNT DISTINCT / MAX reduced to an age) runs, via
    ``sql_fn`` (default ``db.execute_sql``) under the same binding.

    Returns:
        Exactly the ``dq_result`` body allowlist ``RESULT_KEYS``:
        ``{rule_id, status, observed, threshold, at, runner, table, rows: []}``;
        ``observed`` is a number or None; no row values ever.
    """
    at = time.time() if now is None else now
    res: Dict[str, Any] = {"rule_id": rule_id if isinstance(rule_id, str) else "",
                           "status": "error", "observed": None, "threshold": None,
                           "at": at, "runner": runner if isinstance(runner, str) else "",
                           "table": None, "rows": []}
    try:
        rule = validate_rule(rule, {rule.get("table"): {rule["column"]: object}}
                             if isinstance(rule, dict) and isinstance(rule.get("column"), str)
                             else {rule.get("table"): {}} if isinstance(rule, dict) else {})
    except (RuleError, TypeError):
        return res
    rtype, table, col = rule["type"], rule["table"], rule.get("column")
    res["table"] = table
    if rtype == "null_pct_max":
        res["threshold"] = {"max_pct": rule["max_pct"]}
    elif rtype in ("distinct_min", "row_count_min"):
        res["threshold"] = {"min": rule["min"]}
    elif rtype == "range":
        res["threshold"] = {k: rule[k] for k in ("min", "max") if k in rule}
    elif rtype == "freshness":
        res["threshold"] = {"max_age_s": rule["max_age_s"]}
    elif rtype == "unique":
        res["threshold"] = {"max_duplicates": 0}
    elif rtype == "drift":
        res["threshold"] = {"max_shift_pct": rule["max_shift_pct"]}
    else:
        res["threshold"] = {"max_violations": 0, "allowed_count": len(rule["values"])}
    state = _column_state(db, table, col)
    if state is not None:
        res["status"] = state
        return res
    if rtype == "drift":
        return _run_drift(rule, db, res)
    sql = sql_fn if sql_fn is not None else db.execute_sql
    try:
        if rtype == "row_count_min":
            n = _int_obs(_agg(sql(f"SELECT COUNT(*) AS n FROM {table}", []), "n"))
            obs, ok = n, n >= rule["min"]
        elif rtype == "null_pct_max":
            r = sql(f"SELECT COUNT(*) AS n, COUNT({col}) AS nn FROM {table}", [])
            n, nn = _int_obs(_agg(r, "n")), _int_obs(_agg(r, "nn"))
            obs = round(100.0 * (n - nn) / n, 4) if n else 0.0
            ok = obs <= rule["max_pct"]
        elif rtype == "unique":
            r = sql(f"SELECT COUNT({col}) AS nn, COUNT(DISTINCT {col}) AS d FROM {table}", [])
            obs = _int_obs(_agg(r, "nn")) - _int_obs(_agg(r, "d"))
            ok = obs == 0
        elif rtype == "distinct_min":
            obs = _int_obs(_agg(sql(f"SELECT COUNT(DISTINCT {col}) AS d FROM {table}", []),
                                "d"))
            ok = obs >= rule["min"]
        elif rtype == "range":
            conds, params = [], []
            if "min" in rule:
                conds.append(f"{col} < ?")
                params.append(rule["min"])
            if "max" in rule:
                conds.append(f"{col} > ?")
                params.append(rule["max"])
            q = (f"SELECT COUNT(*) AS n FROM {table} WHERE {col} IS NOT NULL AND "
                 f"({' OR '.join(conds)})")
            obs = _int_obs(_agg(sql(q, params), "n"))
            ok = obs == 0
        elif rtype == "allowed_values":
            ph = ", ".join("?" for _ in rule["values"])
            q = (f"SELECT COUNT(*) AS n FROM {table} WHERE {col} IS NOT NULL AND "
                 f"{col} NOT IN ({ph})")
            obs = _int_obs(_agg(sql(q, list(rule["values"])), "n"))
            ok = obs == 0
        else:  # freshness: MAX(col) is reduced to an age; the value is never returned
            ep = to_epoch(_agg(sql(f"SELECT MAX({col}) AS m FROM {table}", []), "m"))
            if ep is None:
                res["status"] = "not_evaluable"
                return res
            obs = round(max(0.0, at - ep), 3)
            ok = obs <= rule["max_age_s"]
    except _Masked:
        res["status"] = "not_evaluable"
        return res
    except Exception:  # noqa: BLE001 - generic; never echo engine text (may quote values)
        res["status"] = "error"
        return res
    res["observed"] = obs
    res["status"] = "pass" if ok else "fail"
    return res


def _baseline_profile(db: Any, rule: Dict[str, Any], runner: str) -> Optional[Dict[str, Any]]:
    """The viewer's own baseline profile for ``rule``, or None (fail closed)."""
    table, col = rule["table"], rule["column"]
    try:
        a = db.asset_get(rule["baseline_id"])
    except Exception:  # noqa: BLE001 - missing/foreign/invisible look the same
        return None
    if not isinstance(a, dict) or a.get("kind") != "dq_result" or not runner \
            or a.get("owner") != runner:
        return None
    body = a.get("body")
    if not isinstance(body, dict) or body.get("rule_id") != BASELINE_PREFIX + table:
        return None
    results = body.get("results")
    if not isinstance(results, list) or len(results) != 1:
        return None
    entry = results[0]
    if not isinstance(entry, dict) or entry.get("table") != table:
        return None
    prof = entry.get("profile")
    if not isinstance(prof, dict) or not isinstance(prof.get("columns"), list):
        return None
    bcol = [c for c in prof["columns"] if isinstance(c, dict) and c.get("name") == col]
    if len(bcol) != 1 or bcol[0].get("masked"):
        return None
    return prof


def _run_drift(rule: Dict[str, Any], db: Any, res: Dict[str, Any]) -> Dict[str, Any]:
    """Evaluate a validated drift rule as the bound viewer (see ``run_rule``)."""
    table, col = rule["table"], rule["column"]
    base = _baseline_profile(db, rule, res["runner"])
    if base is None:
        res["status"] = "not_evaluable"
        return res
    try:
        from ui_profile import profile_table
        cur = profile_table(db, table)
    except KeyError:
        res["status"] = "not_visible"
        return res
    except Exception:  # noqa: BLE001 - never echo engine text
        res["status"] = "error"
        return res
    ccol = [c for c in cur.get("columns", []) if isinstance(c, dict) and c.get("name") == col]
    if len(ccol) != 1:
        res["status"] = "not_visible"
        return res
    if ccol[0].get("masked"):
        res["status"] = "not_evaluable"
        return res
    try:
        from ui_drift import compare_profiles
        cmp = compare_profiles(base, cur, [col], rule["max_shift_pct"])
        r = cmp["columns"][0]
    except Exception:  # noqa: BLE001 - ValueError etc.: generic error, no text
        res["status"] = "error"
        return res
    if r.get("missing"):
        res["status"] = "not_evaluable"
        return res
    res["observed"] = {
        "null_pct_shift": r["null_pct_shift"],
        "distinct_shift_pct": r["distinct_shift_pct"],
        "mean_shift_pct": r["mean_shift_pct"],
        "shift_unbounded": bool(r["shift_unbounded"]),
        "inexact": bool(r["inexact"]) or bool(base.get("truncated"))
        or bool(cur.get("truncated")),
        "changed_metrics": [dict(m) for m in r["changed_metrics"]],
    }
    res["status"] = "pass" if cmp["drift_ok"] else "fail"
    return res


_BASELINE_COL_KEYS = ("name", "null_pct", "distinct_count", "distinct_capped", "mean",
                      "masked")


def set_drift_baseline(db: Any, table: str, *, now: Optional[float] = None) -> Dict[str, Any]:
    """Store the bound viewer's current profile of ``table`` as a drift baseline.

    Explicit only (never called automatically). Profiles as the bound viewer
    (RLS / masking apply) and keeps only the drift metrics per column (no row
    values). Saved as a private ``dq_result`` asset named ``baseline <table>``
    with ``rule_id`` ``baseline:<table>``; an existing one owned by the viewer
    is replaced (``expected_version`` = its version).

    Returns:
        The stored asset dict (its ``id`` is the rule's ``baseline_id``).

    Raises:
        KeyError: ``Unknown table: X`` for a missing or hidden table (same).
        ValueError: asset validation errors.
    """
    from ui_profile import profile_table
    prof = profile_table(db, table)  # KeyError for missing == hidden
    ts = time.time() if now is None else now
    cols = []
    for c in prof.get("columns", []):
        d = {k: c.get(k) for k in _BASELINE_COL_KEYS}
        m = d.get("mean")
        if isinstance(m, bool) or not isinstance(m, (int, float)) \
                or (isinstance(m, float) and not math.isfinite(m)):
            d["mean"] = None
        cols.append(d)
    t = prof.get("table", table)
    body = {"rule_id": BASELINE_PREFIX + table,
            "results": [{"kind": "profile", "table": t, "at": ts,
                         "profile": {"table": t, "truncated": bool(prof.get("truncated")),
                                     "columns": cols}}]}
    name = f"baseline {table}"
    try:
        from services.data_plane.optional.security.context import current_principal
        p = current_principal()
        me = p.user if p is not None else "system"
    except Exception:  # noqa: BLE001
        me = None
    existing = None
    for a in db.asset_list(kind="dq_result"):
        if a.get("name") == name and me is not None and a.get("owner") == me:
            existing = a
            break
    if existing is None:
        return db.asset_put("dq_result", name, body, visibility="private")
    return db.asset_put("dq_result", name, body, visibility="private",
                        asset_id=existing["id"], expected_version=existing["version"])


def prune_results(results: List[Dict[str, Any]], keep: int = MAX_RESULTS) -> List[Dict[str, Any]]:
    """Return the newest ``keep`` results (by ``at``), oldest first."""
    keep = max(0, int(keep))
    ordered = sorted((r for r in results if isinstance(r, dict)),
                     key=lambda r: r.get("at") if isinstance(r.get("at"), (int, float))
                     and not isinstance(r.get("at"), bool) else 0.0)
    return ordered[-keep:] if keep else []


# ── UI2-3f-A: scorecard (score, trend, open incidents) ─────────────────
# Decision (6): score = weighted pass-rate of a table's rules (critical x3,
# warn x1); not_evaluable (and not_visible / error) results are excluded and
# counted separately; freshness is separate; no rules => ``no_rules``, never
# 100. Trend = the newest MAX_RESULTS results across the table's rules,
# replayed in time order (score after each result). Open incidents = rules
# whose latest result is ``fail``.

SEVERITY_WEIGHT = {"critical": 3, "warn": 1}
_EXCLUDED = ("not_evaluable", "not_visible", "error")


def _at(r: Dict[str, Any]) -> float:
    a = r.get("at")
    if isinstance(a, bool) or not isinstance(a, (int, float)) or a != a:
        return 0.0
    return float(a)


def _score_of(latest: Dict[str, str], weights: Dict[str, int]) -> Optional[float]:
    num = den = 0
    for rid, st in latest.items():
        if st in ("pass", "fail"):
            w = weights.get(rid, 1)
            den += w
            if st == "pass":
                num += w
    return round(100.0 * num / den, 1) if den else None


def scorecard(table: str, rules: List[Dict[str, Any]],
              results: List[Dict[str, Any]]) -> Dict[str, Any]:
    """Build the scorecard for one table.

    Args:
        table: the (already visibility-checked) table name.
        rules: ``[{"id", "name", "rule"}]`` for the viewer-visible rules of
            ``table`` (``rule`` is a normalised rule).
        results: stored ``dq_result`` entries the viewer may see; entries
            whose ``rule_id`` is not in ``rules`` are ignored.

    Returns:
        ``{table, status, score, rules, evaluated, excluded, unrun, trend,
        incidents}``; ``status`` is ``no_rules`` | ``no_results`` | ``ok``.
        Values are counts/statuses only, never row data.
    """
    by_id = {r["id"]: r for r in rules if isinstance(r, dict) and isinstance(r.get("id"), str)}
    weights = {rid: SEVERITY_WEIGHT.get(r["rule"].get("severity"), 1)
               for rid, r in by_id.items()}
    res = [r for r in results if isinstance(r, dict) and r.get("rule_id") in by_id
           and r.get("status") in RESULT_STATUSES]
    res.sort(key=_at)
    # Latest status per rule over the full history; streak start for fails.
    latest: Dict[str, Dict[str, Any]] = {}
    since: Dict[str, float] = {}
    for r in res:
        rid = r["rule_id"]
        prev = latest.get(rid)
        if r["status"] == "fail" and (prev is None or prev["status"] != "fail"):
            since[rid] = _at(r)
        latest[rid] = r
    # Trend over the newest MAX_RESULTS results, replayed with the state
    # carried in from the older ones.
    cut = max(0, len(res) - MAX_RESULTS)
    state: Dict[str, str] = {r["rule_id"]: r["status"] for r in res[:cut]}
    trend = []
    for r in res[cut:]:
        state[r["rule_id"]] = r["status"]
        trend.append({"at": _at(r), "score": _score_of(state, weights)})
    cur = {rid: r["status"] for rid, r in latest.items()}
    score = _score_of(cur, weights)
    incidents = []
    for rid, r in latest.items():
        if r["status"] != "fail":
            continue
        rule = by_id[rid]["rule"]
        incidents.append({"rule_id": rid, "name": by_id[rid].get("name"),
                          "type": rule.get("type"), "severity": rule.get("severity"),
                          "column": rule.get("column"), "since": since.get(rid, _at(r)),
                          "last_at": _at(r)})
    incidents.sort(key=lambda i: (i["severity"] != "critical", -i["last_at"], i["rule_id"]))
    excluded = {s: 0 for s in _EXCLUDED}
    for st in cur.values():
        if st in excluded:
            excluded[st] += 1
    if not by_id:
        status = "no_rules"
    elif score is None:
        status = "no_results"
    else:
        status = "ok"
    return {"table": table, "status": status, "score": score, "rules": len(by_id),
            "evaluated": sum(1 for s in cur.values() if s in ("pass", "fail")),
            "excluded": excluded, "unrun": len(by_id) - len(cur),
            "trend": trend, "incidents": incidents}
