"""Column profiling helper for the Web UI data-quality pages (Web UI v2 Phase 3).

``profile_table(engine, table, sample_limit=10000)`` reads at most
``sample_limit`` rows of ``table`` through the facade (``execute_sql`` with a
``LIMIT``, falling back to ``select``) under whatever principal the caller has
bound, so RLS, column masking, ACL and SEC-VIS apply. It never touches storage
directly. Pure module: no gateway, engine or UI dependencies beyond the facade.

Security rules:
* Columns come from ``security_visible_columns_for(table)``; ``None`` (table
  unreadable) raises ``KeyError("Unknown table: X")``, the same error as a
  missing table. Hidden columns are never reported.
* A masked column (any sampled value is a ``MaskedValue`` or ``'***'``) is
  reported with ``masked: true`` and null counts only.
* ``top_values`` only for low-cardinality str/bool columns whose annotation
  classification is not pii/confidential; classification lookup failure is
  treated as classified (fail closed). pii/confidential columns also omit
  min/max/mean (decision 3 in docs/design/WEB_UI_V2.md section 7).
* Output strings are capped at ``MAX_STR`` characters.

Bounded work: the SQL path reads at most ``sample_limit + 1`` rows. The
``select`` fallback (SQL disabled, or a name that is not a plain identifier)
reads the WHOLE table and then slices it, so its cost is not bounded by the
sample; gateway routes should use an engine with SQL enabled (the 3b route
does). Non-finite floats (NaN counts as null, +-inf as ``nonfinite_count``)
and ints beyond ``HUGE_INT`` (``mean_excluded``) never raise and never reach
mean/histogram; output is always ``json.dumps(allow_nan=False)``-safe.
"""

import math
import re
from typing import Any, Dict, List, Optional

MAX_STR = 100
MAX_TOP = 5
DISTINCT_CAP = 1000       # distinct_count is exact up to this, then capped
TOP_MAX_DISTINCT = 50     # "low cardinality" threshold for top_values
DEFAULT_SAMPLE = 10000
MAX_SAMPLE = 200000
_CLASSIFIED = ("pii", "confidential")
HIST_BUCKETS = 20
HUGE_INT = 10 ** 300
BIG_INT_STR = 10 ** 15  # ints with > 15 digits: min/max emitted as strings
_IDENT_RE = re.compile(r"\A[A-Za-z_][A-Za-z0-9_]*\Z")


def _cap(v: Any) -> Any:
    if isinstance(v, str) and len(v) > MAX_STR:
        return v[:MAX_STR]
    return v


def _is_masked(v: Any) -> bool:
    if isinstance(v, str):
        try:
            from services.data_plane.optional.security.column_security import MaskedValue
            if isinstance(v, MaskedValue):
                return True
        except Exception:  # noqa: BLE001
            pass
        return v == "***"
    return False


def _is_null(v: Any) -> bool:
    return v is None or (isinstance(v, float) and math.isnan(v))


def _bound_principal(engine: Any) -> Any:
    """The bound principal; raises if it cannot be determined."""
    fn = getattr(engine, "_sec_principal", None)
    if fn is not None:
        return fn()
    from services.data_plane.optional.security.context import current_principal
    return current_principal()


def _policy_masked(engine: Any, table: str, cols: List[str]) -> set:
    """Columns the bound principal sees masked per column policy.

    Fail closed: an empty set only when no principal is bound (trusted caller,
    values decide). With a principal bound, a missing/None column-security
    subsystem or any error masks every column.
    """
    try:
        p = _bound_principal(engine)
    except Exception:  # noqa: BLE001
        return set(cols)
    if p is None:
        return set()
    try:
        cs = engine._registry.col_security
        if cs is None:
            return set(cols)
        roles = set(getattr(p, "roles", ()) or ())
        return {c for c in cols if cs.column_access(cs.get_policy(table, c), roles) != "raw"}
    except Exception:  # noqa: BLE001
        return set(cols)


def _histogram(vals: List[Any], lo: Any, hi: Any) -> List[Dict[str, Any]]:
    try:
        flo, fhi = float(lo), float(hi)
    except (OverflowError, TypeError, ValueError):
        return []
    if not (math.isfinite(flo) and math.isfinite(fhi)):
        return []
    if fhi == flo:
        return [{"lo": lo, "hi": hi, "count": len(vals)}]
    width = (fhi - flo) / HIST_BUCKETS
    if not math.isfinite(width) or width <= 0:
        return []
    counts = [0] * HIST_BUCKETS
    for v in vals:
        try:
            i = int((float(v) - flo) / width)
        except (OverflowError, ValueError):
            continue
        counts[min(max(i, 0), HIST_BUCKETS - 1)] += 1
    return [{"lo": flo + k * width, "hi": flo + (k + 1) * width, "count": c}
            for k, c in enumerate(counts)]


def _type_name(t: Any) -> str:
    return _cap(getattr(t, "__name__", None) or str(t))


def _classification(engine: Any, table: str, col: str) -> Optional[str]:
    """Column (else table) classification; 'pii' on any error (fail closed)."""
    fn = getattr(engine, "annotation_get", None)
    if fn is None:
        return None
    try:
        a = fn(table, col) or {}
        c = a.get("classification")
        if c is None:
            c = (fn(table) or {}).get("classification")
        return c
    except Exception:  # noqa: BLE001
        return "pii"


def _sample(engine: Any, table: str, n: int) -> List[Dict[str, Any]]:
    if _IDENT_RE.match(table) and hasattr(engine, "execute_sql"):
        try:
            rows = engine.execute_sql(f"SELECT * FROM {table} LIMIT ?", params=[n])
            if isinstance(rows, list):
                return rows
        except PermissionError:
            raise
        except Exception:  # noqa: BLE001  (SQL disabled / reserved name): use select
            pass
    return list(engine.select(table) or [])[:n]


def profile_table(engine: Any, table: str, sample_limit: int = DEFAULT_SAMPLE) -> Dict[str, Any]:
    """Profile up to ``sample_limit`` rows of ``table`` as the bound principal.

    Returns:
        ``{table, sampled, rows_scanned, row_count_sampled, truncated, columns:[
        {name, type, null_count, null_pct, nonfinite_count, distinct_count,
        distinct_capped, min, max, mean, mean_excluded, len_min, len_max,
        len_mean, histogram, top_values, masked}]}``. ``sampled``/``truncated``:
        more rows exist than were profiled; ``rows_scanned``: rows read.

    Raises:
        KeyError: ``Unknown table: X`` for a missing or unreadable table.
        ValueError: bad ``sample_limit``.
    """
    if not isinstance(table, str) or not table:
        raise KeyError(f"Unknown table: {_cap(str(table))}")
    if isinstance(sample_limit, bool) or not isinstance(sample_limit, int) \
            or not 1 <= sample_limit <= MAX_SAMPLE:
        raise ValueError(f"sample_limit must be an int in 1..{MAX_SAMPLE}")
    unknown = KeyError(f"Unknown table: {_cap(table)}")
    try:
        if not engine.table_exists(table):
            raise unknown
        cols = engine.security_visible_columns_for(table)
    except (KeyError, ValueError):
        raise unknown from None
    if cols is None:
        raise unknown
    schema = engine.get_schema(table) or {}
    try:
        rows = _sample(engine, table, sample_limit + 1)
    except (KeyError, ValueError):
        raise unknown from None
    scanned = len(rows)
    truncated = scanned > sample_limit
    rows = rows[:sample_limit]
    n = len(rows)
    pol_masked = _policy_masked(engine, table, cols)

    acc = {c: {"nulls": 0, "nonfinite": 0, "masked": c in pol_masked, "distinct": {},
               "dcap": False, "min": None, "max": None, "isum": 0, "fsum": 0.0, "num": 0,
               "huge": False, "nums": [], "cmp_ok": True,
               "lmin": None, "lmax": None, "lsum": 0, "lnum": 0}
           for c in cols}
    for r in rows:  # single pass
        for c in cols:
            a = acc[c]
            v = r.get(c)
            if _is_null(v):
                a["nulls"] += 1
                continue
            if a["masked"] or _is_masked(v):
                a["masked"] = True
                continue
            if isinstance(v, float) and not math.isfinite(v):
                a["nonfinite"] += 1
                continue
            try:
                key = (type(v).__name__, v)
                hash(key)
            except TypeError:
                key = (type(v).__name__, repr(v))
            d = a["distinct"]
            if key in d:
                d[key] += 1
            elif len(d) < DISTINCT_CAP:
                d[key] = 1
            else:
                a["dcap"] = True
            if isinstance(v, (int, float)) and not isinstance(v, bool):
                if isinstance(v, int) and abs(v) > HUGE_INT:
                    a["huge"] = True
                else:
                    if isinstance(v, int):
                        a["isum"] += v
                    else:
                        a["fsum"] += v
                    a["num"] += 1
                    a["nums"].append(v)
            if isinstance(v, str):
                ln = len(v)
                a["lmin"] = ln if a["lmin"] is None else min(a["lmin"], ln)
                a["lmax"] = ln if a["lmax"] is None else max(a["lmax"], ln)
                a["lsum"] += ln
                a["lnum"] += 1
            if a["cmp_ok"] and not isinstance(v, (list, dict, bytes)):
                try:
                    if a["min"] is None or v < a["min"]:
                        a["min"] = v
                    if a["max"] is None or v > a["max"]:
                        a["max"] = v
                except TypeError:
                    a["cmp_ok"] = False
                    a["min"] = a["max"] = None

    out_cols = []
    for c in cols:
        a = acc[c]
        t = schema.get(c)
        col: Dict[str, Any] = {
            "name": _cap(c), "type": _type_name(t), "null_count": a["nulls"],
            "null_pct": round(100.0 * a["nulls"] / n, 2) if n else 0.0,
            "nonfinite_count": 0, "distinct_count": None, "distinct_capped": False,
            "min": None, "max": None, "min_str": False, "max_str": False, "mean": None, "mean_excluded": False,
            "len_min": None, "len_max": None, "len_mean": None,
            "histogram": [], "top_values": [], "masked": a["masked"]}
        if not a["masked"]:
            cls = _classification(engine, table, c)
            classified = cls in _CLASSIFIED
            col["nonfinite_count"] = a["nonfinite"]
            col["distinct_count"] = len(a["distinct"])
            col["distinct_capped"] = a["dcap"]
            if a["lnum"] and not classified:  # lengths reveal formats (SSN, phone)
                col["len_min"], col["len_max"] = a["lmin"], a["lmax"]
                col["len_mean"] = a["lsum"] / a["lnum"]
            if not classified:
                if a["cmp_ok"]:
                    for k in ("min", "max"):
                        v = a[k]
                        if isinstance(v, int) and not isinstance(v, bool) \
                                and abs(v) >= BIG_INT_STR:
                            col[k], col[k + "_str"] = _cap(str(v)), True
                        elif not isinstance(v, bytes):
                            col[k] = _cap(v)
                col["mean_excluded"] = a["huge"]
                if a["num"] and t is not bool:
                    try:
                        m = (a["isum"] / a["num"]) + (a["fsum"] / a["num"])
                        col["mean"] = m if math.isfinite(m) else None
                    except OverflowError:
                        col["mean_excluded"] = True
                    if a["nums"]:
                        col["histogram"] = _histogram(a["nums"], min(a["nums"]), max(a["nums"]))
                kinds = {k[0] for k in a["distinct"]}
                if (t in (str, bool) or (kinds and kinds <= {"str", "bool"})) \
                        and not a["dcap"] and len(a["distinct"]) <= TOP_MAX_DISTINCT:
                    top = sorted(a["distinct"].items(),
                                 key=lambda kv: (-kv[1], str(kv[0])))[:MAX_TOP]
                    col["top_values"] = [{"value": _cap(k[1]), "count": v} for k, v in top]
        out_cols.append(col)
    return {"table": _cap(table), "sampled": truncated, "rows_scanned": n,
            "row_count_sampled": n, "truncated": truncated, "columns": out_cols}
