"""Pure report helpers for the Web UI (UI2-2f helper slice).

No engine access, no I/O. The gateway scheduler (UI2-SCH) runs the referenced
query asset as the report OWNER and passes the viewer-visible result here.

Report body (kind ``report``; anything else is refused, fail closed)::

    query_asset_id  str, required, [A-Za-z0-9_-]{1,64}
    schedule        dict {"interval_s": int >= 300} | {"daily": "HH:MM"}
                    or str "every <N>s" | "daily HH:MM" (normalised to dict)
    format          "csv" | "json"           (default "csv")
    retain          int 1..MAX_RETAIN        (default 5)

Per the UI2-2f decision: interval >= 300 s, format csv|json, retain <= 10.
Schedules use a fixed regex grammar; nothing is ever evaluated.

``report_result`` (UI2-A): report_id, format, at, runner, columns, rows
(<= 1000), truncated, source_tables. ``build_result`` also enforces the
256 KB size budget by dropping trailing rows.

Sharing (2f): results are private to the owner; sharing beyond private is
refused when any source column is classified pii/confidential unless the
sharer is admin. Unknown classification state fails closed.
"""
import csv
import html
import io
import json
import math
import re
import time
import unicodedata
from typing import Any, Dict, Iterable, List, Mapping, Optional

ALLOWED_KEYS = frozenset({"query_asset_id", "schedule", "format", "retain",
                          "last_run", "run_seq"})  # last two: server-owned (UI2-SCH)
FORMATS = ("csv", "json")
MIN_INTERVAL_S = 300
MAX_INTERVAL_S = 30 * 86400
MAX_RETAIN = 10
DEFAULT_RETAIN = 5
ROW_CAP = 1000
MAX_RESULT_BYTES = 256 * 1024
MAX_STR = 128
MAX_COLUMNS = 256
SENSITIVE = frozenset({"pii", "confidential"})
VISIBILITIES = ("private", "roles", "authenticated")

_ID_RE = re.compile(r"\A[A-Za-z0-9_-]{1,64}\Z")
_HHMM_RE = re.compile(r"\A([01][0-9]|2[0-3]):([0-5][0-9])\Z")
_EVERY_RE = re.compile(r"\Aevery ([1-9][0-9]{0,7})s\Z")
_DAILY_RE = re.compile(r"\Adaily ([0-9]{2}:[0-9]{2})\Z")
_FORMULA_START = ("=", "+", "-", "@", "\t", "\r")


def _check_interval(v: Any) -> int:
    if type(v) is not int:
        raise ValueError("schedule.interval_s must be an integer")
    if not MIN_INTERVAL_S <= v <= MAX_INTERVAL_S:
        raise ValueError(f"schedule.interval_s must be in {MIN_INTERVAL_S}..{MAX_INTERVAL_S}")
    return v


def _check_hhmm(v: Any) -> str:
    if not isinstance(v, str) or not _HHMM_RE.match(v):
        raise ValueError("schedule.daily must be 'HH:MM' (24h)")
    return v


def validate_schedule(schedule: Any) -> Dict[str, Any]:
    """Validate a schedule and return its normalised dict form.

    Raises:
        ValueError: on anything outside the restricted grammar.
    """
    if isinstance(schedule, str):
        if len(schedule) > MAX_STR:
            raise ValueError("schedule too long")
        m = _EVERY_RE.match(schedule)
        if m:
            return {"interval_s": _check_interval(int(m.group(1)))}
        m = _DAILY_RE.match(schedule)
        if m:
            return {"daily": _check_hhmm(m.group(1))}
        raise ValueError("schedule must be 'every <N>s' or 'daily HH:MM'")
    if isinstance(schedule, dict):
        if len(schedule) != 1:
            raise ValueError("schedule must have exactly one of interval_s, daily")
        (key, val), = schedule.items()
        if key == "interval_s":
            return {"interval_s": _check_interval(val)}
        if key == "daily":
            return {"daily": _check_hhmm(val)}
        raise ValueError("schedule must have exactly one of interval_s, daily")
    raise ValueError("schedule must be a string or an object")


def validate_report(body: Any) -> Dict[str, Any]:
    """Validate a report asset body and return a normalised copy.

    Raises:
        ValueError: unknown fields, wrong types, out-of-range values.
    """
    if not isinstance(body, dict):
        raise ValueError("report body must be an object")
    for k in body:
        if not isinstance(k, str) or k not in ALLOWED_KEYS:
            raise ValueError("unknown report field")
    qid = body.get("query_asset_id")
    if not isinstance(qid, str) or not _ID_RE.match(qid):
        raise ValueError("query_asset_id must match [A-Za-z0-9_-]{1,64}")
    if "schedule" not in body:
        raise ValueError("schedule is required")
    schedule = validate_schedule(body["schedule"])
    fmt = body.get("format", "csv")
    if not isinstance(fmt, str) or fmt not in FORMATS:
        raise ValueError("format must be one of: " + ", ".join(FORMATS))
    retain = body.get("retain", DEFAULT_RETAIN)
    if type(retain) is not int or not 1 <= retain <= MAX_RETAIN:
        raise ValueError(f"retain must be an integer in 1..{MAX_RETAIN}")
    if "last_run" in body:
        lr = body["last_run"]
        if (isinstance(lr, bool) or not isinstance(lr, (int, float))
                or not math.isfinite(lr) or lr < 0):
            raise ValueError("last_run must be a finite number >= 0")
    if "run_seq" in body:
        rs = body["run_seq"]
        if type(rs) is not int or rs < 0:
            raise ValueError("run_seq must be an integer >= 0")
    return {"query_asset_id": qid, "schedule": schedule, "format": fmt,
            "retain": retain}


def _json_safe(v: Any) -> Any:
    if v is None or isinstance(v, (bool, int, str)):
        return v
    if isinstance(v, float):
        return v if math.isfinite(v) else None
    return str(v)


def build_result(columns: Iterable[Any], rows: Iterable[Any], runner: str,
                 source_tables: Iterable[Any], cap: int = ROW_CAP,
                 report_id: Optional[str] = None, fmt: str = "csv",
                 at: Optional[float] = None) -> Dict[str, Any]:
    """Build a ``report_result`` body, truncating to ``cap`` rows / 256 KB.

    ``rows`` may be lists (column order) or dicts keyed by column name.
    """
    if type(cap) is not int or not 0 <= cap <= ROW_CAP:
        raise ValueError(f"cap must be an integer in 0..{ROW_CAP}")
    if fmt not in FORMATS:
        raise ValueError("format must be one of: " + ", ".join(FORMATS))
    cols = [str(c) for c in columns]
    if len(cols) > MAX_COLUMNS:
        raise ValueError(f"too many columns (max {MAX_COLUMNS})")
    if any(len(c) > MAX_STR for c in cols):
        raise ValueError(f"column name longer than {MAX_STR}")
    out_rows: List[List[Any]] = []
    truncated = False
    for row in rows:
        if len(out_rows) >= cap:
            truncated = True
            break
        if isinstance(row, Mapping):
            vals = [row.get(c) for c in cols]
        else:
            vals = list(row)[:len(cols)]
            vals += [None] * (len(cols) - len(vals))
        out_rows.append([_json_safe(v) for v in vals])
    result = {"report_id": report_id, "format": fmt,
              "at": time.time() if at is None else at, "runner": str(runner),
              "columns": cols, "rows": out_rows, "truncated": truncated,
              "source_tables": sorted({str(t) for t in source_tables})}
    if result_size(result) > MAX_RESULT_BYTES:
        result["truncated"] = True
        lo, hi = 0, len(out_rows)  # largest n with size(rows[:n]) <= cap
        while lo < hi:
            mid = (lo + hi + 1) // 2
            result["rows"] = out_rows[:mid]
            if result_size(result) <= MAX_RESULT_BYTES:
                lo = mid
            else:
                hi = mid - 1
        result["rows"] = out_rows[:lo]
        if result_size(result) > MAX_RESULT_BYTES:
            raise ValueError("report result metadata exceeds the size limit")
    return result


def result_size(result: Mapping[str, Any]) -> int:
    """UTF-8 byte size measured exactly as the engine's _asset_validate does."""
    return len(json.dumps(result, sort_keys=True, separators=(",", ":"),
                          ensure_ascii=False, allow_nan=False).encode("utf-8"))


def _csv_cell(v: Any) -> str:
    if not isinstance(v, str):
        return "" if v is None else str(v)
    for ch in v:
        if ch in _FORMULA_START:
            return "'" + v
        if ch.isspace() or unicodedata.category(ch) in ("Cf", "Zs", "Zl", "Zp"):
            continue
        break
    return v


def render_csv(result: Mapping[str, Any]) -> str:
    """CSV text; str cells whose first non-space char is = + - @ tab CR get a ' prefix."""
    buf = io.StringIO()
    w = csv.writer(buf, lineterminator="\r\n")
    w.writerow([_csv_cell(c) for c in result.get("columns", [])])
    for row in result.get("rows", []):
        w.writerow([_csv_cell(v) for v in row])
    return buf.getvalue()


def render_html(result: Mapping[str, Any]) -> str:
    """A plain HTML table; every value is escaped text, no markup passes."""
    e = lambda v: html.escape("" if v is None else str(v), quote=True)
    parts = ["<table><thead><tr>"]
    parts += [f"<th>{e(c)}</th>" for c in result.get("columns", [])]
    parts.append("</tr></thead><tbody>")
    for row in result.get("rows", []):
        parts.append("<tr>" + "".join(f"<td>{e(v)}</td>" for v in row) + "</tr>")
    parts.append("</tbody></table>")
    if result.get("truncated"):
        parts.append("<p>Result truncated.</p>")
    return "".join(parts)


def sharing_allowed(report: Mapping[str, Any], classifications: Any,
                    viewer_is_admin: bool) -> bool:
    """Whether a report result may have the requested visibility.

    ``report['visibility']`` (default private). ``classifications`` maps
    source columns (any key form) to a label string or list of labels.
    Private is always allowed; admin may share anything; otherwise sharing
    is refused when any label is pii/confidential or the map is unusable.
    """
    vis = report.get("visibility", "private") if isinstance(report, Mapping) else None
    if vis not in VISIBILITIES:
        return False
    if vis == "private" or viewer_is_admin is True:
        return True
    if not isinstance(classifications, Mapping):
        return False
    for label in classifications.values():
        labels = label if isinstance(label, (list, tuple, set, frozenset)) else [label]
        for lb in labels:
            if lb is None:
                continue
            if not isinstance(lb, str) or lb.strip().lower() in SENSITIVE:
                return False
    return True
