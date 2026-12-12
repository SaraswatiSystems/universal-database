"""Pure profile-drift helpers for the data-quality drift rule (UI2-3h).

No I/O, no engine or gateway access. Input is two ``ui_profile.profile_table``
results (a stored baseline and the current profile). For each column:

* ``null_pct`` drift is measured in absolute percentage points
  (``|current - baseline|``; UI2-3h-F3), because a relative shift is
  misleading near 0.
* ``distinct_count`` and, for numeric columns only, ``mean`` drift is the
  relative shift in percent: ``|current - baseline| / |baseline| * 100``.

Math is exact (``Fraction`` built from the decimal text of each value). If both
values are 0 the relative shift is 0; if only the baseline is 0 the shift is
unbounded: the field is ``None`` and ``shift_unbounded`` is true (UI2-3h-F2), so
output is JSON-safe (never Infinity/NaN), and the column fails. A column passes
(``drift_ok``) when every computed shift is ``<= max_shift_pct`` (points for
null_pct, percent otherwise). If either side has ``distinct_capped`` the column
is ``inexact`` and its distinct shift is reported but never fails the threshold
(fail open on inexact). A column absent on either side is ``missing`` and fails.
"""

import math
from fractions import Fraction
from typing import Any, Dict, Iterable, List, Optional

DEFAULT_MAX_SHIFT_PCT = 10
METRICS = ("null_pct", "distinct_count")
MAX_COLUMNS = 1000

INF = float("inf")


def _frac(name: str, v: Any) -> Fraction:
    """Convert a finite int/float to an exact Fraction; raise ValueError otherwise."""
    if isinstance(v, bool) or not isinstance(v, (int, float)):
        raise ValueError(f"{name} must be a number")
    if isinstance(v, float):
        if not math.isfinite(v):
            raise ValueError(f"{name} must be finite")
        return Fraction(repr(v))
    return Fraction(v)


def shift_pct(baseline: Fraction, current: Fraction) -> Fraction:
    """Return ``|current - baseline| / |baseline| * 100``; baseline must be non-zero."""
    return abs(current - baseline) * 100 / abs(baseline)


def _shift(baseline: Fraction, current: Fraction) -> Any:
    """Shift as Fraction, or ``INF`` when only the baseline is zero."""
    if baseline == 0:
        return Fraction(0) if current == 0 else INF
    return _bound(shift_pct(baseline, current))


def _bound(s: Fraction) -> Any:
    """Return ``s``, or ``INF`` when it cannot be represented as a float (UI2-3h-F4)."""
    try:
        float(s)
    except OverflowError:
        return INF
    return s


def _out(v: Any) -> Optional[float]:
    """Render a shift for JSON output: float, or ``None`` when unbounded."""
    return None if v == INF else float(v)


def _is_numeric(col: Dict[str, Any]) -> bool:
    m = col.get("mean")
    return m is not None and not isinstance(m, bool) and isinstance(m, (int, float))


def _index(name: str, profile: Any) -> Dict[str, Dict[str, Any]]:
    if not isinstance(profile, dict):
        raise ValueError(f"{name} profile must be a dict")
    cols = profile.get("columns")
    if not isinstance(cols, list):
        raise ValueError(f"{name} profile needs a 'columns' list")
    if len(cols) > MAX_COLUMNS:
        raise ValueError(f"{name} profile has too many columns")
    out: Dict[str, Dict[str, Any]] = {}
    for c in cols:
        if not isinstance(c, dict) or not isinstance(c.get("name"), str):
            raise ValueError(f"{name} profile column must be a dict with a string name")
        out[c["name"]] = c
    return out


def compare_profiles(baseline: Dict[str, Any], current: Dict[str, Any],
                     columns: Optional[Iterable[str]] = None,
                     max_shift_pct: Any = DEFAULT_MAX_SHIFT_PCT) -> Dict[str, Any]:
    """Compare two ui_profile profiles column by column.

    Args:
        baseline: stored baseline profile (``{"columns": [...]}``).
        current: latest profile.
        columns: column names to compare; default is the union of both sides
            (baseline order first).
        max_shift_pct: finite, non-negative threshold in percent (inclusive).

    Returns:
        ``{"max_shift_pct", "drift_ok", "columns": [{name, missing,
        null_pct_shift, distinct_shift_pct, mean_shift_pct, numeric,
        drift_ok, changed_metrics, shift_unbounded, inexact}]}``.
        ``null_pct_shift`` is in absolute percentage points; the other shifts
        are relative percent. ``shift_unbounded`` is true when a relative
        shift has a zero baseline and non-zero current, or is too large for a
        float (that field is then
        ``None``; the column fails unless it is an inexact distinct shift). ``inexact`` is true when either side has
        ``distinct_capped``; the distinct shift then never fails the column. ``changed_metrics`` lists
        ``{"metric", "reason"}`` for a metric that is ``None`` on exactly one
        side (``became_unavailable`` / ``became_available``, e.g. a column that
        became masked); such a metric fails the column. ``None`` on both sides
        is skipped. Shifts are floats or ``None``; output never holds
        Infinity or NaN.

    Raises:
        ValueError: bad types, non-finite values, negative or unrepresentable
            threshold.
    """
    thr = _frac("max_shift_pct", max_shift_pct)
    if thr < 0:
        raise ValueError("max_shift_pct must be non-negative")
    try:
        thr_out = float(thr)
    except OverflowError:
        raise ValueError("max_shift_pct is too large") from None
    b_idx = _index("baseline", baseline)
    c_idx = _index("current", current)
    if columns is None:
        names: List[str] = list(b_idx) + [n for n in c_idx if n not in b_idx]
    else:
        if isinstance(columns, str):
            raise ValueError("columns must be a list of names")
        names = list(columns)
        if len(names) > MAX_COLUMNS or not all(isinstance(n, str) for n in names):
            raise ValueError("columns must be a list of at most %d strings" % MAX_COLUMNS)
    results: List[Dict[str, Any]] = []
    for n in names:
        b, c = b_idx.get(n), c_idx.get(n)
        r: Dict[str, Any] = {"name": n, "missing": b is None or c is None,
                             "null_pct_shift": None, "distinct_shift_pct": None,
                             "mean_shift_pct": None, "numeric": False, "drift_ok": False,
                             "changed_metrics": [], "shift_unbounded": False,
                             "inexact": False}
        if r["missing"]:
            results.append(r)
            continue
        shifts = []
        changed: List[Dict[str, str]] = r["changed_metrics"]

        def _avail(key: str, bv: Any, cv: Any) -> bool:
            """True when both sides have the metric; record a one-sided None."""
            if bv is None and cv is None:
                return False  # e.g. distinct_count None for masked columns
            if bv is None or cv is None:
                present = cv if bv is None else bv
                side = "current" if bv is None else "baseline"
                if key != "mean" or _is_numeric({"mean": present}):
                    _frac(f"{side} {n}.{key}", present)  # validate the present side
                    changed.append({"metric": key, "reason": "became_available"
                                    if bv is None else "became_unavailable"})
                return False
            return True

        r["inexact"] = bool(b.get("distinct_capped")) or bool(c.get("distinct_capped"))
        bv, cv = b.get("null_pct"), c.get("null_pct")
        if _avail("null_pct", bv, cv):
            s = _bound(abs(_frac(f"current {n}.null_pct", cv)
                           - _frac(f"baseline {n}.null_pct", bv)))
            shifts.append(s)
            r["null_pct_shift"] = _out(s)
            if s == INF:
                r["shift_unbounded"] = True
        bv, cv = b.get("distinct_count"), c.get("distinct_count")
        if _avail("distinct_count", bv, cv):
            s = _shift(_frac(f"baseline {n}.distinct_count", bv),
                       _frac(f"current {n}.distinct_count", cv))
            if not r["inexact"]:
                shifts.append(s)
            r["distinct_shift_pct"] = _out(s)
            if s == INF:
                r["shift_unbounded"] = True  # reported even when inexact (no fail)
        if _is_numeric(b) and _is_numeric(c):
            r["numeric"] = True
            s = _shift(_frac(f"baseline {n}.mean", b["mean"]), _frac(f"current {n}.mean", c["mean"]))
            shifts.append(s)
            r["mean_shift_pct"] = _out(s)
            if s == INF:
                r["shift_unbounded"] = True
        else:
            _avail("mean", b.get("mean"), c.get("mean"))
            for side, col in (("baseline", b), ("current", c)):
                m = col.get("mean")
                if isinstance(m, float) and not math.isfinite(m):
                    raise ValueError(f"{side} {n}.mean must be finite")
        r["drift_ok"] = not changed and all(s != INF and s <= thr for s in shifts)
        results.append(r)
    return {"max_shift_pct": thr_out, "drift_ok": all(r["drift_ok"] for r in results),
            "columns": results}
