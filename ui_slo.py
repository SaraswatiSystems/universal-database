"""UI2-4f: pure SLO helpers (validation, error budget, burn rate).

No engine, gateway or I/O access: callers pass the SLO body (an ``slo`` asset
body, UI2-A keys ``sli, objective, latency_ms, window, description``) and
sampler-shaped records.

Objective scale: a FRACTION in (0, 1] (``0.999`` = 99.9 %). Percent values
such as ``99.9`` are refused rather than silently reinterpreted.

Sample shape: :class:`ui_observe.Sampler` records ``{seq, ts, qps, err_pct,
p50, p95, p99}`` where qps/err_pct/percentiles cover a 60 s facade window
ending at ``ts``. Records may instead carry explicit ``requests`` and
``errors`` counts for the interval since the previous record; those win.
Each record is weighted by ``dt`` = seconds since the previous record,
capped at :data:`SAMPLE_SPAN_S` (the first record counts for at most that
span) and clipped to the SLO window, so the 5 s overlapping samples are not
double counted. ``requests = qps * dt``, ``errors = requests * err_pct/100``.

Latency SLI: the sampler keeps percentiles, not histograms, so the bad
fraction of a sample is a PESSIMISTIC estimate (upper bound) read from them:
``0.01`` if p99 <= latency_ms (up to 1 % may still be slower), ``0.05`` if
p95 <= latency_ms < p99, ``0.5`` if p50 <= latency_ms < p95, ``1.0`` if
latency_ms < p50. So a latency SLO never reports SLI 1.0 and the remaining
budget is understated, never overstated. A value exactly equal
to the threshold is good. Samples without percentiles do not count as
covered.

History: the sampler buffer is process-lifetime and ~1 h; when the covered
time is below ``(1 - COVERAGE_TOLERANCE)`` of the window the status is
``insufficient_history`` and every figure describes only what is covered
(never extrapolated).

Burn-rate alerts (Google SRE workbook multi-window, multi-burn-rate, with
the long/short windows scaled to the SLO window because the budget here is
the SLO window's, not 30 days): ``fast`` when the burn over the last
``window/12`` AND over the last ``window/144`` (min 60 s) are both >= 14.4;
``slow`` when the burn over the last ``window/4`` AND over the last
``window/48`` (min 60 s) are both >= 6. (For 1h: fast 5 min + 60 s, slow
15 min + 75 s.) ``burn_rate`` itself is the whole-window burn (1.0 = budget
spent exactly at the end of the window). Status: ``exhausted`` when bad
events >= budget, else ``burning`` when a burn alert fires, else ``ok``.

Precision (SEC-OBS-SCOPE): :func:`error_budget` returns PRECISE values and
must be fed precise (admin) samples. For non-admins the gateway must pass the
result through :func:`coarsen_budget` (status kept, numbers bucketed), so a
single query by another user cannot be detected from SLO figures.
"""

import math
from fractions import Fraction
from typing import Any, Dict, Iterable, List, Optional

SLO_KEYS = frozenset({"sli", "objective", "latency_ms", "window", "description"})
SLIS = ("availability", "latency")
WINDOWS_S = {"1h": 3600, "24h": 86400, "7d": 604800}
DESCRIPTION_MAX = 500
LATENCY_MS_MAX = 3_600_000
# Latency bad fractions are estimated from p50/p95/p99 only (p99 <= t still
# counts 1 % bad), so a latency objective >= 0.99 is exhausted even in the
# best case. EXCLUSIVE upper bound: latency objectives must be < 0.99.
LATENCY_OBJECTIVE_LIMIT = 0.99
SAMPLE_SPAN_S = 60.0
COVERAGE_TOLERANCE = 0.01
FAST_BURN = 14.4
SLOW_BURN = 6.0
# (long divisor, short divisor, threshold) per alert, window_s / divisor.
BURN_ALERTS = (("fast", 12, 144, FAST_BURN), ("slow", 4, 48, SLOW_BURN))
MIN_SHORT_S = 60.0
OUTPUT_KEYS = ("status", "sli_value", "budget_total", "budget_remaining_pct",
               "burn_rate", "window_covered_s", "burn_alert")


def _finite_num(v: Any) -> bool:
    if not isinstance(v, (int, float)) or isinstance(v, bool):
        return False
    try:
        return math.isfinite(float(v))
    except OverflowError:  # ints beyond float range
        return False


def validate_slo(body: Any) -> Dict[str, Any]:
    """Validate an ``slo`` body; return a normalised copy.

    Raises:
        ValueError: unknown key, bad sli/objective/latency_ms/window/description.
    """
    if not isinstance(body, dict):
        raise ValueError("slo body must be an object")
    extra = set(body) - SLO_KEYS
    if extra:
        raise ValueError("unknown slo key(s): " + ", ".join(sorted(map(str, extra)))[:200])
    sli = body.get("sli")
    if sli not in SLIS:
        raise ValueError("sli must be availability or latency")
    obj = body.get("objective")
    if not _finite_num(obj) or not (0 < float(obj) <= 1):
        raise ValueError("objective must be a finite fraction in (0, 1]")
    if sli == "latency" and float(obj) >= LATENCY_OBJECTIVE_LIMIT:
        raise ValueError("latency objective must be below 0.99 (needs finer latency data)")
    win = body.get("window")
    if win not in WINDOWS_S:
        raise ValueError("window must be one of 1h, 24h, 7d")
    out: Dict[str, Any] = {"sli": sli, "objective": float(obj), "window": win}
    lat = body.get("latency_ms")
    if sli == "latency":
        if not _finite_num(lat) or not (0 < float(lat) <= LATENCY_MS_MAX):
            raise ValueError("latency_ms must be a finite number > 0 for latency SLIs")
        out["latency_ms"] = float(lat)
    elif lat is not None:
        raise ValueError("latency_ms is only allowed for latency SLIs")
    desc = body.get("description", "")
    if desc is None:
        desc = ""
    if not isinstance(desc, str) or len(desc) > DESCRIPTION_MAX:
        raise ValueError(f"description must be a string of at most {DESCRIPTION_MAX} chars")
    out["description"] = desc
    return out


def _q(v: Any) -> Fraction:
    """Exact rational of a finite number. Floats are read by their shortest
    decimal repr (``0.9`` -> 9/10), so decimal edges and objectives are
    exact and results are deterministic; ints are exact."""
    if isinstance(v, int) and not isinstance(v, bool):
        return Fraction(v)
    return Fraction(repr(float(v)))


_F0, _F1, _F100 = Fraction(0), Fraction(1), Fraction(100)
_LAT_BAD = (Fraction(1, 100), Fraction(5, 100), Fraction(1, 2), _F1)


def _bad_fraction_latency(rec: Dict[str, Any], thr: Fraction) -> Optional[Fraction]:
    p50, p95, p99 = rec.get("p50"), rec.get("p95"), rec.get("p99")
    if not all(_finite_num(p) for p in (p50, p95, p99)):
        return None
    if _q(p99) <= thr:
        return _LAT_BAD[0]
    if _q(p95) <= thr:
        return _LAT_BAD[1]
    if _q(p50) <= thr:
        return _LAT_BAD[2]
    return _LAT_BAD[3]


def _intervals(samples: Iterable[Any], start: Fraction, now: Fraction) -> List[Dict[str, Any]]:
    """Ordered, de-overlapped records inside [start, now] with their exact ``dt``."""
    recs = [r for r in samples if isinstance(r, dict) and _finite_num(r.get("ts"))]
    recs.sort(key=lambda r: float(r["ts"]))
    out = []
    span = _q(SAMPLE_SPAN_S)
    prev: Optional[Fraction] = None
    for r in recs:
        ts = _q(r["ts"])
        lo = ts - span if prev is None else max(prev, ts - span)
        prev = ts
        if ts > now:
            continue
        lo = max(lo, start)
        if ts <= lo:
            continue
        out.append({"rec": r, "dt": ts - lo, "ts": ts})
    return out


def _worst_case(pts: List[tuple]) -> tuple:
    """``pts`` = [(lo, hi, dt, f)] with the rate in [lo, hi]. Return
    (requests, bad) maximising bad/requests over the box. Linear-fractional,
    so the optimum is a vertex: sorted by f descending, the first k at ``hi``
    and the rest at ``lo``; every k is tried (exact arithmetic)."""
    pts = sorted(pts, key=lambda p: -p[3])
    req = sum((lo * dt for lo, _hi, dt, _f in pts), _F0)
    bad = sum((lo * dt * f for lo, _hi, dt, f in pts), _F0)
    best = (req, bad) if req > 0 else None
    for lo, hi, dt, f in pts:
        req += (hi - lo) * dt
        bad += (hi - lo) * dt * f
        if req > 0 and (best is None or bad * best[0] > best[1] * req):
            best = (req, bad)
    return best if best is not None else (_F0, _F0)


def _tally(items: List[Dict[str, Any]], slo: Dict[str, Any]) -> Dict[str, Fraction]:
    """Exact requests/bad/covered over ``items``. Records carrying ``qps_lo``
    and ``qps_hi`` (coarsened, non-admin) are weighted worst case: the bad
    share is the MAXIMUM over every rate in [qps_lo, qps_hi] (_worst_case)."""
    req = bad = covered = _F0
    box: List[tuple] = []
    thr = _q(slo["latency_ms"]) if slo["sli"] == "latency" else None
    for it in items:
        r, dt = it["rec"], it["dt"]
        boxed = _finite_num(r.get("qps_lo")) and _finite_num(r.get("qps_hi"))
        if boxed:
            lo, hi = max(_F0, _q(r["qps_lo"])), max(_F0, _q(r["qps_hi"]))
            n = _F1  # fraction mode; weights chosen in _worst_case
            e = (min(_F100, max(_F0, _q(r["err_pct"]))) / _F100
                 if _finite_num(r.get("err_pct")) else None)
        elif _finite_num(r.get("requests")):
            n = max(_F0, _q(r["requests"]))
            e = _q(r["errors"]) if _finite_num(r.get("errors")) else None
        elif _finite_num(r.get("qps")):
            n = max(_F0, _q(r["qps"])) * dt
            e = (n * min(_F100, max(_F0, _q(r["err_pct"]))) / _F100
                 if _finite_num(r.get("err_pct")) else None)
        else:
            continue
        if slo["sli"] == "availability":
            if e is None:
                continue
            bb = min(n, max(_F0, e))
        else:
            f = _bad_fraction_latency(r, thr)
            if f is None:
                continue
            bb = n * f
        covered += dt
        if boxed:
            box.append((min(lo, hi), max(lo, hi), dt, bb))  # bb is a fraction here
            continue
        req += n
        bad += bb
    if box:
        if req > 0:  # mixed input: treat exact records as a fixed box
            box.append((req, req, _F1, bad / req))
        req, bad = _worst_case(box)
    return {"requests": req, "bad": bad, "covered": covered}


def _burn(t: Dict[str, Fraction], objective: Fraction) -> Optional[Fraction]:
    if t["requests"] <= 0:
        return _F0
    allowed = _F1 - objective
    if allowed <= 0:
        return _F0 if t["bad"] <= 0 else None
    return (t["bad"] / t["requests"]) / allowed


def _floor_step(x: Fraction, step: Fraction) -> Fraction:
    return math.floor(x / step) * step


def error_budget(samples: Iterable[Any], slo: Dict[str, Any], now: float,
                 coarse: bool = False) -> Dict[str, Any]:
    """Error budget of ``slo`` over its window ending at ``now``.

    Returns the keys in :data:`OUTPUT_KEYS`; ``sli_value`` is None with no
    requests, ``burn_rate`` is None when objective is 1.0 and any bad event
    occurred (infinite burn). All arithmetic is exact (``fractions``); floats
    are read by their decimal repr. ``coarse=False``: precise floats.
    ``coarse=True`` (non-admin, SEC-OBS-SCOPE): the same figures floored
    EXACTLY before any float conversion (see :func:`coarsen_budget` for the
    rules), so a coarse value is never above the exact one and inputs whose
    exact figures fall in the same step give identical output.

    Raises:
        ValueError: invalid slo or non-finite ``now``.
    """
    slo = validate_slo(slo)
    if not _finite_num(now):
        raise ValueError("now must be a finite number")
    nowq = _q(now)
    win = WINDOWS_S[slo["window"]]
    winq = Fraction(win)
    obj = _q(slo["objective"])
    items = _intervals(samples if samples is not None else [], nowq - winq, nowq)
    t = _tally(items, slo)
    recs = [i["rec"] for i in items]

    req, bad = t["requests"], t["bad"]
    budget = (_F1 - obj) * req
    sli = None if req <= 0 else _F1 - bad / req
    if budget > 0:
        remaining = max(_F0, _F100 * (_F1 - bad / budget))
        exhausted = bad >= budget
    else:
        remaining = _F100 if bad <= 0 else _F0
        exhausted = bad > 0
    burn = _burn(t, obj)

    def _over(span: Fraction, thr: Fraction) -> bool:
        w = _tally(_intervals(recs, nowq - span, nowq), slo)
        if w["requests"] <= 0:
            return False
        b = _burn(w, obj)
        return b is None or b >= thr

    alert = "none"
    for name, ldiv, sdiv, thr in BURN_ALERTS:
        if (_over(winq / ldiv, _q(thr))
                and _over(max(_q(MIN_SHORT_S), winq / sdiv), _q(thr))):
            alert = name
            break

    if t["covered"] < winq * (_F1 - _q(COVERAGE_TOLERANCE)):
        status = "insufficient_history"
    elif exhausted:
        status = "exhausted"
    elif alert != "none":
        status = "burning"
    else:
        status = "ok"
    res = {"status": status, "burn_alert": alert}
    if not coarse:
        res.update({"sli_value": None if sli is None else float(sli),
                    "budget_total": float(budget),
                    "budget_remaining_pct": float(remaining),
                    "burn_rate": None if burn is None else float(burn),
                    "window_covered_s": float(t["covered"])})
        return {k: res[k] for k in OUTPUT_KEYS}
    res.update({"sli_value": None if sli is None else float(_floor_step(sli, Fraction(1, 100))),
                "budget_total": None,
                "budget_remaining_pct": int(_floor_step(remaining, Fraction(10))),
                "window_covered_s": int(_floor_step(t["covered"], Fraction(60)))})
    res["burn_rate"], res["burn_rate_bucket"] = _burn_bucket(burn)
    res = {**{k: res[k] for k in OUTPUT_KEYS}, "burn_rate_bucket": res["burn_rate_bucket"],
           "coarse": True}
    return res


_BURN_BUCKETS = ((1.0, "<1", 0.5), (SLOW_BURN, "1-6", 3.0),
                 (FAST_BURN, "6-14.4", 10.0), (math.inf, "14.4+", FAST_BURN))


def _burn_bucket(b: Any) -> tuple:
    if b is None:
        return None, None
    for edge, label, rep in _BURN_BUCKETS:
        if b < edge:
            return rep, label
    return _BURN_BUCKETS[-1][2], _BURN_BUCKETS[-1][1]


def coarsen_budget(res: Dict[str, Any]) -> Dict[str, Any]:
    """Non-admin view of :func:`error_budget` (SEC-OBS-SCOPE): status and
    burn_alert kept; sli_value to 2 decimals (floored), budget_total dropped
    to None (it is a request count), remaining pct floored to 10 % steps,
    burn_rate replaced by a bucket representative with ``burn_rate_bucket``,
    window_covered_s floored to 60 s. Keys unchanged plus the bucket label
    and ``coarse: True``."""
    out = dict(res)
    s = res.get("sli_value")
    # plain floor: never round up, so coarse values are never above precise ones
    out["sli_value"] = None if s is None else math.floor(s * 100) / 100
    out["budget_total"] = None
    out["budget_remaining_pct"] = math.floor(res.get("budget_remaining_pct", 0) / 10) * 10
    b = res.get("burn_rate")
    if b is None:
        out["burn_rate"], out["burn_rate_bucket"] = None, None
    else:
        for edge, label, rep in _BURN_BUCKETS:
            if b < edge:
                out["burn_rate"], out["burn_rate_bucket"] = rep, label
                break
    out["window_covered_s"] = math.floor(res.get("window_covered_s", 0) / 60) * 60
    out["coarse"] = True
    return out
