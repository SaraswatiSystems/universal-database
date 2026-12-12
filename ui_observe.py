"""Observe endpoints for the web UI (UI2-4a, docs/design/WEB_UI_V2.md section 7).

Pure helpers that build the payloads of ``GET /ui-api/observe/overview`` and
``GET /ui-api/observe/metrics`` from existing facade methods only (no engine
change). Every facade sub-call is wrapped: a disabled feature
(``RuntimeError("... not enabled")`` / ``NotImplementedError``) turns that
section into ``{"available": False, "reason": ...}`` so the endpoint always
answers 200.

Exposure: aggregates only (qps, error %, latency percentiles, cache and MVCC
counters). Nothing that can carry a table name or SQL text is returned: each
section is reduced to a whitelist of scalar numeric fields (``mvcc_stats``'s
per-table ``tables`` map and any nested/string value are dropped), so any
authenticated principal may read these endpoints.

SEC-OBS-SCOPE (2026-11-11): the values are GLOBAL, so precise numbers let a
non-admin observe other principals' activity (a single admin burst moved
alice's qps 0.22 -> 1.88). Non-admins therefore get :func:`coarsen_overview`
/ :func:`coarsen_metrics` / ``Sampler.series(coarse=True)``: qps, error % and
latency become a representative number plus a ``*_bucket`` label (edges in
``QPS_BUCKETS`` / ``ERR_BUCKETS`` / ``LAT_BUCKETS``, documented in
docs/design/WEB_UI_V2.md section 7), cache keeps only configured capacities
(no hit/miss/size/eviction counters), mvcc keeps only ``available``, and the
series has one sample per completed 60 s bin with ``ts`` floored to the bin.
Admins keep full precision.
"""

import collections
import datetime
import math
import threading
import time
import uuid
from typing import Any, Callable, Dict, List, Optional, Tuple

WINDOW_MIN = 10
WINDOW_MAX = 3600
DEFAULT_METRICS_WINDOW = 300

_HEALTH_STATUSES = frozenset({"HEALTHY", "DEGRADED", "UNHEALTHY", "UNKNOWN",
                              "CRITICAL", "WARNING"})


def clamp_window(raw: Optional[Any], default: int = DEFAULT_METRICS_WINDOW) -> int:
    """Parse ``window`` (seconds) and clamp it to 10..3600.

    Missing, empty or non-numeric values give ``default`` (itself clamped).
    """
    try:
        value = int(float(raw)) if raw not in (None, "") else int(default)
    except (TypeError, ValueError, OverflowError):
        value = int(default)
    return max(WINDOW_MIN, min(WINDOW_MAX, value))


def _unavailable(reason: str) -> Dict[str, Any]:
    return {"available": False, "reason": reason}


def _reason(exc: BaseException) -> str:
    msg = str(exc).lower()
    if "analytics" in msg:
        return "analytics_disabled"
    if "mvcc" in msg:
        return "mvcc_disabled"
    if "cache" in msg:
        return "cache_disabled"
    if isinstance(exc, NotImplementedError) or "not enabled" in msg \
            or "not available" in msg:
        return "feature_disabled"
    return "unavailable"


def _call(fn: Callable[[], Any]) -> Any:
    """Run one facade call; return ``(ok, value_or_section)``."""
    try:
        return True, fn()
    except (RuntimeError, NotImplementedError) as exc:
        return False, _unavailable(_reason(exc))
    except Exception:  # noqa: BLE001 - one bad section must never 500 the page
        return False, _unavailable("error")


def _num(v: Any) -> Optional[float]:
    if isinstance(v, bool) or not isinstance(v, (int, float)):
        return None
    if isinstance(v, float) and not math.isfinite(v):
        return None
    return v


# Explicit allowlists of the numeric keys of cache_stats() (LRU cache /
# buffer pool) and mvcc_stats() (shadow store phase 1 + legacy VersionStore
# shape). Anything else -- including a future key that happens to be named
# after a table -- is dropped (UI2-4b hardening).
CACHE_KEYS = frozenset({
    "size", "max_size", "bytes", "max_bytes", "hits", "misses", "hit_rate",
    "evictions", "expirations", "write_through_writes", "write_back_pending",
    "write_back_buffer_size", "pool_size", "max_pool_size", "flushes",
    "dirty_pages", "pinned_pages",
})
MVCC_KEYS = frozenset({
    "writers", "oldest_snapshot_age_s", "entries", "pending_writers",
    "committed_retained", "live_snapshots", "reclaimed", "total_versions",
    "total_tables", "version_counter",
})


def _scalars(d: Any, allowed: frozenset) -> Dict[str, Any]:
    """Keep only allowlisted top-level keys whose value is a finite number or
    bool (drops nested maps such as per-table detail, every string, and every
    key not in ``allowed``)."""
    out: Dict[str, Any] = {}
    if not isinstance(d, dict):
        return out
    for k, v in d.items():
        if not isinstance(k, str) or k not in allowed:
            continue
        if isinstance(v, bool):
            out[k] = v
        elif _num(v) is not None:
            out[k] = v
    return out


def _number_section(fn: Callable[[], Any], key: str) -> Dict[str, Any]:
    ok, val = _call(fn)
    if not ok:
        return val
    n = _num(val)
    return {"available": True, key: n} if n is not None else _unavailable("error")


def latency(db: Any, window: int) -> Dict[str, Any]:
    """Latency percentiles (ms) section."""
    ok, val = _call(lambda: db.metrics_latency_percentiles(window))
    if not ok:
        return val
    out: Dict[str, Any] = {"available": True, "window_s": window}
    src = val if isinstance(val, dict) else {}
    for p in ("p50", "p95", "p99"):
        out[p] = _num(src.get(p))
    return out


def throughput(db: Any, window: int) -> Dict[str, Any]:
    """Queries-per-second section."""
    sec = _number_section(lambda: db.metrics_throughput(window), "qps")
    if sec.get("available"):
        sec["window_s"] = window
    return sec


def error_rate(db: Any, window: int) -> Dict[str, Any]:
    """Failed-query percentage section (0..100)."""
    sec = _number_section(lambda: db.metrics_error_rate(window), "pct")
    if sec.get("available"):
        # UI2-OBS-PCT: the facade returns a fraction 0..1; buckets, the
        # sampler's err_pct, ui_slo and observe.js all expect percent.
        sec["pct"] = min(100.0, max(0.0, sec["pct"] * 100.0))
        sec["window_s"] = window
        # query count over the SAME window, for the non-admin floor
        t = _number_section(lambda: db.metrics_throughput(window), "qps")
        sec["n"] = round(t["qps"] * window) if t.get("available") else None
    return sec


def health(db: Any) -> Dict[str, Any]:
    """Overall health status only (component detail is not exposed)."""
    ok, val = _call(db.analytics_health_check)
    if not ok:
        return val
    status = str(val.get("status", "UNKNOWN")).upper() if isinstance(val, dict) else "UNKNOWN"
    if status not in _HEALTH_STATUSES:
        status = "UNKNOWN"
    return {"available": True, "status": status}


def _stats_section(fn: Callable[[], Any], allowed: frozenset) -> Dict[str, Any]:
    ok, val = _call(fn)
    if not ok:
        return val
    out = {"available": True}
    out.update(_scalars(val, allowed))
    return out


def analytics_enabled(db: Any) -> bool:
    """True when the facade's analytics service is wired."""
    try:
        return bool(getattr(db._registry, "analytics", None))
    except Exception:  # noqa: BLE001
        return False


def overview(db: Any) -> Dict[str, Any]:
    """Payload of ``GET /ui-api/observe/overview`` (fixed windows: qps 60 s,
    error rate and latency 300 s)."""
    return {
        "server_time": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "analytics_enabled": analytics_enabled(db),
        "health": health(db),
        "throughput_qps": throughput(db, 60),
        "error_rate_pct": error_rate(db, 300),
        "latency": latency(db, 300),
        "cache": _stats_section(db.cache_stats, CACHE_KEYS),
        "mvcc": _stats_section(db.mvcc_stats, MVCC_KEYS),
    }


def metrics(db: Any, window: int) -> Dict[str, Any]:
    """Payload of ``GET /ui-api/observe/metrics?window=`` (window already clamped)."""
    return {
        "server_time": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "window_s": window,
        "throughput_qps": throughput(db, window),
        "error_rate_pct": error_rate(db, window),
        "latency": latency(db, window),
    }


# ---------------------------------------------------------------------------
# SEC-OBS-SCOPE: coarsening for non-admin viewers
# ---------------------------------------------------------------------------

# (upper_bound_exclusive, label, representative). The last bound is inf. An
# exact 0 (or None) is its own bucket "0" / representative 0.
QPS_BUCKETS = ((1.0, "<1", 0.5), (10.0, "1-10", 5.0), (100.0, "10-100", 50.0),
               (math.inf, "100+", 100.0))
ERR_BUCKETS = ((1.0, "<1%", 0.5), (5.0, "1-5%", 3.0), (20.0, "5-20%", 10.0),
               (math.inf, "20%+", 20.0))
# UI2-OBS-PCT decision: below this many queries in the window a non-admin
# gets no error rate at all, so a few admin queries cannot move the bucket.
MIN_ERR_QUERIES = 100


def _too_few_queries(qps: Any, window_s: Any) -> bool:
    q, w = _num(qps), _num(window_s)
    return q is None or w is None or q * w < MIN_ERR_QUERIES
LAT_BUCKETS = ((1.0, "<1 ms", 0.5), (10.0, "1-10 ms", 5.0),
               (100.0, "10-100 ms", 50.0), (1000.0, "100-1000 ms", 500.0),
               (math.inf, "1 s+", 1000.0))
COARSE_STEP_S = 60
# Cache keys a non-admin may see: configured capacities only, no counters.
CACHE_KEYS_COARSE = frozenset({"max_size", "max_bytes", "max_pool_size"})


def bucket(value: Any, edges: tuple, zero_label: str = "0") -> Any:
    """Map a number to ``(label, representative)``; None/non-finite -> (None, None).
    Exact 0 -> (zero_label, 0). Latency has no zero bucket (0 -> first bucket)."""
    v = _num(value)
    if v is None:
        return None, None
    if v <= 0 and zero_label is not None:
        return zero_label, 0
    for upper, label, rep in edges:
        if v < upper:
            return label, rep
    return edges[-1][1], edges[-1][2]


def _coarse_num_section(sec: Dict[str, Any], key: str, edges: tuple) -> Dict[str, Any]:
    if not isinstance(sec, dict) or not sec.get("available"):
        return sec
    out = dict(sec)
    label, rep = bucket(sec.get(key), edges)
    out[key] = rep
    out[key + "_bucket"] = label
    out["coarse"] = True
    return out


def _coarse_latency(sec: Dict[str, Any]) -> Dict[str, Any]:
    if not isinstance(sec, dict) or not sec.get("available"):
        return sec
    out = dict(sec)
    for p in ("p50", "p95", "p99"):
        label, rep = bucket(sec.get(p), LAT_BUCKETS, zero_label=None)
        out[p] = rep
        out[p + "_bucket"] = label
    out["coarse"] = True
    return out


def _coarse_common(payload: Dict[str, Any]) -> Dict[str, Any]:
    out = dict(payload)
    er = out.get("error_rate_pct")
    if isinstance(er, dict) and er.get("available"):
        n = _num(er.get("n"))
        if n is None or n < MIN_ERR_QUERIES:
            out["error_rate_pct"] = {"available": False, "reason": "insufficient_data"}
        else:
            out["error_rate_pct"] = {k: v for k, v in er.items() if k != "n"}
    if "throughput_qps" in out:
        out["throughput_qps"] = _coarse_num_section(out["throughput_qps"], "qps", QPS_BUCKETS)
    if "error_rate_pct" in out:
        out["error_rate_pct"] = _coarse_num_section(out["error_rate_pct"], "pct", ERR_BUCKETS)
    if "latency" in out:
        out["latency"] = _coarse_latency(out["latency"])
    out["coarse"] = True
    return out


def coarsen_overview(payload: Dict[str, Any]) -> Dict[str, Any]:
    """Non-admin view of :func:`overview` (SEC-OBS-SCOPE)."""
    out = _coarse_common(payload)
    cache = out.get("cache")
    if isinstance(cache, dict) and cache.get("available"):
        out["cache"] = {"available": True,
                        **{k: v for k, v in cache.items() if k in CACHE_KEYS_COARSE}}
    mv = out.get("mvcc")
    if isinstance(mv, dict) and mv.get("available"):
        out["mvcc"] = {"available": True}
    return out


def coarsen_metrics(payload: Dict[str, Any]) -> Dict[str, Any]:
    """Non-admin view of :func:`metrics` (SEC-OBS-SCOPE)."""
    return _coarse_common(payload)


def coarsen_sample(rec: Dict[str, Any], window_s: float = None) -> Dict[str, Any]:
    """Coarsen one series sample (values only; seq/ts handled by the caller).

    err_pct is dropped (None) when the sample covers fewer than
    MIN_ERR_QUERIES queries (UI2-OBS-PCT)."""
    out = dict(rec)
    if _too_few_queries(rec.get("qps"), SERIES_WINDOW_S if window_s is None else window_s):
        rec = {**rec, "err_pct": None}
    for key, edges, zero in (("qps", QPS_BUCKETS, "0"), ("err_pct", ERR_BUCKETS, "0"),
                             ("p50", LAT_BUCKETS, None), ("p95", LAT_BUCKETS, None),
                             ("p99", LAT_BUCKETS, None)):
        label, rep = bucket(rec.get(key), edges, zero)
        out[key] = rep
        out[key + "_bucket"] = label
    return out


# Finite stand-ins for the open-ended top buckets in pessimistic samples:
# above every SLO latency threshold (ui_slo.LATENCY_MS_MAX = 3.6e6 ms) and a
# 100 % error rate. Finite so ui_slo still counts the sample as covered.
PESSIMISTIC_LAT_TOP = 1e12
PESSIMISTIC_ERR_TOP = 100.0
PESSIMISTIC_QPS_TOP = 1e12


def _upper_edge(value: Any, edges: tuple, top: float, zero_ok: bool) -> Any:
    v = _num(value)
    if v is None:
        return None
    if zero_ok and v <= 0:
        return 0.0
    for upper, _label, _rep in edges:
        if v < upper:
            return upper if math.isfinite(upper) else top
    return top


def pessimistic_sample(rec: Dict[str, Any]) -> Dict[str, Any]:
    """Non-admin SLO input (UI2-4f): only ``seq``/``ts`` plus each bucketed
    value replaced by its bucket's UPPER edge (open top buckets ->
    :data:`PESSIMISTIC_LAT_TOP` / :data:`PESSIMISTIC_ERR_TOP`), so a coarse
    sample is good only when its whole bucket is within the threshold and a
    non-admin budget is never more optimistic than the admin one. qps keeps
    only its bucket interval as ``qps_lo``/``qps_hi`` (top bucket capped at
    :data:`PESSIMISTIC_QPS_TOP`); ``ui_slo`` then weights worst case.

    Monotonicity: err_pct and percentiles only rise (upper edges) and the
    latency bad fraction is non-decreasing in each percentile, so every
    sample's bad share f' >= f. The admin's true qps lies in [qps_lo,
    qps_hi], and ui_slo maximises the bad ratio over that box per window, so
    the non-admin ratio >= the admin ratio; status, burn and remaining are
    monotone in that ratio, so a non-admin is never shown a better SLO."""
    out = {"seq": rec.get("seq"), "ts": rec.get("ts")}
    q = _num(rec.get("qps"))
    if q is not None:
        lo = 0.0
        hi = 0.0 if q <= 0 else PESSIMISTIC_QPS_TOP
        if q > 0:
            for upper, _label, _rep in QPS_BUCKETS:
                if q < upper:
                    hi = upper if math.isfinite(upper) else PESSIMISTIC_QPS_TOP
                    break
                lo = upper
        out["qps_lo"], out["qps_hi"] = lo, hi
    if _too_few_queries(rec.get("qps"), SERIES_WINDOW_S) and _num(rec.get("err_pct")) is not None:
        # UI2-OBS-PCT: withheld for non-admins -> assume the worst, never drop
        # (a dropped sample would make the non-admin SLO more optimistic).
        out["err_pct"] = PESSIMISTIC_ERR_TOP
    else:
        out["err_pct"] = _upper_edge(rec.get("err_pct"), ERR_BUCKETS, PESSIMISTIC_ERR_TOP, True)
    for p in ("p50", "p95", "p99"):
        out[p] = _upper_edge(rec.get(p), LAT_BUCKETS, PESSIMISTIC_LAT_TOP, False)
    return out


# ---------------------------------------------------------------------------
# UI2-4b: time-series ring buffer
# ---------------------------------------------------------------------------

SERIES_MAXLEN = 720          # 1 h at the default 5 s interval
SERIES_INTERVAL_S = 5.0
SERIES_IDLE_S = 60.0
SERIES_WINDOW_S = 60         # facade window for each sample's qps/err/latency


def parse_since(raw: Optional[Any]) -> int:
    """Parse the ``since`` cursor. Missing, malformed or negative -> 0 (i.e.
    "give me everything buffered"); never an error."""
    try:
        v = int(str(raw)) if raw not in (None, "") else 0
    except (TypeError, ValueError):
        return 0
    return v if v > 0 else 0


class Sampler:
    """Gateway-side sampler recording {seq, ts, qps, err_pct, p50, p95, p99}
    into a bounded deque (``maxlen`` samples).

    Lifecycle: the daemon thread is started lazily by :meth:`touch` (called on
    every observe request) and exits by itself once no observe request has
    been seen for ``idle_s`` seconds (no idle cost). :meth:`stop` sets an
    explicit stop event and joins the thread; the gateway calls it from
    ``graceful_shutdown``.

    Locking: each sample takes ``lock`` (the gateway engine lock) with a
    bounded ``acquire(timeout=...)``; if a long request holds it, the tick is
    skipped rather than queued. The sampler never holds its own ``_mu`` while
    waiting for ``lock``, and request handlers only take ``_mu`` briefly (while
    already holding the engine lock), so the lock order is always
    engine-lock -> _mu and cannot deadlock.

    Principal: samples run under ``bind_principal(None)`` -- a neutral system
    context. 4a runs the same calls inside the request's bound principal, but
    the metrics_* facade calls are global aggregates (not principal-filtered),
    so the values are identical; binding nothing avoids attributing background
    work to whichever user happened to trigger the thread.

    ``clock`` (wall time for ``ts``) and ``mono`` (idle tracking) are
    injectable for tests.
    """

    def __init__(self, db_getter: Callable[[], Any], lock: Any = None,
                 interval: float = SERIES_INTERVAL_S, idle_s: float = SERIES_IDLE_S,
                 maxlen: int = SERIES_MAXLEN, window: int = SERIES_WINDOW_S,
                 clock: Callable[[], float] = time.time,
                 mono: Callable[[], float] = time.monotonic,
                 lock_timeout: float = 1.0) -> None:
        self._db_getter = db_getter
        self._lock = lock if lock is not None else threading.RLock()
        self.interval = float(interval)
        self.idle_s = float(idle_s)
        self.window = int(window)
        self._clock = clock
        self._mono = mono
        self._lock_timeout = float(lock_timeout)
        self.epoch = uuid.uuid4().hex
        self._buf: "collections.deque" = collections.deque(maxlen=int(maxlen))
        self._seq = 0
        self._mu = threading.Lock()
        self._stop = threading.Event()
        self._closed = False
        self._thread: Optional[threading.Thread] = None
        self._last_seen = 0.0

    # -- lifecycle --------------------------------------------------------
    def touch(self) -> None:
        """Record an observe request; start the thread if not running."""
        with self._mu:
            if self._closed:
                return
            self._last_seen = self._mono()
            if self._thread is not None and self._thread.is_alive():
                return
            t = threading.Thread(target=self._run, name="ui-observe-sampler",
                                 daemon=True)
            self._thread = t
            t.start()

    def running(self) -> bool:
        """True while the sampler thread is alive."""
        t = self._thread
        return t is not None and t.is_alive()

    def stop(self, timeout: float = 5.0) -> None:
        """Stop for good (idempotent) and join the thread."""
        with self._mu:
            self._closed = True
            self._stop.set()
            t = self._thread
        if t is not None and t is not threading.current_thread():
            t.join(timeout)

    def _idle(self) -> bool:
        with self._mu:
            if self._mono() - self._last_seen <= self.idle_s:
                return False
            # Clear under _mu so a concurrent touch() starts a fresh thread.
            self._thread = None
            return True

    def _run(self) -> None:
        while not self._stop.is_set():
            if self._idle():
                return
            self.sample_once()
            if self._stop.wait(self.interval):
                return

    # -- sampling ---------------------------------------------------------
    def sample_once(self) -> bool:
        """Take one sample (never raises). Returns False if skipped."""
        try:
            if not self._lock.acquire(timeout=self._lock_timeout):
                return False
            try:
                from services.data_plane.optional.security.context import bind_principal
                with bind_principal(None):
                    db = self._db_getter()
                    if db is None:
                        return False
                    q = throughput(db, self.window)
                    e = error_rate(db, self.window)
                    lat = latency(db, self.window)
            finally:
                self._lock.release()
            rec = {
                "ts": self._clock(),
                "qps": q.get("qps") if q.get("available") else None,
                "err_pct": e.get("pct") if e.get("available") else None,
                "p50": lat.get("p50") if lat.get("available") else None,
                "p95": lat.get("p95") if lat.get("available") else None,
                "p99": lat.get("p99") if lat.get("available") else None,
            }
            with self._mu:
                self._seq += 1
                rec = {"seq": self._seq, **rec}
                self._buf.append(rec)
            return True
        except Exception:  # noqa: BLE001 - background sampling must never raise
            return False

    # -- reading ----------------------------------------------------------
    def snapshot(self) -> Tuple[List[Dict[str, Any]], float]:
        """Copies of every buffered (precise) sample and the sampler clock's
        ``now``; input for ``ui_slo.error_budget``. Callers coarsen the
        RESULT for non-admins (SEC-OBS-SCOPE)."""
        with self._mu:
            buf = [dict(r) for r in self._buf]
        return buf, float(self._clock())

    def series(self, since: int = 0, epoch: Optional[str] = None,
               coarse: bool = False) -> Dict[str, Any]:
        """Payload of ``GET /ui-api/observe/series``.

        ``coarse`` (non-admin, SEC-OBS-SCOPE): only COMPLETED 60 s bins (by
        ``clock``) are returned, one sample per bin (the last one, whose
        values already cover a 60 s facade window), values bucketed by
        :func:`coarsen_sample` and ``ts`` floored to the bin start, so the
        step is >= 60 s. ``next`` is the seq of the last returned sample, so
        the open bin is picked up once it completes.

        ``reset`` is True (and every buffered sample is returned) when the
        client's ``epoch`` differs from this server's, when ``since`` is ahead
        of the newest seq, or when samples after ``since`` were evicted.
        """
        with self._mu:
            buf: List[Dict[str, Any]] = list(self._buf)
            last = self._seq
        oldest = buf[0]["seq"] if buf else last + 1
        reset = False
        if epoch not in (None, "") and epoch != self.epoch:
            reset = True
        elif since > last:
            reset = True
        elif since > 0 and since < oldest - 1:
            reset = True
        if reset:
            since = 0
        samples = [dict(r) for r in buf if r["seq"] > since]
        if coarse:
            cur_bin = int(self._clock() // COARSE_STEP_S)
            per_bin: Dict[int, Dict[str, Any]] = {}
            for r in samples:
                b = int(r["ts"] // COARSE_STEP_S)
                if b < cur_bin:
                    per_bin[b] = r
            samples = []
            for b in sorted(per_bin):
                c = coarsen_sample(per_bin[b], self.window)
                c["ts"] = b * COARSE_STEP_S
                samples.append(c)
            last = samples[-1]["seq"] if samples else since
            return {"epoch": self.epoch, "samples": samples, "next": last,
                    "reset": reset}
        return {"epoch": self.epoch, "samples": samples,
                "next": last,
                "reset": reset}


# ── UI2-4d / UI2-4e: alerts read + actions, structured rule builder ────────
# Admin only (metric names and alert text may embed table names); the gateway
# checks admin before calling any helper here. No expression language: the
# rule is a closed {name, metric, op, threshold, severity} record passed to
# the facade's ``alert_add_rule`` (condition is a closed enum string there).

import re as _re

BUILTIN_METRICS = ("err_pct", "p50", "p95", "p99", "qps")
RULE_OPS = ("gt", "gte", "lt", "lte", "eq")
RULE_SEVERITIES = ("INFO", "WARNING", "ERROR", "CRITICAL")
RULE_FIELDS = frozenset({"name", "metric", "op", "threshold", "severity"})
_RULE_NAME_RE = _re.compile(r"[A-Za-z0-9_.-]{1,64}")
_ALERT_ID_RE = _re.compile(r"[A-Za-z0-9_.-]{1,64}")
_MAX_METRIC_LEN = 256


def valid_rule_name(name: Any) -> bool:
    """True if ``name`` is a str matching ``[A-Za-z0-9_.-]{1,64}`` exactly."""
    # Names made only of dots ("." / "..") are refused: URL normalisation
    # would make them undeletable from the UI.
    return (isinstance(name, str) and _RULE_NAME_RE.fullmatch(name) is not None
            and name.strip(".") != "")


def valid_alert_id(alert_id: Any) -> bool:
    """True if ``alert_id`` is a plausible alert id (same charset as rule names)."""
    return isinstance(alert_id, str) and _ALERT_ID_RE.fullmatch(alert_id) is not None


def metric_names(db: Any) -> List[str]:
    """Sorted ``monitoring_list_metrics()`` names (str only) plus the built-ins.

    Raises the facade's RuntimeError when monitoring is not enabled.
    """
    names = {m for m in db.monitoring_list_metrics()
             if isinstance(m, str) and 0 < len(m) <= _MAX_METRIC_LEN}
    names.update(BUILTIN_METRICS)
    return sorted(names)


def validate_rule(body: Any, known_metrics: List[str]) -> Dict[str, Any]:
    """Validate a rule-builder body; return the normalised rule.

    Body must be exactly ``{name, metric, op, threshold, severity}``.
    Raises ValueError (message never echoes the submitted values).
    """
    if not isinstance(body, dict):
        raise ValueError("rule must be a JSON object")
    extra = [k for k in body if k not in RULE_FIELDS]
    if extra:
        raise ValueError("unknown rule field(s)")
    missing = sorted(RULE_FIELDS - set(body))
    if missing:
        raise ValueError(f"missing rule field(s): {missing}")
    name = body["name"]
    if not valid_rule_name(name):
        raise ValueError("name must match [A-Za-z0-9_.-]{1,64}")
    metric = body["metric"]
    if not isinstance(metric, str) or metric not in set(known_metrics):
        raise ValueError("metric must be a known metric (see /ui-api/observe/metrics-list)")
    op = body["op"]
    if not isinstance(op, str) or op not in RULE_OPS:
        raise ValueError("op must be one of gt, gte, lt, lte, eq")
    thr = body["threshold"]
    if isinstance(thr, bool) or not isinstance(thr, (int, float)):
        raise ValueError("threshold must be a finite number")
    try:
        thr = float(thr)
    except (OverflowError, ValueError):
        raise ValueError("threshold must be a finite number")
    if not math.isfinite(thr):
        raise ValueError("threshold must be a finite number")
    sev = body["severity"]
    if not isinstance(sev, str) or sev not in RULE_SEVERITIES:
        raise ValueError("severity must be one of INFO, WARNING, ERROR, CRITICAL")
    return {"name": name, "metric": metric, "op": op, "threshold": thr, "severity": sev}


def _active_alert(a: Dict[str, Any]) -> Dict[str, Any]:
    return {"id": a.get("alert_id"), "severity": a.get("severity"),
            "name": a.get("title"), "message": a.get("message"),
            "metric": a.get("metric_name"), "value": a.get("metric_value"),
            "threshold": a.get("threshold"), "timestamp": a.get("timestamp"),
            "acknowledged": bool(a.get("acknowledged"))}


def _rule(r: Dict[str, Any]) -> Dict[str, Any]:
    return {"name": r.get("name"), "metric": r.get("metric_name"),
            "op": r.get("condition"), "threshold": r.get("threshold"),
            "severity": r.get("severity"), "enabled": bool(r.get("enabled", True)),
            "active_alert_id": r.get("active_alert_id")}


def alerts(db: Any) -> Dict[str, Any]:
    """``{available, active:[...], rules:[...]}``; disabled -> ``{available: False}``."""
    ok, active = _call(db.alert_active)
    if not ok:
        return dict(active, active=[], rules=[])
    ok, rules = _call(db.alert_list_rules)
    if not ok:
        return dict(rules, active=[], rules=[])
    return {"available": True,
            "active": [_active_alert(a) for a in active if isinstance(a, dict)],
            "rules": [_rule(r) for r in rules if isinstance(r, dict)]}


# ── UI2-4c: slow query patterns and traces ─────────────────────────────

SLOW_LIMIT_MIN = 1
SLOW_LIMIT_MAX = 200
SLOW_LIMIT_DEFAULT = 20
SLOW_TEXT_CAP = 500
TRACE_LIMIT_MAX = 200
TRACE_LIMIT_DEFAULT = 50
_TRACE_TEXT_CAP = 500

# Defence in depth: analytics already stores literal-free patterns, but strip
# any string / dollar-quoted / numeric literal again before anything leaves.
_LITERAL_RE = _re.compile(
    r"'(?:[^']|'')*'?"                     # single-quoted (also unterminated)
    r"|\$([A-Za-z_]*)\$.*?(?:\$\1\$|\Z)"   # dollar-quoted
    r"|(?<![A-Za-z0-9_$])0[xX][0-9A-Fa-f]+"   # hex numbers (before decimals)
    r"|(?<![A-Za-z0-9_$])[0-9]+(?:\.[0-9]*)?(?:[eE][+-]?[0-9]+)?"
    r"|(?<![A-Za-z0-9_$])\.[0-9]+(?:[eE][+-]?[0-9]+)?"
    r"|\bx'[0-9A-Fa-f]*'",
    _re.DOTALL)

# Strict tokenizer for table extraction: anything else (quoted identifiers,
# brackets, backticks, stray quotes, non-ASCII...) makes the pattern unparseable.
_TOKEN_RE = _re.compile(
    r"(?P<ws>\s+)|(?P<ident>[A-Za-z_][A-Za-z0-9_]*)|(?P<param>\?|:[A-Za-z_][A-Za-z0-9_]*)"
    r"|(?P<op><=|>=|<>|!=|\|\||==|[-+*/%<>=(),.;])")
_TABLE_INTRO = frozenset({"from", "join", "into", "update", "table"})
_FROM_ITEM_END = frozenset({"where", "group", "order", "limit", "offset", "having",
                            "union", "intersect", "except", "join", "inner", "left",
                            "right", "full", "cross", "outer", "natural", "on",
                            "using", "set", "values", "returning", "window", "select"})
UNPARSEABLE = "<unparseable>"


def clamp_limit(raw: Optional[Any], default: int, lo: int, hi: int) -> int:
    """Parse an integer ``limit`` and clamp it to ``lo..hi`` (bad -> default)."""
    try:
        value = int(raw) if raw not in (None, "") else int(default)
    except (TypeError, ValueError, OverflowError):
        value = int(default)
    return max(lo, min(hi, value))


def strip_literals(text: Any) -> str:
    """Replace string and number literals with ``?`` (idempotent on patterns)."""
    if not isinstance(text, str):
        return UNPARSEABLE
    return _LITERAL_RE.sub("?", text)


def _tokens(text: str) -> Optional[List[str]]:
    out: List[str] = []
    pos, n = 0, len(text)
    while pos < n:
        m = _TOKEN_RE.match(text, pos)
        if m is None:
            return None
        pos = m.end()
        if m.lastgroup != "ws":
            out.append(m.group())
    return out


def tables_in_pattern(text: Any, known_tables: Optional[List[str]] = None) -> Optional[set]:
    """Conservative set of table names a normalised pattern references.

    Returns None (caller must hide) if the text does not tokenise strictly or
    no table position is found. Tables are: identifiers after FROM/JOIN/INTO/
    UPDATE/TABLE (plus comma-separated FROM items), PLUS every identifier that
    names an existing table or starts with ``__`` anywhere in the text (so a
    table hidden in a subquery or odd syntax is still checked). Over-matching
    only hides more. ``known_tables`` maps case-insensitively to real names.
    """
    if not isinstance(text, str) or not text or text == UNPARSEABLE:
        return None
    toks = _tokens(text)
    if not toks:
        return None
    known = {t.lower(): t for t in (known_tables or []) if isinstance(t, str)}

    def name(tok: str) -> str:
        return known.get(tok.lower(), tok)

    found: set = set()
    low = [t.lower() for t in toks]
    i = 0
    while i < len(toks):
        if low[i] in _TABLE_INTRO and i + 1 < len(toks):
            j = i + 1
            if low[i] == "table" and low[j:j + 2] == ["if", "exists"]:
                j += 2
            elif low[i] == "table" and low[j:j + 3] == ["if", "not", "exists"]:
                j += 3
            if j < len(toks) and _re.fullmatch(r"[A-Za-z_]\w*", toks[j]):
                found.add(name(toks[j]))
            # FROM a, b x, c AS y
            if low[i] == "from":
                k = j + 1
                while k < len(toks) and low[k] not in _FROM_ITEM_END and toks[k] != ")":
                    if toks[k] == "," and k + 1 < len(toks) \
                            and _re.fullmatch(r"[A-Za-z_]\w*", toks[k + 1]):
                        found.add(name(toks[k + 1]))
                    k += 1
        i += 1
    if not found:
        return None
    for t in toks:
        if _re.fullmatch(r"[A-Za-z_]\w*", t) and (t.startswith("__") or t.lower() in known):
            found.add(name(t))
    return found


def _cap(text: str, cap: int = SLOW_TEXT_CAP) -> str:
    return text if len(text) <= cap else text[:cap - 1] + "…"


SLOW_STORE_CAP_DEFAULT = 10000


def _slow_store_cap(db: Any) -> int:
    """Size of the bounded pattern store (fetch everything for non-admins)."""
    try:
        cap = int(getattr(db._registry.analytics, "_max_patterns", SLOW_STORE_CAP_DEFAULT))
    except Exception:  # noqa: BLE001
        cap = SLOW_STORE_CAP_DEFAULT
    return max(cap, SLOW_STORE_CAP_DEFAULT)


def slow_queries(db: Any, limit: int, admin: bool,
                 can_read: Optional[Callable[[str], bool]] = None,
                 known_tables: Optional[List[str]] = None,
                 as_system: bool = False,
                 hidden_columns: Optional[Callable[[str], Any]] = None) -> Dict[str, Any]:
    """``{available, queries:[{query, avg_ms, count}]}`` (+ ``coarse`` for non-admins).

    ``as_system``: fetch under ``bind_principal(None)`` (the facade method is
    admin-gated); visibility is then decided per pattern by ``can_read``,
    which must check the real viewer explicitly. ``hidden_columns(table)``
    returns that table's columns the viewer cannot see: a pattern naming one
    is hidden too (hidden columns are treated as nonexistent, SEC-VIS).

    Admin sees every pattern. Others see a pattern only when every table
    :func:`tables_in_pattern` finds passes ``can_read``; unparseable patterns
    are hidden. Text is literal-free and capped at 500 chars.
    """
    # SEC-OBS-SCOPE crowd-out fix: non-admins filter over EVERY tracked
    # pattern (the store is bounded by QueryAnalytics._max_patterns, default
    # 10000, and get_slowest_patterns already sorts the whole store, so the
    # full pass costs the same sort), then sort and cut to ``limit``. A
    # top-N prefetch let hidden slow patterns push visible ones out.
    fetch = limit if admin else _slow_store_cap(db)
    def fetch_rows() -> Any:
        if not as_system:
            return db.analytics_slow_queries(fetch)
        from services.data_plane.optional.security.context import bind_principal
        with bind_principal(None):
            return db.analytics_slow_queries(fetch)
    ok, rows = _call(fetch_rows)
    if not ok:
        return dict(rows, queries=[])
    out: List[Dict[str, Any]] = []
    hidden = 0
    # Per-request memo of security checks (one check per table per call).
    # Never shared across requests: security changes must apply at once.
    # An exception is not cached; it fails closed for that pattern.
    read_cache: Dict[str, bool] = {}
    cols_cache: Dict[str, Any] = {}
    for r in rows if isinstance(rows, list) else []:
        if not isinstance(r, dict):
            continue
        text = strip_literals(r.get("query"))
        if not admin:
            tables = tables_in_pattern(text, known_tables)
            visible = tables is not None and can_read is not None
            if visible:
                for t in tables:
                    try:
                        if t not in read_cache:
                            read_cache[t] = bool(can_read(t))
                        if t.startswith("__") or not read_cache[t]:
                            visible = False
                            break
                    except Exception:  # noqa: BLE001 - fail closed
                        visible = False
                        break
            if visible and hidden_columns is not None:
                idents = {t.lower() for t in (_tokens(text) or [])}
                for t in tables:
                    try:
                        if t not in cols_cache:
                            cols_cache[t] = {str(c).lower()
                                             for c in (hidden_columns(t) or ())}
                        cols = cols_cache[t]
                    except Exception:  # noqa: BLE001 - fail closed
                        visible = False
                        break
                    if cols & idents:
                        visible = False
                        break
            if not visible:
                hidden += 1
                continue
        out.append({"query": _cap(text), "avg_ms": _num(r.get("avg_ms")),
                    "count": _num(r.get("count"))})
        if admin and len(out) >= limit:
            break
    if not admin:
        # SEC-OBS-SCOPE: bucketed count/avg_ms; order by (bucket desc, text)
        # so the source's exact-avg ordering does not leak, then truncate.
        out = [coarsen_slow_row(r) for r in out]
        out.sort(key=lambda r: (-(r["avg_ms"] or 0), -(r["count"] or 0), r["query"]))
        out = out[:limit]
    res: Dict[str, Any] = {"available": True, "queries": out}
    if not admin:
        # SEC-OBS-SCOPE: no ``hidden`` count for non-admins (it reveals
        # activity on tables they cannot read); ``hidden`` is computed only
        # for local bookkeeping and never returned.
        res["coarse"] = True
    return res


# (upper_bound_exclusive, label, representative) for slow-query counts.
COUNT_BUCKETS = ((2.0, "1", 1), (11.0, "2-10", 5), (101.0, "11-100", 50),
                 (math.inf, "100+", 100))


def coarsen_slow_row(r: Dict[str, Any]) -> Dict[str, Any]:
    """Non-admin slow-query row: count and avg_ms bucketed (SEC-OBS-SCOPE)."""
    c_label, c_rep = bucket(r.get("count"), COUNT_BUCKETS)
    a_label, a_rep = bucket(r.get("avg_ms"), LAT_BUCKETS, zero_label=None)
    return {"query": r.get("query"), "avg_ms": a_rep, "avg_ms_bucket": a_label,
            "count": c_rep, "count_bucket": c_label, "coarse": True}


def parse_since_ts(raw: Optional[Any]) -> Optional[float]:
    """``since`` for traces: the observability service has no sequence, so it
    is a unix timestamp (seconds). Bad/missing/non-finite -> None."""
    if raw in (None, ""):
        return None
    try:
        v = float(raw)
    except (TypeError, ValueError):
        return None
    return v if math.isfinite(v) else None


def _trace(t: Dict[str, Any]) -> Dict[str, Any]:
    def s(v: Any) -> Optional[str]:
        return None if v is None else _cap(str(v), _TRACE_TEXT_CAP)
    dur = _num(t.get("duration"))
    tags = t.get("tags") if isinstance(t.get("tags"), dict) else {}
    return {"trace_id": s(t.get("trace_id")), "operation": s(t.get("operation")),
            "start_time": _num(t.get("start_time")), "end_time": _num(t.get("end_time")),
            "duration_ms": None if dur is None else dur * 1000.0,
            "status": s(t.get("status")), "success": bool(t.get("success")),
            "error": s(t.get("error")),
            "tags": {s(k): s(v) for k, v in list(tags.items())[:32]}}


def traces(db: Any, operation: Optional[str], since: Optional[float],
           limit: int) -> Dict[str, Any]:
    """``{available, cursor_kind:"timestamp", traces:[...], next}`` (admin only;
    caller enforces). ``next`` is the newest start_time returned (or ``since``)."""
    op = operation if isinstance(operation, str) and operation else None
    ok, rows = _call(lambda: db.get_traces(op))
    if not ok:
        return dict(rows, traces=[])
    out: List[Dict[str, Any]] = []
    for t in rows if isinstance(rows, list) else []:
        if not isinstance(t, dict):
            continue
        m = _trace(t)
        if since is not None and (m["start_time"] is None or m["start_time"] <= since):
            continue
        out.append(m)
        if len(out) >= limit:
            break
    starts = [m["start_time"] for m in out if m["start_time"] is not None]
    return {"available": True, "cursor_kind": "timestamp", "traces": out,
            "next": max(starts) if starts else since}
