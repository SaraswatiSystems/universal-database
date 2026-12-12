"""Minimal HTTP gateway for the in-process engine (dev use only).

Hardening / policy (fail-closed):

* Bearer token required on every request except ``GET /health``;
  ``run_server`` refuses a non-loopback bind without one.
* Identity: ``token_principals={token: Principal}`` runs each request as the
  mapped principal (RLS, masking, DENIED audit; unknown token -> 401,
  denial -> 403). The legacy single ``auth_token`` maps to
  ``Principal("gateway", {"admin"})``. With NO auth configured (loopback dev
  only) requests run as the TRUSTED embedded caller: no policy applies.
* Request bodies are capped (``max_body_bytes``, default 10 MB -> 413); a
  negative or non-numeric ``Content-Length`` -> 400. Each connection has a
  socket timeout (``request_timeout``) so a slow client cannot pin a worker.
* ``ThreadingHTTPServer``; every engine call is serialised by one gateway
  lock (the engine only has per-table locks, not a facade-wide one). Table-lock
  waits happen in short slices with that lock RELEASED between them (AUD16-4);
  a lock still busy after the engine's ``LOCK_TIMEOUT`` is 409 ``lock_timeout``
  (deadlock victim: 409 ``deadlock``). At most ``max_connections`` concurrent
  connections (503 past it) and ``max_open_txns`` open txns (429) (AUD16-12).
* AUD16: NaN/Infinity refused on input and never emitted (422
  ``non_finite_value``); deep JSON is 400; ``/blob/put`` and ``/blob/get`` take
  ``encoding`` ``utf-8`` (default; non-UTF-8 blob -> 422 ``not_utf8``) or
  ``base64``; unauthenticated ``/health`` omits pid and table count; the
  ``Bearer`` scheme is case-insensitive.
* Transactions are bound to a session id issued by ``/transaction/begin``
  (``session_id`` in the response). Any request carrying a ``txn_id`` must send
  the matching ``X-Txn-Session`` header, else 403. Unknown txn ids -> 403.
  Transactions idle longer than ``txn_idle_timeout`` are rolled back, and all
  open transactions are rolled back at shutdown.
* Errors: client errors return 400 with a message -- these are exactly
  malformed/oversized bodies, missing JSON fields (``missing field 'x'``),
  bad parameter shapes, and ``ValueError`` raised by the engine (e.g. unknown
  table, constraint violation). Anything else returns 500
  ``{"error": "internal error", "code": "internal_error", "error_id": ...}``
  and the traceback is logged server-side under that error_id.
* Responses: datetime/date are ISO-8601 strings, bytes are base64.
* Web UI (docs/design/WEB_UI.md): ``GET /ui/*`` static assets from ``ui_dir``
  (no auth, realpath-confined, fixed MIME map); ``/ui-api/info``,
  ``/ui-api/tables/<t>``, ``POST /ui-api/rows``, ``POST /ui-api/showcode`` (64 KiB body cap),
  admin-only ``GET /ui-api/explorer/methods`` and ``POST /ui-api/explorer/call``
  (256 KiB body cap), ``GET /ui-api/quality/profile/<t>?sample=&columns=``
  (UI2-3b, ui_profile.py; sample=1 required above 200000 rows, 256 KiB cap,
  audited quality_profile) and ``GET /ui-api/quality/freshness?table=``
  (UI2-3c, ui_quality.py; hidden/missing/ACL-denied table -> identical 404),
  ``GET /ui-api/usage/cost`` (UI2-5f, ui_cost.py: the viewer-visible
  ``usage.prices`` pref asset, validated; per-table and per-principal proxy
  cost scoped like the other usage routes, hidden tables absent, restricted
  tables cost None, ``partial`` flag; no valid prices -> ``status: no_prices``),
  ``GET /ui-api/quality/scorecard?table=`` (UI2-3f-A, ui_quality.scorecard:
  weighted pass-rate score, trend, open incidents; viewer-bound; F1: shared
  results from the rule owner or an admin count when the viewer sees the same
  rows: no RLS policy, rule column not hidden/masked),
  ``GET /ui-api/observe/overview`` and
  ``GET /ui-api/observe/metrics?window=`` (UI2-4a, ``ui_observe.py``: any
  authenticated principal, aggregates only, no table names or SQL text;
  ``window`` clamped to 10..3600; a disabled feature gives a section
  ``{"available": false, "reason": ...}`` with 200), ``GET
  /ui-api/observe/series?since=<seq>&epoch=<id>`` (UI2-4b: gateway sampler
  ring buffer of 720 x 5 s samples {seq, ts, qps, err_pct, p50, p95, p99};
  returns {epoch, samples (seq > since), next, reset}; reset when the epoch
  differs or the cursor predates/exceeds the buffer; a malformed or negative
  ``since`` is treated as 0, never 400; the sampler runs only while an observe
  request was seen in the last 60 s and is stopped by graceful_shutdown),
  admin-only alerts (UI2-4d/4e, non-admin 403): ``GET /ui-api/observe/alerts``
  ({available, active:[{id, severity, name, message, ...}], rules:[{name,
  metric, op, threshold, severity, ...}]}), ``GET /ui-api/observe/metrics-list``
  ({metrics: sorted monitoring_list_metrics() + qps/err_pct/p50/p95/p99}),
  ``GET /ui-api/observe/slow?limit=`` (UI2-4c: 1..200; admin all, others only
  literal-free patterns whose tables are all readable, unparseable hidden,
  text <= 500), ``GET /ui-api/observe/traces?operation=&since=<unix ts>&limit=``
  (UI2-4c, admin only, limit <= 200),
  ``POST /ui-api/observe/slo`` (UI2-4f: body exactly {slo}, 8 KiB cap, ad
  hoc unsaved ui_slo error budget over the sampler buffer; admin precise,
  others coarsened; audited without figures),
  ``POST /ui-api/observe/alerts/<id>/ack|resolve``, ``POST
  /ui-api/observe/alerts/rules`` (body exactly {name, metric, op, threshold,
  severity}, strict whitelist, same name replaces) and ``DELETE
  /ui-api/observe/alerts/rules/<name>``; writes are audited (CONFIG_CHANGED)
  and capped at 64 KiB; monitoring disabled -> GET {available: false}, writes
  400 feature_disabled (authenticated, facade/SQL
  only; errors ``{"error": {"type", "message"}}``). ``run_server(ui=None)``
  enables it only on loopback. EVERY route (including /health) checks
  the Host header against an allowlist (loopback names, the bind address,
  plus ``allowed_hosts``; DNS-rebinding guard) -> 403 otherwise; a
  non-loopback deployment must pass ``allowed_hosts=["db.example:8080"]``.
  Any non-GET with a cross-origin ``Origin`` gets 403. Every
  response carries CSP / nosniff / no-referrer / X-Frame-Options DENY /
  COOP / CORP / ``Cache-Control: no-store``. Repeated 401s from one IP get
  429 with Retry-After (exponential backoff); a valid token is checked
  first and always succeeds; the per-IP table is a bounded LRU. The
  backoff is advisory (noise/log reduction), not a security control:
  brute force is made moot by refusing tokens shorter than 32 characters
  at ``run_server`` start (auth_token, DB_GATEWAY_TOKEN, token_principals
  keys; use ``secrets.token_urlsafe(32)``).
* Saved assets (UI2-1e): ``/ui-api/assets`` GET list / POST create,
  ``POST /ui-api/assets/import``, ``GET|PUT|DELETE /ui-api/assets/<id>``,
  ``POST /ui-api/assets/<id>/run`` (see ``_ui_assets_dispatch``). Body caps:
  272 KiB create/put, 1 MiB import, 64 KiB run -> 413.
* IPv6: host ``'::1'`` / ``'::'`` binds an AF_INET6 server; Host
  ``[::1]:port`` is accepted. ``main()`` takes ``--allowed-hosts a,b``
  (or env ``DB_GATEWAY_ALLOWED_HOSTS``).
* There is no CORS support: no ``Access-Control-*`` headers are sent and
  ``OPTIONS`` is not handled, so browsers on other origins cannot call it.
"""

import math
from typing import Any, Optional
import base64
import datetime
import hashlib
import hmac
import json
import logging
import os
import re
import secrets
import socket
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, HTTPServer, ThreadingHTTPServer
from urllib.parse import parse_qs, unquote, urlsplit

from engine.database_engine import DatabaseEngine, TransactionTimedOutError
from engine.dir_lock import DataDirLockedError
import ui_usage
import ui_ai

logger = logging.getLogger("http_gateway")

_start_time = time.monotonic()

DEFAULT_MAX_BODY_BYTES = 10 * 1024 * 1024


class ClientError(Exception):
    """A request error whose message is safe to return (HTTP 400/4xx)."""

    def __init__(self, message: str, status: int = 400):
        super().__init__(message)
        self.status = status


class _MissingField(ClientError):
    """A required request field is absent (HTTP 400 ``missing field 'x'``)."""

    def __init__(self, field):
        super().__init__(f"missing field {field!r}", 400)


class _RequestFields(dict):
    """Request body/query dict: a missing key is a client error, not KeyError."""

    def __missing__(self, key):
        raise _MissingField(key)


# RuntimeErrors meaning 'feature not enabled on this engine' (client-actionable).
# AUD16-6: also "service not available" / "does not support" / "not supported".
_FEATURE_DISABLED_RE = re.compile(
    r"not enabled|enable_\w+=True|not available|does not support|not supported",
    re.IGNORECASE)


class _NonFiniteJSON(ValueError):
    """AUD16-10: a request carried NaN / Infinity (never accepted or emitted)."""


def _reject_nonfinite(token):
    raise _NonFiniteJSON(f"non-finite number {token} is not allowed")


def _finite_float(token):
    """AUD16-10 F1: an overflowing literal such as 1e999 parses to inf; refuse it."""
    import math
    v = float(token)
    if not math.isfinite(v):
        raise _NonFiniteJSON("non-finite number is not allowed")
    return v


def _is_lock_busy(exc) -> bool:
    """AUD16-4: a table-lock wait timed out (not a deadlock, which already
    rolled the victim back). Walks the cause/context chain."""
    from services.data_plane.core.transaction.local import LockTimeoutError
    seen = 0
    while exc is not None and seen < 8:
        if isinstance(exc, LockTimeoutError):
            return True
        if isinstance(exc, RuntimeError) and "rolled back" not in str(exc) and \
                str(exc).startswith("Could not acquire lock"):
            return True
        exc = exc.__cause__ or exc.__context__
        seen += 1
    return False


def _is_deadlock(exc) -> bool:
    """AUD16-4: the engine picked this request's txn as a deadlock victim."""
    from services.data_plane.core.transaction.local import DeadlockError
    seen = 0
    while exc is not None and seen < 8:
        if isinstance(exc, DeadlockError) or (
                isinstance(exc, RuntimeError) and str(exc).startswith(
                    "Could not acquire lock") and "rolled back" in str(exc)):
            return True
        exc = exc.__cause__ or exc.__context__
        seen += 1
    return False

_NOT_FOUND_PREFIXES = ("Unknown table", "Unknown column", "Column '",
                       "Unknown transaction",
                       "view source table")


# ── Web UI (docs/design/WEB_UI.md sections 3.3 and 7) ──────────────────────

_REPO_DIR = os.path.dirname(os.path.abspath(__file__))
DEFAULT_UI_DIR = os.path.join(_REPO_DIR, "ui")

_LOOPBACK_HOSTS = ("127.0.0.1", "localhost", "::1")

# Sent on EVERY response (static assets, JSON, errors).
_SECURITY_HEADERS = (
    ("X-Content-Type-Options", "nosniff"),
    ("Referrer-Policy", "no-referrer"),
    ("Content-Security-Policy",
     "default-src 'self'; script-src 'self'; style-src 'self'; img-src 'self' data:; "
     "connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'none'"),
    ("X-Frame-Options", "DENY"),
    ("Cross-Origin-Opener-Policy", "same-origin"),
    ("Cross-Origin-Resource-Policy", "same-origin"),
    ("Cache-Control", "no-store"),
)

# Fixed MIME map; any other extension is 404 (never sniffed / guessed).
_UI_MIME = {
    ".html": "text/html; charset=utf-8",
    ".js": "text/javascript; charset=utf-8",
    ".mjs": "text/javascript; charset=utf-8",
    ".css": "text/css; charset=utf-8",
    ".json": "application/json",
    ".map": "application/json",
    ".svg": "image/svg+xml",
    ".png": "image/png",
    ".ico": "image/vnd.microsoft.icon",
    ".txt": "text/plain; charset=utf-8",
    ".woff2": "font/woff2",
}

_IDENT_RE = re.compile(r"\A[A-Za-z_][A-Za-z0-9_]*\Z")  # \Z: no trailing "\n"
# Per-route request-body caps (bytes), tighter than max_body_bytes.
_ROUTE_BODY_CAPS = {"/ui-api/showcode": 64 * 1024,
                    "/ui-api/query/build": 64 * 1024,
                    "/ui-api/explorer/call": 256 * 1024,
                    "/ui-api/ai/retrieve": 64 * 1024,
                    "/ui-api/quality/rules/run": 16 * 1024,
                    "/ui-api/quality/baseline": 1024,
                    "/ui-api/observe/slo": 8 * 1024}
# UI2-3e-ADHOC per-viewer rate limit: at most N ad hoc rule runs per window.
# Every request that reaches the limiter counts, INCLUDING ones that later fail
# validation (400/404): deliberate, so validation errors cannot be used to
# probe table/column names without limit. The map is bounded: at most
# _DQ_ADHOC_MAX_VIEWERS entries; idle viewers (no hit in the window) are
# evicted first, then the least recently active.
_DQ_ADHOC_RATE = 30
_DQ_ADHOC_WINDOW_S = 60.0
_DQ_ADHOC_MAX_VIEWERS = 1024
# UI2-4f SLO oracle hardening: non-admin ad hoc SLO evaluations per viewer per
# window (admins unlimited), and the only inputs a non-admin may choose.
_SLO_RATE = 10
_SLO_WINDOW_S = 60.0
_slo_hits: dict = {}
_slo_lock = threading.Lock()
_SLO_NONADMIN_OBJECTIVES = (0.9, 0.95, 0.99, 0.995)
# latency bad share is floored at 1 % (p99 resolution), so >= 0.99 never "ok"
_SLO_NONADMIN_LAT_OBJECTIVES = (0.9, 0.95)
# No finer non-admin error buckets (0.1 % / 0.5 %): /observe shows
# non-admins only <1/1-5/5-20/20+ %, so finer SLO buckets would leak more.
_dq_adhoc_hits: dict = {}
_dq_adhoc_lock = threading.Lock()
# UI2-3e saved rules (/ui-api/quality/rules[/<id>[/run]]): 16 KiB body cap,
# per-viewer run limit (same sliding window as the ad hoc route; failed
# lookups count too), allowed schedules (the UI2-3g client's SCHEDULES list).
_DQ_RULES_BODY_CAP = 16 * 1024
_DQ_RUN_RATE = 30
_DQ_RUN_WINDOW_S = 60.0
_dq_run_hits: dict = {}
_dq_run_lock = threading.Lock()
_DQ_SCHEDULES = (0, 300, 900, 3600, 21600, 86400)
_DQ_RULES_PREFIX = "/ui-api/quality/rules"
# UI2-3h-ROUTE drift baselines (POST /ui-api/quality/baseline): per-viewer
# limit (each call profiles the table); failed lookups count too.
_DQ_BASELINE_RATE = 10
_DQ_BASELINE_WINDOW_S = 60.0
_dq_baseline_hits: dict = {}
_dq_baseline_lock = threading.Lock()
# UI2-3f-A scorecard (GET /ui-api/quality/scorecard?table=): per-viewer limit.
_DQ_SCORE_RATE = 60
_DQ_SCORE_WINDOW_S = 60.0
_dq_score_hits: dict = {}
_dq_score_lock = threading.Lock()
_AI_DEADLINE_S = 5.0  # UI2-7b retrieve deadline (admin 503; non-admin truncated)
_AI_MAX_CANDIDATES = 4096  # UI2-7b non-admin paging cap per source
# UI2-7g/7f graph, cache-stats and vector-map routes (every viewer, admins too).
_AIG_RATE = 60
_AIG_WINDOW_S = 60.0
_aig_hits: dict = {}
_aig_lock = threading.Lock()
_AIG_DEADLINE_S = 5.0
# Global cap on concurrent per-request graph rebuilds (excess -> 429).
_AIG_MAX_REBUILDS = 4
_aig_rebuild_sem = threading.BoundedSemaphore(_AIG_MAX_REBUILDS)
_AIG_BYTE_CAP = 256 * 1024
_AIG_MAX_NAME = 200
_AIG_MAX_KINDS = 64
# Non-admin cache-stats buckets (ui_observe.bucket edge tuples).
_AIG_COUNT_BUCKETS = ((10, "1-9", 1), (100, "10-99", 10), (1000, "100-999", 100),
                      (10000, "1k-9.9k", 1000), (float("inf"), "10k+", 10000))
_AIG_RATE_BUCKETS = ((0.25, "0-25%", 0.0), (0.5, "25-50%", 0.25), (0.75, "50-75%", 0.5),
                     (float("inf"), "75-100%", 0.75))
_DICT_BODY_CAP = 64 * 1024  # UI2-1d PUT /ui-api/dictionary/...
_ALERTS_BODY_CAP = 64 * 1024  # UI2-4d/4e /ui-api/observe/alerts...
# UI2-1e saved assets: an asset body is <= 256 KiB serialised (engine rule);
# POST/PUT allow 256 KiB + 16 KiB for name/roles/JSON overhead, import 1 MiB
# for the whole batch (<= 100 items), run 64 KiB (params only).
_ASSET_BODY_CAP = 256 * 1024 + 16 * 1024
_ASSET_IMPORT_CAP = 1024 * 1024
_ASSET_RUN_CAP = 64 * 1024
_ASSET_ID_RE = re.compile(r"\A[A-Za-z0-9_-]{1,64}\Z")
_ROWS_OPS = {"=": "=", "!=": "!=", "<": "<", "<=": "<=", ">": ">", ">=": ">=",
             "like": "LIKE", "is_null": "IS NULL", "not_null": "IS NOT NULL"}
UI_ROWS_DEFAULT_LIMIT = 100
UI_ROWS_MAX_LIMIT = 1000
_UI_MAX_SORT = 8
_UI_MAX_FILTERS = 32
# UI2-3b data-quality profile
_QUALITY_SAMPLE_REQUIRED = 200000   # rows above which sample=1 is required
_QUALITY_SAMPLE_ROWS = 10000        # rows profiled with sample=1
_QUALITY_RESPONSE_CAP = 256 * 1024  # bytes

_STATUS_TYPES = {400: "bad_request", 401: "unauthorized", 403: "forbidden",
                 404: "not_found", 405: "method_not_allowed", 408: "timeout",
                 413: "payload_too_large", 429: "too_many_requests",
                 500: "internal", 503: "unavailable"}


_MIME_RE = re.compile(r"^[A-Za-z0-9!#$&^_.+-]+/[A-Za-z0-9!#$&^_.+-]+$")


def _safe_filename(name) -> str:
    """Basename only, printable ASCII without quotes/backslashes, <= 128 chars."""
    base = str(name).replace("\\", "/").rsplit("/", 1)[-1]
    base = "".join(c if (32 <= ord(c) < 127 and c not in '"\\;') else "_" for c in base)
    base = base.strip(" .")[:128]
    return base or "download"


def _int_field(value, name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0 or value > 100000:
        raise ClientError(f"{name} must be an integer in 0..100000")
    return value


def _str_map(value, name: str, scalar: bool = False):
    """Validate a flat JSON object used as an equality filter (never eval'd)."""
    if value is None:
        return None
    if not isinstance(value, dict):
        raise ClientError(f"{name} must be an object")
    ok = (str, int, float, bool) if scalar else (str,)
    for k, v in value.items():
        if not isinstance(v, ok) and not (scalar and v is None):
            raise ClientError(f"{name} values must be "
                              + ("scalars" if scalar else "strings"))
    return dict(value)


def _is_loopback(host: str) -> bool:
    if host in _LOOPBACK_HOSTS:
        return True
    try:
        import ipaddress
        return ipaddress.ip_address(host.strip("[]")).is_loopback
    except ValueError:
        return False


def _resolve_ui(host: str, ui, has_token: bool) -> bool:
    """D4: ``ui=None`` -> on only for a loopback bind; ``ui=True`` on a
    non-loopback bind needs a token; ``ui=False`` disables.

    Raises:
        ValueError: ``ui=True`` on a non-loopback host without a token.
    """
    if ui is None:
        return _is_loopback(host)
    if not ui:
        return False
    if not _is_loopback(host):
        if not has_token:
            raise ValueError(f"Refusing to serve the web UI on {host} without a token")
        logger.warning("web UI on non-loopback %s: bearer tokens travel in cleartext; "
                       "put a TLS proxy in front", host)
    return True


def _json_default(obj):
    if isinstance(obj, (datetime.datetime, datetime.date, datetime.time)):
        return obj.isoformat()
    if isinstance(obj, (bytes, bytearray, memoryview)):
        return base64.b64encode(bytes(obj)).decode("ascii")
    if isinstance(obj, (set, frozenset, tuple)):
        return list(obj)
    raise TypeError(f"not JSON serialisable: {type(obj).__name__}")


_SECRET_KEY_RE = re.compile(r"password|secret|token|key|credential|hash", re.I)


def _redact_user(user):
    """Copy of a user dict with secret-looking attribute values shown as '***'."""
    attrs = user.get("attributes") if isinstance(user, dict) else None
    if not isinstance(attrs, dict):
        return user
    out = dict(user)
    out["attributes"] = {k: ("***" if _SECRET_KEY_RE.search(str(k)) else v)
                         for k, v in attrs.items()}
    return out


def _dq_adhoc_evict(now: float, store: Optional[dict] = None,
                    window_s: float = _DQ_ADHOC_WINDOW_S) -> None:
    """Bound a per-viewer hit map (caller holds its lock; default
    ``_dq_adhoc_hits``): drop idle viewers, then the least recently active,
    until below ``_DQ_ADHOC_MAX_VIEWERS``."""
    store = _dq_adhoc_hits if store is None else store
    if len(store) < _DQ_ADHOC_MAX_VIEWERS:
        return
    for v in [v for v, h in store.items() if not h or now - h[-1] >= window_s]:
        del store[v]
    while len(store) >= _DQ_ADHOC_MAX_VIEWERS:
        del store[next(iter(store))]


def _rate_hit(store: dict, lock: Any, viewer: str, rate: int, window_s: float,
              now: float) -> bool:
    """Sliding-window per-viewer limiter (same pattern as UI2-3e-ADHOC).
    Records a hit and returns True, or returns False when over ``rate``."""
    with lock:
        hits = [t for t in store.pop(viewer, ()) if now - t < window_s]
        limited = len(hits) >= rate
        if not limited:
            hits.append(now)
        _dq_adhoc_evict(now, store, window_s)
        store[viewer] = hits  # re-insert: dict order == recency
        return not limited


_SCHED_RUN_KEYS = ("last_run", "run_seq")  # UI2-SCH server-owned schedule fields


class GatewayHandler(BaseHTTPRequestHandler):
    # UI2-5a: in-memory usage counters (since process start; see ui_usage.py).
    usage = ui_usage.UsageMeter()
    # UI2-5b: 60 s cache for /ui-api/usage/*; keys always carry the viewer.
    usage_cache = ui_usage.UsageCache()
    # Engine is attached by run_server() (or tests); built lazily otherwise.
    db = None
    # UI2-7g: optional SemanticCache whose stats /ui-api/ai/cache/stats shows.
    semantic_cache = None
    _db_init_lock = threading.Lock()

    # Bearer token required on every request except GET /health (None = no auth;
    # run_server() refuses to bind a non-loopback address without one).
    auth_token = None
    # Bearer token -> security Principal. With a mapping, a token must map to a
    # principal (else 401); the legacy single ``auth_token`` maps to
    # ``Principal("gateway", {"admin"})``. No auth configured = trusted (loopback dev).
    token_principals = None
    _ui_started = None

    max_body_bytes = DEFAULT_MAX_BODY_BYTES
    request_timeout = 30.0          # per-connection socket timeout (seconds)
    txn_idle_timeout = 300.0        # idle transactions rolled back after this

    # Serialises all engine calls across handler threads.
    _engine_lock = threading.RLock()

    # UI2-4b observe sampler (created by run_server, stopped by graceful_shutdown).
    _sampler = None
    # UI2-SCH report/dq_rule scheduler (created by run_server, closed by graceful_shutdown).
    _scheduler = None

    # txn_id -> {"session": str, "last": monotonic}
    _txns = {}
    # AUD16-12: cap on concurrently open gateway transactions (429 past it).
    max_open_txns = 256
    _txn_lock = threading.Lock()

    # Shared state for graceful drain
    _draining = False
    _inflight = 0
    _inflight_lock = threading.Lock()

    # Web UI (set by run_server; off when the handler is used bare).
    ui_enabled = False
    ui_dir = DEFAULT_UI_DIR
    # Extra "host[:port]" values accepted in the Host header for /ui, /ui-api.
    allowed_hosts = ()

    # Per-IP failed-auth backoff: after ``auth_fail_threshold`` consecutive
    # 401s the IP gets 429 for min(base * 2**(n - threshold), max) seconds.
    auth_fail_threshold = 5
    auth_backoff_base = 1.0
    auth_backoff_max = 30.0
    _auth_failures = {}   # ip -> [count, blocked_until]; insertion order = LRU
    auth_fail_max_entries = 10000
    _auth_fail_lock = threading.Lock()

    @property
    def timeout(self):
        return GatewayHandler.request_timeout

    # ── engine / body helpers ──────────────────────────────────────────

    @classmethod
    def _engine(cls):
        if GatewayHandler.db is None:
            with cls._db_init_lock:
                if GatewayHandler.db is None:
                    GatewayHandler.db = DatabaseEngine()
        return GatewayHandler.db

    def _read_body(self) -> bytes:
        raw = self.headers.get("Content-Length")
        if raw is None or raw.strip() == "":
            return b""
        try:
            length = int(raw.strip())
        except ValueError:
            raise ClientError("invalid Content-Length")
        if length < 0:
            raise ClientError("invalid Content-Length")
        cap = GatewayHandler.max_body_bytes
        route = getattr(self, "_route", "")
        route_cap = _ROUTE_BODY_CAPS.get(route)
        if route_cap is None and (route == _DQ_RULES_PREFIX
                                  or route.startswith(_DQ_RULES_PREFIX + "/")):
            route_cap = _DQ_RULES_BODY_CAP
        if route_cap is None and route.startswith("/ui-api/dictionary/"):
            route_cap = _DICT_BODY_CAP
        if route_cap is None and route.startswith("/ui-api/observe/alerts"):
            route_cap = _ALERTS_BODY_CAP
        if route_cap is None and (route == "/ui-api/assets"
                                  or route.startswith("/ui-api/assets/")):
            route_cap = (_ASSET_IMPORT_CAP if route == "/ui-api/assets/import" else
                         _ASSET_RUN_CAP if route.endswith("/run") else _ASSET_BODY_CAP)
        if route_cap is not None:
            cap = min(cap, route_cap)
        if length > cap:
            self.close_connection = True
            raise ClientError(f"request body exceeds {cap} bytes", 413)
        try:
            data = self.rfile.read(length) if length else b""
        except (TimeoutError, OSError):
            self.close_connection = True
            raise ClientError("timed out reading request body", 408)
        if len(data) != length:
            self.close_connection = True
            raise ClientError("incomplete request body")
        return data

    def _read_json(self):
        body = getattr(self, "_body", b"")
        if not body:
            return _RequestFields()
        data = self._decode_json_body(body)
        if not isinstance(data, dict):
            raise ClientError("JSON body must be an object")
        return _RequestFields(data)

    @staticmethod
    def _decode_json_body(body):
        """Parse a request body as JSON; every parse failure is a 400.

        Single entry point for request-body JSON (AUD16-9/10): routes that
        need their own empty/non-object messages call this instead of
        ``json.loads`` so deep nesting never becomes a 500.
        """
        try:
            # AUD16-10: NaN / Infinity / -Infinity are refused on input.
            data = json.loads(body.decode("utf-8"), parse_constant=_reject_nonfinite,
                              parse_float=_finite_float)
        except _NonFiniteJSON:
            raise ClientError("invalid JSON body: non-finite numbers are not allowed")
        except (UnicodeDecodeError, ValueError):
            raise ClientError("invalid JSON body")
        except (RecursionError, MemoryError):
            # AUD16-9: deeply nested JSON is a client error, not a 500.
            raise ClientError("invalid JSON body: nesting too deep")
        return data

    def _write_json(self, status, payload):
        try:
            # AUD16-10: never emit NaN / Infinity (not JSON).
            body = json.dumps(payload, default=_json_default,
                              allow_nan=False).encode("utf-8")
        except ValueError as exc:
            if "Out of range float" not in str(exc):
                raise
            status = 422
            msg = "result contains a non-finite float value"
            payload = ({"error": {"type": "non_finite_value", "message": msg}}
                       if self._is_ui_api() else
                       {"error": msg, "code": "non_finite_value"})
            body = json.dumps(payload).encode("utf-8")
        except RecursionError:
            raise ValueError("result nesting too deep to encode")
        if isinstance(payload, dict) and isinstance(payload.get("rows"), list):
            self._usage_rows = len(payload["rows"])
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def send_response(self, code, message=None):
        self._usage_status = code  # UI2-5a: every response path (raw, 429, errors)
        super().send_response(code, message)

    def end_headers(self):
        for name, value in _SECURITY_HEADERS:
            self.send_header(name, value)
        super().end_headers()

    def _is_ui_api(self) -> bool:
        route = getattr(self, "_route", "") or ""
        return route == "/ui-api" or route.startswith("/ui-api/")

    def _error(self, status, message, etype=None, **extra):
        """Send an error: ``{error:{type,message}}`` on /ui-api, else the legacy
        ``{error: message, ...extra}`` shape."""
        if self._is_ui_api():
            return self._write_json(status, {"error": {
                "type": etype or _STATUS_TYPES.get(status, "error"),
                "message": message}})
        payload = {"error": message}
        payload.update(extra)
        return self._write_json(status, payload)

    def _auth_blocked(self) -> float:
        """Seconds the client IP is still blocked by failed-auth backoff (0 = no)."""
        ip = self.client_address[0] if self.client_address else ""
        with GatewayHandler._auth_fail_lock:
            ent = GatewayHandler._auth_failures.get(ip)
            if ent is None:
                return 0.0
            return max(0.0, ent[1] - time.monotonic())

    def _auth_record(self, ok: bool) -> None:
        ip = self.client_address[0] if self.client_address else ""
        with GatewayHandler._auth_fail_lock:
            if ok:
                GatewayHandler._auth_failures.pop(ip, None)
                return
            table = GatewayHandler._auth_failures
            ent = table.pop(ip, None)
            if ent is None:
                ent = [0, 0.0]
                # Bounded LRU: evict the least recently failing IPs only, so
                # spraying many IPs cannot reset a blocked IP's entry wholesale.
                while len(table) >= GatewayHandler.auth_fail_max_entries:
                    table.pop(next(iter(table)))
            table[ip] = ent  # re-insert = most recently used
            ent[0] += 1
            over = ent[0] - GatewayHandler.auth_fail_threshold
            if over >= 0:
                delay = min(GatewayHandler.auth_backoff_base * (2 ** min(over, 30)),
                            GatewayHandler.auth_backoff_max)
                ent[1] = time.monotonic() + delay

    @classmethod
    def _default_token_principal(cls):
        """AUD14-7-ENG: the default token acts as the real ``gateway`` service
        account, resolved from the live account on every request (deactivated,
        demoted or dropped -> no roles, fail closed). Without enable_admin
        there are no accounts, so the legacy admin principal is kept."""
        from services.data_plane.optional.security.context import Principal
        resolve = getattr(cls._engine(), "service_account_principal", None)
        p = resolve(GATEWAY_SERVICE_ACCOUNT) if resolve is not None else None
        return p if p is not None else Principal(GATEWAY_SERVICE_ACCOUNT,
                                                 frozenset({"admin"}))

    def _bearer_principal(self):
        """Resolve the request's bearer token to a principal (None = none/bad).

        AUD16-17: the auth scheme is matched case-insensitively (RFC 7235);
        no side effects (no failure counting), so /health can peek with it.
        """
        token = GatewayHandler.auth_token
        mapping = GatewayHandler.token_principals or {}
        header = self.headers.get("Authorization", "") or ""
        parts = header.strip().split(None, 1)
        supplied = parts[1].strip() if len(parts) == 2 and \
            parts[0].lower() == "bearer" else ""
        principal = None
        if supplied:
            enc = supplied.encode()
            for tok, p in list(mapping.items()):
                if hmac.compare_digest(enc, str(tok).encode()):
                    principal = p
            if principal is None and token and hmac.compare_digest(enc, token.encode()):
                principal = self._default_token_principal()
        return principal

    def _authorized(self) -> bool:
        """Map ``Authorization: Bearer <token>`` to a principal (``self._principal``).

        On failure send 401 and return False. Fail closed: when auth is
        configured, a request runs only with a resolved principal. Repeated
        failures from one IP get 429 (backoff); a valid token always succeeds.
        """
        self._principal = None
        token = GatewayHandler.auth_token
        mapping = GatewayHandler.token_principals or {}
        if not token and not mapping:
            return True
        principal = self._bearer_principal()
        if principal is not None:
            self._auth_record(True)
            self._principal = principal
            return True
        wait = self._auth_blocked()
        if wait > 0:
            body = json.dumps({"error": {"type": "too_many_requests",
                                         "message": "too many failed auth attempts"}}
                              if self._is_ui_api() else
                              {"error": "too many failed auth attempts"}).encode()
            self.send_response(429)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Retry-After", str(int(wait) + 1))
            self.end_headers()
            self.wfile.write(body)
            return False
        self._auth_record(False)
        self._error(401, "unauthorized")
        return False

    # ── transaction ownership ──────────────────────────────────────────

    def _drop_reaped_sessions(self):
        """GW-IDLE-ERR: forget gateway sessions whose txn the engine reaped."""
        reaped = getattr(self.db, "_txn_idle_reaped", None) or {}
        with GatewayHandler._txn_lock:
            for t, info in list(GatewayHandler._txns.items()):
                obj = info.get("txn_obj", t)
                if str(t) in reaped or str(obj) in reaped:
                    GatewayHandler._txns.pop(t, None)

    @classmethod
    def _rollback_txn_quietly(cls, txn_id):
        try:
            with cls._engine_lock:
                cls._engine().rollback_transaction(txn_id)
        except Exception:
            logger.exception("rollback of gateway txn %s failed", txn_id)

    @classmethod
    def reap_idle_transactions(cls, now=None) -> int:
        """Roll back transactions idle past ``txn_idle_timeout``; return count."""
        now = time.monotonic() if now is None else now
        with cls._txn_lock:
            stale = [t for t, info in cls._txns.items()
                     if now - info["last"] > cls.txn_idle_timeout]
            for t in stale:
                del cls._txns[t]
        for t in stale:
            cls._rollback_txn_quietly(t)
        return len(stale)

    @classmethod
    def rollback_all_transactions(cls) -> int:
        """Roll back every open gateway transaction (used at shutdown)."""
        with cls._txn_lock:
            open_txns = list(cls._txns)
            cls._txns.clear()
        for t in open_txns:
            cls._rollback_txn_quietly(t)
        return len(open_txns)

    def _sql_with_session(self, data, params):
        """Run /sql bound to the caller's SQL session transaction (F8).

        ``BEGIN`` opens a gateway-owned txn and returns ``txn_id`` and
        ``session_id``; later requests send ``X-Txn-Session`` (with or without
        ``txn_id``) and run inside it; SAVEPOINT state lives with the session;
        COMMIT / ROLLBACK end the session txn.
        """
        from engine import sql_txn
        txn_id = data.get("txn_id")
        session = self.headers.get("X-Txn-Session", "")
        info = None
        if txn_id is None and session:
            with GatewayHandler._txn_lock:
                for t, i in GatewayHandler._txns.items():
                    if hmac.compare_digest(session.encode(), i["session"].encode()):
                        txn_id = t
                        break
            if txn_id is None:
                raise ClientError("transaction not owned by caller", 403)
            self._check_txn_owner(txn_id)
        if txn_id is not None:
            with GatewayHandler._txn_lock:
                info = GatewayHandler._txns.get(str(txn_id))
                st = info.setdefault("sql", sql_txn.new_state())
                st["txn_id"] = info.get("txn_obj", txn_id)
        else:
            st = sql_txn.new_state()
        self._usage_sql = data.get("query")  # attribution only (UI2-5a)
        from engine.database_engine import TransactionTimedOutError
        from services.network.protocol.messages import validate_timeout_s
        try:  # SQL-TIMEOUT-b: optional per-statement deadline, same cap as network
            timeout_s = validate_timeout_s(data.get("timeout_s"))
        except ValueError as e:
            raise ClientError(str(e), 400)
        try:
            with sql_txn.bind(self.db, st):
                rows = self.db.execute_sql(data["query"], params, timeout_s=timeout_s)
        except TimeoutError as e:
            from services.data_plane.optional.query.sql_service import SQLTimeoutError
            if not isinstance(e, SQLTimeoutError):
                raise
            return self._error(408, "statement timed out (timeout_s)",
                               "sql_timeout", code="sql_timeout")
        except TransactionTimedOutError:
            # GW-IDLE-ERR: the engine reaped this txn; drop the session so the
            # client starts over, and answer 409 with clear text.
            if txn_id is not None:
                with GatewayHandler._txn_lock:
                    GatewayHandler._txns.pop(str(txn_id), None)
            return self._error(409, "transaction was rolled back by the idle "
                               "timeout; begin a new transaction",
                               "txn_timed_out", code="txn_timed_out")
        if info is None and st["txn_id"] is not None:
            # SQL BEGIN: register the new txn under a fresh session id.
            self._detach_txn_thread(st["txn_id"])
            try:
                self._check_txn_capacity()  # AUD16-12
            except ClientError:
                self._rollback_txn_quietly(st["txn_id"])
                raise
            session_id = secrets.token_urlsafe(24)
            with GatewayHandler._txn_lock:
                GatewayHandler._txns[str(st["txn_id"])] = {
                    "session": session_id, "last": time.monotonic(),
                    "txn_obj": st["txn_id"], "sql": st}
            return self._write_json(200, {"result": st["txn_id"], "txn_id": st["txn_id"],
                                          "session_id": session_id})
        if info is not None and st["txn_id"] is None:
            with GatewayHandler._txn_lock:  # SQL COMMIT / ROLLBACK ended it
                GatewayHandler._txns.pop(str(txn_id), None)
        if isinstance(rows, list):
            return self._write_json(200, {"rows": rows})
        return self._write_json(200, {"result": rows})

    def _detach_txn_thread(self, txn_id):
        """AUD16-4: a gateway txn belongs to its session, not to the handler
        thread that began it. The engine records the beginning thread to catch
        same-thread self-deadlocks; handler threads (and their reused idents)
        serve other clients, so map the txn to no thread (ident 0 is never a
        live thread): an unrelated request touching its table then waits for
        the lock (409 on timeout) instead of failing "pass txn_id"."""
        threads = getattr(self.db, "_txn_threads", None)
        if threads is None:
            return
        try:
            m = threads()
            if txn_id in m:
                m[txn_id] = 0
        except Exception:
            logger.debug("txn thread detach failed", exc_info=True)

    def _check_txn_capacity(self):
        """AUD16-12: refuse a new gateway txn past ``max_open_txns`` (429)."""
        with GatewayHandler._txn_lock:
            n = len(GatewayHandler._txns)
        if n >= GatewayHandler.max_open_txns:
            raise ClientError("too many open transactions", 429)

    def _check_txn_owner(self, txn_id):
        """Raise ClientError(403) unless the caller owns ``txn_id``."""
        session = self.headers.get("X-Txn-Session", "")
        with GatewayHandler._txn_lock:
            info = GatewayHandler._txns.get(str(txn_id))
            if info is None or not session or not hmac.compare_digest(
                    session.encode(), info["session"].encode()):
                raise ClientError("transaction not owned by caller", 403)
            info["last"] = time.monotonic()

    # ── request plumbing ───────────────────────────────────────────────

    def _parse_path(self):
        parts = urlsplit(self.path)
        self._route = unquote(parts.path)
        self._query = _RequestFields(
            {k: v[0] for k, v in parse_qs(parts.query).items()})

    def _serve(self, handler, read_body):
        """Serve one request, then record usage (UI2-5a; never raises)."""
        self._usage_status = None
        self._usage_rows = 0
        self._usage_sql = None
        start = time.monotonic()
        try:
            return self._serve_inner(handler, read_body)
        finally:
            self._usage_hook(start)

    def _usage_hook(self, start):
        """Feed ``GatewayHandler.usage`` after the response; swallow failures.

        Static UI assets and /health are not metered. The SQL text is handed
        to the meter only for table attribution and dropped from the handler.
        """
        sql, self._usage_sql = getattr(self, "_usage_sql", None), None
        try:
            route = getattr(self, "_route", "") or ""
            if route == "/health" or route == "/ui" or route.startswith("/ui/"):
                return
            status = getattr(self, "_usage_status", None)
            p = getattr(self, "_principal", None)
            meter = GatewayHandler.usage
            if sql is not None and meter.known_tables_stale():
                # Attribution needs the real table list; refreshed at most
                # every KNOWN_TABLES_TTL s, after the response was sent.
                try:
                    db = getattr(self, "db", None) or GatewayHandler.db
                    meter.set_known_tables(db.list_tables() if db is not None else [])
                except Exception:
                    meter.set_known_tables([])
            meter.record(
                getattr(p, "user", None) if p is not None else None,
                latency_ms=(time.monotonic() - start) * 1000.0,
                error=status is None or status >= 400,
                rows=getattr(self, "_usage_rows", 0), sql=sql)
        except Exception:
            logger.debug("usage hook failed", exc_info=True)

    def _serve_inner(self, handler, read_body):
        try:
            self._parse_path()
            # DNS-rebinding guard on EVERY route (incl. /health): the Host
            # header must be loopback, the bind host or in allowed_hosts.
            if not self._host_allowed():
                return self._error(403, "host not allowed")
            if self.command == "GET" and self._route == "/health":
                return self._handle_health()
            is_ui = self._route in ("/ui", "/ui-api") or \
                self._route.startswith(("/ui/", "/ui-api/"))
            if is_ui and not GatewayHandler.ui_enabled:
                return self._error(404, "unknown endpoint")
            if self.command != "GET" and not self._origin_ok():
                return self._error(403, "cross-origin request refused")
            if is_ui and not self._is_ui_api():
                if self.command != "GET":
                    return self._error(405, "method not allowed")
                return self._serve_static()
            if GatewayHandler._draining:
                return self._error(503, "server is shutting down")
            if not self._authorized():
                return
        except Exception:
            return self._internal_error()
        with GatewayHandler._inflight_lock:
            GatewayHandler._inflight += 1
        try:
            try:
                self._body = self._read_body() if read_body else b""
                GatewayHandler.reap_idle_transactions()
                return self._run_handler(handler)
            except ClientError as exc:
                return self._error(exc.status, str(exc))
            except TransactionTimedOutError:
                # GW-IDLE-ERR (every route): the engine reaped this txn. Drop
                # gateway sessions whose txn the engine no longer knows, and
                # answer 409 with clear text instead of a 500.
                self._drop_reaped_sessions()
                return self._error(409, "transaction was rolled back by the idle "
                                   "timeout; begin a new transaction",
                                   "txn_timed_out", code="txn_timed_out")
            except PermissionError:
                return self._error(403, "permission denied", "permission_denied")
            except KeyError as exc:
                msg = str(exc.args[0]) if exc.args else ""
                if msg.startswith(_NOT_FOUND_PREFIXES):
                    return self._error(404, msg)
                return self._internal_error()
            except ValueError as exc:
                return self._error(400, str(exc))
            except TypeError:
                return self._error(400, "invalid argument types")
            except NotImplementedError as exc:
                # AUD16-6: a service missing on this engine configuration
                # ("X service not available", "does not support") is 501
                # feature_disabled with a generic body; any other
                # NotImplementedError is an internal fault (EXPL-500 contract).
                if _FEATURE_DISABLED_RE.search(str(exc)):
                    return self._error(501, "feature not available on this server",
                                       "feature_disabled", code="feature_disabled")
                return self._internal_error()
            except RuntimeError as exc:
                # "Feature X not enabled / not available / does not support"
                # is a configuration error the client can act on, not an
                # internal fault: return it as 400 with its (non-sensitive) message.
                msg = str(exc)
                if _is_deadlock(exc):
                    return self._lock_conflict(deadlock=True)
                if _is_lock_busy(exc):
                    return self._lock_conflict()
                if _FEATURE_DISABLED_RE.search(msg):
                    return self._error(400, msg, "feature_disabled",
                                       code="feature_disabled")
                return self._internal_error()
            except Exception as exc:
                if _is_deadlock(exc):
                    return self._lock_conflict(deadlock=True)
                if _is_lock_busy(exc):
                    return self._lock_conflict()
                return self._internal_error()
        finally:
            with GatewayHandler._inflight_lock:
                GatewayHandler._inflight -= 1

    # AUD16-4: table-lock waits happen in slices of this many seconds while
    # the global gateway lock is held; between slices the lock is released.
    lock_wait_slice = 0.05

    def _run_handler(self, handler):
        """Run ``handler`` under the gateway lock without ever waiting on a
        table lock while holding it (AUD16-4).

        Engine lock waits are capped at ``lock_wait_slice``; a busy table makes
        the handler raise before it writes, the gateway lock is released, and
        the request retries until the engine's ``LOCK_TIMEOUT`` is used up
        (then 409 ``lock_timeout``). So a txn holding a table lock never stalls
        unrelated requests or its own commit.
        """
        from services.data_plane.optional.security.context import bind_principal
        eng = GatewayHandler._engine()
        cap = getattr(eng, "_lock_wait_cap", None)
        try:
            budget = float(getattr(eng, "LOCK_TIMEOUT", 5.0))
        except (TypeError, ValueError):
            budget = 5.0
        deadline = time.monotonic() + budget
        pause = 0.005
        while True:
            with GatewayHandler._engine_lock, \
                    bind_principal(getattr(self, "_principal", None)):
                self.db = eng
                try:
                    if cap is None:
                        return handler()
                    with cap(self.lock_wait_slice):
                        return handler()
                except Exception as exc:
                    if cap is None or _is_deadlock(exc) or not _is_lock_busy(exc) \
                            or time.monotonic() >= deadline:
                        raise
            # Gateway lock released: let other requests (e.g. the lock
            # holder's commit) run, then retry.
            time.sleep(min(pause, max(0.0, deadline - time.monotonic())))
            pause = min(pause * 2, 0.05)

    def _lock_conflict(self, deadlock=False):
        """409 with a generic body for a lock timeout / deadlock (AUD16-4)."""
        if deadlock:
            return self._error(409, "transaction aborted: deadlock", "deadlock",
                               code="deadlock")
        return self._error(409, "resource busy: table locked by another "
                           "transaction, retry later", "lock_timeout",
                           code="lock_timeout")

    def _internal_error(self):
        error_id = secrets.token_hex(6)
        logger.exception("gateway internal error %s on %s %s",
                         error_id, self.command, self.path)
        try:
            if self._is_ui_api():
                return self._error(500, f"internal error (id {error_id})", "internal")
            return self._write_json(500, {"error": "internal error",
                                          "code": "internal_error",
                                          "error_id": error_id})
        except Exception:
            self.close_connection = True

    def do_GET(self):
        return self._serve(self._handle_get, read_body=False)

    def do_POST(self):
        return self._serve(self._handle_post, read_body=True)

    def do_DELETE(self):
        return self._serve(self._handle_delete, read_body=False)

    def do_PUT(self):
        return self._serve(self._handle_put, read_body=True)

    def _handle_put(self):
        """PUT exists only for the UI2-1d dictionary and UI2-1e asset routes."""
        if self._ui_is_asset_route():
            return self._ui_assets_dispatch()
        if self._route.startswith(_DQ_RULES_PREFIX + "/"):
            return self._ui_dq_rules_dispatch()
        if self._route == "/ui-api/dictionary" or \
                self._route.startswith("/ui-api/dictionary/"):
            return self._ui_dict_dispatch()
        if self._is_ui_api():
            return self._error(405, "method not allowed")
        return self._write_json(404, {"error": "unknown endpoint"})

    def do_OPTIONS(self):
        # No CORS: preflights are refused, no Access-Control-* headers.
        try:
            self._parse_path()
        except Exception:
            self._route = ""
        return self._error(405, "method not allowed")

    # ── web UI: Host / Origin checks, static assets ────────────────────

    def _allowed_host_values(self):
        port = self.server.server_address[1] if getattr(self, "server", None) else None
        names = ["localhost", "127.0.0.1", "[::1]"]
        bind = self.server.server_address[0] if getattr(self, "server", None) else ""
        if bind and bind not in ("0.0.0.0", "::", ""):
            names.append(f"[{bind}]" if ":" in bind else bind)
        out = set()
        for n in names:
            out.add(n.lower())
            if port is not None:
                out.add(f"{n}:{port}".lower())
        out.update(h.lower() for h in GatewayHandler.allowed_hosts)
        return out

    def _host_allowed(self) -> bool:
        """DNS-rebinding guard: Host must be loopback / the bind host / allowlisted."""
        host = (self.headers.get("Host") or "").strip().lower()
        return bool(host) and host in self._allowed_host_values()

    def _origin_ok(self) -> bool:
        """Non-GET with an Origin header must be same-origin (else 403)."""
        origin = self.headers.get("Origin")
        if origin is None:
            return True
        host = (self.headers.get("Host") or "").strip().lower()
        return bool(host) and origin.strip().lower() == f"http://{host}"

    def _serve_static(self):
        """GET /ui/<asset> from ``ui_dir`` (realpath-confined, fixed MIME map,
        no auth). Anything suspicious or missing is a plain 404."""
        raw = urlsplit(self.path).path
        if self._route == "/ui":
            self.send_response(301)
            self.send_header("Location", "/ui/")
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        lowered = raw.lower()
        rel = self._route[len("/ui/"):] or "index.html"
        segs = rel.split("/")
        if ("%2f" in lowered or "%5c" in lowered or "%00" in lowered or "\\" in rel
                or "\x00" in rel or any(s in ("", ".", "..") or s.startswith(".")
                                        for s in segs)):
            return self._error(404, "not found")
        mime = _UI_MIME.get(os.path.splitext(segs[-1])[1].lower())
        if mime is None:
            return self._error(404, "not found")
        root = os.path.realpath(GatewayHandler.ui_dir)
        path = os.path.realpath(os.path.join(root, *segs))
        if not path.startswith(root + os.sep) or not os.path.isfile(path):
            return self._error(404, "not found")
        try:
            with open(path, "rb") as f:
                data = f.read()
        except OSError:
            return self._error(404, "not found")
        self.send_response(200)
        self.send_header("Content-Type", mime)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    # ── web UI: /ui-api (authenticated, via the facade only) ───────────

    def _ui_is_admin(self) -> bool:
        p = getattr(self, "_principal", None)
        if p is None:
            return True  # no auth configured: trusted embedded caller
        gate = getattr(self.db, "_sec_gate", None)
        if gate is None:
            return p.has_role("admin")
        try:
            return bool(gate.bypasses(p))
        except Exception:
            return False

    def _ui_info(self):
        try:
            from main import VERSION as version
        except Exception:
            version = "1.0.0"
        storage = getattr(self.db._registry, "storage", None)
        default = getattr(storage, "_default", storage)
        cls = type(default).__name__
        storage_type = ("file" if "File" in cls else "lsm" if "LSM" in cls
                        else "btree" if "BTree" in cls
                        else "memory" if ("InProcess" in cls or "Memory" in cls)
                        else cls.lower())
        reg = self.db._registry
        feat_names = ("query_sql", "constraints", "triggers", "procedures", "views", "fts",
                      "vector_index", "time_series_engine", "column_store_engine", "blob",
                      "media_api", "streaming", "replication", "sharding", "schema_evolution",
                      "analytics", "optimizer", "cache", "recovery", "ha")
        features = {n: getattr(reg, n, None) is not None for n in feat_names}
        features["mvcc"] = self.db.__dict__.get("_mv") is not None
        # UI2-0a v2 gates (WEB_UI_V2.md section 7): each mirrors the check the
        # facade makes before raising "not enabled"/"not available".
        # Security gate + column security are always built (_init_security);
        # enforcement is per session identity, so this is True on every engine.
        features["security"] = getattr(self.db, "_sec_gate", None) is not None
        features["vector"] = features["vector_index"]
        features["mpp"] = self.db.__dict__.get("_mpp_executor") is not None
        features["cdc"] = callable(getattr(self.db, "enable_cdc", None))  # no flag; per table
        features["ttl"] = getattr(reg, "query_kv", None) is not None  # kv TTL; row TTL always
        # UI2-1g: facade capability probes (no hint; these are not enable flags).
        features["catalog"] = all(callable(getattr(self.db, n, None)) for n in
                                  ("annotation_get", "annotation_set",
                                   "security_visible_columns_for"))
        features["assets"] = all(callable(getattr(self.db, n, None))
                                 for n in ("asset_put", "asset_list"))
        # UI2-7g/7f: true only when the backing store exists (graph: the
        # GraphStore table, readable by this viewer, since hidden == missing).
        features["knowledge_graph"] = self._aig_graph_readable()
        features["semantic_cache"] = self._aig_cache() is not None
        features["vectormap"] = features["vector_index"]
        # UI2-3e: saved rule routes exist; they need the asset store.
        features["quality_rules"] = features["assets"]
        hint_src = {"fts": "enable_fts=True", "vector": "enable_vector_index=True",
                    "mvcc": "enable_mvcc=True", "analytics": "enable_analytics=True",
                    "cdc": "enable_cdc(table)", "replication": "enable_replication=True",
                    "mpp": "enable_mpp()", "security": "enable_security=True",
                    "constraints": "enable_constraints=True",
                    "schema_evolution": "enable_schema_evolution=True",
                    "streaming": "enable_streaming=True", "ttl": "enable_query=True"}
        hints = {k: f"enable with {v}" for k, v in hint_src.items() if not features[k]}
        p = getattr(self, "_principal", None)
        poisoned = self.db.__dict__.get("_poisoned") is not None
        return self._write_json(200, {
            "version": version, "storage_type": storage_type, "features": features,
            "hints": hints, "principal": p.user if p is not None else None,
            "is_admin": self._ui_is_admin(), "poisoned": poisoned,
            "read_only": poisoned or bool(getattr(self.db, "_read_only", False)),
        })

    # ── UI-3: data-files viewer (metadata only) + stats dashboard ──────

    _UI_FILES_CAP = 5000
    _UI_FILES_DEPTH = 16

    @staticmethod
    def _ui_file_secret(name: str) -> bool:
        """Denylist (WEB_UI.md 7.1 / D3): shown by name only, never sized."""
        n = name.lower()
        return (n.endswith((".key", ".lock")) or n == "security.json"
                or n.startswith(("audit.log", "encryption")) or n.endswith(".head")
                or n == ".head")

    @staticmethod
    def _ui_file_category(rel: str, kind: str) -> str:
        parts = rel.lower().split("/")
        name = parts[-1]
        dirs = parts[:-1] if kind != "dir" else parts
        if name in ("catalog.json", "_table_engines.json", "indexes.json",
                    "constraints.json", "views.json", "procedures.json"):
            return "catalog"
        if name.startswith("txn_undo"):
            return "undo_journal"
        if "backups" in dirs or "backup" in dirs or name.startswith("backup"):
            return "backup"
        if "blobs" in dirs or "blob" in dirs or name.endswith(".blob"):
            return "blob"
        if "mvcc" in dirs or "mvcc" in name:
            return "mvcc"
        if name.endswith((".sst", ".sstable")) or "sstables" in dirs or "lsm" in dirs:
            return "lsm_sstable"
        if "btree" in name or name.endswith((".snap", ".snapshot")):
            return "btree_snapshot"
        if "column" in name or "columns" in dirs or "column_store" in dirs \
                or name.endswith(".col"):
            return "column_store"
        if "wal" in name or name.endswith(".log") or "wal" in dirs:
            return "wal"
        if name.endswith((".json", ".cfg", ".ini", ".toml")) or name.startswith("_"):
            return "config"
        return "other"

    def _ui_data_dir(self):
        lock = self.db.__dict__.get("_dir_lock")
        key = getattr(lock, "_key", None) if lock is not None else None
        return os.path.realpath(key) if key else None

    def _ui_files(self):
        if not self._ui_is_admin():
            return self._error(403, "admin privileges required")
        root = self._ui_data_dir()
        if not root or not os.path.isdir(root):
            return self._error(404, "files viewer unavailable: storage has no data_dir")
        import datetime
        entries, truncated = [], False
        stack = [("", 0)]
        while stack and not truncated:
            rel_dir, depth = stack.pop()
            abs_dir = os.path.join(root, rel_dir) if rel_dir else root
            real = os.path.realpath(abs_dir)
            if real != root and not real.startswith(root + os.sep):
                continue
            try:
                names = sorted(os.listdir(abs_dir))
            except OSError:
                continue
            for name in names:
                if len(entries) >= self._UI_FILES_CAP:
                    truncated = True
                    break
                rel = f"{rel_dir}/{name}" if rel_dir else name
                try:
                    st = os.lstat(os.path.join(abs_dir, name))
                except OSError:
                    continue
                import stat as _stat
                mtime = datetime.datetime.fromtimestamp(
                    st.st_mtime, datetime.timezone.utc).isoformat()
                if _stat.S_ISLNK(st.st_mode):
                    entries.append({"path": rel, "kind": "symlink", "size": None,
                                    "mtime": mtime, "category": "other", "redacted": True})
                    continue
                if _stat.S_ISDIR(st.st_mode):
                    entries.append({"path": rel, "kind": "dir", "size": None, "mtime": mtime,
                                    "category": self._ui_file_category(rel, "dir"),
                                    "redacted": False})
                    if depth + 1 < self._UI_FILES_DEPTH:
                        stack.append((rel, depth + 1))
                    continue
                if not _stat.S_ISREG(st.st_mode):
                    continue
                if self._ui_file_secret(name):
                    entries.append({"path": rel, "kind": "file", "size": None,
                                    "mtime": None, "category": "secret", "redacted": True})
                    continue
                entries.append({"path": rel, "kind": "file", "size": st.st_size,
                                "mtime": mtime,
                                "category": self._ui_file_category(rel, "file"),
                                "redacted": False})
        entries.sort(key=lambda e: e["path"])
        return self._write_json(200, {"root": ".", "entries": entries,
                                      "truncated": truncated,
                                      "cap": self._UI_FILES_CAP})

    def _ui_stats(self):
        db = self.db
        admin = self._ui_is_admin()

        def _try(fn):
            try:
                return fn()
            except Exception:
                return None

        poisoned = db.__dict__.get("_poisoned") is not None
        out = {"is_admin": admin, "poisoned": poisoned,
               "uptime_s": round(time.time() - GatewayHandler._ui_started, 3)
               if GatewayHandler._ui_started else None}
        tables = _try(self._visible_tables) or []
        out["table_count"] = len(tables)
        if not admin:
            return self._write_json(200, out)
        out["engine"] = _try(db.get_stats)
        out["cache"] = _try(db.cache_stats)
        out["compaction"] = _try(db.get_compaction_stats)
        out["mvcc"] = (_try(db.mvcc_shadow_stats)
                       if db.__dict__.get("_mv") is not None else None)
        return self._write_json(200, json.loads(json.dumps(out, default=str)))

    def _ui_table_name(self, name) -> str:
        if not isinstance(name, str) or not name:
            raise ClientError("'table' must be a non-empty string")
        if name not in self.db.list_tables():
            raise ClientError("unknown table", 404)
        return name

    def _visible_schema(self, table: str) -> Optional[dict]:
        """SEC-VIS: ``table``'s schema exactly as the bound principal's SELECT sees it.

        Delegates to ``security_can_read`` / ``security_visible_columns_for``
        (bound principal): None when the table is missing or unreadable
        (callers answer 404, same as missing), else ``get_schema`` filtered to
        the visible columns in schema order. No admin short-circuit: a column
        hidden by a column policy is hidden for an admin too unless the
        engine's own rule (superuser) says otherwise.
        """
        cols = self.db.security_visible_columns_for(table)
        if cols is None:
            return None
        schema = self.db.get_schema(table)
        if schema is None:
            return None
        return {c: schema[c] for c in cols if c in schema}

    def _visible_tables(self) -> list:
        """SEC-META: ``list_tables()`` minus tables the principal cannot read."""
        return [t for t in self.db.list_tables() if self._visible_schema(t) is not None]

    def _ui_table(self, name):
        name = self._ui_table_name(name)
        schema = self._visible_schema(name)
        if schema is None:
            raise ClientError("unknown table", 404)
        opts = self.db._column_options(name)
        cons = []
        reg_c = getattr(self.db._registry, "constraints", None)
        if reg_c is not None:
            try:
                cons = list(reg_c.get_constraints(name))
            except Exception:
                cons = []
        uniques = [c for c in cons
                   if getattr(getattr(c, "constraint_type", None), "value", "") == "unique"]
        uniques = [u for u in uniques if all(c in schema for c in u.columns)]
        columns = []
        for col, typ in schema.items():
            o = opts.get(col, {})
            pk = bool(o.get("not_null")) and any(list(u.columns) == [col] for u in uniques)
            columns.append({"name": col, "type": getattr(typ, "__name__", str(typ)),
                            "nullable": bool(o.get("nullable")), "pk": pk})
        indexes = []
        idx = getattr(self.db._registry, "index", None)
        if idx is not None:
            for i in idx.list_indexes(name):
                indexes.append({"name": i["name"], "columns": list(i.get("keys") or []),
                                "unique": bool(i.get("unique", False)),
                                "kind": i.get("type") or "hash"})
        for u in uniques:
            indexes.append({"name": u.name, "columns": list(u.columns), "unique": True,
                            "kind": "unique_constraint"})
        try:
            for a in self.db.list_advanced_indexes():
                if a.get("table") == name:
                    cols = list(a.get("columns") or ([a["column"]] if a.get("column") else []))
                    indexes.append({"name": a.get("name"), "columns": cols,
                                    "unique": False, "kind": a.get("kind")})
        except Exception:
            pass
        # SEC-META: never name a column hidden from this principal.
        indexes = [i for i in indexes if all(c in schema for c in i["columns"])]
        row_count = None
        if _IDENT_RE.match(name):
            try:
                row_count = self._ui_count(name, "", [])
            except Exception:
                row_count = None
        return self._write_json(200, {"name": name, "engine": self.db.get_table_engine(name),
                                      "columns": columns, "indexes": indexes,
                                      "row_count": row_count})

    def _ui_sql(self, query, params):
        from engine import sql_txn
        self._usage_sql = query  # attribution only (UI2-5a)
        with sql_txn.bind(self.db, sql_txn.new_state()):
            return self.db.execute_sql(query, params)

    def _ui_count(self, table, where, params):
        rows = self._ui_sql(f"SELECT COUNT(*) AS n FROM {table}{where}", list(params))
        if rows and isinstance(rows[0], dict):
            n = rows[0].get("n")
            if isinstance(n, int) and not isinstance(n, bool):
                return n
        return None

    @staticmethod
    def _ui_int(data, key, default, lo, hi):
        v = data.get(key, default)
        if v is None:
            v = default
        if not isinstance(v, int) or isinstance(v, bool):
            raise ClientError(f"'{key}' must be an integer")
        if v < lo or (hi is not None and v > hi):
            raise ClientError(f"'{key}' must be between {lo} and {hi}" if hi is not None
                              else f"'{key}' must be >= {lo}")
        return v

    def _ui_rows(self):
        data = self._read_json()
        table = self._ui_table_name(data.get("table"))
        if not _IDENT_RE.match(table):
            raise ClientError("table name not supported by the row browser")
        limit = self._ui_int(data, "limit", UI_ROWS_DEFAULT_LIMIT, 1, UI_ROWS_MAX_LIMIT)
        offset = self._ui_int(data, "offset", 0, 0, None)
        schema = self._visible_schema(table)
        if schema is None:
            raise ClientError("unknown table", 404)

        def col_of(item, what):
            col = item.get("col") if isinstance(item, dict) else None
            if not isinstance(col, str) or col not in schema or not _IDENT_RE.match(col):
                raise ClientError(f"{what}: unknown column")
            return col

        sort = data.get("sort") or []
        if not isinstance(sort, list) or len(sort) > _UI_MAX_SORT:
            raise ClientError(f"'sort' must be a list of at most {_UI_MAX_SORT} items")
        order = []
        for s in sort:
            col = col_of(s, "sort")
            d = s.get("dir", "asc")
            if not isinstance(d, str) or d.lower() not in ("asc", "desc"):
                raise ClientError("sort: 'dir' must be 'asc' or 'desc'")
            order.append(f"{col} {d.upper()}")

        filters = data.get("filters") or []
        if not isinstance(filters, list) or len(filters) > _UI_MAX_FILTERS:
            raise ClientError(f"'filters' must be a list of at most {_UI_MAX_FILTERS} items")
        combine = data.get("combine", "and")
        if not isinstance(combine, str) or combine.lower() not in ("and", "or"):
            raise ClientError("'combine' must be 'and' or 'or'")
        conds, params = [], []
        for f in filters:
            col = col_of(f, "filter")
            op = f.get("op")
            if not isinstance(op, str) or op.lower() not in _ROWS_OPS:
                raise ClientError("filter: unsupported 'op'")
            op = op.lower()
            if op in ("is_null", "not_null"):
                conds.append(f"({col} {_ROWS_OPS[op]})")
                continue
            val = f.get("value")
            if val is None or not isinstance(val, (str, int, float, bool)):
                raise ClientError("filter: 'value' must be a string, number or boolean "
                                  "(use is_null / not_null for NULL)")
            if op == "like" and not isinstance(val, str):
                raise ClientError("filter: 'like' needs a string value")
            conds.append(f"({col} {_ROWS_OPS[op]} ?)")
            params.append(val)
        where = (" WHERE " + f" {combine.upper()} ".join(conds)) if conds else ""
        q = f"SELECT * FROM {table}{where}"
        if order:
            q += " ORDER BY " + ", ".join(order)
        q += " LIMIT ? OFFSET ?"
        rows = self._ui_sql(q, params + [limit + 1, offset])
        more = len(rows) > limit
        rows = rows[:limit]
        columns = list(schema.keys())
        full = schema == self.db.get_schema(table)
        for r in rows:
            for k in r:
                if full and k not in columns:  # SEC-META: never add hidden keys
                    columns.append(k)
        try:
            total = self._ui_count(table, where, params)
        except PermissionError:
            raise
        except Exception:
            total = None
        return self._write_json(200, {
            "columns": columns,
            "rows": [[r.get(c) for c in columns] for r in rows],
            "total": total, "truncated": more})

    def _write_media(self, result):
        """Raw media bytes, Content-Type from metadata, attachment filename."""
        body = result.get("data") or b""
        if isinstance(body, str):
            body = body.encode("utf-8")
        meta = result.get("metadata") or {}
        ctype = meta.get("content_type")
        if not (isinstance(ctype, str) and _MIME_RE.match(ctype)):
            ctype = "application/octet-stream"
        user = meta.get("metadata") if isinstance(meta.get("metadata"), dict) else {}
        name = user.get("filename") or meta.get("file_id") or "download"
        self.send_response(200)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Content-Disposition",
                         f'attachment; filename="{_safe_filename(name)}"')
        self.end_headers()
        self.wfile.write(body)

    # ── UI-GW: catalog, users/roles, FTS search ────────────────────────

    def _ui_catalog(self):
        admin = self._ui_is_admin()
        reg = self.db._registry

        def _try(fn):
            try:
                return fn()
            except RuntimeError:
                return []

        views = []
        for name in sorted(_try(self.db.view_list)):
            item = {"name": name, "materialized": True}
            if admin:
                v = reg.views.get_view(name) if reg.views else None
                if v is not None:
                    item["definition"] = v.definition.query
            views.append(item)
        procs = []
        # AUD6-6: procedure metadata (names, params, bodies) is admin-only;
        # a non-admin sees an empty list (hidden == missing).
        infos = reg.procedures.get_procedures() if (reg.procedures and admin) else []
        for pi in sorted(infos, key=lambda p: p.name):
            item = {"name": pi.name, "params": [
                {"name": q[0], "type": str(q[1]),
                 "mode": getattr(q[2], "name", str(q[2])) if len(q) > 2 else "IN"}
                for q in pi.parameters]}
            if admin:
                item["body"] = pi.body
            procs.append(item)
        triggers = []
        if reg.triggers and admin:  # AUD6-6: trigger metadata is admin-only
            seen_tables = None
            for t in sorted(reg.triggers.get_triggers(None), key=lambda t: t.name):
                if seen_tables is not None and t.table_name not in seen_tables:
                    continue  # SEC-META: no trigger on an unreadable table
                triggers.append({
                    "name": t.name, "table": t.table_name,
                    "timing": getattr(t.timing, "name", str(t.timing)),
                    "event": "|".join(getattr(e, "name", str(e)) for e in t.events),
                    "enabled": bool(t.enabled)})
        udfs = []
        if reg.functions:
            seen = set()
            for f in reg.functions.get_functions():
                if f.name in seen:
                    continue
                seen.add(f.name)
                udfs.append({"name": f.name})
            udfs.sort(key=lambda u: u["name"])
        return self._write_json(200, {"views": views, "procedures": procs,
                                      "triggers": triggers, "udfs": udfs})

    def _ui_admin_list(self, fn, key):
        if not self._ui_is_admin():
            return self._error(403, "admin only", "permission_denied")
        return self._write_json(200, {key: fn()})

    def _ui_explorer_methods(self):
        """UI2-0b: the explorer allowlist (admin only)."""
        if not self._ui_is_admin():
            return self._error(403, "admin privileges required", "permission_denied")
        import ui_explorer
        return self._write_json(200, {"methods": ui_explorer.list_methods()})

    def _ui_explorer_call(self):
        """UI2-0b: run one allowlisted facade method (admin only).

        Runs inside ``_serve``'s principal binding and engine lock, so RLS,
        masking, ACL and the audit see the caller. ValueError -> 400,
        PermissionError -> 403, unencodable result (TypeError) -> 500.
        """
        if not self._ui_is_admin():
            return self._error(403, "admin privileges required", "permission_denied")
        import ui_explorer
        data = self._read_json()
        name = data.get("name")
        args = data.get("args")
        if args is None:
            args = {}
        confirm = data.get("confirm")
        if confirm is not None and not isinstance(confirm, str):
            raise ClientError("'confirm' must be a string")
        try:
            out = ui_explorer.call(self.db, name, args, confirm)
        except PermissionError as exc:
            return self._error(403, str(exc), "permission_denied")
        except ui_explorer.ObjectNotFound:
            # EXPL-500: the facade's KeyError text may name internal
            # objects, so it is never echoed.
            return self._error(404, "not found", "not_found")
        except ui_explorer.FeatureUnavailable as exc:
            # EXPL-500: same shape as _FEATURE_DISABLED_RE in _serve.
            return self._error(400, str(exc), "feature_disabled",
                               code="feature_disabled")
        except ValueError as exc:
            raise ClientError(str(exc))
        except TypeError:
            # Facade TypeErrors (wrong args) are engine bugs: stay a logged
            # generic 500, never masked as 4xx.
            return self._internal_error()
        return self._write_json(200, {"result": out["result"], "truncated": out["truncated"]})

    def _ui_showcode(self):
        """UI2-0c: copyable SQL/Python/curl/fetch for a UI action.

        Open to every authenticated principal: it only generates text and
        runs nothing. For ``rows`` the table's columns come from the facade
        (under the request's bound principal) so SQL is emitted only when the
        gateway itself would accept the action. ValueError -> 400.
        """
        import ui_showcode
        body = getattr(self, "_body", b"")
        if not body:
            raise ClientError("body must be an action object")
        action = self._decode_json_body(body)
        if not isinstance(action, dict):
            raise ClientError("body must be an action object")
        columns = None
        if action.get("kind") == "rows":
            table = action.get("table")
            if isinstance(table, str) and table in self.db.list_tables():
                vis = self._visible_schema(table)
                columns = list(vis.keys()) if vis is not None else None
        try:
            out = ui_showcode.render(action, columns=columns)
        except ValueError as exc:
            raise ClientError(str(exc))
        return self._write_json(200, out)

    def _ui_query_build(self):
        """UI2-2c: compile a query-builder spec to ``{sql, params}`` (preview only).

        Any authenticated principal; nothing is executed. The schema handed to
        ``ui_querybuilder.compile_spec`` is only the viewer-visible one, built
        lazily for the spec's table (``security_can_read`` +
        ``security_visible_columns_for`` under the bound principal), so a hidden
        table/column is indistinguishable from a nonexistent one. QuerySpecError
        -> 400 with a generic "unknown <thing>" message (no name echo).
        """
        import re
        import ui_querybuilder
        body = getattr(self, "_body", b"")
        if not body:
            raise ClientError("body must be a spec object")
        spec = self._decode_json_body(body)
        if not isinstance(spec, dict):
            raise ClientError("body must be a spec object")
        schema = {}
        table = spec.get("table")
        if isinstance(table, str) and table and table in self.db.list_tables():
            try:
                readable = self.db.security_can_read(table) is True
                cols = self.db.security_visible_columns_for(table) if readable else None
            except Exception:
                cols = None
            if cols is not None:
                schema[table] = list(cols)
        try:
            sql, params = ui_querybuilder.compile_spec(spec, schema)
        except ui_querybuilder.QuerySpecError as exc:
            msg = str(exc)
            m = re.match(r"\A(?:[^:]*: )?unknown (?!spec keys)([a-z_ ]+?): ", msg)
            if m:
                prefix = msg[:m.start(1) - len("unknown ")]
                msg = prefix + "unknown " + m.group(1)
            elif msg.startswith("order_by '"):
                msg = re.sub(r"\Aorder_by '.*?' ", "order_by column ", msg, count=1)
            raise ClientError(msg)
        return self._write_json(200, {"sql": sql, "params": params})

    def _ui_observe(self, which: str):
        """UI2-4a/4b: aggregate observe payloads (any authenticated principal).
        Every observe request touches the sampler (lazy start / idle timer).

        Runs inside the bound handler (engine lock + bound principal). Every
        facade sub-call is wrapped in ``ui_observe`` so this is always 200.
        """
        import ui_observe
        sampler = GatewayHandler._sampler
        if sampler is not None:
            sampler.touch()
        if which == "series":
            if sampler is None:
                return self._write_json(200, {"epoch": None, "samples": [],
                                              "next": 0, "reset": True})
            since = ui_observe.parse_since(self._query.get("since"))
            # SEC-OBS-SCOPE: non-admins get >= 60 s steps with bucketed values.
            return self._write_json(200, sampler.series(
                since, self._query.get("epoch"), coarse=not self._ui_is_admin()))
        admin = self._ui_is_admin()
        if which == "overview":
            ov = ui_observe.overview(self.db)
            return self._write_json(200, ov if admin else ui_observe.coarsen_overview(ov))
        window = ui_observe.clamp_window(self._query.get("window"))
        m = ui_observe.metrics(self.db, window)
        return self._write_json(200, m if admin else ui_observe.coarsen_metrics(m))

    def _ui_observe_slow(self):
        """UI2-4c: GET /ui-api/observe/slow?limit= (1..200). Admin sees every
        pattern; others only patterns whose tables all pass security_can_read
        (unparseable / internal -> hidden). Literal-free text, capped 500."""
        import ui_observe
        sampler = GatewayHandler._sampler
        if sampler is not None:
            sampler.touch()
        limit = ui_observe.clamp_limit(self._query.get("limit"), ui_observe.SLOW_LIMIT_DEFAULT,
                                       ui_observe.SLOW_LIMIT_MIN, ui_observe.SLOW_LIMIT_MAX)
        admin = self._ui_is_admin()
        known: list = []
        if not admin:
            try:
                known = list(self.db._registry.storage.list_tables())
            except Exception:  # noqa: BLE001 - fail closed: without the table list
                # the extractor can miss FROM items, so show nothing to non-admins.
                return self._write_json(200, {"available": True, "queries": [],
                                              "coarse": True})
        viewer = getattr(self, "_principal", None)
        if not admin and viewer is None:  # cannot happen (None is admin); fail closed
            return self._error(403, "admin privileges required", "permission_denied")

        def can_read(table: str) -> bool:
            # explicit principal: the fetch runs as system, the check as the viewer
            return bool(self.db.security_can_read(table, viewer))

        def hidden_columns(table: str) -> set:
            # raises -> pattern hidden (fail closed)
            full = set(self.db._registry.catalog.get_schema(table))
            vis = self.db.security_visible_columns_for(table, viewer)
            if vis is None:
                raise PermissionError("not readable")
            return full - set(vis)
        return self._write_json(200, ui_observe.slow_queries(
            self.db, limit, admin, can_read=can_read, known_tables=known,
            as_system=True, hidden_columns=hidden_columns))

    _USAGE_ROUTES = ("summary", "me", "principals", "tables", "engines", "cost")
    _PRICES_ASSET = "usage.prices"

    def _ui_usage(self, which: str):
        """UI2-5b: GET /ui-api/usage/{summary,me,principals,tables,engines,tables/<name>}.

        Only the raw storage facts (rows/bytes/engine of every non-internal
        table) are cached (60 s, not viewer-dependent). Visibility is decided
        live on every request with ``security_can_read`` for the bound viewer
        (internal ``__`` tables never). Non-admins: only their own principal,
        their own last_read, and rows/bytes null (``rows_restricted``) on any
        table with RLS policies (fail closed if the policy lookup fails).
        """
        one = None
        if which.startswith("tables/"):
            one, which = which[len("tables/"):], "tables"
            if not one or len(one) > 256:
                raise ClientError("unknown table", 404)
        if which not in self._USAGE_ROUTES:
            return self._error(404, "unknown endpoint")
        admin = self._ui_is_admin()
        p = getattr(self, "_principal", None)
        viewer = getattr(p, "user", None) if p is not None else None
        me_name = viewer if isinstance(viewer, str) and viewer else ui_usage.ANONYMOUS
        meter = GatewayHandler.usage
        db = self.db
        kind = ui_usage.storage_kind(db)

        def can_read(t) -> bool:
            if not isinstance(t, str) or t.startswith("__"):
                return False
            try:
                return db.security_can_read(t, p) is True
            except Exception:  # fail closed
                return False

        if one is not None:
            # hidden == missing: same 404 for an unknown and an unreadable table
            if one not in db._registry.storage.list_tables() or not can_read(one):
                raise ClientError("unknown table", 404)

        def raw_facts():
            names = [t for t in db._registry.storage.list_tables()
                     if isinstance(t, str) and not t.startswith("__")]
            return {"generated": time.time(),
                    "storage": {t: ui_usage.table_storage(db, t, kind) for t in names}}
        raw = GatewayHandler.usage_cache.get_or_compute(("raw_storage", id(db)), raw_facts)
        rls_tables = None
        if not admin:
            try:
                rls = db.__dict__.get("_sec_rls")
                rls_tables = set(rls.list_tables_with_rls()) if rls is not None else set()
            except Exception:
                rls_tables = None  # unknown -> restrict every table
        storage = {}
        for t, entry in raw["storage"].items():
            if not can_read(t):
                continue
            if not admin and (rls_tables is None or t in rls_tables):
                entry = ui_usage.restrict(entry)
            storage[t] = entry
        if one is not None and one not in storage:  # created after the cached facts
            entry = ui_usage.table_storage(db, one, kind)
            if not admin and (rls_tables is None or one in rls_tables):
                entry = ui_usage.restrict(entry)
            storage[one] = entry
        vis = set(storage)
        if which == "me":
            payload = ui_usage.me(meter, me_name, vis)
        elif which == "principals":
            payload = ui_usage.principals(meter, vis, None if admin else me_name)
        elif which == "summary":
            payload = ui_usage.summary(meter, sorted(vis), storage, kind, admin, me_name)
        elif which == "cost":
            payload = self._ui_usage_cost(meter, storage, kind, admin, me_name, vis)
        elif which == "tables":
            if one is not None:
                storage = {one: storage[one]}
            payload = ui_usage.tables(meter, storage, kind, None if admin else me_name)
        else:
            blob = None
            if admin and getattr(db._registry, "blob", None) is not None:
                try:
                    blob = db.blob_stats()
                except Exception:
                    blob = None
            payload = ui_usage.engines(meter, storage, kind, blob)
        payload["facts_generated"] = raw["generated"]
        if one is not None:
            entry = payload["tables"][0]
            payload = {k: v for k, v in payload.items() if k not in ("tables", "truncated")}
            payload["table"] = entry
        return self._write_json(200, json.loads(json.dumps(payload, default=str)))

    def _ui_usage_prices(self):
        """UI2-5f: the ``usage.prices`` pref asset visible to the bound viewer.

        Returns ``(prices, reason)``: a validated price table and None, or None
        and ``"missing"`` / ``"invalid"``. Resolution (UI2-5f owner-trust
        decision): the viewer's own asset wins; else the first visible one,
        ordered by (name, id), whose owner is an ACTIVE admin (superuser or
        ``admin`` role), checked at read time under ``bind_principal(None)``
        (any lookup error -> not trusted). A non-admin's asset is never used
        for anyone but its owner. Nothing usable -> ``"missing"``.
        Validation detail is never echoed.
        """
        import ui_cost
        try:
            assets = [a for a in self.db.asset_list("pref", True)
                      if a.get("name") == self._PRICES_ASSET]
        except Exception:
            logger.debug("usage.prices lookup failed", exc_info=True)
            return None, "missing"
        if not assets:
            return None, "missing"
        p = getattr(self, "_principal", None)
        me = getattr(p, "user", None) if p is not None else None
        own = [a for a in assets if me is not None and a.get("owner") == me]
        if own:
            chosen = own[0]
        else:
            cache: dict = {}
            trusted = [a for a in sorted(assets, key=lambda a: (str(a.get("name")),
                                                                 str(a.get("id"))))
                       if isinstance(a.get("owner"), str)
                       and self._dq_producer_is_admin(a["owner"], cache)]
            if not trusted:
                return None, "missing"
            chosen = trusted[0]
        body = chosen.get("body")
        if isinstance(body, dict) and isinstance(body.get("prices"), dict):
            body = body["prices"]
        try:
            return ui_cost.validate_price_table(body), None
        except ui_cost.PriceTableError:
            return None, "invalid"

    def _ui_usage_cost(self, meter, storage, kind, admin, me_name, vis):
        """UI2-5f: GET /ui-api/usage/cost.

        Per-table storage cost over the tables the viewer can read (``storage``
        is already filtered: hidden tables are absent, RLS tables restricted
        for non-admins and cost None) and per-principal request/SQL/CPU cost
        (non-admins: only themselves). No valid prices -> ``status: no_prices``.
        """
        import ui_cost
        prices, reason = self._ui_usage_prices()
        base = {**ui_usage._meta(meter), "scope": "all" if admin else "self"}
        if prices is None:
            return {**base, "status": "no_prices", "reason": reason,
                    "prices_configured": False}
        tab = ui_usage.tables(meter, storage, kind, None if admin else me_name)
        tables_est = ui_cost.estimate_cost(
            {"tables": tab["tables"], "truncated": tab["truncated"]}, prices)
        plist = ui_usage.principals(meter, vis, None if admin else me_name)["principals"]
        per_principal = []
        for row in plist:
            totals = {k: v for k, v in row.items() if k != "principal"}
            est = ui_cost.estimate_cost({"totals": totals}, prices)
            per_principal.append({"principal": row["principal"], "total": est["total"],
                                  "items": est["items"], "partial": est["partial"]})
        partial = bool(tables_est["partial"]) or any(e["partial"] for e in per_principal)
        return {**base, "status": "ok", "prices_configured": True,
                "currency": prices["currency"], "prices": prices,
                "basis": ui_cost.BASIS,
                "tables": {"items": tables_est["items"], "total": tables_est["total"],
                           "partial": tables_est["partial"],
                           "partial_items": tables_est["partial_items"]},
                "principals": per_principal, "partial": partial}

    def _ui_observe_traces(self):
        """UI2-4c: GET /ui-api/observe/traces?operation=&since=&limit= (admin
        only: span tags/errors can carry arbitrary text). ``since`` is a unix
        timestamp (the observability service has no sequence)."""
        if not self._ui_is_admin():
            return self._error(403, "admin privileges required", "permission_denied")
        import ui_observe
        limit = ui_observe.clamp_limit(self._query.get("limit"), ui_observe.TRACE_LIMIT_DEFAULT,
                                       1, ui_observe.TRACE_LIMIT_MAX)
        op = self._query.get("operation")
        if op is not None and (not isinstance(op, str) or len(op) > 256):
            raise ClientError("operation must be a string (<= 256 chars)")
        since = ui_observe.parse_since_ts(self._query.get("since"))
        return self._write_json(200, ui_observe.traces(self.db, op, since, limit))

    # ── UI2-3b / UI2-3c: data-quality profile and freshness ─────────────

    def _ui_quality_table(self, name) -> dict:
        """Viewer-visible schema of ``name``; missing, unreadable, ACL-denied
        (PermissionError, SEC-META D1) and malformed names all raise the SAME
        404 ``unknown table`` (byte-identical response)."""
        if not isinstance(name, str) or not _IDENT_RE.match(name) or len(name) > 128:
            raise ClientError("unknown table", 404)
        try:
            if not self.db.table_exists(name):
                raise ClientError("unknown table", 404)
            schema = self._visible_schema(name)
        except (PermissionError, KeyError, ValueError):
            raise ClientError("unknown table", 404) from None
        if schema is None:
            raise ClientError("unknown table", 404)
        return schema

    def _ui_quality_audit(self, table: str, **fields) -> None:
        """Audit ``quality_profile`` (table + counts only, never values)."""
        p = getattr(self, "_principal", None)
        who = getattr(p, "user", None) or "system"
        try:
            aud = self.db.security_audit_log()
        except Exception:  # noqa: BLE001
            aud = None
        if aud is None:
            logger.info("ui quality_profile %s by %s %s", table, who, fields)
            return
        try:
            from services.data_plane.optional.security.audit_log import AuditAction
            aud.log_data_access(AuditAction.SELECT, who, table,
                                affected_rows=int(fields.get("rows_scanned") or 0),
                                op="quality_profile", source="ui-api", **fields)
        except Exception as exc:  # noqa: BLE001 - audit failure must not leak/500
            logger.warning("ui quality audit failed: %s", exc)

    def _ui_quality_profile(self, table):
        """UI2-3b: ``GET /ui-api/quality/profile/<table>?sample=&columns=``.

        Any authenticated principal who can read the table (hidden == unknown
        == 404). Row estimate = COUNT(*) as the viewer; above
        ``_QUALITY_SAMPLE_REQUIRED`` rows ``sample=1`` is required (400
        ``sample_required``). ``sample=1`` profiles the first 10000 rows;
        otherwise the whole table (<= 200000 rows) is read. ``columns=a,b``
        filters to viewer-visible columns (hidden == unknown column, 400).
        Response capped at 256 KiB (histograms/top values then columns dropped,
        ``response_truncated``). Audited as ``quality_profile``.
        """
        import ui_profile
        schema = self._ui_quality_table(table)
        sample = str(self._query.get("sample", "") or "").lower() in ("1", "true", "yes", "on")
        want = None
        raw_cols = self._query.get("columns")
        if raw_cols not in (None, ""):
            if not isinstance(raw_cols, str) or len(raw_cols) > 8192:
                raise ClientError("'columns' must be a comma-separated list")
            want = [c.strip() for c in raw_cols.split(",") if c.strip()]
            if not want or len(want) > 512:
                raise ClientError("'columns' must list 1..512 columns")
            for c in want:
                if c not in schema:
                    raise ClientError("unknown column")
        try:
            est = self._ui_count(table, "", [])
        except PermissionError:
            raise ClientError("unknown table", 404) from None
        except Exception:  # noqa: BLE001 - fall back to reading the bounded sample
            est = None
        if est is not None and est > _QUALITY_SAMPLE_REQUIRED and not sample:
            return self._error(
                400, f"table has more than {_QUALITY_SAMPLE_REQUIRED} rows: "
                     "set sample=1 to profile a sample", "sample_required")
        limit = _QUALITY_SAMPLE_ROWS if sample else ui_profile.MAX_SAMPLE
        try:
            prof = ui_profile.profile_table(self.db, table, limit)
        except (PermissionError, KeyError):
            raise ClientError("unknown table", 404) from None
        if not sample and prof.get("truncated"):
            # table grew past the cap between estimate and read
            return self._error(
                400, f"table has more than {ui_profile.MAX_SAMPLE} rows: "
                     "set sample=1 to profile a sample", "sample_required")
        cols = prof.get("columns") or []
        if want is not None:
            keep = set(want)
            cols = [c for c in cols if c.get("name") in keep]
        for c in cols:
            if c.get("masked"):
                c["status"] = "not_evaluable"
                c["aggregates_only"] = True
            else:
                cls = ui_profile._classification(self.db, table, c.get("name"))
                c["classification"] = cls
                c["aggregates_only"] = cls in ui_profile._CLASSIFIED
                c["status"] = "ok"
        prof["columns"] = cols
        prof["row_estimate"] = est
        n = prof.get("row_count_sampled", 0)
        if prof.get("truncated"):
            prof["notice"] = f"Profiled a sample of the first {n} rows (sample=1)."
        elif sample:
            prof["notice"] = f"Profiled all {n} rows (table is within the sample size)."
        else:
            prof["notice"] = f"Profiled all {n} rows."
        prof["sample_notice"] = prof["notice"]
        if not prof.get("truncated") and want is None:
            import ui_quality
            ui_quality.record_count(getattr(getattr(self, "_principal", None), "user", None)
                                    or "system", table, n)
        prof = json.loads(json.dumps(prof, default=str, allow_nan=False))
        if len(json.dumps(prof)) > _QUALITY_RESPONSE_CAP:
            for c in prof["columns"]:
                c["histogram"], c["top_values"] = [], []
            prof["response_truncated"] = True
            while prof["columns"] and len(json.dumps(prof)) > _QUALITY_RESPONSE_CAP:
                prof["columns"].pop()
        self._ui_quality_audit(table, rows_scanned=prof.get("rows_scanned"),
                               sampled=bool(prof.get("sampled")),
                               columns=len(prof["columns"]))
        return self._write_json(200, prof)

    def _ui_quality_freshness(self):
        """UI2-3c: ``GET /ui-api/quality/freshness?table=&max_age_s=`` (see ui_quality)."""
        import ui_profile
        import ui_quality
        table = self._query.get("table")
        schema = self._ui_quality_table(table)
        raw = self._query.get("max_age_s")
        max_age = ui_quality.DEFAULT_MAX_AGE_S
        if raw not in (None, ""):
            try:
                max_age = int(raw)
            except (TypeError, ValueError):
                raise ClientError("'max_age_s' must be an integer") from None
            if not 1 <= max_age <= ui_quality.MAX_MAX_AGE_S:
                raise ClientError(f"'max_age_s' must be between 1 and {ui_quality.MAX_MAX_AGE_S}")
        try:
            ttl_map = self.db.get_row_ttl()
        except Exception:  # noqa: BLE001
            ttl_map = {}
        viewer = getattr(getattr(self, "_principal", None), "user", None) or "system"
        cols = list(schema)
        try:
            out = ui_quality.freshness(
                table, schema, self._ui_sql,
                masked=lambda c: c in ui_profile._policy_masked(self.db, table, cols),
                ttl_map=ttl_map, viewer=viewer, max_age_s=max_age,
                classify=lambda c: ui_profile._classification(self.db, table, c))
        except (PermissionError, KeyError):
            raise ClientError("unknown table", 404) from None
        return self._write_json(200, json.loads(json.dumps(out, default=str)))

    def _ui_quality_rule_run(self):
        """UI2-3e-ADHOC: ``POST /ui-api/quality/rules/run`` body ``{rule}``.

        Runs an unsaved rule as the bound viewer (``run_rule`` with its
        viewer-scoped default SQL; ``sql_fn`` is never passed). Hidden or
        unknown table -> the same 404 as the other quality routes; hidden or
        unknown column -> 400 ``unknown column`` (same as the profile route);
        masked/classified column -> ``not_evaluable``. Nothing persisted.
        16 KiB body cap, per-viewer rate limit (429), audited without values.
        """
        import ui_quality
        body = self._read_json()
        for k in body:
            if k != "rule":
                raise ClientError("unknown field")
        rule = body.get("rule")
        if not isinstance(rule, dict):
            raise ClientError("rule must be an object")
        viewer = getattr(getattr(self, "_principal", None), "user", None) or "system"
        now = time.time()
        if not _rate_hit(_dq_adhoc_hits, _dq_adhoc_lock, viewer, _DQ_ADHOC_RATE,
                         _DQ_ADHOC_WINDOW_S, now):
            raise ClientError("too many ad hoc rule runs; retry later", 429)
        table = rule.get("table")
        schema = self._ui_quality_table(table)  # hidden == unknown == 404
        try:
            norm = ui_quality.validate_rule(rule, {table: schema})
        except ui_quality.RuleError as exc:
            msg = str(exc)
            if msg == "unknown table":
                raise ClientError("unknown table", 404) from None
            if msg == "unknown column":
                # same status as the profile route: visible table, unknown or
                # hidden column -> 400 "unknown column" (hidden == missing)
                raise ClientError("unknown column") from None
            raise ClientError(msg) from None
        try:
            res = ui_quality.run_rule(norm, self.db, rule_id="adhoc", runner=viewer, now=now)
        except (PermissionError, KeyError):
            raise ClientError("unknown table", 404) from None
        if res.get("status") == "not_visible":
            # engine says hidden at run time: same answer as a missing table
            raise ClientError("unknown table", 404)
        res = {k: res.get(k) for k in ui_quality.RESULT_KEYS}
        res["rows"] = []
        self._ui_quality_audit_op("quality_rule_run", norm["table"], rule_type=norm["type"],
                                  status=res["status"])
        return self._write_json(200, json.loads(json.dumps(res, default=str)))

    def _ui_quality_baseline(self):
        """UI2-3h-ROUTE: ``POST /ui-api/quality/baseline`` body ``{table}``.

        Stores the bound viewer's current profile of ``table`` as a drift
        baseline (``ui_quality.set_drift_baseline``: private ``dq_result``
        asset, replaced if the viewer already has one). Hidden or missing
        table -> the same 404 ``unknown table`` as the other quality routes.
        Returns ``{id, version, baseline_id, table, truncated, columns}``
        where columns carry only the drift metrics (no row values; non-finite
        numbers become null). 1 KiB body cap, per-viewer rate limit (429),
        audited without values; error texts are fixed, never the input.
        """
        import ui_quality
        body = self._read_json()
        if not isinstance(body, dict):
            raise ClientError("body must be an object")
        for k in body:
            if k != "table":
                raise ClientError("unknown field")
        if not all(callable(getattr(self.db, n, None))
                   for n in ("asset_put", "asset_list")):
            raise ClientError("unknown endpoint", 404)
        viewer = self._dq_viewer()
        if not _rate_hit(_dq_baseline_hits, _dq_baseline_lock, viewer, _DQ_BASELINE_RATE,
                         _DQ_BASELINE_WINDOW_S, time.time()):
            raise ClientError("too many baseline requests; retry later", 429)
        table = body.get("table")
        self._ui_quality_table(table)  # hidden == missing == 404; bad ident too
        try:
            asset = ui_quality.set_drift_baseline(self.db, table)
        except (PermissionError, KeyError):
            raise ClientError("unknown table", 404) from None
        except ValueError as exc:
            if "asset cap reached" in str(exc):
                raise ClientError("asset cap reached") from None
            raise ClientError("baseline could not be saved") from None
        try:
            prof = asset["body"]["results"][0]["profile"]
        except (KeyError, IndexError, TypeError):
            prof = {}

        def _fin(v):
            if isinstance(v, float) and not math.isfinite(v):
                return None
            return v
        cols = [{k: _fin(c.get(k)) for k in ui_quality._BASELINE_COL_KEYS}
                for c in prof.get("columns", []) if isinstance(c, dict)]
        out = {"id": asset.get("id"), "baseline_id": asset.get("id"),
               "version": asset.get("version"), "table": table,
               "truncated": bool(prof.get("truncated")), "columns": cols}
        self._ui_quality_audit_op("quality_baseline_set", table, columns=len(cols))
        return self._write_json(200, json.loads(json.dumps(out, default=str)))

    # ── UI2-3e: saved data-quality rules (assets kind dq_rule) ──────────

    def _dq_viewer(self) -> str:
        return getattr(getattr(self, "_principal", None), "user", None) or "system"

    def _dq_not_found(self):
        # One fixed body for missing, invisible, non-dq and hidden-target rules.
        raise ClientError("rule not found", 404)

    def _dq_validate(self, rule) -> dict:
        """validate_rule against the viewer-visible schema (hidden == missing).
        Unknown/hidden table -> 404 ``unknown table``; unknown/hidden column ->
        400 ``unknown column`` (same as the ad hoc route); messages are fixed
        RuleError texts, never the input."""
        import ui_quality
        if not isinstance(rule, dict):
            raise ClientError("rule must be an object")
        table = rule.get("table")
        schema = self._ui_quality_table(table)
        try:
            return ui_quality.validate_rule(rule, {table: schema})
        except ui_quality.RuleError as exc:
            msg = str(exc)
            if msg == "unknown table":
                raise ClientError("unknown table", 404) from None
            raise ClientError(msg) from None

    def _dq_stored_rule(self, asset) -> "Optional[dict]":
        """Normalised stored rule if its table/column are visible to the
        viewer now, else None (the rule is then treated as missing)."""
        import ui_quality
        body = asset.get("body") if isinstance(asset, dict) else None
        rule = body.get("rule") if isinstance(body, dict) else None
        if asset.get("kind") != "dq_rule" or not isinstance(rule, dict):
            return None
        try:
            return self._dq_validate(rule)
        except ClientError:
            return None
        except Exception:  # noqa: BLE001 - fail closed
            return None

    def _dq_can_edit(self, asset) -> bool:
        return self._ui_is_admin() or asset.get("owner") == self._dq_viewer()

    def _dq_out(self, asset, norm) -> dict:
        body = asset.get("body") or {}
        sched = body.get("schedule_s")
        if sched not in _DQ_SCHEDULES or isinstance(sched, bool):
            sched = 0
        return {"id": asset["id"], "kind": "dq_rule", "name": asset.get("name"),
                "owner": asset.get("owner"), "visibility": asset.get("visibility"),
                "version": asset.get("version"), "created": asset.get("created"),
                "updated": asset.get("updated"), "can_edit": self._dq_can_edit(asset),
                "body": {"rule": norm, "schedule_s": sched},
                "last_run": body.get("last_run")}  # D4: read-only, server-owned

    def _dq_load(self, aid):
        """Visible dq_rule asset + normalised rule, or the fixed 404."""
        if not _ASSET_ID_RE.match(aid):
            self._dq_not_found()
        try:
            cur = self.db.asset_get(aid)
        except KeyError:
            self._dq_not_found()
        norm = self._dq_stored_rule(cur)
        if norm is None:
            self._dq_not_found()
        return cur, norm

    def _dq_parse(self, data, keys) -> tuple:
        if not isinstance(data, dict):
            raise ClientError("body must be an object")
        for k in data:
            if k not in keys:
                raise ClientError("unknown field")
        sched = data.get("schedule_s", 0)
        if isinstance(sched, bool) or sched not in _DQ_SCHEDULES:
            raise ClientError("schedule_s must be one of " +
                              ", ".join(str(x) for x in _DQ_SCHEDULES))
        norm = self._dq_validate(data.get("rule"))
        name = norm.get("name") or (f"{norm['type']} {norm['table']}"
                                    + (f".{norm['column']}" if norm.get("column") else ""))
        return norm, int(sched), name[:200]

    def _dq_save(self, *args, **kw):
        """asset_put with engine ValueErrors reduced to fixed messages."""
        try:
            return self.db.asset_put(*args, **kw)
        except ValueError as exc:
            if "asset cap reached" in str(exc):
                raise ClientError("asset cap reached") from None
            if "exceeds" in str(exc):
                raise ClientError("rule too large", 413) from None
            raise ClientError("rule could not be saved") from None

    def _ui_dq_rules_dispatch(self):
        """UI2-3e saved rules, stored as saved assets of kind ``dq_rule``
        (body ``{rule, schedule_s}``; edit rights, visibility and versions are
        the asset rules: owner or admin edits, 409 on a stale version).

        GET    /ui-api/quality/rules[?table=t] -> {rules:[{id, kind, name, owner,
               visibility, version, created, updated, can_edit, body:{rule,
               schedule_s}}]}: only rules whose table AND column the viewer can
               see now (hidden == missing); allowed_values rules on a column
               masked/classified for the viewer are listed to owner/admin only.
        POST   /ui-api/quality/rules {rule, schedule_s?} -> 201 rule asset
               (visibility ``authenticated``; rule validated against the
               viewer-visible schema).
        PUT    /ui-api/quality/rules/<id> {version, rule, schedule_s?} -> rule
        DELETE /ui-api/quality/rules/<id>?version=N -> {deleted:true}
        POST   /ui-api/quality/rules/<id>/run (empty or {}) -> dq_result
               {rule_id, status, observed, threshold, at, runner, table, rows:[]}
               run as the viewer (``run_rule`` default SQL, never ``sql_fn``);
               appended to the viewer's private ``dq_result`` asset for the
               rule, pruned to the newest 50. Per-viewer rate limit (429).

        Missing, invisible, non-dq ids and rules whose target is now hidden all
        give the same 404 ``rule not found``; 403 only for a visible rule the
        caller may not edit (checked before the body is validated); 16 KiB
        body cap; error messages are fixed texts, never input.
        """
        from engine.database_engine import AssetVersionConflict
        rest = self._route[len(_DQ_RULES_PREFIX):]
        m = self.command
        try:
            if rest == "":
                if m == "GET":
                    return self._ui_dq_list()
                if m == "POST":
                    return self._ui_dq_create()
                return self._error(405, "method not allowed")
            rest = rest[1:]
            run = rest.endswith("/run")
            aid = rest[:-4] if run else rest
            if run:
                if m != "POST":
                    return self._error(405, "method not allowed")
                return self._ui_dq_run(aid)
            if m == "PUT":
                return self._ui_dq_put(aid)
            if m == "DELETE":
                return self._ui_dq_delete(aid)
            return self._error(405, "method not allowed")
        except AssetVersionConflict as exc:
            return self._write_json(409, {"error": "version_conflict",
                                          "current_version": exc.current_version})
        except KeyError:
            return self._error(404, "rule not found")

    def _ui_dq_list(self):
        import ui_quality
        table = self._query.get("table")
        if table is not None:
            self._ui_quality_table(table)  # hidden == unknown == 404
        viewer, admin = self._dq_viewer(), self._ui_is_admin()
        out = []
        for a in self.db.asset_list("dq_rule", True):
            norm = self._dq_stored_rule(a)
            if norm is None or (table is not None and norm["table"] != table):
                continue
            if norm["type"] == "allowed_values" and not admin and a.get("owner") != viewer:
                try:
                    st = ui_quality._column_state(self.db, norm["table"], norm.get("column"))
                except Exception:  # noqa: BLE001
                    st = "not_visible"
                if st is not None:
                    continue
            out.append(self._dq_out(a, norm))
        return self._write_json(200, {"rules": out})

    def _ui_dq_create(self):
        norm, sched, name = self._dq_parse(self._read_json(), ("rule", "schedule_s"))
        a = self._dq_save("dq_rule", name, {"rule": norm, "schedule_s": sched},
                          visibility="authenticated")
        self._ui_quality_audit_op("quality_rule_create", norm["table"], rule_type=norm["type"])
        return self._write_json(201, self._dq_out(a, norm))

    def _ui_dq_put(self, aid):
        data = self._read_json()
        if not isinstance(data, dict):
            raise ClientError("body must be an object")
        cur, _ = self._dq_load(aid)
        if not self._dq_can_edit(cur):
            raise ClientError("only the owner or an admin may edit a rule", 403)
        if "version" not in data:
            raise ClientError("'version' is required")
        version = self._asset_version(data["version"])
        norm, sched, name = self._dq_parse(data, ("version", "rule", "schedule_s"))
        vis = cur.get("visibility") or "authenticated"
        new_body = {"rule": norm, "schedule_s": sched}
        old_body = cur.get("body") or {}
        for k in _SCHED_RUN_KEYS:  # D1: server-owned, carried from the stored body
            if k in old_body:
                new_body[k] = old_body[k]
        a = self._dq_save("dq_rule", name, new_body,
                          visibility=vis, roles=(cur.get("roles") or None) if vis == "roles"
                          else None, asset_id=aid, expected_version=version)
        self._ui_quality_audit_op("quality_rule_update", norm["table"], rule_type=norm["type"])
        return self._write_json(200, self._dq_out(a, norm))

    def _ui_dq_delete(self, aid):
        cur, norm = self._dq_load(aid)
        if not self._dq_can_edit(cur):
            raise ClientError("only the owner or an admin may delete a rule", 403)
        raw = self._query.get("version")
        if raw is None:
            raise ClientError("'version' is required")
        if not re.fullmatch(r"[0-9]{1,12}", raw):
            raise ClientError("'version' must be an integer >= 1")
        self.db.asset_delete(aid, self._asset_version(int(raw)))
        for h in self._dq_history(aid):  # the caller's own run history
            try:
                self.db.asset_delete(h["id"], h["version"])
            except Exception as exc:  # noqa: BLE001 - history is best effort
                logger.warning("dq_result cleanup failed: %s", type(exc).__name__)
        self._ui_quality_audit_op("quality_rule_delete", norm["table"], rule_type=norm["type"])
        return self._write_json(200, {"deleted": True})

    def _dq_history(self, aid) -> list:
        viewer = self._dq_viewer()
        return [a for a in self.db.asset_list("dq_result", True)
                if a.get("owner") == viewer and isinstance(a.get("body"), dict)
                and a["body"].get("rule_id") == aid]

    def _ui_dq_run(self, aid):
        import ui_quality
        from engine import sql_txn
        viewer = self._dq_viewer()
        now = time.time()
        if not _rate_hit(_dq_run_hits, _dq_run_lock, viewer, _DQ_RUN_RATE,
                         _DQ_RUN_WINDOW_S, now):
            raise ClientError("too many rule runs; retry later", 429)
        if self._body.strip():
            data = self._read_json()
            if not isinstance(data, dict) or data:
                raise ClientError("run takes no parameters")
        _, norm = self._dq_load(aid)
        # Fresh SQL state: never join an open BEGIN of this thread/session.
        with sql_txn.bind(self.db, sql_txn.new_state()):
            res = ui_quality.run_rule(norm, self.db, rule_id=aid, runner=viewer, now=now)
        if res.get("status") == "not_visible":
            self._dq_not_found()
        res = {k: res.get(k) for k in ui_quality.RESULT_KEYS}
        res["rows"] = []
        res = json.loads(json.dumps(res, default=str))
        try:
            hist = self._dq_history(aid)
            if hist:
                h = hist[0]
                results = ui_quality.prune_results(list(h["body"].get("results") or []) + [res])
                self.db.asset_put("dq_result", h["name"], {"rule_id": aid, "results": results},
                                  asset_id=h["id"], expected_version=h["version"])
            else:
                self.db.asset_put("dq_result", f"results {aid}",
                                  {"rule_id": aid, "results": [res]})
        except Exception as exc:  # noqa: BLE001 - the run result still returns
            logger.warning("dq_result save failed: %s", type(exc).__name__)
        self._ui_quality_audit_op("quality_rule_run", norm["table"], rule_type=norm["type"],
                                  status=res["status"])
        return self._write_json(200, res)

    def _dq_producer_is_admin(self, user: str, cache: dict) -> bool:
        """Whether ``user`` is an active admin/superuser in the user store
        (looked up under ``bind_principal(None)``); any error -> False."""
        if user in cache:
            return cache[user]
        ok = False
        try:
            from services.data_plane.optional.security.context import bind_principal
            with bind_principal(None):
                u = self.db.user_get(user)
            ok = bool(isinstance(u, dict) and u.get("is_active")
                      and (u.get("is_superuser") or "admin" in (u.get("roles") or ())))
        except Exception:  # noqa: BLE001 - fail closed
            ok = False
        cache[user] = ok
        return ok

    def _dq_result_comparable(self, norm: dict) -> bool:
        """UI2-3f-A-F1: a foreign result is comparable for the bound viewer
        only if the rule column is evaluable (not hidden/masked/classified)
        and the table has no enabled RLS policy; any error -> False."""
        import ui_quality
        try:
            table = norm["table"]
            if ui_quality._column_state(self.db, table, norm.get("column")) is not None:
                return False
            from services.data_plane.optional.security.context import bind_principal
            with bind_principal(None):  # admin-only listing; never returned
                pols = self.db.security_list_rls_policies(table)
            for pol in pols or ():
                if not isinstance(pol, dict) or pol.get("enabled", True):
                    return False
            return True
        except Exception:  # noqa: BLE001 - fail closed
            return False

    def _ui_quality_scorecard(self):
        """UI2-3f-A: ``GET /ui-api/quality/scorecard?table=`` -> score, trend
        and open incidents (``ui_quality.scorecard``) for one table.

        Viewer-bound, hidden == missing: the table must be visible (else the
        shared 404 ``unknown table``); only rules listed for the viewer by
        ``GET /ui-api/quality/rules`` count; results come from ``dq_result``
        assets the viewer owns (admins: every visible ``dq_result``). A
        non-admin also counts a foreign ``dq_result`` (UI2-3f-A-F1) only when
        ``asset_list`` returned it (visible to the viewer), its producer (the
        asset ``owner``, never a body ``runner``) is the rule's owner (manual
        or scheduler runs) or an active admin in the user store, and
        ``_dq_result_comparable`` holds for the viewer (rule column not
        hidden/masked and no enabled RLS policy on the table; errors fail
        closed), so a foreign figure never reflects rows the viewer cannot
        see. Per-viewer rate limit (429, failed lookups count);
        audited as ``quality_scorecard`` (table, status; no figures).
        Read-only: no rule runs, nothing persisted, no scheduling/alerting.
        """
        import ui_quality
        viewer, admin = self._dq_viewer(), self._ui_is_admin()
        if not _rate_hit(_dq_score_hits, _dq_score_lock, viewer, _DQ_SCORE_RATE,
                         _DQ_SCORE_WINDOW_S, time.time()):
            raise ClientError("too many scorecard requests; retry later", 429)
        for k in self._query:
            if k != "table":
                raise ClientError("unknown parameter")
        table = self._query.get("table")
        self._ui_quality_table(table)  # hidden == unknown == 404
        rules = []
        rule_owner, rule_norm = {}, {}
        for a in self.db.asset_list("dq_rule", True):
            norm = self._dq_stored_rule(a)
            if norm is None or norm["table"] != table:
                continue
            if norm["type"] == "allowed_values" and not admin and a.get("owner") != viewer:
                try:
                    st = ui_quality._column_state(self.db, norm["table"], norm.get("column"))
                except Exception:  # noqa: BLE001 - fail closed
                    st = "not_visible"
                if st is not None:
                    continue
            rules.append({"id": a["id"], "name": a.get("name"), "rule": norm})
            rule_owner[a["id"]] = a.get("owner")
            rule_norm[a["id"]] = norm
        ids = {r["id"] for r in rules}
        results = []
        comparable, admin_cache = {}, {}
        if ids:
            for a in self.db.asset_list("dq_result", True):
                body = a.get("body")
                if not isinstance(body, dict) or body.get("rule_id") not in ids:
                    continue
                rid = body["rule_id"]
                if not admin and a.get("owner") != viewer:
                    # UI2-3f-A-F1: foreign result, visible (asset_list filtered)
                    producer = a.get("owner")
                    if not isinstance(producer, str) or not (
                            producer == rule_owner.get(rid)
                            or self._dq_producer_is_admin(producer, admin_cache)):
                        continue
                    if rid not in comparable:
                        comparable[rid] = self._dq_result_comparable(rule_norm[rid])
                    if not comparable[rid]:
                        continue
                for r in body.get("results") or ():
                    if isinstance(r, dict) and r.get("rule_id") == rid:
                        results.append(r)
        out = ui_quality.scorecard(table, rules, results)
        self._ui_quality_audit_op("quality_scorecard", table, status=out["status"])
        return self._write_json(200, json.loads(json.dumps(out, default=str)))

    def _ui_observe_slo(self):
        """UI2-4f: ``POST /ui-api/observe/slo`` body exactly ``{slo}``: ad hoc,
        unsaved SLO evaluation over the observe sampler buffer
        (``ui_slo.validate_slo`` then ``ui_slo.error_budget``). Any
        authenticated principal; admins get precise figures, others
        ``ui_slo.coarsen_budget`` (SEC-OBS-SCOPE). 8 KiB body cap; nothing
        persisted; audited with the sli/window/status only (no figures).

        Oracle hardening for non-admins (caller-chosen thresholds would
        otherwise binary-search exact p99 / error rate): the budget is
        computed over ``ui_observe.pessimistic_sample`` samples (bucket
        upper edges, open top buckets above every threshold), ``objective``
        must be one of ``_SLO_NONADMIN_OBJECTIVES`` and ``latency_ms`` one of
        the non-admin latency bucket boundaries (else 400), a per-viewer rate
        limit applies (429; failed validation counts), and the call never
        wakes the sampler."""
        import ui_observe
        import ui_slo
        admin = self._ui_is_admin()
        if not admin:
            viewer = getattr(getattr(self, "_principal", None), "user", None) or "system"
            if not _rate_hit(_slo_hits, _slo_lock, viewer, _SLO_RATE, _SLO_WINDOW_S,
                             time.time()):
                raise ClientError("too many SLO evaluations; retry later", 429)
        body = self._read_json()
        if not isinstance(body, dict):
            raise ClientError("body must be an object")
        for k in body:
            if k != "slo":
                raise ClientError("unknown field")
        try:
            slo = ui_slo.validate_slo(body.get("slo"))
        except ValueError as exc:
            raise ClientError(str(exc)) from None
        if not admin:
            lat_edges = tuple(e for e, _, _ in ui_observe.LAT_BUCKETS if math.isfinite(e))
            allowed = (_SLO_NONADMIN_LAT_OBJECTIVES if slo["sli"] == "latency"
                       else _SLO_NONADMIN_OBJECTIVES)
            if slo["objective"] not in allowed:
                raise ClientError("objective must be one of " + ", ".join(
                    str(o) for o in allowed))
            if slo["sli"] == "latency" and slo["latency_ms"] not in lat_edges:
                raise ClientError("latency_ms must be one of " + ", ".join(
                    str(int(e)) for e in lat_edges))
        sampler = GatewayHandler._sampler
        if sampler is not None:
            if admin:
                sampler.touch()
            samples, now = sampler.snapshot()
        else:
            samples, now = [], time.time()
        if not admin:
            # bucket upper edges only (pessimistic; never exact counts)
            samples = [ui_observe.pessimistic_sample(r) for r in samples]
        # non-admin: floored exactly inside ui_slo (never rounded up)
        res = ui_slo.error_budget(samples, slo, now, coarse=not admin)
        res["slo"] = slo
        self._ui_alerts_audit_data("observe_slo_eval", sli=slo["sli"],
                                   window=slo["window"], status=res["status"])
        return self._write_json(200, json.loads(json.dumps(res, allow_nan=False)))

    def _ui_alerts_audit_data(self, op: str, **fields) -> None:
        """Audit a read-only observe evaluation (who, op, labels; no values)."""
        p = getattr(self, "_principal", None)
        who = getattr(p, "user", None) or "system"
        try:
            aud = self.db.security_audit_log()
        except Exception:  # noqa: BLE001
            aud = None
        if aud is None:
            logger.info("ui %s by %s %s", op, who, fields)
            return
        try:
            from services.data_plane.optional.security.audit_log import AuditAction
            aud.log_data_access(AuditAction.SELECT, who, "", affected_rows=0,
                                op=op, source="ui-api", **fields)
        except Exception as exc:  # noqa: BLE001
            logger.warning("ui observe audit failed: %s", exc)

    def _ui_quality_audit_op(self, op: str, table: str, **fields) -> None:
        """Audit a quality op (user, table, type, status; never values)."""
        p = getattr(self, "_principal", None)
        who = getattr(p, "user", None) or "system"
        try:
            aud = self.db.security_audit_log()
        except Exception:  # noqa: BLE001
            aud = None
        if aud is None:
            logger.info("ui %s %s by %s %s", op, table, who, fields)
            return
        try:
            from services.data_plane.optional.security.audit_log import AuditAction
            aud.log_data_access(AuditAction.SELECT, who, table, affected_rows=0,
                                op=op, source="ui-api", **fields)
        except Exception as exc:  # noqa: BLE001
            logger.warning("ui quality audit failed: %s", exc)

    # ── UI2-4d / UI2-4e: alerts (admin only, audited writes) ────────────

    def _ui_alerts_audit(self, op: str, target: str, **fields) -> None:
        aud = None
        try:
            aud = self.db.security_audit_log()
        except Exception:  # noqa: BLE001
            aud = None
        p = getattr(self, "_principal", None)
        who = getattr(p, "user", None) or "system"
        if aud is None:
            logger.info("ui alerts %s %s by %s", op, target, who)
            return
        try:
            from services.data_plane.optional.security.audit_log import AuditAction
            aud.log_admin_action(AuditAction.CONFIG_CHANGED, who, target,
                                 op=op, source="ui-api", **fields)
        except Exception as exc:  # noqa: BLE001 - audit must not undo the change
            logger.warning("ui alerts audit failed: %s", exc)

    def _ui_alerts_get(self, which: str):
        if not self._ui_is_admin():
            return self._error(403, "admin privileges required", "permission_denied")
        import ui_observe
        sampler = GatewayHandler._sampler
        if sampler is not None:
            sampler.touch()
        if which == "alerts":
            return self._write_json(200, ui_observe.alerts(self.db))
        try:
            names = ui_observe.metric_names(self.db)
        except (RuntimeError, NotImplementedError):
            return self._write_json(200, {"available": False,
                                          "reason": "feature_disabled", "metrics": []})
        return self._write_json(200, {"available": True, "metrics": names})

    def _ui_alerts_empty_body(self) -> None:
        if self._read_json():
            raise ClientError("body must be empty or {}")

    def _ui_alerts_post(self):
        """POST /ui-api/observe/alerts/rules and /alerts/<id>/(ack|resolve)."""
        if not self._ui_is_admin():
            return self._error(403, "admin privileges required", "permission_denied")
        import ui_observe
        route = self._route
        if route == "/ui-api/observe/alerts/rules":
            data = self._read_json()
            body = dict(data) if data else {}
            known = ui_observe.metric_names(self.db)  # RuntimeError -> 400 feature_disabled
            rule = ui_observe.validate_rule(body, known)  # ValueError -> 400
            replaced = any(r.get("name") == rule["name"]
                           for r in self.db.alert_list_rules() if isinstance(r, dict))
            self.db.alert_add_rule(rule["name"], rule["metric"], rule["op"],
                                   rule["threshold"], rule["severity"])
            self._ui_alerts_audit("alert_rule_replace" if replaced else "alert_rule_add",
                                  f"alert_rule:{rule['name']}", metric=rule["metric"],
                                  condition=rule["op"], threshold=rule["threshold"],
                                  severity=rule["severity"])
            return self._write_json(200, {"rule": rule, "replaced": replaced})
        rest = route[len("/ui-api/observe/alerts/"):]
        parts = rest.split("/")
        if len(parts) != 2 or parts[1] not in ("ack", "resolve"):
            return self._error(404, "unknown endpoint")
        alert_id, action = parts
        if not ui_observe.valid_alert_id(alert_id):
            return self._error(404, "alert not found")
        self._ui_alerts_empty_body()
        fn = self.db.alert_acknowledge if action == "ack" else self.db.alert_resolve
        if not fn(alert_id):
            return self._error(404, "alert not found")
        self._ui_alerts_audit("alert_" + action, f"alert:{alert_id}")
        return self._write_json(200, {"id": alert_id, action: True})

    def _ui_alerts_delete(self):
        """DELETE /ui-api/observe/alerts/rules/<name>."""
        if not self._ui_is_admin():
            return self._error(403, "admin privileges required", "permission_denied")
        import ui_observe
        name = self._route[len("/ui-api/observe/alerts/rules/"):]
        if not ui_observe.valid_rule_name(name):
            raise ClientError("name must match [A-Za-z0-9_.-]{1,64}")
        if not self.db.alert_remove_rule(name):
            return self._error(404, "rule not found")
        self._ui_alerts_audit("alert_rule_remove", f"alert_rule:{name}")
        return self._write_json(200, {"name": name, "removed": True})

    def _ui_fts_search(self):
        data = self._read_json()
        query = data.get("query")
        if not isinstance(query, str) or not query.strip() or len(query) > 1000:
            raise ClientError("query must be a non-empty string (<= 1000 chars)")
        limit = self._ui_int(data, "limit", 10, 1, 1000)
        index = data.get("index")
        if index is not None and not isinstance(index, str):
            raise ClientError("index must be a string")
        hits = self.db.fts_search(query, limit=limit if index is None else limit * 4 + 16)
        out = []
        for h in hits:
            if index is not None and h.get("table") != index:
                continue
            item = {"doc_id": h.get("doc_id"), "score": h.get("score")}
            if h.get("table") is not None:
                item["table"] = h["table"]
                item["key"] = h.get("key")
            out.append(item)
        return self._write_json(200, {"hits": out[:limit]})

    # ── UI2-7b: RAG playground (/ui-api/ai/indexes, /ui-api/ai/retrieve) ──
    #
    # An "index" is a source table registered for FTS and/or vector feeds.
    # Security (FAILED_ATTEMPTS UI2-5b rule): every number and string a
    # non-admin sees is derived only from what the viewer may see; no cache.
    # Candidates are fetched trusted (so filtered_count does not depend on the
    # engine's own filter, SEC-RETR-VIS), then every hit is re-read as the
    # viewer and its text is built only from that row's visible, unmasked
    # columns. This post-filter stays after the engine fix (defense in depth).

    class _AiDeadline(Exception):
        pass

    def _ai_services(self):
        reg = self.db._registry
        return (getattr(reg, "fts", None) is not None,
                getattr(reg, "vector_index", None) is not None)

    def _ai_masked(self, table, col, p) -> bool:
        try:
            return bool(self.db._sec_masks_for(table, col, p))
        except Exception:  # noqa: BLE001 - fail closed
            return True

    def _ai_index_info(self, name, fts_on, vec_on):
        """Facts for index ``name`` or None if unknown OR unreadable (hidden == missing)."""
        if not isinstance(name, str) or not name or name.startswith("__") \
                or len(name) > ui_ai.MAX_ID_CHARS:
            return None
        reg = dict((getattr(self.db, "_feed_tables", None) or {}).get(name) or {})
        has_fts = fts_on and "fts" in reg
        has_vec = vec_on and "vector" in reg
        if not (has_fts or has_vec):
            return None
        try:
            if self.db.security_can_read(name, getattr(self, "_principal", None)) is not True:
                return None
        except Exception:  # noqa: BLE001
            return None
        dim, metrics = None, []
        if has_vec:
            try:
                st = self.db.vector_stats()
                dim = st.get("dimension")
                if st.get("metric"):
                    metrics = [str(st["metric"])]
            except Exception:  # noqa: BLE001
                dim = None
        return {"name": name, "fts": has_fts, "vector": has_vec, "dim": dim,
                "metrics": metrics, "embedder": False, "_reg": reg}

    def _ai_viewer_count(self, name):
        """Rows of ``name`` visible to the bound viewer (RLS-aware), or None."""
        try:
            return len(self.db.select(name))
        except Exception:  # noqa: BLE001
            return None

    def _ui_ai_indexes(self):
        """UI2-7b: GET /ui-api/ai/indexes (only tables the viewer can read)."""
        fts_on, vec_on = self._ai_services()
        if not (fts_on or vec_on):
            return self._write_json(200, {"available": False,
                                          "reason": "full-text and vector search not enabled",
                                          "indexes": []})
        out = []
        for name in sorted((getattr(self.db, "_feed_tables", None) or {}).keys()):
            info = self._ai_index_info(name, fts_on, vec_on)
            if info is None:
                continue
            item = {"name": name, "fts": info["fts"], "vector": info["vector"],
                    "count": self._ai_viewer_count(name), "embedder": False}
            if info["vector"]:
                item["dim"] = info["dim"]
                item["metrics"] = info["metrics"]
            out.append(item)
        payload = {"available": True, "indexes": out}
        if not fts_on:
            payload["reason"] = "full-text search not enabled"
        elif not vec_on:
            payload["reason"] = "vector search not enabled"
        return self._write_json(200, payload)

    def _ai_page_hits(self, fetch, kind, info, k, admin, p, deadline):
        """Collect up to ``k`` viewer-visible hits; returns (hits, dropped, truncated).

        Admin: one trusted window of k*4+16 (unchanged). Non-admin: the window
        starts at k*4+16 and DOUBLES (re-querying the source, trusted) until k
        visible hits are found or the source is exhausted, so hidden matches
        cannot crowd visible ones out. Stops at _AI_MAX_CANDIDATES or the
        deadline with ``truncated`` True (no counts). Ranks are among visible
        hits in the source's order.

        Known residuals (tracked by SEC-RETR-VIS-2, visible-set scoring, which
        replaces this paging): rank ORDER still follows corpus-wide BM25
        statistics that include hidden rows; response timing grows with the
        number of hidden matches; and ``truncated`` at the cap reveals that
        many hidden candidates outrank the visible ones.
        """
        n = k * 4 + 16
        if admin:
            from services.data_plane.optional.security.context import bind_principal
            with bind_principal(None):
                cands = fetch(n)
            with bind_principal(p):
                out, dropped, _ = self._ai_visible_hits(cands, kind, info, k, admin, p,
                                                        deadline)
            return out, dropped, False
        from services.data_plane.optional.security.context import bind_principal
        out, dropped, seen = [], 0, set()
        n = min(n, _AI_MAX_CANDIDATES)
        if kind == "vector":
            # Brute-force vector search costs the same for any n (full scan +
            # sort), so run it ONCE at the cap and slice successive windows
            # from that list: a top-n prefix of the sorted top-cap list is the
            # same order and tie-breaks as a top-n search.
            full_fetch, memo = fetch, []

            def fetch(m, _f=full_fetch, _memo=memo):
                if not _memo:
                    _memo.append(list(_f(_AI_MAX_CANDIDATES)))
                return _memo[0][:m]
        while True:
            if time.monotonic() > deadline:
                return out, dropped, True
            with bind_principal(None):  # trusted candidates; filtered as viewer
                cands = fetch(n)
            new = []
            for h in cands:
                hid = str(h.get("doc_id") if kind == "fts" else h.get("vector_id"))
                if hid not in seen:
                    seen.add(hid)
                    new.append(h)
            with bind_principal(p):
                got, d, timed = self._ai_visible_hits(new, kind, info, k - len(out), admin,
                                                      p, deadline, soft=True)
            for h in got:
                h["rank"] = len(out) + 1
                out.append(h)
            dropped += d
            if timed:
                return out, dropped, True
            if len(out) >= k or len(cands) < n:
                return out, dropped, False  # enough, or source exhausted
            if n >= _AI_MAX_CANDIDATES:
                return out, dropped, True
            n = min(n * 2, _AI_MAX_CANDIDATES)

    def _ai_visible_hits(self, cands, kind, info, k, admin, p, deadline, soft=False):
        """Re-read each candidate as the viewer; return (visible hits, dropped).

        Only hits whose source is the index table count; others are not part
        of the index. Dropped hits contribute only to the count.
        """
        table = info["name"]
        spec = info["_reg"].get(kind) or {}
        kc = spec.get("key_column")
        try:
            cols = self.db.security_visible_columns_for(table, p)
        except Exception:  # noqa: BLE001
            cols = None
        cols = list(cols or [])
        masked = set() if admin else {c for c in cols if self._ai_masked(table, c, p)}
        vreg = info["_reg"].get("vector") or {}
        vcol = vreg.get("vector_column")
        freg = info["_reg"].get("fts") or {}
        base = list(freg.get("columns") or []) if freg else cols
        text_cols = [c for c in base if c in cols and c not in masked and c != vcol]
        drop_all = kc is None or not cols
        if not admin:
            if kind == "vector" and (vcol not in cols or vcol in masked):
                drop_all = True  # masked/hidden vector column: never scored for viewer
            if kind == "fts" and any(c not in cols or c in masked
                                     for c in spec.get("columns") or ()):
                drop_all = True  # matched on hidden text
        out, dropped = [], 0
        prefix = table + ":"
        try:
            fed_ids = set(self.db._feed_ids().get(table) or ())
        except Exception:  # noqa: BLE001 - fail closed
            fed_ids = set()
        # Pass 1: candidates that belong to this index, in source order.
        mine = []
        for h in cands:
            hid = str(h.get("doc_id") if kind == "fts" else h.get("vector_id"))
            if kind == "fts":
                if h.get("table") != table:
                    continue  # sourceless or another table's doc: not in this index
                key = h.get("key")
            else:
                # Source via the feed registration (ids the feed itself wrote),
                # not by trusting the id prefix: a standalone vector_add("t:9")
                # is not part of index t.
                if not hid.startswith(prefix) or hid not in fed_ids:
                    continue
                key = hid[len(prefix):]
            mine.append((h, hid, key))
        if time.monotonic() > deadline:
            if soft:
                return out, dropped, True
            raise GatewayHandler._AiDeadline()
        # Pass 2: ONE viewer-scoped, INDEXED key lookup for the whole page
        # (SEC-RETR-VIS ``rows_by_keys``: full read path incl. RLS, ACL,
        # masking; O(page) via the feed-key index, not a table scan).
        # Overlap note: the engine's fts_search/vector_search also filter and
        # page for a bound principal, but _ai_page_hits fetches candidates
        # under bind_principal(None) (trusted, unfiltered), so the engine does
        # not page there; this post-filter is the single viewer filter and is
        # kept as defense in depth, as decided.
        visible = {}
        if not drop_all:
            want = {str(key) for _, _, key in mine if key is not None}
            if want:
                try:
                    rows = self.db.rows_by_keys(table, kc, want)
                except Exception:  # noqa: BLE001 - fail closed
                    rows = []
                for r in rows:
                    visible.setdefault(str(r.get(kc)), r)
        for h, hid, key in mine:
            if len(out) >= k:
                break
            row = None if (drop_all or key is None) else visible.get(str(key))
            if row is None:
                dropped += 1
                continue
            score = h.get("score")
            if not isinstance(score, (int, float)) or isinstance(score, bool) \
                    or score != score or score in (float("inf"), float("-inf")):
                score = None
            out.append({"id": hid, "score": score, "rank": len(out) + 1,
                        "table": table, "key": str(key),
                        "text": ui_ai.build_text(row, text_cols)})
        return out, dropped, False

    def _ai_audit(self, **fields) -> None:
        """Audit ``ai_retrieve``: counts and lengths only, never query text/vector."""
        p = getattr(self, "_principal", None)
        who = getattr(p, "user", None) or "system"
        try:
            aud = self.db.security_audit_log()
        except Exception:  # noqa: BLE001
            aud = None
        if aud is None:
            logger.info("ui ai_retrieve by %s %s", who, fields)
            return
        try:
            from services.data_plane.optional.security.audit_log import AuditAction
            aud.log_data_access(AuditAction.SELECT, who, fields.get("index") or "",
                                affected_rows=int(fields.get("hit_count") or 0),
                                op="ai_retrieve", source="ui-api", **fields)
        except Exception as exc:  # noqa: BLE001
            logger.warning("ui ai audit failed: %s", exc)

    def _ui_ai_retrieve(self):
        """UI2-7b: POST /ui-api/ai/retrieve (runs as the viewer; see class notes)."""
        deadline = time.monotonic() + _AI_DEADLINE_S
        body = dict(self._read_json())
        if set(body) - ui_ai.ALLOWED_KEYS:
            raise ClientError("unknown field")
        index = body.get("index")
        if not isinstance(index, str) or not index or len(index) > ui_ai.MAX_ID_CHARS:
            raise ClientError("index required")
        mode = body.get("mode", "hybrid")
        if mode not in ui_ai.MODES:
            raise ClientError("mode must be fts, vector or hybrid")
        fts_on, vec_on = self._ai_services()
        need_fts, need_vec = mode in ("fts", "hybrid"), mode in ("vector", "hybrid")
        if (need_fts and not fts_on) or (need_vec and not vec_on):
            what = "full-text search" if need_fts and not fts_on else "vector search"
            return self._write_json(200, {"available": False, "reason": f"{what} not enabled"})
        info = self._ai_index_info(index, fts_on, vec_on)
        if info is None:
            raise ClientError("unknown index", 404)
        req = ui_ai.validate_retrieve(body, {k2: v for k2, v in info.items() if k2 != "_reg"})
        p = getattr(self, "_principal", None)
        admin = self._ui_is_admin()
        from services.data_plane.optional.security.context import bind_principal
        metric = (info["metrics"] or [None])[0]
        k = req["k"]
        try:
            qvec = req["vector"]
            if need_vec and qvec is None and req["like_doc"] is not None:
                vreg = info["_reg"]["vector"]
                vcol, kc = vreg.get("vector_column"), vreg.get("key_column")
                rows = []
                with bind_principal(p):
                    cols = self.db.security_visible_columns_for(index, p) or []
                    if vcol in cols and (admin or not self._ai_masked(index, vcol, p)):
                        try:
                            rows = self.db.select(
                                index, {kc: self.db._feed_key_value(index, kc, req["like_doc"])})
                        except Exception:  # noqa: BLE001
                            rows = []
                v = rows[0].get(vcol) if rows else None
                if not isinstance(v, list) or len(v) != info["dim"]:
                    raise ClientError("unknown document", 404)
                qvec = [float(x) for x in v]
            if qvec is not None:
                ui_ai.check_vector_norm(qvec, metric)
            fts_hits = vec_hits = None
            filtered, truncated = 0, False
            if need_fts:
                fts_hits, d, t = self._ai_page_hits(
                    lambda n: self.db.fts_search(req["query"], limit=n),
                    "fts", info, k, admin, p, time.monotonic() + _AI_DEADLINE_S)
                filtered, truncated = filtered + d, truncated or t
            if need_vec:
                vec_hits, d, t = self._ai_page_hits(
                    lambda n: self.db.vector_search(qvec, k=n),
                    "vector", info, k, admin, p, time.monotonic() + _AI_DEADLINE_S)
                filtered, truncated = filtered + d, truncated or t
        except GatewayHandler._AiDeadline:
            return self._error(503, "retrieval deadline exceeded")
        fused = ui_ai.fuse(fts_hits, vec_hits, req["rrf_k"], req["weights"])[:k]
        payload = {"available": True, "mode": mode, "k": k, "fused": fused}
        if truncated:
            payload["truncated"] = True
        if admin:
            payload["filtered_count"] = filtered
        else:
            # Non-admins: BM25 scores depend on corpus statistics that include
            # hidden rows, and a drop count reveals hidden matches; so FTS is
            # rank-only (keys omitted) and filtered_count is omitted. Ranks
            # and RRF fused scores are computed from visible hits only.
            for hit in fts_hits or ():
                hit.pop("score", None)
            for row in fused:
                row.pop("fts_score", None)
        if fts_hits is not None:
            payload["fts"] = fts_hits
        if vec_hits is not None:
            payload["vector"] = vec_hits
        self._ai_audit(index=index, mode=mode, k=k, query_len=len(req["query"]),
                       hit_count=len(fused), filtered_count=filtered)
        return self._write_json(200, payload)

    # ── UI2-7g/7f: knowledge graph, semantic cache, vector map ─────────
    #
    # GET /ui-api/ai/graph/{stats,find,neighbourhood}, /ui-api/ai/cache/stats,
    # /ui-api/ai/vectormap. Every read runs as the viewer (the request is
    # already bound to the session principal). The graph is rebuilt per
    # request from the GraphStore tables (graph_entities / graph_relations)
    # as the viewer sees them: RLS-hidden rows, hidden or masked id/endpoint
    # columns drop the entity, and a relation survives only when its source
    # is a visible entity and (if resolved) so is its target. A hidden table
    # is answered exactly like a missing one ({available:false}). Responses
    # are emitted with ui_ai_graph.serialize under a 256 KB cap; inputs go
    # through the ui_ai_graph validators; errors carry fixed text only.

    def _aig_viewer(self) -> str:
        return getattr(getattr(self, "_principal", None), "user", None) or "system"

    def _aig_send(self, payload):
        import ui_ai_graph
        body = ui_ai_graph.serialize(payload)
        if len(body) > _AIG_BYTE_CAP:  # shapers keep under; never send more
            return self._error(500, "response too large")
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)
        return None

    def _aig_audit(self, op, table="", **fields) -> None:
        """Audit a UI2-7g/7f read: op + counts only, never names or query text."""
        who = self._aig_viewer()
        try:
            aud = self.db.security_audit_log()
        except Exception:  # noqa: BLE001
            aud = None
        if aud is None:
            logger.info("ui %s by %s %s", op, who, fields)
            return
        try:
            from services.data_plane.optional.security.audit_log import AuditAction
            aud.log_data_access(AuditAction.SELECT, who, table,
                                affected_rows=int(fields.get("count") or 0),
                                op=op, source="ui-api", **fields)
        except Exception as exc:  # noqa: BLE001
            logger.warning("ui ai audit failed: %s", exc)

    def _aig_args(self, allowed, op):
        q = dict(self._query)
        if any(k not in allowed for k in q):
            self._aig_reject(op, "unknown argument")
        return q

    def _aig_reject(self, op, msg, status=400):
        """Audit a refused request (status + arg count only), then raise."""
        self._aig_audit(op, status=status, args=len(dict(self._query)))
        raise ClientError(msg, status)

    def _aig_graph_readable(self) -> bool:
        """graph_entities exists AND the viewer may read it (hidden == missing)."""
        from services.data_plane.optional.ai.graph_store import ENTITIES
        try:
            if ENTITIES not in set(self.db.list_tables()):
                return False
            return self.db.security_can_read(
                ENTITIES, getattr(self, "_principal", None)) is True
        except Exception:  # noqa: BLE001 - fail closed
            return False

    def _aig_cache(self):
        c = GatewayHandler.semantic_cache
        if c is None:
            c = (getattr(self.db, "__dict__", None) or {}).get("_semantic_cache")
        return c if c is not None and callable(getattr(c, "stats", None)) else None

    def _aig_load_graph(self, deadline):
        """Viewer-visible KnowledgeGraph, or None when unavailable."""
        from services.data_plane.optional.ai.graph_store import ENTITIES, RELATIONS
        from services.data_plane.optional.ai.knowledge_graph import (
            Entity, KnowledgeGraph, Relation)
        import ui_ai_graph
        if not self._aig_graph_readable():
            return None
        try:
            erows = self.db.select(ENTITIES)
        except Exception:  # noqa: BLE001 - fail closed: same as missing
            return None
        g = KnowledgeGraph()
        for i, row in enumerate(erows):
            if i % 256 == 0 and time.monotonic() > deadline:
                raise GatewayHandler._AiDeadline()
            e = ui_ai_graph._clean_entity(row)
            if e is None:
                continue
            g.add_entity(Entity(
                id=e["id"], kind=e["kind"] or "", name=e["name"] or "",
                qualname=e["qualname"] or "", path=e["path"] or "",
                line=e["line"] or 0, end_line=e["end_line"] or 0,
                signature=e["signature"] or "", docstring=e["docstring"] or ""))
        rrows = []
        try:
            if self.db.security_can_read(RELATIONS,
                                         getattr(self, "_principal", None)) is True:
                rrows = self.db.select(RELATIONS)
        except Exception:  # noqa: BLE001 - hidden relations == none
            rrows = []
        for i, row in enumerate(rrows):
            if i % 256 == 0 and time.monotonic() > deadline:
                raise GatewayHandler._AiDeadline()
            r = ui_ai_graph._clean_relation(row)
            if r is None or g.entity(r["source"]) is None:
                continue
            if r["resolved"] and g.entity(r["target"]) is None:
                continue  # resolved edge into hidden/missing data: dropped
            g.add_relation(Relation(source=r["source"], target=r["target"],
                                    kind=r["kind"], line=r["line"] or 0,
                                    resolved=r["resolved"]))
        return g

    def _aig_rate(self, op):
        if not _rate_hit(_aig_hits, _aig_lock, self._aig_viewer(), _AIG_RATE,
                         _AIG_WINDOW_S, time.time()):
            self._aig_reject(op, "too many requests; retry later", 429)

    @staticmethod
    def _aig_count_map(m):
        out = {}
        for k in sorted(m)[:_AIG_MAX_KINDS]:
            out[str(k)[:64]] = int(m[k])
        return out

    def _ui_ai_graph(self, sub):
        """UI2-7g: GET /ui-api/ai/graph/{stats,find,neighbourhood} (as the viewer)."""
        import ui_ai_graph
        op = "ai_graph_" + sub
        self._aig_rate(op)
        deadline = time.monotonic() + _AIG_DEADLINE_S
        if sub == "stats":
            self._aig_args((), op)
        elif sub == "find":
            a = self._aig_args(("name",), op)
            name = a.get("name")
            if not isinstance(name, str) or not name or len(name) > _AIG_MAX_NAME:
                self._aig_reject(op, "invalid name")
        else:
            try:
                req = ui_ai_graph.validate_neighbourhood(self._aig_args(
                    ui_ai_graph.NEIGHBOURHOOD_FIELDS, op))
            except ValueError as exc:
                self._aig_reject(op, str(exc))
        if not _aig_rebuild_sem.acquire(blocking=False):
            self._aig_reject(op, "too many graph requests; retry later", 429)
        try:
            g = self._aig_load_graph(deadline)
        except GatewayHandler._AiDeadline:
            self._aig_audit(op, status="deadline")
            return self._error(503, "graph deadline exceeded")
        finally:
            _aig_rebuild_sem.release()
        if g is None:
            self._aig_audit(op, available=False)
            return self._aig_send({"available": False})
        if sub == "stats":
            s = g.stats()
            payload = {"available": True, "entities": s["entities"],
                       "relations": s["relations"],
                       "by_kind": self._aig_count_map(s["by_kind"]),
                       "by_relation": self._aig_count_map(s["by_relation"]),
                       "unresolved": s["unresolved"]}
            self._aig_audit(op, count=s["entities"])
            return self._aig_send(payload)
        if sub == "find":
            found = [ui_ai_graph._clean_entity(e) for e in g.find(name)]
            found = [e for e in found if e is not None]
            out, truncated = [], len(found) > ui_ai_graph.MAX_NODES
            used = len(ui_ai_graph.serialize({"available": True, "entities": [],
                                              "truncated": False}))
            for e in found[:ui_ai_graph.MAX_NODES]:
                n = len(ui_ai_graph.serialize(e)) + 1
                if used + n > _AIG_BYTE_CAP:
                    truncated = True
                    break
                used += n
                out.append(e)
            self._aig_audit(op, count=len(out), name_len=len(name))
            return self._aig_send({"available": True, "entities": out,
                                   "truncated": truncated})
        centre = g.entity(req["id"])
        if centre is None:  # missing and hidden: one fixed answer
            self._aig_audit(op, count=0, status="not_found")
            return self._error(404, "unknown entity")
        ents = g.neighbourhood(req["id"], depth=req["depth"])
        if time.monotonic() > deadline:
            self._aig_audit(op, status="deadline")
            return self._error(503, "graph deadline exceeded")
        ids = {req["id"]} | {e.id for e in ents}
        rels = [r for r in g.relations() if r.source in ids and r.target in ids]
        try:
            shaped = ui_ai_graph.shape_neighbourhood(
                centre, ents, rels, limit=req["limit"], relation=req["relation"],
                byte_cap=_AIG_BYTE_CAP - 64)
        except ValueError:
            self._aig_audit(op, status="too_large")
            return self._error(500, "entity could not be shaped")
        self._aig_audit(op, count=len(shaped["entities"]), depth=req["depth"],
                        edges=len(shaped["relations"]))
        return self._aig_send({"available": True, **shaped})

    def _ui_ai_cache_stats(self):
        """UI2-7g: GET /ui-api/ai/cache/stats -> counters only; coarse for non-admins."""
        import ui_ai_graph
        import ui_observe
        self._aig_rate("ai_cache_stats")
        self._aig_args((), "ai_cache_stats")
        cache = self._aig_cache()
        if cache is None:
            self._aig_audit("ai_cache_stats", available=False)
            return self._aig_send({"available": False})
        try:
            stats = ui_ai_graph.shape_cache_stats(cache.stats())
        except Exception:  # noqa: BLE001
            stats = {}
        if not self._ui_is_admin():
            coarse = {}
            for k, v in stats.items():
                if k == "threshold":
                    coarse[k] = v
                    continue
                edges = _AIG_RATE_BUCKETS if k == "hit_rate" else _AIG_COUNT_BUCKETS
                label, rep = ui_observe.bucket(v, edges)
                coarse[k] = rep
                coarse[k + "_bucket"] = label
            stats = dict(coarse, coarse=True)
        self._aig_audit("ai_cache_stats", count=0)
        return self._aig_send({"available": True, **stats})

    def _ui_ai_vectormap(self):
        """UI2-7f: GET /ui-api/ai/vectormap?index=&sample=&label_col=.

        Vectors come only from ``rows_by_keys`` as the viewer (RLS, ACL,
        masking, hidden columns). A hidden/masked vector column gives an empty
        map; labels only when ``label_col`` is visible and unmasked, otherwise
        withheld exactly as for a missing column. PCA via ``ui_ai.pca2`` under
        the 5 s deadline; output via ``ui_ai_graph.shape_vectormap`` (256 KB).
        """
        import ui_ai_graph
        self._aig_rate("ai_vectormap")
        deadline = time.monotonic() + _AIG_DEADLINE_S
        try:
            req = ui_ai_graph.validate_vectormap(self._aig_args(
                ui_ai_graph.VECTORMAP_FIELDS, "ai_vectormap"))
        except ValueError as exc:
            self._aig_reject("ai_vectormap", str(exc))
        _, vec_on = self._ai_services()
        if not vec_on:
            self._aig_audit("ai_vectormap", available=False)
            return self._aig_send({"available": False})
        table = req["index"]
        info = self._ai_index_info(table, False, True)
        if info is None or not info["vector"]:
            self._aig_audit("ai_vectormap", status="not_found")
            return self._error(404, "unknown index")
        p = getattr(self, "_principal", None)
        vreg = info["_reg"].get("vector") or {}
        vcol, kc = vreg.get("vector_column"), vreg.get("key_column")
        try:
            cols = set(self.db.security_visible_columns_for(table, p) or ())
        except Exception:  # noqa: BLE001
            cols = set()
        lc = req["label_col"]
        label_ok = bool(lc) and lc in cols and not self._ai_masked(table, lc, p)
        vec_ok = bool(kc) and vcol in cols and not self._ai_masked(table, vcol, p)
        dim = info["dim"]
        # Visible keys only (FAILED_ATTEMPTS UI2-7b: never walk a trusted
        # list): one viewer-scoped read under RLS/ACL/masking, intersected
        # with this index's fed ids by O(1) lookups per VISIBLE row, so work,
        # timing and `truncated` never depend on hidden rows.
        sample, vecs, meta, truncated = req["sample"], [], [], False
        keys = []
        if vec_ok:
            prefix = table + ":"
            if not _aig_rebuild_sem.acquire(blocking=False):  # shared global cap
                self._aig_reject("ai_vectormap", "too many graph requests; retry later",
                                 429)
            try:
                fed = self.db._feed_ids().get(table) or ()
                rows = self.db.select(table)
            except Exception:  # noqa: BLE001 - hidden == missing
                fed, rows = (), []
            finally:
                _aig_rebuild_sem.release()
            if time.monotonic() > deadline:  # the full read may eat the budget
                truncated, rows = True, []
            seen = set()
            for r in rows:
                k = r.get(kc)
                if k is None or isinstance(k, (dict, list)):
                    continue
                k = str(k)
                if k not in seen and prefix + k in fed:
                    seen.add(k)
            keys = sorted(seen)
            del rows
        if len(keys) > sample:
            truncated = True
        want = keys[:sample]
        if want and time.monotonic() > deadline:
            truncated, want = True, []
        if want:
            try:
                got = self.db.rows_by_keys(table, kc, want)
            except Exception:  # noqa: BLE001 - hidden == missing
                got = []
            byk = {}
            for r in got:
                byk.setdefault(str(r.get(kc)), r)
            for k in want:
                r = byk.get(k)
                v = r.get(vcol) if r is not None else None
                if not isinstance(v, list) or (dim and len(v) != dim) or not v or \
                        not all(isinstance(x, (int, float)) and not isinstance(x, bool)
                                and math.isfinite(x) for x in v):
                    continue
                vecs.append([float(x) for x in v])
                meta.append((k, r.get(lc) if label_ok else None))
        points, extra = [], {}
        if len(vecs) >= 2:
            try:
                res = ui_ai.pca2(vecs, max_points=sample,
                                 deadline_s=max(1e-3, deadline - time.monotonic()))
            except ui_ai.PCADeadlineExceeded:
                self._aig_audit("ai_vectormap", table, status="deadline")
                return self._error(503, "vector map deadline exceeded")
            except ValueError:
                self._aig_audit("ai_vectormap", table, status="bad_vectors")
                return self._error(422, "vectors could not be projected")
            points = [[xy[0], xy[1], m[0], m[1]] for xy, m in zip(res["points"], meta)]
            extra = {"explained_variance": [v for v in res["explained_variance"]
                                            if math.isfinite(v)],
                     "dim": res["dim"]}
        shaped = ui_ai_graph.shape_vectormap(points, label_ok,
                                             byte_cap=_AIG_BYTE_CAP - 256)
        shaped["truncated"] = shaped["truncated"] or truncated
        self._aig_audit("ai_vectormap", table, count=len(shaped["points"]),
                        sample=sample, labels=label_ok)
        return self._aig_send({"available": True, **extra, **shaped})

    # ── UI2-1e: saved assets (/ui-api/assets) ──────────────────────────

    _ASSET_PREFIX = "/ui-api/assets"
    _ASSET_CREATE_KEYS = frozenset({"kind", "name", "body", "visibility", "roles"})
    _ASSET_PUT_KEYS = frozenset({"version", "kind", "name", "body", "visibility", "roles"})

    def _ui_is_asset_route(self) -> bool:
        r = self._route
        return r == self._ASSET_PREFIX or r.startswith(self._ASSET_PREFIX + "/")

    # UI2-3e round 2: dq_rule/dq_result assets belong to /ui-api/quality/rules
    # only. The generic routes treat those kinds as nonexistent on every verb
    # (hidden == missing): a dq kind is refused exactly like an unknown kind,
    # and a dq asset id answers exactly like a missing id.
    _DQ_ASSET_KINDS = frozenset({"dq_rule", "dq_result"})

    def _generic_asset_kind(self, kind):
        from engine.database_engine import DatabaseEngine
        public = tuple(k for k in DatabaseEngine._ASSET_KINDS
                       if k not in self._DQ_ASSET_KINDS)
        if kind not in public:
            raise ClientError(f"asset kind must be one of {public}")
        return kind

    def _generic_asset_get(self, aid):
        """asset_get that raises the missing-asset KeyError for dq kinds."""
        a = self.db.asset_get(aid)
        if a.get("kind") in self._DQ_ASSET_KINDS:
            raise KeyError("asset not found")
        return a

    def _asset_not_found(self):
        # One fixed body for missing AND invisible ids (no existence oracle).
        return self._error(404, "asset not found")

    @staticmethod
    def _asset_version(v):
        if isinstance(v, bool) or not isinstance(v, int) or v < 1:
            raise ClientError("'version' must be an integer >= 1")
        return v

    def _ui_assets_dispatch(self):
        """UI2-1e saved-asset routes (contract: docs/TODO.md UI2-1e).

        GET    /ui-api/assets?kind=&body=1   -> {assets:[...]} (visible only)
        POST   /ui-api/assets {kind,name,body,visibility?,roles?} -> 201 asset
        POST   /ui-api/assets/import {items:[...]} (<= 100, forced private,
               all-or-nothing) -> 201 {assets:[...]}
        GET    /ui-api/assets/<id>           -> asset incl. body
        PUT    /ui-api/assets/<id> {version, name?, body?, visibility?, roles?}
               partial: merged onto the current asset, then replaced
        DELETE /ui-api/assets/<id>?version=N (or JSON {version}) -> {deleted:true}
        POST   /ui-api/assets/<id>/run {params?} -> {columns,rows,truncated,elapsed_ms}

        The owner is always the session principal (the engine reads it from
        the bound session; ``owner`` in a body is refused). Missing and
        invisible ids give a byte-identical 404; 403 only for a visible asset
        the caller may not write; 409 ``{error:"version_conflict",
        current_version}`` only after visibility is established (the engine
        checks visibility, then rights, then version). Caps: create/put
        256 KiB + 16 KiB, import 1 MiB, run 64 KiB -> 413; an asset body over
        256 KiB serialised is also 413.
        """
        from engine.database_engine import AssetVersionConflict
        rest = self._route[len(self._ASSET_PREFIX):]
        m = self.command
        try:
            if rest in ("", "/"):
                if m == "GET":
                    return self._ui_assets_list()
                if m == "POST":
                    return self._ui_assets_create()
                return self._error(405, "method not allowed")
            rest = rest[1:]
            if rest == "import":  # fixed segment before <id>
                if m == "POST":
                    return self._ui_assets_import()
                return self._error(405, "method not allowed")
            run = rest.endswith("/run")
            aid = rest[:-4] if run else rest
            if not _ASSET_ID_RE.match(aid):
                return self._asset_not_found()
            if run:
                if m != "POST":
                    return self._error(405, "method not allowed")
                return self._ui_assets_run(aid)
            if m == "GET":
                return self._write_json(200, self._generic_asset_get(aid))
            if m == "PUT":
                return self._ui_assets_put(aid)
            if m == "DELETE":
                return self._ui_assets_delete(aid)
            return self._error(405, "method not allowed")
        except AssetVersionConflict as exc:
            return self._write_json(409, {"error": "version_conflict",
                                          "current_version": exc.current_version})
        except KeyError as exc:
            msg = str(exc.args[0]) if exc.args else ""
            if msg.startswith("asset not found"):
                return self._asset_not_found()
            raise
        except ValueError as exc:
            if "exceeds" in str(exc) and "bytes" in str(exc):
                return self._error(413, str(exc))
            raise

    def _ui_assets_list(self):
        kind = self._query.get("kind")
        if kind == "":
            kind = None
        if kind is not None:
            self._generic_asset_kind(kind)
        flag = self._query.get("body")
        if flag not in (None, "", "0", "1"):
            raise ClientError("'body' must be 0 or 1")
        rows = [a for a in self.db.asset_list(kind, flag == "1")
                if a.get("kind") not in self._DQ_ASSET_KINDS]
        return self._write_json(200, {"assets": rows})

    def _ui_assets_create(self):
        data = self._read_json()
        extra = sorted(set(data) - self._ASSET_CREATE_KEYS)
        if extra:
            raise ClientError(f"unknown fields: {extra}")
        if "kind" in data:
            self._generic_asset_kind(data["kind"])
        body = data["body"]
        if data.get("kind") == "report":
            body = self._report_body(body, None)
        a = self.db.asset_put(data["kind"], data["name"], body,
                              visibility=data.get("visibility") or "private",
                              roles=data.get("roles"))
        return self._write_json(201, a)

    def _ui_assets_put(self, aid):
        data = self._read_json()
        extra = sorted(set(data) - self._ASSET_PUT_KEYS)
        if extra:
            raise ClientError(f"unknown fields: {extra}")
        if "version" not in data:
            raise ClientError("'version' is required")
        version = self._asset_version(data["version"])
        cur = self._generic_asset_get(aid)  # 404 for missing/invisible/dq first
        if "kind" in data and data["kind"] != cur["kind"]:
            raise ClientError("asset kind cannot change")
        vis = data["visibility"] if "visibility" in data else cur["visibility"]
        if "roles" in data:
            roles = data["roles"]
        elif vis == "roles":
            roles = cur.get("roles") or None
        else:
            roles = None  # leaving 'roles' visibility drops the role list
        body = data["body"] if "body" in data else cur["body"]
        if cur["kind"] == "report":
            body = self._report_body(body, cur.get("body"))
        a = self.db.asset_put(cur["kind"], data["name"] if "name" in data else cur["name"],
                              body,
                              visibility=vis, roles=roles, asset_id=aid,
                              expected_version=version)
        return self._write_json(200, a)

    def _ui_assets_delete(self, aid):
        raw_q = self._query.get("version")
        self._body = self._read_body()  # DELETE bodies are optional here
        if raw_q is not None:
            try:
                version = int(raw_q, 10)
            except ValueError:
                raise ClientError("'version' must be an integer >= 1")
            if str(version) != raw_q.strip().lstrip("+"):
                raise ClientError("'version' must be an integer >= 1")
        else:
            data = self._read_json()
            if "version" not in data:
                raise ClientError("'version' is required")
            version = data["version"]
        version = self._asset_version(version)
        self._generic_asset_get(aid)  # dq kinds look missing
        self.db.asset_delete(aid, version)
        return self._write_json(200, {"deleted": True})

    @staticmethod
    def _report_body(body, stored):
        """D1/D5: replace client last_run/run_seq with the stored values (or drop
        them), then validate with ui_reports.validate_report (400 on invalid)."""
        import ui_reports
        if not isinstance(body, dict):
            raise ClientError("invalid report body")
        body = {k: v for k, v in body.items() if k not in _SCHED_RUN_KEYS}
        if isinstance(stored, dict):
            for k in _SCHED_RUN_KEYS:
                if k in stored:
                    body[k] = stored[k]
        try:
            ui_reports.validate_report(body)
        except ValueError:
            raise ClientError("invalid report body") from None
        return body

    def _ui_assets_import(self):
        data = self._read_json()
        if set(data) != {"items"}:
            raise ClientError("body must be exactly {items:[...]}")
        items = data["items"]
        if not isinstance(items, list):
            raise ClientError("'items' must be a list")
        clean = []
        for it in items:
            if isinstance(it, dict) and "kind" in it:
                self._generic_asset_kind(it["kind"])
                if it["kind"] == "report":
                    it = dict(it, body=self._report_body(it.get("body"), None))
            clean.append(it)
        items = clean
        return self._write_json(201, {"assets": self.db.asset_import(items)})

    def _ui_assets_run(self, aid):
        from engine import sql_txn
        data = self._read_json()
        extra = sorted(set(data) - {"params"})
        if extra:
            raise ClientError(f"unknown fields: {extra}")
        params = data.get("params")
        if params is not None and not isinstance(params, list):
            raise ClientError("'params' must be a JSON array")
        # Fresh SQL state: never join an open BEGIN of this thread/session.
        self._generic_asset_get(aid)  # dq kinds look missing
        with sql_txn.bind(self.db, sql_txn.new_state()):
            res = self.db.asset_run(aid, params)
        return self._write_json(200, res)

    # ── UI2-1d: data dictionary (/ui-api/dictionary) ───────────────────

    _DICT_PREFIX = "/ui-api/dictionary"
    _DICT_FIELDS = ("description", "owner", "steward", "tags", "classification")

    def _ui_dict_dispatch(self):
        """UI2-1d data-dictionary routes (contract: docs/TODO.md UI2-1d).

        All routes run inside ``_serve`` (Host/Origin/auth checks, principal
        binding, engine lock), so annotation rights and visibility apply.
        Path segments are split on the RAW path and then URL-decoded one by
        one, so ``%2F`` never becomes a separator; decoded names must match
        ``[A-Za-z_][A-Za-z0-9_]*``. Table names only ever appear after
        ``tables/``, so tables called ``suggest`` / ``agent`` / ``info`` work.

        GET    /ui-api/dictionary[?q=&tag=&classification=&owner=]
               -> {"tables": [entry, ...]}  (readable tables only; filters
               are server side: q = case-insensitive substring of table /
               column name or description, tag / classification match the
               table or any column, owner = table annotation owner)
        GET    /ui-api/dictionary/info -> {"principal": str|null, "is_admin": bool}
        GET    /ui-api/dictionary/tables/<t> -> entry (ui_catalog entry object:
               name, engine, annotation, row_count_estimate, columns[], indexes[])
        PUT    /ui-api/dictionary/tables/<t>
        PUT    /ui-api/dictionary/tables/<t>/columns/<c>
               body = partial {description, owner, steward, tags,
               classification} (64 KiB cap; empty body / unknown key -> 400);
               calls annotation_set with only the keys present (null clears);
               -> the updated table entry
        DELETE same two paths -> annotation_clear -> {"removed": bool,
               "entry": entry}
        GET    /ui-api/dictionary/suggest?table=<t>
               -> {"table": t, "suggestions": [{"column", "suggestion",
               "reason", "confidence"}]}  (visible columns, name heuristics)
        GET    /ui-api/dictionary/agent[?table=<t>] -> describe_for_agent
               {"schema_version": 1, "tables": [...]} (all readable tables
               without ``table``)

        Errors: missing, unreadable (RLS / secure) or hidden table/column and
        invalid names all give the SAME 404 body ``{"error": {"type":
        "not_found", "message": "not found"}}`` (never 403, no existence
        leak); PermissionError on write -> 403; annotation limits -> 400;
        oversized body -> 413. No row data or sample values in any response.
        """
        raw = urlsplit(self.path).path
        if not (raw == self._DICT_PREFIX or raw.startswith(self._DICT_PREFIX + "/")):
            return self._error(404, "unknown endpoint")
        segs = [unquote(s) for s in raw[len(self._DICT_PREFIX):].split("/")[1:]]
        if segs and segs[-1] == "" and len(segs) > 1:
            segs = segs[:-1]
        method = self.command
        if method == "GET" and segs in ([], [""]):
            return self._ui_dict_list()
        if method == "GET" and segs == ["info"]:
            p = getattr(self, "_principal", None)
            return self._write_json(200, {"principal": p.user if p is not None else None,
                                          "is_admin": self._ui_is_admin()})
        if method == "GET" and segs == ["suggest"]:
            return self._ui_dict_suggest()
        if method == "GET" and segs == ["agent"]:
            return self._ui_dict_agent()
        if len(segs) in (2, 4) and segs[0] == "tables" and \
                (len(segs) == 2 or segs[2] == "columns"):
            table = segs[1]
            column = segs[3] if len(segs) == 4 else None
            if not _IDENT_RE.match(table) or (column is not None
                                              and not _IDENT_RE.match(column)):
                return self._dict_not_found()
            if method == "GET" and column is None:
                entry = self._dict_entry(table)
                return self._dict_not_found() if entry is None else \
                    self._write_json(200, entry)
            if method == "PUT":
                return self._ui_dict_put(table, column)
            if method == "DELETE":
                return self._ui_dict_delete(table, column)
            return self._error(405, "method not allowed")
        return self._error(404, "unknown endpoint")

    def _dict_not_found(self):
        return self._error(404, "not found", "not_found")

    def _dict_build(self):
        import ui_catalog
        return ui_catalog.build_dictionary(self.db, getattr(self, "_principal", None))

    def _dict_entry(self, table):
        for t in self._dict_build().get("tables", []):
            if t.get("name") == table:
                return t
        return None

    @staticmethod
    def _dict_query_str(fields, key):
        v = fields.get(key)
        if v is None or v == "":
            return None
        if len(v) > 256:
            raise ClientError(f"'{key}' too long")
        return v

    def _ui_dict_list(self):
        q = self._dict_query_str(self._query, "q")
        tag = self._dict_query_str(self._query, "tag")
        cls = self._dict_query_str(self._query, "classification")
        owner = self._dict_query_str(self._query, "owner")
        ql = q.lower() if q else None
        out = []
        for t in self._dict_build().get("tables", []):
            ann = t.get("annotation") or {}
            cols = t.get("columns") or []
            canns = [c.get("annotation") or {} for c in cols]
            if owner is not None and ann.get("owner") != owner:
                continue
            if tag is not None and tag not in (ann.get("tags") or []) and \
                    not any(tag in (a.get("tags") or []) for a in canns):
                continue
            if cls is not None and ann.get("classification") != cls and \
                    not any(a.get("classification") == cls for a in canns):
                continue
            if ql is not None:
                hay = [t.get("name"), ann.get("description")]
                for c, a in zip(cols, canns):
                    hay += [c.get("name"), a.get("description")]
                if not any(isinstance(h, str) and ql in h.lower() for h in hay):
                    continue
            out.append(t)
        return self._write_json(200, {"tables": out})

    def _dict_table_param(self):
        table = self._query.get("table")
        if table is None or table == "":
            return None, None
        if not _IDENT_RE.match(table):
            return table, None
        return table, self._dict_entry(table)

    def _ui_dict_suggest(self):
        import ui_catalog
        table, entry = self._dict_table_param()
        if table is None:
            raise ClientError("'table' query parameter required")
        if entry is None:
            return self._dict_not_found()
        sugg = []
        for c in entry.get("columns") or []:
            s = ui_catalog.suggest_classification(c.get("name"), c.get("type"),
                                                  c.get("annotation"))
            if s is not None:
                sugg.append({"column": c["name"], **s})
        return self._write_json(200, {"table": table, "suggestions": sugg})

    def _ui_dict_agent(self):
        import ui_catalog
        p = getattr(self, "_principal", None)
        table, entry = self._dict_table_param()
        if table is None:
            return self._write_json(200, ui_catalog.describe_for_agent(self.db, p))
        if entry is None:
            return self._dict_not_found()
        d = {"tables": [entry], "is_admin": self._ui_is_admin()}
        return self._write_json(200, ui_catalog.describe_for_agent(self.db, p, dictionary=d))

    def _dict_call(self, fn):
        """Run an annotation write; on ValueError send 404 (unknown/hidden) or 400.

        Returns ``(result, sent)``; ``sent`` is True when an error response
        was already written.
        """
        try:
            return fn(), False
        except ValueError as exc:
            if str(exc).startswith("Unknown table or column"):
                self._dict_not_found()
            else:
                self._error(400, str(exc))
            return None, True

    def _ui_dict_put(self, table, column):
        body = self._read_json()
        if not body:
            raise ClientError("empty body: give at least one annotation field")
        bad = sorted(str(k) for k in body if k not in self._DICT_FIELDS)
        if bad:
            raise ClientError(f"unknown annotation field(s): {bad[:5]}")
        kwargs = {k: body[k] for k in self._DICT_FIELDS if k in body}
        _, sent = self._dict_call(lambda: self.db.annotation_set(table, column, **kwargs))
        if sent:
            return None
        entry = self._dict_entry(table)
        return self._dict_not_found() if entry is None else self._write_json(200, entry)

    def _ui_dict_delete(self, table, column):
        removed, sent = self._dict_call(lambda: self.db.annotation_clear(table, column))
        if sent:
            return None
        entry = self._dict_entry(table)
        if entry is None:
            return self._dict_not_found()
        return self._write_json(200, {"removed": bool(removed), "entry": entry})

    def _handle_get(self):
        if self._ui_is_asset_route():
            return self._ui_assets_dispatch()
        if self._route == "/ui-api/dictionary" or \
                self._route.startswith("/ui-api/dictionary/"):
            return self._ui_dict_dispatch()
        if self._route == "/ui-api/info":
            return self._ui_info()
        if self._route == "/ui-api/catalog":
            return self._ui_catalog()
        if self._route == "/ui-api/users":
            return self._ui_admin_list(
                lambda: [_redact_user(u) for u in self.db.user_list()], "users")
        if self._route == "/ui-api/roles":
            return self._ui_admin_list(self.db.role_list, "roles")
        if self._route.startswith("/ui-api/tables/"):
            return self._ui_table(self._route[len("/ui-api/tables/"):])
        if self._route == "/ui-api/files":
            return self._ui_files()
        if self._route == "/ui-api/stats":
            return self._ui_stats()
        if self._route == "/ui-api/explorer/methods":
            return self._ui_explorer_methods()
        if self._route == "/ui-api/observe/overview":
            return self._ui_observe("overview")
        if self._route == "/ui-api/observe/metrics":
            return self._ui_observe("metrics")
        if self._route == "/ui-api/observe/series":
            return self._ui_observe("series")
        if self._route == "/ui-api/observe/alerts":
            return self._ui_alerts_get("alerts")
        if self._route == "/ui-api/observe/slow":
            return self._ui_observe_slow()
        if self._route == "/ui-api/observe/traces":
            return self._ui_observe_traces()
        if self._route == "/ui-api/observe/metrics-list":
            return self._ui_alerts_get("metrics-list")
        if self._route == "/ui-api/ai/indexes":
            return self._ui_ai_indexes()
        if self._route in ("/ui-api/ai/graph/stats", "/ui-api/ai/graph/find",
                           "/ui-api/ai/graph/neighbourhood"):
            return self._ui_ai_graph(self._route.rsplit("/", 1)[1])
        if self._route == "/ui-api/ai/cache/stats":
            return self._ui_ai_cache_stats()
        if self._route == "/ui-api/ai/vectormap":
            return self._ui_ai_vectormap()
        if self._route.startswith("/ui-api/usage/"):
            return self._ui_usage(self._route[len("/ui-api/usage/"):])
        if self._route.startswith("/ui-api/quality/profile/"):
            return self._ui_quality_profile(self._route[len("/ui-api/quality/profile/"):])
        if self._route == "/ui-api/quality/freshness":
            return self._ui_quality_freshness()
        if self._route == "/ui-api/quality/scorecard":
            return self._ui_quality_scorecard()
        if self._route == _DQ_RULES_PREFIX:
            return self._ui_dq_rules_dispatch()
        if self._is_ui_api():
            return self._error(404, "unknown endpoint")
        if self._route in ("/tables", "/tables/"):
            return self._write_json(200, {"tables": self._visible_tables()})
        if self._route == "/stats":
            return self._write_json(200, self.db.get_stats())
        if self._route == "/metrics":
            return self._write_json(200, self.db.get_metrics())
        if self._route == "/cache-stats":
            return self._write_json(200, self.db.cache_stats())
        if self._route == "/ts/metrics":
            return self._write_json(200, {"metrics": self.db.ts_list_metrics()})
        if self._route == "/ts/stats":
            return self._write_json(200, self.db.ts_stats())
        if self._route == "/vector/stats":
            return self._write_json(200, self.db.vector_stats())
        if self._route == "/cs/tables":
            return self._write_json(200, {"tables": self.db.cs_list_tables()})
        if self._route == "/cs/stats":
            return self._write_json(200, self.db.cs_stats())
        if self._route == "/blob/stats":
            return self._write_json(200, self.db.blob_stats())
        if self._route.startswith("/blob/get/"):
            blob_id = self._route[len("/blob/get/"):]
            data = self.db.blob_get(blob_id)
            if data is None:
                return self._write_json(404, {"error": "blob not found"})
            body = data
            self.send_response(200)
            self.send_header("Content-Type", "application/octet-stream")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        if self._route.startswith("/blob/stat/"):
            blob_id = self._route[len("/blob/stat/"):]
            info = self.db.blob_stat(blob_id)
            if info is None:
                return self._write_json(404, {"error": "blob not found"})
            return self._write_json(200, info)
        if self._route.startswith("/blob/list"):
            prefix = self._query.get("prefix")
            return self._write_json(200, {"blobs": self.db.blob_list(prefix)})
        if self._route.startswith("/vector/get/"):
            vid = self._route[len("/vector/get/"):]
            info = self.db.vector_get(vid)
            if info is None:
                return self._write_json(404, {"error": "vector not found"})
            return self._write_json(200, info)
        # Replication
        if self._route == "/replication/stats":
            return self._write_json(200, self.db.get_replication_stats())
        # Sharding
        if self._route == "/sharding/stats":
            return self._write_json(200, self.db.get_sharding_stats())
        # Compaction
        if self._route == "/compaction/stats":
            return self._write_json(200, self.db.get_compaction_stats())
        # Media
        if self._route == "/media/stats":
            return self._write_json(200, self.db.media_stats())
        if self._route.startswith("/media/list"):
            ct = self._query.get("type")
            return self._write_json(200, {"files": self.db.media_list(ct)})
        if self._route.startswith("/media/meta/"):
            fid = self._route[len("/media/meta/"):]
            meta = self.db.media_get_metadata(fid)
            if meta is None:
                return self._write_json(404, {"error": "not found"})
            return self._write_json(200, meta)
        # Streaming
        if self._route == "/stream/stats":
            return self._write_json(200, self.db.stream_stats())
        if self._route.startswith("/stream/sessions"):
            sf = self._query.get("status")
            return self._write_json(200, {"sessions": self.db.stream_list_sessions(sf)})
        if self._route.startswith("/stream/status/"):
            sid = self._route[len("/stream/status/"):]
            status = self.db.stream_get_status(sid)
            if status is None:
                return self._write_json(404, {"error": "session not found"})
            return self._write_json(200, status)
        return self._write_json(404, {"error": "unknown endpoint"})

    def _handle_health(self):
        self.db = GatewayHandler.db
        """Health check endpoint (like CockroachDB /health, Redis PING)."""
        uptime = time.monotonic() - _start_time
        table_count = 0
        try:
            if hasattr(self.db, '_registry') and hasattr(self.db._registry, 'catalog'):
                catalog = self.db._registry.catalog
                if hasattr(catalog, '_schemas'):
                    table_count = len(catalog._schemas)
        except Exception:
            pass

        read_only = getattr(self.db, '_read_only', False)
        status = "read-only" if read_only else "ok"

        out = {
            "status": status,
            "uptime_seconds": round(uptime, 2),
            "draining": self._draining,
        }
        # AUD16-17: pid and table count only for an authenticated caller (or
        # when no auth is configured: loopback dev, trusted). Peeking never
        # counts as a failed auth attempt.
        no_auth = not GatewayHandler.auth_token and not GatewayHandler.token_principals
        try:
            authed = no_auth or self._bearer_principal() is not None
        except Exception:
            authed = False
        if authed:
            out["tables"] = table_count
            out["pid"] = os.getpid()
        return self._write_json(200, out)

    def _handle_delete(self):
        if self._ui_is_asset_route():
            return self._ui_assets_dispatch()
        if self._route.startswith(_DQ_RULES_PREFIX + "/"):
            return self._ui_dq_rules_dispatch()
        if self._route == "/ui-api/dictionary" or \
                self._route.startswith("/ui-api/dictionary/"):
            return self._ui_dict_dispatch()
        if self._route.startswith("/ui-api/observe/alerts/rules/"):
            return self._ui_alerts_delete()
        if self._is_ui_api():
            return self._error(405, "method not allowed")
        if self._route.startswith("/tables/"):
            table_name = self._route[len("/tables/"):]
            if not table_name:
                return self._write_json(400, {"error": "table name required"})
            self.db.drop_table(table_name)
            return self._write_json(200, {"status": "ok"})
        if self._route.startswith("/blob/"):
            blob_id = self._route[len("/blob/"):]
            ok = self.db.blob_delete(blob_id)
            return self._write_json(200 if ok else 404, {"deleted": ok})
        if self._route.startswith("/vector/"):
            vid = self._route[len("/vector/"):]
            ok = self.db.vector_delete(vid)
            return self._write_json(200 if ok else 404, {"deleted": ok})
        if self._route.startswith("/kv/"):
            key = self._route[len("/kv/"):]
            ok = self.db.kv_delete(key)
            return self._write_json(200 if ok else 404, {"deleted": ok})
        if self._route.startswith("/media/"):
            fid = self._route[len("/media/"):]
            ok = self.db.media_delete(fid)
            return self._write_json(200 if ok else 404, {"deleted": ok})
        if self._route.startswith("/replication/"):
            rid = self._route[len("/replication/"):]
            ok = self.db.remove_replica(rid)
            return self._write_json(200 if ok else 404, {"deleted": ok})
        if self._route.startswith("/sharding/"):
            sid = self._route[len("/sharding/"):]
            ok = self.db.remove_shard(sid)
            return self._write_json(200 if ok else 404, {"deleted": ok})
        return self._write_json(404, {"error": "unknown endpoint"})

    def _handle_post(self):
        if self._is_ui_api():
            if self._ui_is_asset_route():
                return self._ui_assets_dispatch()
            if self._route == "/ui-api/fts/search":
                return self._ui_fts_search()
            if self._route == "/ui-api/ai/retrieve":
                return self._ui_ai_retrieve()
            if self._route == "/ui-api/rows":
                return self._ui_rows()
            if self._route == "/ui-api/showcode":
                return self._ui_showcode()
            if self._route == "/ui-api/query/build":
                return self._ui_query_build()
            if self._route == "/ui-api/explorer/call":
                return self._ui_explorer_call()
            if self._route == "/ui-api/quality/rules/run":
                return self._ui_quality_rule_run()
            if self._route == "/ui-api/quality/baseline":
                return self._ui_quality_baseline()
            if self._route == _DQ_RULES_PREFIX or \
                    self._route.startswith(_DQ_RULES_PREFIX + "/"):
                return self._ui_dq_rules_dispatch()
            if self._route == "/ui-api/observe/slo":
                return self._ui_observe_slo()
            if self._route.startswith("/ui-api/observe/alerts/"):
                return self._ui_alerts_post()
            return self._error(404, "unknown endpoint")
        body = self._read_json()
        if body.get("txn_id") is not None and self._route != "/transaction/begin":
            self._check_txn_owner(body["txn_id"])

        # ── Core CRUD ─────────────────────────────────────────────────
        if self._route == "/tables":
            data = self._read_json()
            self.db.create_table(data["name"], data["schema"])
            return self._write_json(200, {"status": "ok"})

        if self._route == "/insert":
            data = self._read_json()
            txn_id = data.get("txn_id")
            self.db.insert(data["table"], data["record"], txn_id=txn_id)
            return self._write_json(200, {"status": "ok"})

        if self._route == "/select":
            data = self._read_json()
            txn_id = data.get("txn_id")
            rows = self.db.select(data["table"], data.get("query"), txn_id=txn_id)
            return self._write_json(200, {"rows": rows})

        if self._route == "/update":
            data = self._read_json()
            txn_id = data.get("txn_id")
            count = self.db.update(data["table"], data["query"], data["updates"],
                                   txn_id=txn_id)
            return self._write_json(200, {"updated": count})

        if self._route == "/delete":
            data = self._read_json()
            txn_id = data.get("txn_id")
            count = self.db.delete(data["table"], data["query"], txn_id=txn_id)
            return self._write_json(200, {"deleted": count})

        # ── SQL ───────────────────────────────────────────────────────
        if self._route == "/sql":
            data = self._read_json()
            if not isinstance(data["query"], str):
                raise ClientError("'query' must be a string")
            params = data.get("params")
            if params is not None and not isinstance(params, list):
                return self._write_json(400, {"error": "'params' must be a JSON array"})
            return self._sql_with_session(data, params)

        # ── Transactions ──────────────────────────────────────────────
        if self._route == "/transaction/begin":
            from services.data_plane.core.transaction.interface import IsolationLevel
            _iso_map = {
                "read_committed": IsolationLevel.READ_COMMITTED,
                "serializable": IsolationLevel.SERIALIZABLE,
                "repeatable_read": IsolationLevel.REPEATABLE_READ,
            }
            data = self._read_json()
            iso_name = data.get("isolation_level", "read_committed")
            if iso_name not in _iso_map:
                raise ClientError(f"unknown isolation_level {iso_name!r}")
            self._check_txn_capacity()
            txn_id = self.db.begin_transaction(_iso_map[iso_name])
            self._detach_txn_thread(txn_id)
            session_id = secrets.token_urlsafe(24)
            with GatewayHandler._txn_lock:
                GatewayHandler._txns[str(txn_id)] = {"session": session_id,
                                                     "last": time.monotonic()}
            return self._write_json(200, {"txn_id": txn_id, "session_id": session_id})

        if self._route == "/transaction/commit":
            data = self._read_json()
            if data.get("txn_id") is None:
                raise ClientError("missing field 'txn_id'")
            key = str(data["txn_id"])
            # AUD16-13: unregister only after the engine call. A failed commit
            # is rolled back first so no txn (and no table lock) is orphaned.
            try:
                self.db.commit_transaction(data["txn_id"])
            except BaseException:
                self._rollback_txn_quietly(data["txn_id"])
                with GatewayHandler._txn_lock:
                    GatewayHandler._txns.pop(key, None)
                raise
            with GatewayHandler._txn_lock:
                GatewayHandler._txns.pop(key, None)
            return self._write_json(200, {"status": "ok"})

        if self._route == "/transaction/rollback":
            data = self._read_json()
            if data.get("txn_id") is None:
                raise ClientError("missing field 'txn_id'")
            # AUD16-13: unregister only after a successful rollback; a failed
            # one stays registered so the reaper / shutdown retries it.
            self.db.rollback_transaction(data["txn_id"])
            with GatewayHandler._txn_lock:
                GatewayHandler._txns.pop(str(data["txn_id"]), None)
            return self._write_json(200, {"status": "ok"})

        # ── Index management ──────────────────────────────────────────
        if self._route == "/index/create":
            data = self._read_json()
            self.db.create_index(data["table"], data["index_name"],
                                 data["keys"], data.get("index_type", "hash"))
            return self._write_json(200, {"status": "ok"})

        if self._route == "/index/find":
            data = self._read_json()
            rows = self.db.find_by_index(data["table"], data["index_name"], data["key"])
            return self._write_json(200, {"rows": rows})

        # ── Key-Value store ───────────────────────────────────────────
        if self._route == "/kv/put":
            data = self._read_json()
            ok = self.db.kv_put(data["key"], data["value"])
            return self._write_json(200, {"ok": ok})

        if self._route == "/kv/get":
            data = self._read_json()
            val = self.db.kv_get(data["key"])
            return self._write_json(200, {"value": val})

        if self._route == "/kv/delete":
            data = self._read_json()
            ok = self.db.kv_delete(data["key"])
            return self._write_json(200, {"deleted": ok})

        if self._route == "/kv/keys":
            data = self._read_json()
            keys = self.db.kv_keys(data.get("pattern", "*"))
            return self._write_json(200, {"keys": keys})

        # ── Vector index ──────────────────────────────────────────────
        if self._route == "/vector/add":
            data = self._read_json()
            self.db.vector_add(data["id"], data["vector"],
                               data.get("metadata"))
            return self._write_json(200, {"status": "ok"})

        if self._route == "/vector/search":
            data = self._read_json()
            results = self.db.vector_search(data["vector"],
                                            k=_int_field(data.get("k", 10), "k"),
                                            filters=_str_map(data.get("filters"),
                                                             "filters", scalar=True))
            return self._write_json(200, {"results": results})

        if self._route == "/vector/delete":
            data = self._read_json()
            ok = self.db.vector_delete(data["id"])
            return self._write_json(200, {"deleted": ok})

        # ── Column-store ──────────────────────────────────────────────
        if self._route == "/cs/create":
            data = self._read_json()
            self.db.cs_create_table(data["name"], data["schema"])
            return self._write_json(200, {"status": "ok"})

        if self._route == "/cs/insert":
            data = self._read_json()
            rows = data["rows"] if isinstance(data.get("rows"), list) else [data["row"]]
            self.db.cs_insert_batch(data["table"], rows)
            return self._write_json(200, {"inserted": len(rows)})

        if self._route == "/cs/scan":
            data = self._read_json()
            rows = self.db.cs_scan(data["table"],
                                   columns=data.get("columns"))
            return self._write_json(200, {"rows": rows})

        if self._route == "/cs/aggregate":
            data = self._read_json()
            result = self.db.cs_aggregate(data["table"], data["column"],
                                          data["function"],
                                          group_by=data.get("group_by"))
            return self._write_json(200, {"result": result})

        # ── Time-series ───────────────────────────────────────────────
        if self._route == "/ts/write":
            data = self._read_json()
            self.db.ts_write_point(data["metric"], float(data["timestamp"]),
                                   float(data["value"]),
                                   tags=data.get("tags"))
            return self._write_json(200, {"status": "ok"})

        if self._route == "/ts/write-batch":
            data = self._read_json()
            points = [(float(p[0]), float(p[1]), p[2] if len(p) > 2 else None)
                      for p in data["points"]]
            self.db.ts_write_batch(data["metric"], points)
            return self._write_json(200, {"written": len(points)})

        if self._route == "/ts/read":
            data = self._read_json()
            rows = self.db.ts_read_range(data["metric"],
                                         float(data["start"]),
                                         float(data["end"]),
                                         tags_filter=_str_map(data.get("tags"), "tags"))
            return self._write_json(200, {"points": rows})

        if self._route == "/ts/latest":
            data = self._read_json()
            rows = self.db.ts_read_latest(data["metric"],
                                          n=_int_field(data.get("n", 10), "n"),
                                          tags_filter=_str_map(data.get("tags"), "tags"))
            return self._write_json(200, {"points": rows})

        if self._route == "/ts/aggregate":
            data = self._read_json()
            result = self.db.ts_aggregate(data["metric"],
                                          float(data["start"]),
                                          float(data["end"]),
                                          aggregation=data.get("aggregation", "avg"),
                                          tags_filter=_str_map(data.get("tags"), "tags"))
            return self._write_json(200, {"result": result})

        # ── Blob store ────────────────────────────────────────────────
        if self._route == "/blob/put":
            data = self._read_json()
            raw = data["data"]
            raw = _decode_blob_field(raw, data.get("encoding", "utf-8"))
            info = self.db.blob_put(data["id"], raw,
                                    metadata=data.get("metadata"))
            return self._write_json(200, info)

        if self._route == "/blob/get":
            data = self._read_json()
            byte_range = data.get("byte_range")
            if byte_range:
                byte_range = tuple(byte_range)
            encoding = _blob_encoding(data.get("encoding", "utf-8"))
            blob_data = self.db.blob_get(data["id"], byte_range=byte_range)
            if blob_data is None:
                return self._write_json(404, {"error": "not found"})
            if encoding == "base64":
                text = base64.b64encode(bytes(blob_data)).decode("ascii")
            else:
                # AUD16-11: never corrupt binary with errors="replace".
                try:
                    text = bytes(blob_data).decode("utf-8")
                except UnicodeDecodeError:
                    return self._write_json(422, {
                        "error": "blob is not valid UTF-8; request encoding 'base64'",
                        "code": "not_utf8"})
            return self._write_json(200, {
                "data": text, "encoding": encoding,
                "size": len(blob_data),
            })

        if self._route == "/blob/list":
            data = self._read_json()
            blobs = self.db.blob_list(prefix=data.get("prefix"))
            return self._write_json(200, {"blobs": blobs})

        # ── Observability ─────────────────────────────────────────────
        if self._route == "/metrics/record":
            data = self._read_json()
            value = data.get("value")
            # AUD7-10: no float() coercion (huge ints overflow -> 500; "1"/True
            # would bypass the library's strict type check). Library validates.
            if isinstance(value, bool) or not isinstance(value, (int, float)):
                return self._write_json(400, {"error": "value must be a number"})
            try:
                self.db.record_metric(data["name"], value,
                                      tags=data.get("tags"),
                                      metric_type=data.get("metric_type", "counter"))
            except (OverflowError, TypeError, ValueError):
                return self._write_json(400, {"error": "invalid metric"})
            return self._write_json(200, {"status": "ok"})

        if self._route == "/checkpoint":
            self.db.checkpoint()
            return self._write_json(200, {"status": "ok"})

        # ── Join ──────────────────────────────────────────────────────
        if self._route == "/join":
            data = self._read_json()
            left_key = data.get("left_key") or data.get("on")
            right_key = data.get("right_key") or left_key
            rows = self.db.join(data["left"], data["right"],
                                left_key, right_key,
                                join_type=data.get("join_type", "inner"),
                                algorithm=data.get("algorithm", "hash"))
            return self._write_json(200, {"rows": rows})

        # ── Insert batch & scan ───────────────────────────────────────
        if self._route == "/insert-batch":
            data = self._read_json()
            txn_id = data.get("txn_id")
            self.db.insert_batch(data["table"], data["rows"],
                                 txn_id=txn_id)
            return self._write_json(200, {"inserted": len(data["rows"])})

        # ── Snapshot ──────────────────────────────────────────────────
        if self._route == "/snapshot":
            data = self._read_json()
            snap = self.db.create_snapshot(data.get("snapshot_id"))
            sid = getattr(snap, "snapshot_id", str(snap)) if snap else None
            return self._write_json(200, {"snapshot_id": sid})

        # ── WAL recovery ──────────────────────────────────────────────
        if self._route == "/wal/recover":
            result = self.db.recover_from_wal()
            return self._write_json(200, result)

        # ── Compaction ────────────────────────────────────────────────
        if self._route == "/compaction/start":
            self.db.start_compaction()
            return self._write_json(200, {"status": "ok"})

        if self._route == "/compaction/stop":
            self.db.stop_compaction()
            return self._write_json(200, {"status": "ok"})

        if self._route == "/compact":
            data = self._read_json()
            result = self.db.compact_table(data.get("table"))
            return self._write_json(200, result)

        # ── Vacuum ────────────────────────────────────────────────────
        if self._route == "/vacuum":
            data = self._read_json()
            try:
                result = self.db.vacuum(data.get("table"))
                return self._write_json(200, result)
            except NotImplementedError as e:
                return self._write_json(200, {"note": str(e)})

        # ── Replication ───────────────────────────────────────────────
        if self._route == "/replication/add":
            data = self._read_json()
            self.db.add_replica(data["replica_id"], data["endpoint"])
            return self._write_json(200, {"status": "ok"})

        # ── Sharding ──────────────────────────────────────────────────
        if self._route == "/sharding/add":
            data = self._read_json()
            self.db.add_shard(data["shard_id"], data["endpoint"],
                               data.get("range_start"),
                               data.get("range_end"))
            return self._write_json(200, {"status": "ok"})

        if self._route == "/sharding/key":
            data = self._read_json()
            shard = self.db.get_shard_for_key(data["key"])
            return self._write_json(200, {"shard": shard})

        # ── Media API ─────────────────────────────────────────────────
        if self._route == "/media/upload":
            data = self._read_json()
            # AUD25-MEDIA-4: binary via {"encoding": "base64"}, like /blob/put.
            raw = _decode_blob_field(data["data"], data.get("encoding", "utf-8"))
            info = self.db.media_upload(
                data["file_id"], raw, data["content_type"],
                metadata=data.get("metadata"))
            return self._write_json(200, info)

        if self._route == "/media/download":
            data = self._read_json()
            result = self.db.media_download(data["file_id"])
            if result is None:
                return self._write_json(404, {"error": "not found"})
            return self._write_media(result)

        if self._route == "/media/download-range":
            data = self._read_json()
            result = self.db.media_download_range(
                data["file_id"], data["start"], data["end"])
            if result is None:
                return self._write_json(404, {"error": "not found"})
            payload = result.copy()
            if isinstance(payload.get("data"), bytes):
                payload["data"] = payload["data"].decode("utf-8", errors="replace")
            return self._write_json(200, payload)

        # ── Streaming uploads ─────────────────────────────────────────
        if self._route == "/stream/start":
            data = self._read_json()
            self.db.stream_start_upload(
                data["session_id"], data["total_size"],
                metadata=data.get("metadata"))
            return self._write_json(200, {"status": "ok"})

        if self._route == "/stream/chunk":
            data = self._read_json()
            chunk = data["chunk"]
            if isinstance(chunk, str):
                chunk = chunk.encode("utf-8")
            self.db.stream_upload_chunk(data["session_id"], chunk,
                                         chunk_offset=data.get("chunk_offset", -1))
            return self._write_json(200, {"status": "ok"})

        if self._route == "/stream/complete":
            data = self._read_json()
            result = self.db.stream_complete_upload(data["session_id"])
            return self._write_json(200, result)

        if self._route == "/stream/cancel":
            data = self._read_json()
            ok = self.db.stream_cancel(data["session_id"])
            return self._write_json(200, {"cancelled": ok})

        # ── Time-series extras ────────────────────────────────────────
        if self._route == "/ts/downsample":
            data = self._read_json()
            count = self.db.ts_downsample(
                data["metric"], data["resolution"],
                data.get("aggregation", "avg"))
            return self._write_json(200, {"downsampled": count})

        if self._route == "/ts/retention":
            count = self.db.ts_apply_retention()
            return self._write_json(200, {"removed": count})

        # ── Column-store extras ───────────────────────────────────────
        if self._route == "/cs/column-stats":
            data = self._read_json()
            result = self.db.cs_get_column_stats(data["table"], data["column"])
            return self._write_json(200, result)

        if self._route == "/cs/drop":
            data = self._read_json()
            ok = self.db.cs_drop_table(data["table"])
            return self._write_json(200, {"dropped": ok})

        if self._route == "/cs/pushdown":
            data = self._read_json()
            result = self.db.cs_pushdown_aggregate(
                data["table"], data["agg_col"], data["agg_func"],
                filter_col=data.get("filter_col"),
                filter_val=data.get("filter_val"),
                group_by=data.get("group_by"))
            return self._write_json(200, {"result": result})

        return self._write_json(404, {"error": "unknown endpoint"})

    def log_message(self, fmt, *args):
        return


MIN_TOKEN_LENGTH = 32


def _check_token_strength(token, token_principals) -> None:
    """Refuse bearer tokens shorter than ``MIN_TOKEN_LENGTH`` (fail closed).

    Brute force is made moot by token length; the per-IP failed-auth backoff
    is advisory noise reduction only (a valid token is never locked out).

    Raises:
        ValueError: a token (auth_token / DB_GATEWAY_TOKEN / token_principals key)
            is shorter than 32 characters.
    """
    tokens = [token] if token else []
    tokens += list((token_principals or {}).keys())
    for t in tokens:
        if not isinstance(t, str) or len(t) < MIN_TOKEN_LENGTH:
            raise ValueError(
                f"Refusing gateway bearer token shorter than {MIN_TOKEN_LENGTH} characters; "
                "generate one with: python3 -c 'import secrets; print(secrets.token_urlsafe(32))'")


def _blob_encoding(value) -> str:
    """AUD16-11: the JSON blob routes' ``encoding`` field (utf-8 | base64)."""
    if not isinstance(value, str) or value.lower().replace("_", "-") not in (
            "utf-8", "utf8", "base64"):
        raise ClientError("'encoding' must be 'utf-8' or 'base64'")
    return "base64" if value.lower() == "base64" else "utf-8"


def _decode_blob_field(raw, encoding) -> bytes:
    """Request ``data`` -> bytes per ``encoding`` (strict base64, AUD16-11)."""
    enc = _blob_encoding(encoding)
    if not isinstance(raw, str):
        raise ClientError("'data' must be a string")
    if enc == "base64":
        try:
            return base64.b64decode(raw.encode("ascii"), validate=True)
        except (ValueError, UnicodeEncodeError):
            raise ClientError("'data' is not valid base64")
    try:
        return raw.encode("utf-8")
    except UnicodeEncodeError:  # lone surrogates from \ud800 escapes
        raise ClientError("'data' is not valid UTF-8 text; use encoding 'base64'")


class _CappedServerMixin:
    """AUD16-12: at most ``max_connections`` concurrent connections (one
    handler thread each); extra connections get a 503 and are closed."""

    max_connections = 256

    def _conn_sem(self):
        sem = self.__dict__.get("_conn_semaphore")
        if sem is None:
            sem = self.__dict__.setdefault(
                "_conn_semaphore", threading.BoundedSemaphore(int(self.max_connections)))
        return sem

    def process_request(self, request, client_address):
        if not self._conn_sem().acquire(blocking=False):
            try:
                body = b'{"error": "server busy: too many connections", "code": "server_busy"}'
                request.settimeout(1.0)
                request.sendall(b"HTTP/1.1 503 Service Unavailable\r\n"
                                b"Content-Type: application/json\r\n"
                                b"Retry-After: 1\r\nConnection: close\r\n"
                                b"Content-Length: " + str(len(body)).encode() +
                                b"\r\n\r\n" + body)
            except OSError:
                pass
            self.shutdown_request(request)
            return
        try:
            super().process_request(request, client_address)
        except BaseException:
            self._conn_sem().release()
            raise

    def process_request_thread(self, request, client_address):
        try:
            super().process_request_thread(request, client_address)
        finally:
            self._conn_sem().release()


class _GatewayServer(_CappedServerMixin, ThreadingHTTPServer):
    """ThreadingHTTPServer with a connection cap (AUD16-12)."""


class _ThreadingHTTPServerV6(_CappedServerMixin, ThreadingHTTPServer):
    """ThreadingHTTPServer bound to an IPv6 address ('::1', '::')."""
    address_family = socket.AF_INET6


#: AUD14-7-ENG: account the default bearer token binds (created at startup).
GATEWAY_SERVICE_ACCOUNT = "gateway"


def run_server(engine=None, host="127.0.0.1", port=8080, auth_token=None,
               allow_insecure=False, max_body_bytes=DEFAULT_MAX_BODY_BYTES,
               request_timeout=30.0, txn_idle_timeout=300.0, _ready=None,
               token_principals=None, ui=None, ui_dir=None, allowed_hosts=None,
               semantic_cache=None, max_open_txns=256, max_connections=256):
    """Run the HTTP gateway (ThreadingHTTPServer) until interrupted.

    Args:
        engine: DatabaseEngine to serve; a default in-memory one is built if None.
        auth_token: Bearer token required on all requests except GET /health
            (default: the ``DB_GATEWAY_TOKEN`` environment variable).
        allow_insecure: Permit binding a non-loopback host without a token.
        max_body_bytes: Request body cap; larger bodies get 413.
        request_timeout: Per-connection socket timeout in seconds.
        txn_idle_timeout: Idle gateway transactions are rolled back after this.
        token_principals: Optional {bearer token: Principal}; requests run as
            the mapped principal (RLS / masking / audit), unknown tokens get 401.
        ui: Web UI (/ui/* assets, /ui-api/*). None = on only for a loopback
            bind; True on a non-loopback bind needs a token; False = off.
        ui_dir: Directory of the static UI assets (default ``<repo>/ui``).
        allowed_hosts: Extra ``host[:port]`` Host-header values accepted on
            every route (DNS-rebinding allowlist; needed for any name other
            than localhost / 127.0.0.1 / [::1] / the bind address).
        semantic_cache: Optional SemanticCache shown (counters only) at
            /ui-api/ai/cache/stats; None = feature absent.
        max_open_txns: Open gateway transactions allowed at once; a further
            ``/transaction/begin`` or SQL BEGIN gets 429 (AUD16-12).
        max_connections: Concurrent connections served; extra ones get 503
            and are closed (AUD16-12).
        _ready: Test hook: a ``threading.Event`` (set once listening) or a
            callable invoked with the server.

    Raises:
        ValueError: binding a non-loopback host with no token and not allow_insecure.
    """
    global _start_time
    _start_time = time.monotonic()
    if int(max_open_txns) < 1 or int(max_connections) < 1:
        raise ValueError("max_open_txns and max_connections must be >= 1")

    token = auth_token or os.environ.get("DB_GATEWAY_TOKEN")
    _check_token_strength(token, token_principals)
    if not token and not token_principals and host not in ("127.0.0.1", "localhost", "::1") \
            and not allow_insecure:
        raise ValueError(f"Refusing to serve {host} without auth: set auth_token / "
                         "DB_GATEWAY_TOKEN, or pass allow_insecure=True")
    ui_on = _resolve_ui(host, ui, bool(token or token_principals))
    GatewayHandler.auth_token = token
    GatewayHandler.ui_enabled = ui_on
    GatewayHandler.ui_dir = ui_dir or DEFAULT_UI_DIR
    GatewayHandler.allowed_hosts = tuple(allowed_hosts or ())
    GatewayHandler.semantic_cache = semantic_cache
    with GatewayHandler._auth_fail_lock:
        GatewayHandler._auth_failures.clear()
    GatewayHandler._ui_started = time.time()
    GatewayHandler.token_principals = dict(token_principals) if token_principals else None
    GatewayHandler.db = engine if engine is not None else DatabaseEngine()
    if token:  # AUD14-7-ENG: the default token's real admin service account
        ensure = getattr(GatewayHandler.db, "ensure_service_account", None)
        if ensure is not None:
            ensure(GATEWAY_SERVICE_ACCOUNT)
    GatewayHandler._draining = False
    GatewayHandler.max_body_bytes = int(max_body_bytes)
    GatewayHandler.request_timeout = request_timeout
    GatewayHandler.txn_idle_timeout = txn_idle_timeout
    GatewayHandler.max_open_txns = int(max_open_txns)
    import ui_observe
    if GatewayHandler._sampler is not None:
        GatewayHandler._sampler.stop()
    GatewayHandler._sampler = ui_observe.Sampler(
        lambda: GatewayHandler.db, lock=GatewayHandler._engine_lock)
    import ui_scheduler
    if GatewayHandler._scheduler is not None:
        GatewayHandler._scheduler.close()
    GatewayHandler._scheduler = ui_scheduler.Scheduler(
        lambda: GatewayHandler.db, lock=GatewayHandler._engine_lock)
    server_cls = _ThreadingHTTPServerV6 if ":" in host else _GatewayServer
    server = server_cls((host, port), GatewayHandler, bind_and_activate=False)
    server.max_connections = int(max_connections)
    try:
        server.server_bind()
        server.server_activate()
    except BaseException:
        server.server_close()
        raise
    GatewayHandler._scheduler.ensure_started()  # D2: always start
    server.daemon_threads = True
    shown = f"[{host}]" if ":" in host else host
    print(f"Gateway running on http://{shown}:{server.server_address[1]}")
    print(f"  Health check: http://{shown}:{server.server_address[1]}/health")

    stop_reaper = threading.Event()

    def _reaper():
        interval = max(0.05, min(txn_idle_timeout / 2.0, 5.0))
        while not stop_reaper.wait(interval):
            GatewayHandler.reap_idle_transactions()

    threading.Thread(target=_reaper, name="gateway-txn-reaper", daemon=True).start()
    if _ready is not None:
        if isinstance(_ready, threading.Event):
            _ready.set()
        else:
            _ready(server)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        stop_reaper.set()
        graceful_shutdown(server)


def graceful_shutdown(server, timeout: float = 5.0, close_engine: bool = True) -> dict:
    """Graceful drain: stop accepting, wait for in-flight requests (GET/POST/
    DELETE), roll back open gateway transactions, close the engine (releasing
    any data_dir lock).

    Returns:
        ``{"drained": bool, "deadline_hit": bool, "inflight": int,
        "rolled_back": int}``.
    """
    GatewayHandler._draining = True
    server.server_close()
    sampler = GatewayHandler._sampler
    if sampler is not None:
        sampler.stop()
    sched = GatewayHandler._scheduler
    if sched is not None:
        sched.close(timeout)

    deadline = time.monotonic() + timeout
    inflight = 0
    while True:
        with GatewayHandler._inflight_lock:
            inflight = GatewayHandler._inflight
        if inflight == 0 or time.monotonic() >= deadline:
            break
        time.sleep(0.05)
    deadline_hit = inflight > 0
    if deadline_hit:
        logger.warning("graceful_shutdown: drain deadline hit with %d in flight", inflight)

    rolled_back = GatewayHandler.rollback_all_transactions()
    if close_engine and GatewayHandler.db is not None:
        try:
            with GatewayHandler._engine_lock:
                GatewayHandler.db.close()
        except Exception:
            logger.exception("engine close failed during shutdown")
    return {"drained": not deadline_hit, "deadline_hit": deadline_hit,
            "inflight": inflight, "rolled_back": rolled_back}


def parse_allowed_hosts(value) -> list:
    """Split a comma-separated ``host[:port]`` list (CLI / env) into a list."""
    if not value:
        return []
    return [h.strip() for h in str(value).split(",") if h.strip()]


def main(host="127.0.0.1", port=8080, argv=None, engine=None, **kwargs):
    """Standalone entry point -- creates its own engine.

    Accepts ``--host``, ``--port`` and ``--allowed-hosts a,b`` (also env
    ``DB_GATEWAY_ALLOWED_HOSTS``); extra kwargs pass through to run_server.
    """
    import argparse
    ap = argparse.ArgumentParser(description="HTTP gateway")
    ap.add_argument("--host", default=host)
    ap.add_argument("--port", type=int, default=port)
    ap.add_argument("--allowed-hosts", default=None,
                    help="comma-separated extra Host values (env DB_GATEWAY_ALLOWED_HOSTS)")
    args = ap.parse_args(sys.argv[1:] if argv is None else argv)
    allowed = parse_allowed_hosts(args.allowed_hosts
                                  or os.environ.get("DB_GATEWAY_ALLOWED_HOSTS"))
    # AUD16-15: configuration errors (short/bad token, non-loopback bind
    # without a token, port in use, data_dir locked) are one line on stderr
    # and exit 2, never a traceback.
    try:
        # Validate before building an engine (no lock taken on refusal).
        token = kwargs.get("auth_token") or os.environ.get("DB_GATEWAY_TOKEN")
        _check_token_strength(token, kwargs.get("token_principals"))
        if not token and not kwargs.get("token_principals") and \
                args.host not in ("127.0.0.1", "localhost", "::1") and \
                not kwargs.get("allow_insecure"):
            raise ValueError(f"Refusing to serve {args.host} without auth: set "
                             "DB_GATEWAY_TOKEN (or pass allow_insecure=True)")
        run_server(engine if engine is not None else DatabaseEngine(), args.host,
                   args.port, allowed_hosts=allowed or None, **kwargs)
    except (ValueError, OSError, DataDirLockedError) as exc:
        msg = " ".join(str(exc).split())
        print(f"http_gateway: error: {msg}", file=sys.stderr)
        raise SystemExit(2)


if __name__ == "__main__":
    main()
