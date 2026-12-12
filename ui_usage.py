"""UI2-5a: in-memory gateway usage counters (phase A, no persistence).

``UsageMeter`` keeps a lock-protected dict keyed
``(principal, hour_bucket, table | "unattributed")`` with the counters
``requests, sql_statements, latency_total_ms, latency_max_ms, rows_returned,
errors``. Everything is "since process start" (``epoch`` changes on every
process start); durable history arrives with UI2-5c.

Privacy rules (WEB_UI_V2.md section 11):
* SQL text and parameters are NEVER stored. ``table_for_sql`` derives at most
  one table name with the strict ``ui_observe.tables_in_pattern`` extractor
  and the text is dropped immediately.
* Unparseable SQL, statements naming several tables, tables that do not
  exist (per a table list cached for ``KNOWN_TABLES_TTL`` s) and any ``__``
  internal table are counted under ``unattributed``; names are stored in
  their canonical case.
* Each principal owns at most ``MAX_KEYS_PER_PRINCIPAL`` keys, then its own
  ``(principal, 0, "overflow")`` key.
* After ``MAX_KEYS`` distinct keys new keys fold into one ``overflow`` key
  (principal, hour and table all ``"overflow"``), so memory stays bounded.
"""

from collections import OrderedDict
from typing import Any, Dict, Optional, Tuple
import secrets
import threading
import time

import ui_observe

UNATTRIBUTED = "unattributed"
OVERFLOW = "overflow"
ANONYMOUS = "anonymous"
MAX_KEYS = 50000
# One principal may own at most this many keys; beyond it, its new keys fold
# into its own (principal, 0, "overflow") key so it cannot exhaust MAX_KEYS.
MAX_KEYS_PER_PRINCIPAL = 2000
KNOWN_TABLES_TTL = 5.0
MAX_LAST_READ_PER_PRINCIPAL = 1000
MAX_LAST_READ_PRINCIPALS = 1000
COUNTERS = ("requests", "sql_statements", "latency_total_ms", "latency_max_ms",
            "rows_returned", "errors")
LABEL = "since process start"

Key = Tuple[str, int, str]


def hour_bucket(ts: Optional[float] = None) -> int:
    """Epoch seconds of the start of the UTC hour containing ``ts``."""
    t = time.time() if ts is None else ts
    return int(t // 3600) * 3600


def table_for_sql(sql: Any, known: Optional[Dict[str, str]] = None) -> str:
    """Single EXISTING user table named by ``sql``, else ``unattributed``.

    ``known`` maps lower-cased names to canonical table names (see
    ``UsageMeter.set_known_tables``); a name not in it (non-existent table,
    or no table list yet) is never used as a key, so user-chosen text is not
    retained and case variants collapse to one key. Never raises; the text
    is not retained. Literals are stripped before the strict extractor runs.
    """
    try:
        if not isinstance(sql, str) or not known:
            return UNATTRIBUTED
        tables = ui_observe.tables_in_pattern(ui_observe.strip_literals(sql))
        if not tables or len(tables) != 1:
            return UNATTRIBUTED
        (t,) = tuple(tables)
        if not isinstance(t, str):
            return UNATTRIBUTED
        canon = known.get(t.lower())
        if not isinstance(canon, str) or canon.startswith("__"):
            return UNATTRIBUTED
        return canon
    except Exception:
        return UNATTRIBUTED


class UsageMeter:
    """Thread-safe bounded usage counters (in memory, since process start)."""

    def __init__(self, max_keys: int = MAX_KEYS,
                 max_keys_per_principal: int = MAX_KEYS_PER_PRINCIPAL) -> None:
        """Create an empty meter with a fresh epoch id."""
        self._lock = threading.Lock()
        self._data: Dict[Key, Dict[str, float]] = {}
        self._per_principal: Dict[str, int] = {}
        self._max_keys = int(max_keys)
        self._max_per_principal = int(max_keys_per_principal)
        self._known: Optional[Dict[str, str]] = None
        self._known_at = 0.0
        self._last_read: Dict[str, float] = {}
        # principal -> (table -> ts); each inner map capped on its own (oldest
        # table first), the outer map evicts whole least-recently-active principals.
        self._last_read_by: "OrderedDict[str, OrderedDict[str, float]]" = OrderedDict()
        self.epoch = secrets.token_hex(8)
        self.started = time.time()
        self.overflowed = 0

    def known_tables_stale(self, ttl: float = KNOWN_TABLES_TTL) -> bool:
        """True when the cached table list is missing or older than ``ttl`` s."""
        return self._known is None or time.monotonic() - self._known_at > ttl

    def set_known_tables(self, tables: Any) -> None:
        """Replace the cached set of existing table names (case-normalised)."""
        known = {t.lower(): t for t in (tables or []) if isinstance(t, str)}
        self._known, self._known_at = known, time.monotonic()

    def record(self, principal: Optional[str], *, latency_ms: float = 0.0,
               error: bool = False, rows: int = 0, sql: Any = None,
               ts: Optional[float] = None) -> None:
        """Count one request. ``sql`` (if any) is only used for attribution.

        Args:
            principal: user name, or None for unauthenticated/no-auth requests.
            latency_ms: request latency in milliseconds.
            error: True when the response status was >= 400.
            rows: number of rows returned in the response.
            sql: SQL text the request executed (counts one sql_statement;
                used only to pick the table key, never stored).
            ts: timestamp override (tests).
        """
        is_sql = sql is not None
        table = table_for_sql(sql, self._known) if is_sql else UNATTRIBUTED
        del sql  # never retained
        user = principal if isinstance(principal, str) and principal else ANONYMOUS
        try:
            lat = max(0.0, float(latency_ms))
        except (TypeError, ValueError):
            lat = 0.0
        nrows = rows if isinstance(rows, int) and not isinstance(rows, bool) and rows > 0 else 0
        user = user[:128]
        key: Key = (user, hour_bucket(ts), table)
        with self._lock:
            c = self._data.get(key)
            if c is None:
                if self._per_principal.get(user, 0) >= self._max_per_principal:
                    self.overflowed += 1
                    key = (user, 0, OVERFLOW)
                    c = self._data.get(key)
                if c is None and len(self._data) >= self._max_keys:
                    self.overflowed += 1
                    key = (OVERFLOW, 0, OVERFLOW)
                    c = self._data.get(key)
                if c is None:
                    c = dict.fromkeys(COUNTERS, 0)
                    self._data[key] = c
                    if key[2] != OVERFLOW:
                        self._per_principal[user] = self._per_principal.get(user, 0) + 1
            c["requests"] += 1
            if is_sql:
                c["sql_statements"] += 1
            c["latency_total_ms"] += lat
            if lat > c["latency_max_ms"]:
                c["latency_max_ms"] = lat
            c["rows_returned"] += nrows
            if is_sql and table not in (UNATTRIBUTED, OVERFLOW) and not error:
                now = time.time() if ts is None else float(ts)
                self._last_read[table] = now
                mine = self._last_read_by.pop(user, None)
                if mine is None:
                    mine = OrderedDict()
                self._last_read_by[user] = mine  # most recently active last
                mine.pop(table, None)
                mine[table] = now
                while len(mine) > MAX_LAST_READ_PER_PRINCIPAL:
                    mine.popitem(last=False)
                while len(self._last_read_by) > MAX_LAST_READ_PRINCIPALS:
                    self._last_read_by.popitem(last=False)
            if error:
                c["errors"] += 1

    def snapshot(self) -> Dict[str, Any]:
        """Copy of all counters plus epoch/label metadata."""
        with self._lock:
            rows = [{"principal": k[0], "hour": k[1], "table": k[2], **dict(v)}
                    for k, v in self._data.items()]
            overflowed = self.overflowed
        return {"epoch": self.epoch, "label": LABEL, "started": self.started,
                "keys": len(rows), "overflowed": overflowed, "rows": rows}

    def last_read(self, principal: Optional[str] = None) -> Dict[str, float]:
        """table -> last attributed SQL read time; only ``principal``'s reads if given."""
        with self._lock:
            if principal is None:
                return dict(self._last_read)
            return dict(self._last_read_by.get(principal) or {})

    def __len__(self) -> int:
        with self._lock:
            return len(self._data)



# ── UI2-5b: read-side aggregation for /ui-api/usage/* ──────────────────────

CACHE_TTL = 60.0
CACHE_MAX = 512
TOP_TABLES = 200


class UsageCache:
    """Small TTL cache; the caller's key MUST include the viewer identity."""

    def __init__(self, ttl: float = CACHE_TTL, max_entries: int = CACHE_MAX) -> None:
        """Create an empty cache."""
        self._lock = threading.Lock()
        self._data: Dict[Any, Tuple[float, Any]] = {}
        self._ttl = float(ttl)
        self._max = int(max_entries)

    def get_or_compute(self, key: Any, fn: Any) -> Any:
        """Cached value for ``key`` (younger than ttl), else ``fn()`` stored."""
        now = time.monotonic()
        with self._lock:
            hit = self._data.get(key)
            if hit is not None and now - hit[0] < self._ttl:
                return hit[1]
        value = fn()
        with self._lock:
            if len(self._data) >= self._max:
                for k in [k for k, (t, _) in self._data.items() if now - t >= self._ttl]:
                    del self._data[k]
                if len(self._data) >= self._max:
                    self._data.clear()
            self._data[key] = (now, value)
        return value

    def clear(self) -> None:
        """Drop every entry (tests)."""
        with self._lock:
            self._data.clear()


def storage_kind(db: Any) -> str:
    """'memory' | 'file' | 'lsm' | 'btree' | other, from the storage class."""
    try:
        storage = db._registry.storage
        cls = type(getattr(storage, "_default", storage)).__name__
    except Exception:
        return "unknown"
    if "File" in cls:
        return "file"
    if "LSM" in cls:
        return "lsm"
    if "BTree" in cls:
        return "btree"
    if "InProcess" in cls or "Memory" in cls:
        return "memory"
    return cls.lower()


def _int_or_none(v: Any) -> Optional[int]:
    return v if isinstance(v, int) and not isinstance(v, bool) and v >= 0 else None


def table_storage(db: Any, table: str, kind: str) -> Dict[str, Any]:
    """Rows / bytes / engine of one table; every field may be None."""
    out: Dict[str, Any] = {"rows": None, "bytes": None, "bytes_estimate": None,
                           "engine": None, "rows_restricted": False}
    try:
        st = db._registry.storage.get_table_stats(table) or {}
        out["rows"] = _int_or_none(st.get("row_count"))
        b = _int_or_none(st.get("total_size_bytes"))
        # The memory engine has no storage footprint: report only an estimate.
        if kind == "memory":
            out["bytes_estimate"] = b
        else:
            out["bytes"] = b
    except Exception:
        pass
    try:
        eng = db.get_table_engine(table)
        out["engine"] = eng if isinstance(eng, str) else None
    except Exception:
        pass
    return out


def _sum_counters(rows: Any) -> Dict[str, float]:
    tot: Dict[str, float] = dict.fromkeys(COUNTERS, 0)
    for r in rows:
        for c in COUNTERS:
            if c == "latency_max_ms":
                tot[c] = max(tot[c], r.get(c, 0))
            else:
                tot[c] += r.get(c, 0)
    tot["latency_total_ms"] = round(tot["latency_total_ms"], 3)
    tot["latency_max_ms"] = round(tot["latency_max_ms"], 3)
    return tot


def _meta(meter: UsageMeter) -> Dict[str, Any]:
    return {"epoch": meter.epoch, "label": LABEL, "started": meter.started,
            "units": "proxy units, not money", "cache_ttl_s": int(CACHE_TTL),
            "generated": time.time()}


def _per_table(rows: Any, visible: Any) -> list:
    """Counters by table, only for visible tables (others fold into unattributed)."""
    by: Dict[str, list] = {}
    for r in rows:
        t = r["table"] if r["table"] in visible else UNATTRIBUTED
        by.setdefault(t, []).append(r)
    return [{"table": t, **_sum_counters(rs)} for t, rs in sorted(by.items())]


def summary(meter: UsageMeter, visible: Any, storage: Dict[str, Dict[str, Any]],
            kind: str, admin: bool = True,
            principal: Optional[str] = None) -> Dict[str, Any]:
    """Counters plus storage over visible tables.

    Admin: global totals. Non-admin: totals of ``principal`` only (same as /me).
    """
    snap = meter.snapshot()
    rows = snap["rows"]
    if not admin:
        rows = [r for r in rows if r["principal"] == principal]
    total = _sum_counters(rows)
    principals = {r["principal"] for r in rows if r["principal"] != OVERFLOW}
    bytes_known = [s["bytes"] for s in storage.values() if s["bytes"] is not None]
    est = [s["bytes_estimate"] for s in storage.values() if s["bytes_estimate"] is not None]
    rcount = [s["rows"] for s in storage.values() if s["rows"] is not None]
    return {**_meta(meter), "totals": total, "scope": "all" if admin else "self",
            "principal_count": len(principals) if admin else None,
            "prices_configured": False,
            "storage": {"kind": kind, "tables": len(visible),
                        "bytes": sum(bytes_known) if bytes_known else None,
                        "bytes_estimate": sum(est) if est else None,
                        "rows": sum(rcount) if rcount else None}}


def principal_usage(meter: UsageMeter, principal: str, visible: Any) -> Dict[str, Any]:
    """Counters of one principal, with a per-table split over visible tables."""
    rows = [r for r in meter.snapshot()["rows"] if r["principal"] == principal]
    return {"principal": principal, "totals": _sum_counters(rows),
            "tables": _per_table(rows, visible)}


def me(meter: UsageMeter, principal: str, visible: Any) -> Dict[str, Any]:
    """The viewer's own usage."""
    return {**_meta(meter), **principal_usage(meter, principal, visible)}


def principals(meter: UsageMeter, visible: Any, only: Optional[str] = None) -> Dict[str, Any]:
    """Per-principal totals (``only`` restricts to one principal)."""
    rows = meter.snapshot()["rows"]
    names = sorted({r["principal"] for r in rows})
    if only is not None:
        names = [only]
    out = []
    for n in names:
        pr = [r for r in rows if r["principal"] == n]
        out.append({"principal": n, **_sum_counters(pr)})
    return {**_meta(meter), "scope": "self" if only is not None else "all",
            "principals": out}


def restrict(entry: Dict[str, Any]) -> Dict[str, Any]:
    """Copy of a storage entry with row/byte figures hidden (RLS table, non-admin)."""
    out = dict(entry)
    out.update(rows=None, bytes=None, bytes_estimate=None, rows_restricted=True)
    return out


def tables(meter: UsageMeter, storage: Dict[str, Dict[str, Any]],
           kind: str, last_read_of: Optional[str] = None) -> Dict[str, Any]:
    """Per visible table: rows, bytes, engine, last read, idle flag.

    ``last_read_of``: report only that principal's reads (non-admin viewers).
    """
    last = meter.last_read(last_read_of)
    out = []
    for t in sorted(storage):
        s = storage[t]
        lr = last.get(t)
        out.append({"table": t, **s, "rows_per_day": None,
                    "last_read": lr, "idle": lr is None})
    out.sort(key=lambda r: -(r["bytes"] if r["bytes"] is not None
                             else (r["bytes_estimate"] or 0)))
    return {**_meta(meter), "available": True, "storage_kind": kind, "tables": out[:TOP_TABLES],
            "truncated": len(out) > TOP_TABLES,
            "rows_per_day_note": "needs durable history (UI2-5c)"}


def engines(meter: UsageMeter, storage: Dict[str, Dict[str, Any]], kind: str,
            blob: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    """Per-engine totals over visible tables; blob dedup savings when present."""
    by: Dict[str, Dict[str, Any]] = {}
    for s in storage.values():
        e = s["engine"] or "unknown"
        d = by.setdefault(e, {"engine": e, "tables": 0, "rows": None, "bytes": None,
                              "bytes_estimate": None})
        d["tables"] += 1
        for f in ("rows", "bytes", "bytes_estimate"):
            if s[f] is not None:
                d[f] = (d[f] or 0) + s[f]
    savings = None
    if isinstance(blob, dict):
        savings = {"dedup_bytes_saved": _int_or_none(blob.get("bytes_saved")),
                   "dedup_ratio": blob.get("dedup_ratio")
                   if isinstance(blob.get("dedup_ratio"), (int, float)) else None,
                   "blob_bytes": _int_or_none(blob.get("total_blob_bytes")),
                   "chunk_bytes": _int_or_none(blob.get("total_chunk_bytes"))}
    return {**_meta(meter), "available": True, "storage_kind": kind,
            "engines": sorted(by.values(), key=lambda d: d["engine"]),
            "blob_savings": savings}
