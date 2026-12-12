# Query Analytics
# Phase 12.1: Query performance tracking and analysis

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Set, Tuple
import math
from datetime import datetime, timedelta, timezone
from collections import defaultdict, deque
import copy
import threading
import re
import hashlib
import time




UNPARSEABLE_PATTERN = "<unparseable>"

_SQL_TOKEN_RE = re.compile(r"""
    (?P<ws>\s+)
  | (?P<lcomment>--[^\n]*)
  | (?P<bcomment>/\*.*?\*/)
  | (?P<badcomment>/\*)
  | (?P<dollar>\$(?P<tag>(?:[A-Za-z_]\w*)?)\$.*?\$(?P=tag)\$)
  | (?P<string>(?:[eEnNxXbB](?='))?'(?:[^'\\]|\\.|'')*')
  | (?P<qident>"(?:[^"]|"")*"|`(?:[^`]|``)*`)
  | (?P<number>0[xX]\w*|(?:\d+\.?\d*|\.\d+)(?:[eE][+-]?\d+)?\w*)
  | (?P<param>\?|\$\d+|:[^\W\d]\w*)
  | (?P<ident>[^\W\d]\w*)
  | (?P<op><=|>=|<>|!=|\|\||::|->>|->|[()+\-*/%,;=<>.!|&^~\[\]{}:@])
""", re.VERBOSE | re.DOTALL)

# Tokens after which a +/- sign belongs to the following number literal.
_SIGN_CONTEXT = frozenset((
    None, "(", ",", "=", "<", ">", "<=", ">=", "<>", "!=", "+", "-", "*", "/",
    "%", "||", "select", "where", "and", "or", "not", "values", "set", "in",
    "between", "when", "then", "else", "return", "like", "is", "by", "limit",
    "offset", "having", "on",
))
_NO_SPACE_BEFORE = frozenset((")", ",", ".", ";", "]"))
_NO_SPACE_AFTER = frozenset(("(", ".", "["))


def _normalize_sql(query: str) -> str:
    """Tokenize ``query`` and return a literal-free, whitespace-normalized
    pattern, or ``UNPARSEABLE_PATTERN`` if it cannot be fully lexed."""
    if not isinstance(query, str):
        return UNPARSEABLE_PATTERN
    toks: List[str] = []
    pos, n = 0, len(query)
    match = _SQL_TOKEN_RE.match
    while pos < n:
        m = match(query, pos)
        if m is None or m.lastgroup == "badcomment":
            return UNPARSEABLE_PATTERN
        pos = m.end()
        kind = m.lastgroup
        if kind == "tag":  # lastgroup reports inner group of dollar quote
            kind = "dollar"
        if kind in ("ws", "lcomment", "bcomment"):
            continue
        if kind in ("string", "dollar"):
            toks.append("?")
        elif kind == "number":
            if (toks and toks[-1] in ("-", "+")
                    and (toks[-2] if len(toks) > 1 else None) in _SIGN_CONTEXT):
                toks.pop()
            toks.append("?")
        elif kind == "ident":
            toks.append(m.group().lower())
        elif kind == "param":
            toks.append(m.group() if m.group()[0] == ":" else "?")
        else:
            toks.append(m.group())
    if not toks:
        return UNPARSEABLE_PATTERN
    # Collapse IN (?, ?, ...) to IN (?)
    out: List[str] = []
    i = 0
    while i < len(toks):
        t = toks[i]
        out.append(t)
        if t == "in" and i + 2 < len(toks) and toks[i + 1] == "(":
            j = i + 2
            while j < len(toks) and toks[j] in ("?", ","):
                j += 1
            if j < len(toks) and toks[j] == ")" and j > i + 2:
                out.extend(("(", "?", ")"))
                i = j + 1
                continue
        i += 1
    parts: List[str] = []
    prev = None
    for t in out:
        if parts and t not in _NO_SPACE_BEFORE and prev not in _NO_SPACE_AFTER:
            parts.append(" ")
        parts.append(t)
        prev = t
    return "".join(parts)


_TABLE_KEYWORDS = frozenset(("from", "join", "into", "update", "table"))
_TABLE_STOP = frozenset((
    "select", "where", "set", "values", "on", "using", "as", "if", "not",
    "exists", "only", "lateral", "(", "?", "unparseable",
))


def _sql_tokens(normalized: str) -> List[str]:
    """Split a ``_normalize_sql`` pattern back into tokens."""
    out: List[str] = []
    pos = 0
    while pos < len(normalized):
        m = _SQL_TOKEN_RE.match(normalized, pos)
        if m is None:
            return []
        pos = m.end()
        if m.lastgroup != "ws":
            out.append(m.group())
    return out


def _unquote(tok: str) -> str:
    if len(tok) >= 2 and tok[0] in "\"`" and tok[-1] == tok[0]:
        return tok[1:-1].replace(tok[0] * 2, tok[0])
    return tok


def _is_name(tok: str) -> bool:
    return bool(tok) and (tok[0] in "\"`" or tok[0].isalpha() or tok[0] == "_")


def extract_tables_and_indexes(query: str) -> Tuple[Set[str], List[str]]:
    """Best-effort extraction of table and index names from SQL text.

    Tables follow FROM/JOIN/INTO/UPDATE/TABLE (comma lists after FROM are
    followed; aliases skipped). Indexes come from CREATE/DROP INDEX names,
    ``ON t USING idx``-free hints ``USE|FORCE|IGNORE INDEX (a, b)``.
    CTE names are excluded from the table set.
    """
    normalized = query if query == UNPARSEABLE_PATTERN else _normalize_sql(query)
    if normalized == UNPARSEABLE_PATTERN:
        return set(), []
    toks = _sql_tokens(normalized)
    low = [t.lower() for t in toks]
    tables: Set[str] = set()
    indexes: List[str] = []
    ctes: Set[str] = set()
    n = len(toks)

    def name_at(i: int) -> Tuple[Optional[str], int]:
        """Read a possibly schema-qualified name at i; return (name, next)."""
        if i >= n or not _is_name(toks[i]) or low[i] in _TABLE_STOP:
            return None, i
        parts = [_unquote(toks[i])]
        i += 1
        while i + 1 < n and toks[i] == "." and _is_name(toks[i + 1]):
            parts.append(_unquote(toks[i + 1]))
            i += 2
        return ".".join(parts), i

    for i, t in enumerate(low):
        if t in ("with", "recursive", ",") and i + 2 < n and low[i + 2] == "as":
            nm, _ = name_at(i + 1)
            if nm:
                ctes.add(nm)
        if t in ("with", "recursive", ",") and i + 2 < n and low[i + 2] == "(":
            # WITH name(cols) AS (...)
            j = i + 2
            depth = 0
            while j < n:
                if toks[j] == "(":
                    depth += 1
                elif toks[j] == ")":
                    depth -= 1
                    if depth == 0:
                        break
                j += 1
            if j + 1 < n and low[j + 1] == "as":
                nm, _ = name_at(i + 1)
                if nm:
                    ctes.add(nm)

    # FROM inside function-call parentheses (EXTRACT(YEAR FROM d),
    # SUBSTRING(s FROM 2), TRIM(LEADING 'x' FROM s)) is not a table source.
    # A paren is a function call when preceded by a name and not opening a
    # subquery; the innermost paren decides.
    func_from: Set[int] = set()
    stack: List[bool] = []
    for k in range(n):
        if toks[k] == "(":
            is_sub = k + 1 < n and low[k + 1] in ("select", "with", "values")
            is_func = (not is_sub and k > 0 and _is_name(toks[k - 1])
                       and low[k - 1] not in ("from", "join", "in", "exists"))
            stack.append(is_func)
        elif toks[k] == ")":
            if stack:
                stack.pop()
        elif low[k] == "from" and stack and stack[-1]:
            func_from.add(k)

    i = 0
    while i < n:
        t = low[i]
        if i in func_from:
            i += 1
            continue
        if t == "index" and i > 0 and low[i - 1] in ("create", "drop", "unique"):
            j = i + 1
            while j < n and low[j] in ("if", "not", "exists", "concurrently"):
                j += 1
            nm, j2 = name_at(j)
            if nm and low[j] != "on":
                indexes.append(nm)
            if j2 < n and low[j2] == "on":
                tnm, _ = name_at(j2 + 1)
                if tnm:
                    tables.add(tnm)
            i = j2 if j2 > i else i + 1
            continue
        if t == "index" and i > 0 and low[i - 1] in ("use", "force", "ignore") \
                and i + 1 < n and toks[i + 1] == "(":
            j = i + 2
            while j < n and toks[j] != ")":
                if _is_name(toks[j]):
                    indexes.append(_unquote(toks[j]))
                j += 1
            i = j + 1
            continue
        if t in _TABLE_KEYWORDS:
            j = i + 1
            while j < n and low[j] in ("if", "not", "exists", "only"):
                j += 1
            while True:
                nm, j = name_at(j)
                if not nm:
                    break
                tables.add(nm)
                if t != "from" and t != "join":
                    break
                # skip alias: [AS] ident
                if j < n and low[j] == "as":
                    j += 1
                if j < n and _is_name(toks[j]) and low[j] not in _ALIAS_STOP:
                    j += 1
                if j < n and toks[j] == ",":
                    j += 1
                    continue
                break
            i = max(j, i + 1)
            continue
        i += 1
    tables -= ctes
    seen: Set[str] = set()
    indexes = [x for x in indexes if not (x in seen or seen.add(x))]
    return tables, indexes


_ALIAS_STOP = frozenset((
    "where", "join", "inner", "left", "right", "full", "outer", "cross",
    "natural", "on", "using", "group", "order", "having", "limit", "offset",
    "union", "intersect", "except", "set", "values", "select", "returning",
    "window", "fetch", "for", "use", "force", "ignore",
))


#: Stored query text is truncated to this many characters (AUD5-10).
MAX_QUERY_CHARS = 4096
#: Window arguments larger than this are clamped (no OverflowError).
MAX_WINDOW_SECONDS = 100 * 365 * 86400.0


def _check_duration(duration_ms: Any) -> None:
    """duration_ms must be a finite number >= 0 (ValueError, fixed text)."""
    if (isinstance(duration_ms, bool)
            or not isinstance(duration_ms, (int, float))
            or not math.isfinite(duration_ms) or duration_ms < 0):
        raise ValueError("duration_ms must be a finite number >= 0")


def _check_window(window_seconds: Any) -> float:
    """Validate a window and clamp it so cutoff arithmetic cannot overflow."""
    if (isinstance(window_seconds, bool)
            or not isinstance(window_seconds, (int, float))
            or (isinstance(window_seconds, float)
                and math.isnan(window_seconds))
            or window_seconds <= 0):
        raise ValueError("window_seconds must be a number > 0")
    return float(min(window_seconds, MAX_WINDOW_SECONDS))


def _cutoff(window_seconds: float) -> datetime:
    return datetime.now(timezone.utc) - timedelta(seconds=window_seconds)


def _as_utc(dt: datetime) -> datetime:
    """Return dt as timezone-aware UTC; naive values are taken to be UTC."""
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _nearest_rank(sorted_values: List[float], p: float) -> float:
    """Nearest-rank percentile: element at index ceil(p*n)-1."""
    n = len(sorted_values)
    if n == 0:
        return 0
    idx = max(0, min(n - 1, math.ceil(p * n) - 1))
    return sorted_values[idx]

@dataclass
class QueryMetrics:
    """Metrics for a single query execution."""
    query_id: str
    query: str
    normalized_query: str
    query_hash: str
    start_time: datetime
    end_time: datetime
    duration_ms: float
    rows_examined: int
    rows_returned: int
    tables_accessed: Set[str]
    indexes_used: List[str]
    cache_hit: bool
    user_id: Optional[str] = None
    client_ip: Optional[str] = None
    success: bool = True
    error: Optional[str] = None
    metadata: Dict[str, Any] = field(default_factory=dict)


@dataclass
class QueryPattern:
    """Aggregated statistics for a query pattern."""
    pattern_hash: str
    normalized_query: str
    execution_count: int = 0
    total_duration_ms: float = 0.0
    min_duration_ms: float = float('inf')
    max_duration_ms: float = 0.0
    avg_duration_ms: float = 0.0
    total_rows_examined: int = 0
    total_rows_returned: int = 0
    cache_hits: int = 0
    cache_misses: int = 0
    error_count: int = 0
    first_seen: Optional[datetime] = None
    last_seen: Optional[datetime] = None
    tables: Set[str] = field(default_factory=set)

    def update(self, metrics: QueryMetrics) -> None:
        """Update pattern stats with new execution."""
        self.execution_count += 1
        self.total_duration_ms += metrics.duration_ms
        self.min_duration_ms = min(self.min_duration_ms, metrics.duration_ms)
        self.max_duration_ms = max(self.max_duration_ms, metrics.duration_ms)
        self.avg_duration_ms = self.total_duration_ms / self.execution_count
        self.total_rows_examined += metrics.rows_examined
        self.total_rows_returned += metrics.rows_returned

        if metrics.cache_hit:
            self.cache_hits += 1
        else:
            self.cache_misses += 1

        if not metrics.success:
            self.error_count += 1

        if self.first_seen is None:
            self.first_seen = metrics.start_time
        self.last_seen = metrics.end_time

        self.tables.update(metrics.tables_accessed)


@dataclass
class SlowQueryEntry:
    """Entry in the slow query log."""
    query_id: str
    query: str
    duration_ms: float
    timestamp: datetime
    rows_examined: int
    user_id: Optional[str]
    explain_plan: Optional[str] = None


class SlowQueryLog:
    """Slow query logging and analysis.

    Tracks queries that exceed a duration threshold.
    """

    def __init__(
        self,
        threshold_ms: float = 1000.0,
        max_entries: int = 1000
    ):
        """Initialize slow query log.

        Args:
            threshold_ms: Queries slower than this are logged
            max_entries: Maximum log entries to keep
        """
        self.threshold_ms = threshold_ms
        self.max_entries = max_entries
        self._entries: List[SlowQueryEntry] = []
        self._lock = threading.RLock()

    def log(self, metrics: QueryMetrics, explain_plan: Optional[str] = None) -> bool:
        """Log a query if it's slow.

        Args:
            metrics: Query metrics
            explain_plan: Optional execution plan

        Returns:
            True if query was logged as slow
        """
        _check_duration(metrics.duration_ms)
        if metrics.duration_ms < self.threshold_ms:
            return False

        with self._lock:
            entry = SlowQueryEntry(
                query_id=metrics.query_id,
                query=metrics.query,
                duration_ms=metrics.duration_ms,
                timestamp=metrics.end_time,
                rows_examined=metrics.rows_examined,
                user_id=metrics.user_id,
                explain_plan=explain_plan
            )

            self._entries.append(entry)

            # Trim old entries
            if len(self._entries) > self.max_entries:
                self._entries = self._entries[-self.max_entries:]

            return True

    def get_entries(
        self,
        limit: int = 100,
        min_duration_ms: Optional[float] = None
    ) -> List[SlowQueryEntry]:
        """Get slow query entries.

        Args:
            limit: Maximum entries to return
            min_duration_ms: Filter by minimum duration

        Returns:
            List of slow query entries
        """
        with self._lock:
            entries = self._entries.copy()

        if min_duration_ms:
            entries = [e for e in entries if e.duration_ms >= min_duration_ms]

        return entries[-limit:]

    def get_stats(self) -> Dict[str, Any]:
        """Get slow query statistics.

        Returns:
            Statistics dict
        """
        with self._lock:
            if not self._entries:
                return {
                    "count": 0,
                    "threshold_ms": self.threshold_ms,
                }

            durations = [e.duration_ms for e in self._entries]

            return {
                "count": len(self._entries),
                "threshold_ms": self.threshold_ms,
                "avg_duration_ms": sum(durations) / len(durations),
                "max_duration_ms": max(durations),
                "min_duration_ms": min(durations),
            }

    def clear(self) -> None:
        """Clear the slow query log."""
        with self._lock:
            self._entries.clear()


class QueryAnalytics:
    """Query performance analytics.

    Tracks and analyzes query execution patterns to identify
    performance issues and optimization opportunities.

    Example:
        analytics = QueryAnalytics()

        # Record query execution
        metrics = QueryMetrics(
            query_id="q1",
            query="SELECT * FROM users WHERE active = 1",
            normalized_query="SELECT * FROM users WHERE active = ?",
            query_hash="abc123",
            start_time=start,
            end_time=end,
            duration_ms=15.5,
            rows_examined=1000,
            rows_returned=50,
            tables_accessed={"users"},
            indexes_used=["idx_active"],
            cache_hit=False
        )
        analytics.record(metrics)

        # Get top slow queries
        slow = analytics.get_slowest_patterns(limit=10)

        # Get query patterns
        patterns = analytics.get_patterns()
    """

    def __init__(
        self,
        slow_query_threshold_ms: float = 1000.0,
        max_patterns: int = 10000,
        retention_hours: int = 24
    ):
        """Initialize query analytics.

        Args:
            slow_query_threshold_ms: Threshold for slow queries
            max_patterns: Maximum query patterns to track
            retention_hours: How long to keep detailed metrics
        """
        self._slow_log = SlowQueryLog(threshold_ms=slow_query_threshold_ms)
        self._max_patterns = max_patterns
        self._retention_hours = retention_hours

        # Query patterns: hash -> QueryPattern
        self._patterns: Dict[str, QueryPattern] = {}

        # Recent query metrics (for time-window analysis)
        # AUD26-OBS-3: bounded deque (O(1) append); ``_evicted`` counts
        # metrics dropped off the front so windows can report truncation.
        self._max_recent = 10000
        self._recent_metrics: deque = deque(maxlen=self._max_recent)
        self._evicted = 0
        self._started_mono = time.monotonic()  # AUD26-OBS-3: partial_window

        # Aggregate counters
        self._total_queries = 0
        self._total_duration_ms = 0.0
        self._error_count = 0
        self._cache_hits = 0
        self._cache_misses = 0

        # Per-table stats
        self._table_stats: Dict[str, Dict[str, int]] = defaultdict(
            lambda: {"queries": 0, "rows": 0}
        )

        self._lock = threading.RLock()

    def record(self, metrics: QueryMetrics) -> None:
        """Record query execution metrics.

        Args:
            metrics: Query metrics to record
        """
        _check_duration(metrics.duration_ms)
        self._prepare(metrics)
        with self._lock:
            # Update aggregates
            self._total_queries += 1
            self._total_duration_ms += metrics.duration_ms

            if not metrics.success:
                self._error_count += 1

            if metrics.cache_hit:
                self._cache_hits += 1
            else:
                self._cache_misses += 1

            # Update table stats
            for table in metrics.tables_accessed:
                self._table_stats[table]["queries"] += 1
                self._table_stats[table]["rows"] += metrics.rows_examined

            # Update pattern stats
            pattern = self._patterns.get(metrics.query_hash)
            if pattern is None:
                pattern = QueryPattern(
                    pattern_hash=metrics.query_hash,
                    normalized_query=metrics.normalized_query
                )
                self._patterns[metrics.query_hash] = pattern

            pattern.update(metrics)

            # Store recent metrics
            if len(self._recent_metrics) >= self._max_recent:
                self._evicted += 1
            self._recent_metrics.append(metrics)

            # Trim old patterns if needed
            if len(self._patterns) > self._max_patterns:
                self._trim_patterns()

        # Log slow query
        self._slow_log.log(metrics)

    def _prepare(self, metrics: QueryMetrics) -> None:
        """Normalize the stored text and fill tables/indexes from it.

        Raw query text is never retained: ``query`` and ``normalized_query``
        are both replaced by the tokenizer output (idempotent on already
        normalized text) and ``query_hash`` is recomputed when the caller left
        it empty or it did not match. Empty ``tables_accessed`` /
        ``indexes_used`` are derived from the text.
        """
        raw = metrics.query if isinstance(metrics.query, str) and metrics.query \
            else metrics.normalized_query
        if isinstance(raw, str) and len(raw) > MAX_QUERY_CHARS:
            raw = raw[:MAX_QUERY_CHARS]
        normalized, qhash = self.normalize_query(raw)
        normalized = normalized[:MAX_QUERY_CHARS]
        if not metrics.tables_accessed or not metrics.indexes_used:
            tables, indexes = extract_tables_and_indexes(normalized)
            if not metrics.tables_accessed:
                metrics.tables_accessed = tables
            if not metrics.indexes_used:
                metrics.indexes_used = indexes
        metrics.query = normalized
        metrics.normalized_query = normalized
        metrics.query_hash = qhash
        if metrics.metadata is None:
            metrics.metadata = {}
        metrics.metadata["recorded_monotonic"] = time.monotonic()

    def _trim_patterns(self) -> None:
        """Remove least active patterns to stay under limit."""
        # Sort by last seen time, remove oldest
        sorted_patterns = sorted(
            self._patterns.items(),
            key=lambda x: _as_utc(x[1].last_seen or datetime.min)
        )

        # Remove oldest 10%
        remove_count = len(sorted_patterns) // 10
        for hash_key, _ in sorted_patterns[:remove_count]:
            del self._patterns[hash_key]

    def normalize_query(self, query: str) -> Tuple[str, str]:
        """Normalize a query and generate hash.

        A single-pass tokenizer drops comments and replaces every string,
        dollar-quoted and numeric literal with ``?``; only identifiers,
        keywords, quoted identifiers, parameters and operators survive. Any
        lexing failure (unterminated string/comment, unknown character)
        yields the fixed pattern ``<unparseable>`` — raw text is never kept.

        Args:
            query: SQL query

        Returns:
            Tuple of (normalized_query, hash)
        """
        normalized = _normalize_sql(query)
        query_hash = hashlib.sha256(normalized.encode()).hexdigest()[:16]
        return normalized, query_hash

    def get_patterns(
        self,
        min_executions: int = 1,
        sort_by: str = "execution_count"
    ) -> List[QueryPattern]:
        """Get query patterns.

        Args:
            min_executions: Minimum execution count filter
            sort_by: Sort field (execution_count, avg_duration_ms, total_duration_ms)

        Returns:
            List of query patterns
        """
        with self._lock:
            patterns = [
                p for p in self._patterns.values()
                if p.execution_count >= min_executions
            ]

        if sort_by == "execution_count":
            patterns.sort(key=lambda p: p.execution_count, reverse=True)
        elif sort_by == "avg_duration_ms":
            patterns.sort(key=lambda p: p.avg_duration_ms, reverse=True)
        elif sort_by == "total_duration_ms":
            patterns.sort(key=lambda p: p.total_duration_ms, reverse=True)

        return patterns

    def get_slowest_patterns(self, limit: int = 10) -> List[QueryPattern]:
        """Get patterns with highest average duration.

        Args:
            limit: Maximum patterns to return

        Returns:
            List of slowest query patterns
        """
        patterns = self.get_patterns(sort_by="avg_duration_ms")
        return patterns[:limit]

    def get_most_frequent_patterns(self, limit: int = 10) -> List[QueryPattern]:
        """Get most frequently executed patterns.

        Args:
            limit: Maximum patterns to return

        Returns:
            List of most frequent query patterns
        """
        patterns = self.get_patterns(sort_by="execution_count")
        return patterns[:limit]

    def get_high_impact_patterns(self, limit: int = 10) -> List[QueryPattern]:
        """Get patterns with highest total time (frequency * duration).

        Args:
            limit: Maximum patterns to return

        Returns:
            List of highest impact query patterns
        """
        patterns = self.get_patterns(sort_by="total_duration_ms")
        return patterns[:limit]

    def get_table_stats(self) -> Dict[str, Dict[str, int]]:
        """Get per-table access statistics.

        Returns:
            Dict of table -> {queries, rows}
        """
        with self._lock:
            return {t: dict(v) for t, v in self._table_stats.items()}

    def get_recent_metrics(
        self,
        limit: int = 100,
        min_duration_ms: Optional[float] = None
    ) -> List[QueryMetrics]:
        """Get recent query metrics.

        Args:
            limit: Maximum metrics to return
            min_duration_ms: Filter by minimum duration

        Returns:
            List of recent query metrics (deep copies)
        """
        with self._lock:
            metrics = list(self._recent_metrics)

        if min_duration_ms:
            metrics = [m for m in metrics if m.duration_ms >= min_duration_ms]

        return copy.deepcopy(metrics[-limit:])

    def _coverage_locked(self, window_seconds: float) -> Tuple[bool, float]:
        """Return (truncated, covered_seconds) for a wall-clock window.

        ``truncated`` is True when the bounded buffer has evicted metrics and
        the oldest retained one is inside the window, i.e. the window is only
        partly covered. The covered span is ``min(window, now - oldest
        retained)`` when truncated, else the full window (as before).
        """
        now = datetime.now(timezone.utc)
        oldest = _as_utc(self._recent_metrics[0].start_time) \
            if self._recent_metrics else None
        truncated = False
        if self._evicted and oldest is not None and \
                (now - oldest).total_seconds() < window_seconds:
            span = (now - oldest).total_seconds()
            return True, min(window_seconds, max(span, 1e-6))
        return False, window_seconds

    def get_throughput(self, window_seconds: int = 60) -> float:
        """Get query throughput (queries per second).

        Args:
            window_seconds: Time window to calculate

        Returns:
            Queries per second
        """
        window_seconds = _check_window(window_seconds)
        cutoff = _cutoff(window_seconds)

        with self._lock:
            recent = [m for m in self._recent_metrics if _as_utc(m.start_time) >= cutoff]
            _, covered = self._coverage_locked(window_seconds)

        if not recent:
            return 0.0

        return len(recent) / covered

    def get_latency_percentiles(
        self,
        window_seconds: int = 300
    ) -> Dict[str, float]:
        """Get latency percentiles.

        Args:
            window_seconds: Time window to analyze

        Returns:
            Dict of percentile -> latency_ms
        """
        window_seconds = _check_window(window_seconds)
        cutoff = _cutoff(window_seconds)

        with self._lock:
            recent = [m for m in self._recent_metrics if _as_utc(m.start_time) >= cutoff]

        if not recent:
            return {"p50": 0, "p90": 0, "p95": 0, "p99": 0}

        durations = sorted([m.duration_ms for m in recent])
        n = len(durations)

        return {
            "p50": _nearest_rank(durations, 0.5),
            "p90": _nearest_rank(durations, 0.9),
            "p95": _nearest_rank(durations, 0.95),
            "p99": _nearest_rank(durations, 0.99),
        }

    def get_error_rate(self, window_seconds: int = 300) -> float:
        """Get error rate as a percentage.

        Args:
            window_seconds: Time window to analyze

        Returns:
            Error rate (0.0 to 1.0)
        """
        window_seconds = _check_window(window_seconds)
        cutoff = _cutoff(window_seconds)

        with self._lock:
            recent = [m for m in self._recent_metrics if _as_utc(m.start_time) >= cutoff]

        if not recent:
            return 0.0

        errors = sum(1 for m in recent if not m.success)
        return errors / len(recent)

    def get_window_summary(self, window_seconds: float = 300) -> Dict[str, Any]:
        """Summarize queries recorded in the last ``window_seconds``.

        Uses the monotonic time at which each query was recorded, so caller
        timestamps (naive/local/UTC) cannot shift queries out of the window.

        Returns:
            Dict with ``queries``, ``errors``, ``slow``, ``error_rate``,
            ``slow_ratio``, ``slow_threshold_ms``, ``truncated`` (the bounded
            buffer evicted queries still inside the window) and
            ``window_covered_s`` (seconds the counts actually cover).
        """
        window_seconds = _check_window(window_seconds)
        now = time.monotonic()
        cutoff = now - window_seconds
        with self._lock:
            recent = [m for m in self._recent_metrics
                      if (m.metadata or {}).get("recorded_monotonic", cutoff) >= cutoff]
            oldest = (self._recent_metrics[0].metadata or {}).get(
                "recorded_monotonic") if self._recent_metrics else None
            truncated = bool(self._evicted) and oldest is not None and oldest >= cutoff
            # AUD26-OBS-3 (principal decision 2026-11-16): counts are never
            # rescaled by uptime; window_covered_s / partial_window only
            # report how much of the window the data can cover.
            covered = min(window_seconds, max(now - oldest, 0.0)) \
                if truncated else window_seconds
            partial = truncated or (now - self._started_mono) < window_seconds
        threshold = self._slow_log.threshold_ms
        total = len(recent)
        errors = sum(1 for m in recent if not m.success)
        slow = sum(1 for m in recent if m.duration_ms >= threshold)
        return {
            "queries": total,
            "errors": errors,
            "slow": slow,
            "error_rate": errors / total if total else 0.0,
            "slow_ratio": slow / total if total else 0.0,
            "slow_threshold_ms": threshold,
            "truncated": truncated,
            "window_covered_s": covered,
            "partial_window": partial,
        }

    def get_cache_hit_rate(self, window_seconds: int = 300) -> float:
        """Get cache hit rate.

        Args:
            window_seconds: Time window to analyze

        Returns:
            Cache hit rate (0.0 to 1.0)
        """
        window_seconds = _check_window(window_seconds)
        cutoff = _cutoff(window_seconds)

        with self._lock:
            recent = [m for m in self._recent_metrics if _as_utc(m.start_time) >= cutoff]

        if not recent:
            return 0.0

        hits = sum(1 for m in recent if m.cache_hit)
        return hits / len(recent)

    @property
    def slow_query_log(self) -> SlowQueryLog:
        """Get the slow query log."""
        return self._slow_log

    def get_stats(self) -> Dict[str, Any]:
        """Get comprehensive analytics statistics.

        Returns:
            Statistics dict
        """
        with self._lock:
            return {
                "total_queries": self._total_queries,
                "total_duration_ms": self._total_duration_ms,
                "avg_duration_ms": (
                    self._total_duration_ms / self._total_queries
                    if self._total_queries > 0 else 0
                ),
                "error_count": self._error_count,
                "error_rate": (
                    self._error_count / self._total_queries
                    if self._total_queries > 0 else 0
                ),
                "cache_hits": self._cache_hits,
                "cache_misses": self._cache_misses,
                "cache_hit_rate": (
                    self._cache_hits / (self._cache_hits + self._cache_misses)
                    if (self._cache_hits + self._cache_misses) > 0 else 0
                ),
                "unique_patterns": len(self._patterns),
                "recent_metrics_count": len(self._recent_metrics),
                "recent_metrics_evicted": self._evicted,
                "truncated": bool(self._evicted),
                "window_covered_s": (
                    (datetime.now(timezone.utc)
                     - _as_utc(self._recent_metrics[0].start_time)).total_seconds()
                    if self._recent_metrics else 0.0),
                "slow_queries": self._slow_log.get_stats(),
            }

    def clear(self) -> None:
        """Clear all analytics data."""
        with self._lock:
            self._patterns.clear()
            self._recent_metrics.clear()
            self._evicted = 0
            self._table_stats.clear()
            self._total_queries = 0
            self._total_duration_ms = 0.0
            self._error_count = 0
            self._cache_hits = 0
            self._cache_misses = 0

        self._slow_log.clear()
