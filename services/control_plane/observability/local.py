# Local Observability Service Implementation

import bisect
import copy
import hmac
import ipaddress
import json
import math
import re
import threading
import time
import uuid
from typing import Any, Dict, List, Optional
from collections import deque
from services.control_plane.observability.interface import ObservabilityService, MetricType


_PROM_NAME_RE = re.compile(r'^[a-zA-Z_:][a-zA-Z0-9_:]*$')
_PROM_LABEL_RE = re.compile(r'^[a-zA-Z_][a-zA-Z0-9_]*$')
_PROM_INVALID_CHARS = re.compile(r'[^a-zA-Z0-9_:]')
_LABEL_INVALID_CHARS = re.compile(r'[^a-zA-Z0-9_]')
# Line breakers other than \n (escaped separately) become U+FFFD so no
# line-oriented consumer can split a sample.
_CTRL_RE = re.compile('[\x00-\x09\x0b-\x1f\x7f\x85\u2028\u2029]')

# Hard bounds (AUD7-10). Instance attributes can lower or raise them.
MAX_METRIC_NAMES = 10000
MAX_SERIES_PER_METRIC = 1000
MAX_TAGS_PER_SERIES = 32
MAX_NAME_LEN = 256
MAX_LABEL_VALUE_LEN = 1024
MAX_ENTRIES_PER_METRIC = 10000
# Global bounds so the worst case stays well under ~100 MB (measured in
# tests/test_observability_hardening.py::test_worst_case_memory):
#   raw entries: 100k total (oldest-first eviction across all names)
#   series:      10k total tag sets across all metrics, each tag set <= 1 KiB
MAX_TOTAL_ENTRIES = 100000
MAX_TOTAL_SERIES = 10000
MAX_TAGSET_BYTES = 1024
MAX_HISTOGRAMS = 1000
MAX_HISTOGRAM_BUCKETS = 128
MAX_ACTIVE_TRACES = 10000
ACTIVE_TRACE_TTL_S = 3600.0
PROMETHEUS_MAX_WORKERS = 4
# Stored-string caps (AUD7-10 round 3). Worst case for retained text:
#   completed traces: max_traces (1000) x error <= 1 KiB (+ marker)
#   logs:             10000 x (message <= 4 KiB chars + metadata JSON
#                     <= 4 KiB, <= 64 nodes) + level <= 32 chars
MAX_ERROR_LEN = 1024
MAX_LOG_MESSAGE_LEN = 4096
MAX_LOG_METADATA_BYTES = 4096
MAX_LOG_METADATA_NODES = 64
MAX_LOG_LEVEL_LEN = 32
TRUNCATED_MARKER = '...[truncated]'
# Exposition names a histogram family emits besides its own name.
_HIST_SUFFIXES = ('_count', '_sum', '_bucket')


def _check_limit(limit: Any) -> int:
    """Validate a result limit: a real int >= 0 (bool refused) (AUD26-OBS-6)."""
    if isinstance(limit, bool) or not isinstance(limit, int) or limit < 0:
        raise ValueError("limit must be an int >= 0")
    return limit


def _check_opt_str(value: Any, what: str) -> Optional[str]:
    """Validate an optional string filter (AUD26-OBS-6)."""
    if value is not None and not isinstance(value, str):
        raise ValueError(f"{what} must be a string")
    return value


def _truncate(text: Any, limit: int) -> str:
    text = str(text)
    if len(text) <= limit:
        return text
    return text[:limit] + TRUNCATED_MARKER


def _count_nodes(obj: Any, budget: int) -> int:
    """Count JSON nodes in ``obj``, stopping once ``budget`` is exceeded."""
    n = 0
    stack = [obj]
    while stack and n <= budget:
        o = stack.pop()
        n += 1
        if isinstance(o, dict):
            stack.extend(o.values())
        elif isinstance(o, list):
            stack.extend(o)
    return n


def sanitize_metric_name(name: str) -> str:
    """Map an arbitrary name onto the Prometheus metric-name grammar.

    Args:
        name: Raw metric name.

    Returns:
        A name matching ``[a-zA-Z_:][a-zA-Z0-9_:]*``.
    """
    out = _PROM_INVALID_CHARS.sub('_', str(name)) or '_'
    if out[0].isdigit():
        out = '_' + out
    return out


def sanitize_label_name(name: str) -> str:
    """Map an arbitrary tag key onto the Prometheus label-name grammar.

    Args:
        name: Raw label name.

    Returns:
        A name matching ``[a-zA-Z_][a-zA-Z0-9_]*`` (``__`` prefix stripped,
        it is reserved by Prometheus).
    """
    out = _LABEL_INVALID_CHARS.sub('_', str(name)) or '_'
    if out[0].isdigit():
        out = '_' + out
    if out.startswith('__'):
        out = 'l' + out
    return out


def escape_label_value(value: Any) -> str:
    """Escape a label value per the Prometheus text exposition format.

    Backslash, double quote and line feed become ``\\``, ``\"`` and ``\n``.
    """
    return _CTRL_RE.sub('\ufffd', str(value).replace('\\', '\\\\')
                        .replace('"', '\\"').replace('\n', '\\n'))


def escape_help(text: str) -> str:
    """Escape HELP text (backslash and line feed only)."""
    return _CTRL_RE.sub('\ufffd', str(text).replace('\\', '\\\\').replace('\n', '\\n'))


def _fmt_value(value: float) -> str:
    if value != value:
        return 'NaN'
    if value == math.inf:
        return '+Inf'
    if value == -math.inf:
        return '-Inf'
    return repr(float(value))


def _is_loopback(host: str) -> bool:
    if host in ('localhost', 'localhost.'):
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


class InProcessObservabilityService(ObservabilityService):
    """In-process observability service with metrics and tracing.

    All shared state is guarded by one RLock. Metric names, series per
    metric, histograms and active traces are capped; drops are counted in
    ``get_stats()['dropped']``. Prometheus export is linear in the number
    of live series because per-series aggregates are maintained at record
    time.
    """

    def __init__(self, max_traces: int = 1000):
        """Initialize observability service.

        Args:
            max_traces: Maximum number of traces to keep
        """
        self._lock = threading.RLock()
        self._metrics = {}  # metric_name -> deque[entry] (bounded window)
        # metric_name -> {'type': str, 'series': {tag_key_tuple: value}}
        self._series: Dict[str, Dict[str, Any]] = {}
        self._traces = deque(maxlen=max_traces)  # Recent traces
        self._active_traces = {}  # trace_id -> trace_data (insertion == start order)
        self._max_traces = max_traces
        # name -> {'buckets': [...], 'bucket_counts': [...], 'sum': 0, 'count': 0}
        self._histograms = {}
        self._logs = deque(maxlen=10000)  # Log entries with timestamp, level, message
        self._prometheus_server = None
        self._prometheus_thread = None
        self._log_shipping = None
        self.max_metric_names = MAX_METRIC_NAMES
        self.max_series_per_metric = MAX_SERIES_PER_METRIC
        self.max_histograms = MAX_HISTOGRAMS
        self.max_active_traces = MAX_ACTIVE_TRACES
        self.active_trace_ttl_s = ACTIVE_TRACE_TTL_S
        self.max_total_entries = MAX_TOTAL_ENTRIES
        self.max_total_series = MAX_TOTAL_SERIES
        self._total_series = 0
        # Metric names in global record order; len(_entry_order) bounds the
        # live raw entries (<= max_total_entries). _stale counts tokens whose
        # entry already left its per-name window.
        self._entry_order: deque = deque()
        self._stale: Dict[str, int] = {}
        self._prom_owner: Dict[str, str] = {}  # exported name -> raw name
        self._dropped = {'metric_names': 0, 'series': 0, 'histograms': 0,
                         'active_traces_reaped': 0, 'entries_evicted': 0,
                         'trace_metrics': 0, 'log_metadata': 0}

    # ------------------------------------------------------------------ metrics

    @staticmethod
    def _check_name(name: Any, what: str = 'Metric') -> str:
        if not isinstance(name, str) or not name:
            raise ValueError(f"{what} name must be a non-empty string")
        if len(name) > MAX_NAME_LEN:
            raise ValueError(f"{what} name longer than {MAX_NAME_LEN} characters")
        return name

    @staticmethod
    def _norm_tags(tags: Optional[Dict[str, Any]]) -> Dict[str, str]:
        if not tags:
            return {}
        if not isinstance(tags, dict):
            raise ValueError("tags must be a dict")
        if len(tags) > MAX_TAGS_PER_SERIES:
            raise ValueError(f"too many tags (max {MAX_TAGS_PER_SERIES})")
        out = {}
        for k, v in tags.items():
            k = str(k)
            if not k or len(k) > MAX_NAME_LEN:
                raise ValueError("tag name must be 1..%d characters" % MAX_NAME_LEN)
            out[k] = str(v)[:MAX_LABEL_VALUE_LEN]
        if sum(len(k) + len(v) for k, v in out.items()) > MAX_TAGSET_BYTES:
            raise ValueError(f"tag set larger than {MAX_TAGSET_BYTES} characters")
        seen = set()
        for k in out:
            lk = sanitize_label_name(k)
            if lk in seen:
                raise ValueError(f"tag names collide after sanitising ({lk!r})")
            seen.add(lk)
        return out

    @staticmethod
    def _check_value(value: Any) -> float:
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise ValueError("Metric value must be a finite int or float")
        try:
            value = float(value)
        except OverflowError:
            raise ValueError("Metric value must be a finite int or float")
        if not math.isfinite(value):
            raise ValueError("Metric value must be a finite int or float")
        return value

    def _claim_prom_name_locked(self, raw: str, histogram: bool = False) -> Optional[str]:
        """Reserve every exposition name ``raw`` emits.

        A histogram ``h`` also reserves ``h_count``, ``h_sum`` and
        ``h_bucket``. Nothing is reserved unless every name is free.

        Returns:
            None on success, else the raw name owning a conflicting name.
        """
        prom = sanitize_metric_name(raw)
        names = [prom] + ([prom + s for s in _HIST_SUFFIXES] if histogram else [])
        for n in names:
            owner = self._prom_owner.get(n)
            if owner is not None and owner != raw:
                return owner
        for n in names:
            self._prom_owner[n] = raw
        return None

    def record_metric(self, name: str, value: float, metric_type: MetricType = MetricType.COUNTER,
                     tags: Optional[Dict[str, str]] = None) -> None:
        """Record a metric.

        Names and tag keys may contain any characters; they are mapped onto
        the Prometheus grammar at export. New metric names beyond
        ``max_metric_names`` and new tag sets beyond
        ``max_series_per_metric`` are dropped and counted.

        Args:
            name: Metric name
            value: Metric value
            metric_type: Type of metric (MetricType enum or plain string)
            tags: Optional tags/labels

        Raises:
            ValueError: empty/oversized name, non-numeric value, bad tags.
        """
        self._check_name(name)
        value = self._check_value(value)
        # Accept both enum and plain string values for backward compatibility
        if isinstance(metric_type, str):
            try:
                metric_type = MetricType(metric_type)
            except ValueError:
                metric_type = MetricType.COUNTER
        prom_type = 'gauge' if metric_type.value == 'gauge' else 'counter'
        if metric_type is MetricType.COUNTER and value < 0:
            # AUD26-OBS-8: counters are monotonic (Prometheus semantics);
            # histogram/summary observations may be negative.
            raise ValueError("counter increments must be >= 0")
        tags = self._norm_tags(tags)
        tag_key = tuple(sorted(tags.items()))
        with self._lock:
            agg = self._series.get(name)
            if agg is None:
                if name in self._histograms:
                    raise ValueError(f"'{name}' is already a histogram")
                if len(self._series) >= self.max_metric_names:
                    self._dropped['metric_names'] += 1
                    return
                owner = self._claim_prom_name_locked(name)
                if owner is not None:
                    raise ValueError(
                        f"metric name '{name}' collides with '{owner}' in the exposition")
                agg = {'type': prom_type, 'series': {}}
                self._series[name] = agg
                self._metrics[name] = deque()
            elif agg['type'] != prom_type:
                raise ValueError(f"metric '{name}' is a {agg['type']}, not a {prom_type}")
            series = agg['series']
            if tag_key not in series:
                if len(series) >= self.max_series_per_metric or \
                        self._total_series >= self.max_total_series:
                    self._dropped['series'] += 1
                    return
                self._total_series += 1
                agg.setdefault('tags', {})[tag_key] = tags
            if prom_type == 'gauge':
                series[tag_key] = value
            else:
                series[tag_key] = series.get(tag_key, 0.0) + value
            # Raw window entries share the canonical tag dict of the series.
            window = self._metrics[name]
            if len(window) >= MAX_ENTRIES_PER_METRIC:
                # Per-name window full: drop its oldest now and leave a stale
                # token in the global order, skipped when it reaches the head.
                window.popleft()
                self._stale[name] = self._stale.get(name, 0) + 1
            window.append({'timestamp': time.time(), 'value': value,
                           'type': metric_type.value, 'tags': agg['tags'][tag_key]})
            self._entry_order.append(name)
            while len(self._entry_order) > self.max_total_entries:
                victim = self._entry_order.popleft()
                if self._stale.get(victim):
                    self._stale[victim] -= 1
                    continue
                w = self._metrics.get(victim)
                if w:
                    w.popleft()
                    self._dropped['entries_evicted'] += 1

    def get_metrics(self, name: Optional[str] = None) -> Dict[str, Any]:
        """Get metrics.

        Args:
            name: Optional metric name filter

        Returns:
            Metrics data with aggregations over the recent-entry window
        """
        with self._lock:
            if name:
                if name not in self._metrics:
                    return {}
                entries = list(self._metrics[name])
                vals = [e['value'] for e in entries]
                return {
                    name: {
                        'count': len(entries),
                        'latest': copy.deepcopy(entries[-1]) if entries else None,
                        'sum': sum(vals),
                        'avg': sum(vals) / len(vals) if vals else 0,
                        'min': min(vals) if vals else 0,
                        'max': max(vals) if vals else 0,
                    }
                }

            result = {}
            for metric_name, entries in self._metrics.items():
                total = sum(e['value'] for e in entries)
                result[metric_name] = {
                    'count': len(entries),
                    'latest': copy.deepcopy(entries[-1]) if entries else None,
                    'sum': total,
                    'avg': total / len(entries) if entries else 0,
                }
            return result

    # ------------------------------------------------------------------ traces

    def _reap_active_traces_locked(self, now: float) -> None:
        """Drop active traces older than the TTL, then the oldest over the cap."""
        ttl = self.active_trace_ttl_s
        reaped = 0
        while self._active_traces:
            tid = next(iter(self._active_traces))
            t = self._active_traces[tid]
            if (ttl is not None and now - t['start_time'] > ttl) or \
                    len(self._active_traces) >= self.max_active_traces:
                del self._active_traces[tid]
                reaped += 1
            else:
                break
        self._dropped['active_traces_reaped'] += reaped

    def reap_active_traces(self) -> int:
        """Reap expired active traces now.

        Returns:
            Number of active traces reaped by this call.
        """
        with self._lock:
            before = self._dropped['active_traces_reaped']
            ttl = self.active_trace_ttl_s
            now = time.time()
            for tid in [k for k, t in self._active_traces.items()
                        if ttl is not None and now - t['start_time'] > ttl]:
                del self._active_traces[tid]
                self._dropped['active_traces_reaped'] += 1
            return self._dropped['active_traces_reaped'] - before

    def start_trace(self, operation: str, tags: Optional[Dict[str, str]] = None) -> str:
        """Start a trace span.

        Active traces older than ``active_trace_ttl_s`` are reaped, and the
        oldest is evicted when ``max_active_traces`` is reached.

        Args:
            operation: Operation name
            tags: Optional tags

        Returns:
            Trace ID
        """
        self._check_name(operation, 'Operation')
        trace_id = str(uuid.uuid4())
        now = time.time()
        trace_data = {
            'trace_id': trace_id,
            'operation': operation,
            'start_time': now,
            'tags': self._norm_tags(tags),
            'status': 'active',
        }
        with self._lock:
            self._reap_active_traces_locked(now)
            self._active_traces[trace_id] = trace_data
        return trace_id

    def end_trace(self, trace_id: str, success: bool = True, error: Optional[str] = None) -> None:
        """End a trace span.

        Args:
            trace_id: Trace ID
            success: Whether operation succeeded
            error: Optional error message (truncated to ``MAX_ERROR_LEN``
                characters plus a marker)

        The duration is recorded as ``operation.<op>.duration``. When that
        cannot be recorded (name too long, collision, type clash) the drop
        is counted in ``get_stats()['dropped']['trace_metrics']``; cap drops
        are counted under ``metric_names`` / ``series``.
        """
        with self._lock:
            trace_data = self._active_traces.pop(trace_id, None)
            if trace_data is None:
                return
            trace_data['end_time'] = time.time()
            trace_data['duration'] = trace_data['end_time'] - trace_data['start_time']
            trace_data['success'] = success
            trace_data['status'] = 'success' if success else 'error'
            if error:
                trace_data['error'] = _truncate(error, MAX_ERROR_LEN)
            self._traces.append(trace_data)

            name = f"operation.{trace_data['operation']}.duration"
            if len(name) > MAX_NAME_LEN:
                self._dropped['trace_metrics'] += 1
                return
            try:
                self.record_metric(name, trace_data['duration'], MetricType.HISTOGRAM,
                                   tags={'success': str(success)})
            except ValueError:
                self._dropped['trace_metrics'] += 1

    def get_traces(self, operation: Optional[str] = None, limit: int = 100) -> List[Dict[str, Any]]:
        """Get trace data.

        Args:
            operation: Optional operation filter
            limit: Maximum number of traces to return

        Returns:
            List of trace data (copies)

        Raises:
            ValueError: limit is not an int >= 0, or operation is not a str.
        """
        limit = _check_limit(limit)
        operation = _check_opt_str(operation, 'operation')
        with self._lock:
            traces = list(self._traces)

        if operation:
            traces = [t for t in traces if t['operation'] == operation]

        # Return most recent first
        traces.reverse()
        return copy.deepcopy(traces[:limit])

    def get_stats(self) -> Dict[str, Any]:
        """Get observability statistics.

        Returns:
            Statistics, including ``dropped`` counters for the caps.
        """
        with self._lock:
            completed_traces = list(self._traces)
            n_active = len(self._active_traces)
            n_metrics = len(self._series)
            dropped = dict(self._dropped)
        total_traces = len(completed_traces) + n_active
        successful = sum(1 for t in completed_traces if t.get('success', False))
        success_rate = successful / len(completed_traces) if completed_traces else 0.0

        durations_by_op: Dict[str, List[float]] = {}
        for trace in completed_traces:
            if 'duration' in trace:
                durations_by_op.setdefault(trace['operation'], []).append(trace['duration'])
        avg_durations = {op: sum(d) / len(d) for op, d in durations_by_op.items() if d}

        return {
            'total_metrics': n_metrics,
            'total_traces': total_traces,
            'active_traces': n_active,
            'completed_traces': len(completed_traces),
            'success_rate': success_rate,
            'avg_durations_by_operation': avg_durations,
            'dropped': dropped,
        }

    # ------------------------------------------------------------- prometheus

    def export_prometheus_format(self) -> str:
        """Export all metrics in Prometheus text exposition format.

        Metric and label names are mapped onto the Prometheus grammar, label
        values are escaped (``\\``, ``"``, newline), and HELP text is
        escaped. Colliding names are refused at record time. Runs in
        time linear in the number of live series.

        Returns:
            Metrics formatted as Prometheus text exposition.
        """
        with self._lock:
            metrics = [(n, a['type'], list(a['series'].items()))
                       for n, a in self._series.items()]
            hists = [(n, list(h['buckets']), list(h['bucket_counts']), h['sum'], h['count'])
                     for n, h in self._histograms.items()]

        # prom_name -> (help, type, {label_text: value})
        merged: Dict[str, Any] = {}
        for raw, mtype, series in metrics:
            prom = sanitize_metric_name(raw)
            prom_type = 'gauge' if mtype == 'gauge' else 'counter'
            slot = merged.get(prom)
            if slot is None:
                slot = merged[prom] = [raw, prom_type, {}]
            out = slot[2]
            for tag_key, value in series:
                labels = {}
                for k, v in tag_key:
                    labels[sanitize_label_name(k)] = escape_label_value(v)
                label_text = ','.join(f'{k}="{v}"' for k, v in sorted(labels.items()))
                if prom_type == 'counter' and slot[1] == 'counter':
                    out[label_text] = out.get(label_text, 0.0) + value
                else:
                    out[label_text] = value

        lines = []
        hist_names = {sanitize_metric_name(n) for n, *_ in hists}
        for prom in sorted(merged):
            if prom in hist_names:
                continue  # histogram family wins on a name collision
            raw, prom_type, out = merged[prom]
            lines.append(f"# HELP {prom} {escape_help(raw)}")
            lines.append(f"# TYPE {prom} {prom_type}")
            for label_text in sorted(out):
                v = _fmt_value(out[label_text])
                if label_text:
                    lines.append(f"{prom}{{{label_text}}} {v}")
                else:
                    lines.append(f"{prom} {v}")

        seen = set()
        for raw, buckets, counts, total_sum, total_count in sorted(hists):
            prom = sanitize_metric_name(raw)
            if prom in seen:
                continue
            seen.add(prom)
            lines.append(f"# HELP {prom} {escape_help(raw)}")
            lines.append(f"# TYPE {prom} histogram")
            cumulative = 0
            for boundary, c in zip(buckets, counts):
                cumulative += c
                lines.append(f'{prom}_bucket{{le="{_fmt_value(boundary)}"}} {cumulative}')
            lines.append(f'{prom}_bucket{{le="+Inf"}} {total_count}')
            lines.append(f"{prom}_sum {_fmt_value(total_sum)}")
            lines.append(f"{prom}_count {total_count}")

        lines.append("")  # Trailing newline
        return "\n".join(lines)

    def create_histogram(self, name: str, buckets: List[float]) -> None:
        """Create a histogram metric with specified bucket boundaries.

        Only per-bucket counts, sum and count are kept (no raw observations).

        Args:
            name: Histogram metric name.
            buckets: Upper-bound bucket boundaries (finite numbers).

        Raises:
            ValueError: bad name/buckets, the histogram cap is reached, or the
                histogram exists with different buckets (AUD26-OBS-7).
                Re-creating with identical buckets is a no-op; use
                ``reset_histogram`` to zero counts.
        """
        self._check_name(name, 'Histogram')
        try:
            bounds = sorted({float(b) for b in buckets})
        except (TypeError, ValueError):
            raise ValueError("Histogram buckets must be numbers")
        if len(bounds) > MAX_HISTOGRAM_BUCKETS:
            raise ValueError(f"too many histogram buckets (max {MAX_HISTOGRAM_BUCKETS})")
        if any(not math.isfinite(b) for b in bounds):
            raise ValueError("Histogram buckets must be finite")
        with self._lock:
            existing = self._histograms.get(name)
            if existing is not None:
                if existing['buckets'] != bounds:
                    raise ValueError(
                        f"histogram '{name}' already exists with different buckets")
                return
            if name not in self._histograms:
                if name in self._series:
                    raise ValueError(f"'{name}' is already a metric")
                if len(self._histograms) >= self.max_histograms:
                    self._dropped['histograms'] += 1
                    raise ValueError(f"histogram limit reached ({self.max_histograms})")
                owner = self._claim_prom_name_locked(name, histogram=True)
                if owner is not None:
                    raise ValueError(
                        f"histogram name '{name}' collides with '{owner}' in the exposition")
            self._histograms[name] = {
                'buckets': bounds,
                'bucket_counts': [0] * len(bounds),  # non-cumulative per bucket
                'sum': 0.0,
                'count': 0,
            }

    def reset_histogram(self, name: str) -> None:
        """Zero a histogram's counts and sum, keeping its buckets.

        Raises:
            ValueError: If the histogram does not exist.
        """
        with self._lock:
            hist = self._histograms.get(name)
            if hist is None:
                raise ValueError(f"Histogram '{name}' not found")
            hist['bucket_counts'] = [0] * len(hist['buckets'])
            hist['sum'] = 0.0
            hist['count'] = 0

    def observe_histogram(self, name: str, value: float) -> None:
        """Record an observation in a histogram.

        Args:
            name: Histogram metric name.
            value: Observed value.

        Raises:
            ValueError: If histogram has not been created.
        """
        value = self._check_value(value)
        with self._lock:
            hist = self._histograms.get(name)
            if hist is None:
                raise ValueError(f"Histogram '{name}' not found. Create it first with create_histogram().")
            i = bisect.bisect_left(hist['buckets'], value)
            if i < len(hist['buckets']):
                hist['bucket_counts'][i] += 1
            hist['sum'] += value
            hist['count'] += 1

    def get_histogram(self, name: str) -> Dict[str, Any]:
        """Get histogram data including bucket counts, sum, and count.

        Args:
            name: Histogram metric name.

        Returns:
            Dict with 'buckets' (dict of boundary->cumulative_count), 'sum', 'count', and '+Inf'.
        """
        with self._lock:
            hist = self._histograms.get(name)
            if hist is None:
                return {}
            bucket_counts = {}
            cumulative = 0
            for boundary, c in zip(hist['buckets'], hist['bucket_counts']):
                cumulative += c
                bucket_counts[boundary] = cumulative
            return {
                'buckets': bucket_counts,
                'sum': hist['sum'],
                'count': hist['count'],
                '+Inf': hist['count'],
            }

    def export_otlp_format(self) -> Dict[str, Any]:
        """Export traces in OpenTelemetry Protocol (OTLP) JSON format.

        Converts all completed and active traces into the OTLP JSON structure
        following the OpenTelemetry specification.

        Returns:
            Dict in OTLP JSON format with resourceSpans containing all traces.
        """
        spans = []
        with self._lock:
            snapshot = list(self._traces) + list(self._active_traces.values())

        for trace in snapshot:
            spans.append(self._trace_to_otlp_span(trace))

        # Build resource attributes from service metadata
        resource_attributes = [
            {"key": "service.name", "value": {"stringValue": "database"}},
            {"key": "service.version", "value": {"stringValue": "1.0.0"}},
        ]

        return {
            "resourceSpans": [{
                "resource": {
                    "attributes": resource_attributes
                },
                "scopeSpans": [{
                    "scope": {
                        "name": "database.observability",
                        "version": "1.0.0"
                    },
                    "spans": spans
                }]
            }]
        }

    def _trace_to_otlp_span(self, trace: Dict[str, Any]) -> Dict[str, Any]:
        """Convert an internal trace dict to an OTLP span dict.

        Args:
            trace: Internal trace data with trace_id, operation, start_time, etc.

        Returns:
            OTLP span dict.
        """
        # Convert trace_id to a 32-char hex string (OTLP requires 16 bytes = 32 hex chars)
        trace_id_hex = trace['trace_id'].replace('-', '')[:32].ljust(32, '0')
        # Generate a span_id from the trace_id (8 bytes = 16 hex chars)
        span_id_hex = trace_id_hex[:16]

        # Convert timestamps to nanoseconds (OTLP uses Unix epoch nanoseconds)
        start_time_nano = int(trace['start_time'] * 1_000_000_000)
        end_time_nano = int(trace.get('end_time', trace['start_time']) * 1_000_000_000)

        # Build attributes from tags
        attributes = []
        for key, value in trace.get('tags', {}).items():
            if isinstance(value, bool):
                attributes.append({"key": key, "value": {"boolValue": value}})
            elif isinstance(value, int):
                attributes.append({"key": key, "value": {"intValue": value}})
            elif isinstance(value, float):
                attributes.append({"key": key, "value": {"doubleValue": value}})
            else:
                attributes.append({"key": key, "value": {"stringValue": str(value)}})

        # Map status
        status_code = 1  # STATUS_CODE_OK
        if trace.get('status') == 'error':
            status_code = 2  # STATUS_CODE_ERROR
        elif trace.get('status') == 'active':
            status_code = 0  # STATUS_CODE_UNSET

        span = {
            "traceId": trace_id_hex,
            "spanId": span_id_hex,
            "name": trace['operation'],
            "kind": 1,  # SPAN_KIND_INTERNAL
            "startTimeUnixNano": start_time_nano,
            "endTimeUnixNano": end_time_nano,
            "attributes": attributes,
            "status": {
                "code": status_code,
            },
        }

        # Add error message to status if present
        if 'error' in trace:
            span['status']['message'] = trace['error']

        # Add duration as an event if trace is complete
        if 'duration' in trace:
            span['events'] = [{
                "name": "completed",
                "timeUnixNano": end_time_nano,
                "attributes": [
                    {"key": "duration_ms", "value": {"doubleValue": trace['duration'] * 1000}}
                ]
            }]

        return span

    def log(self, level: str, message: str, metadata: Optional[Dict[str, Any]] = None) -> None:
        """Store a log entry.

        Args:
            level: Log level (e.g., 'DEBUG', 'INFO', 'WARNING', 'ERROR', 'CRITICAL').
            message: Log message text.
            metadata: Optional additional metadata to attach to the log entry.

        The message is truncated to ``MAX_LOG_MESSAGE_LEN`` characters plus a
        marker. Metadata is stored as a JSON copy (non-JSON values become
        strings); metadata over ``MAX_LOG_METADATA_BYTES`` serialized or
        ``MAX_LOG_METADATA_NODES`` nodes is replaced by
        ``{'_truncated': True, 'bytes': n}`` and counted in
        ``get_stats()['dropped']['log_metadata']``.
        """
        meta: Any = {}
        oversize = False
        if metadata:
            try:
                raw = json.dumps(metadata, default=str)
            except (TypeError, ValueError, RecursionError):
                raw = None
            if raw is None or len(raw) > MAX_LOG_METADATA_BYTES:
                oversize = True
                meta = {'_truncated': True, 'bytes': len(raw) if raw else -1}
            else:
                meta = json.loads(raw)
                if _count_nodes(meta, MAX_LOG_METADATA_NODES) > MAX_LOG_METADATA_NODES:
                    oversize = True
                    meta = {'_truncated': True, 'bytes': len(raw)}
        entry = {
            'timestamp': time.time(),
            'level': _truncate(level, MAX_LOG_LEVEL_LEN).upper(),
            'message': _truncate(message, MAX_LOG_MESSAGE_LEN),
            'metadata': meta,
        }
        with self._lock:
            if oversize:
                self._dropped['log_metadata'] += 1
            self._logs.append(entry)

    def search_logs(
        self,
        query: Optional[str] = None,
        level: Optional[str] = None,
        start_time: Optional[float] = None,
        end_time: Optional[float] = None,
        limit: int = 100
    ) -> List[Dict[str, Any]]:
        """Search and filter stored log entries.

        All filter parameters are optional and combined with AND logic.

        Args:
            query: Substring to search for in log messages (case-insensitive).
            level: Filter by exact log level (case-insensitive).
            start_time: Include only logs at or after this Unix timestamp.
            end_time: Include only logs at or before this Unix timestamp.
            limit: Maximum number of log entries to return.

        Returns:
            List of matching log entries (copies), most recent first.

        Raises:
            ValueError: limit is not an int >= 0, or query/level is not a str.
        """
        limit = _check_limit(limit)
        query = _check_opt_str(query, 'query')
        level = _check_opt_str(level, 'level')
        results = []
        with self._lock:
            logs = list(self._logs)

        for entry in logs:
            # Apply level filter
            if level is not None and entry['level'] != level.upper():
                continue

            # Apply time range filters
            if start_time is not None and entry['timestamp'] < start_time:
                continue
            if end_time is not None and entry['timestamp'] > end_time:
                continue

            # Apply text query filter (case-insensitive substring match)
            if query is not None and query.lower() not in entry['message'].lower():
                continue

            results.append(entry)

        # Return most recent first, limited
        results.reverse()
        return copy.deepcopy(results[:limit])

    def get_log_stats(self) -> Dict[str, int]:
        """Get log entry counts grouped by level.

        Returns:
            Dict mapping log level string to count of entries at that level.
        """
        counts: Dict[str, int] = {}
        with self._lock:
            logs = list(self._logs)
        for entry in logs:
            lvl = entry['level']
            counts[lvl] = counts.get(lvl, 0) + 1
        return counts

    def export_to_otlp(self, endpoint: str, timeout: float = 5.0) -> Dict[str, Any]:
        """Export traces to an OTLP-compatible collector via HTTP POST.

        Args:
            endpoint: OTLP collector URL (e.g., 'http://localhost:4318/v1/traces')
            timeout: Request timeout in seconds.

        Returns:
            Dict with status, traces_sent count, and any error.
        """
        import urllib.request
        import urllib.error

        payload = self.export_otlp_format()
        if not payload.get('resourceSpans'):
            return {'status': 'no_data', 'traces_sent': 0}

        data = json.dumps(payload).encode('utf-8')
        req = urllib.request.Request(
            endpoint,
            data=data,
            headers={'Content-Type': 'application/json'},
            method='POST',
        )
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return {
                    'status': 'ok',
                    'http_status': resp.status,
                    'traces_sent': len(payload.get('resourceSpans', [{}])[0].get('scopeSpans', [{}])[0].get('spans', [])),
                }
        except urllib.error.URLError as e:
            return {'status': 'error', 'error': str(e), 'traces_sent': 0}
        except Exception as e:
            return {'status': 'error', 'error': str(e), 'traces_sent': 0}

    def start_prometheus_endpoint(self, host: str = '127.0.0.1',
                                  port: int = 9090,
                                  token: Optional[str] = None) -> Dict[str, Any]:
        """Start a minimal HTTP server exposing /metrics for Prometheus scraping.

        Binds to loopback by default. Binding to any non-loopback address
        requires ``token``; when a token is set, ``/metrics`` requires
        ``Authorization: Bearer <token>`` (``/health`` stays open).

        Args:
            host: Bind address.
            port: Port number (0 picks a free port).
            token: Bearer token (at least 32 characters) for /metrics.

        Returns:
            Dict with host, port, and endpoint URL.

        Raises:
            ValueError: non-loopback host without a token, or a short token.
        """
        import http.server

        if token is not None:
            if not isinstance(token, str) or len(token) < 32:
                raise ValueError("Prometheus endpoint token must be at least 32 characters")
        elif not _is_loopback(host):
            raise ValueError(
                "Refusing to bind the unauthenticated /metrics endpoint to a "
                "non-loopback address; pass token=")
        expected = f"Bearer {token}".encode('utf-8') if token is not None else None

        obs_service = self  # capture reference

        class MetricsHandler(http.server.BaseHTTPRequestHandler):
            timeout = 5  # socket timeout per connection (slowloris)

            def do_GET(self):
                if self.path == '/metrics':
                    if expected is not None:
                        got = (self.headers.get('Authorization') or '').encode('utf-8')
                        if not hmac.compare_digest(got, expected):
                            self.send_response(401)
                            self.send_header('WWW-Authenticate', 'Bearer')
                            self.send_header('Content-Length', '0')
                            self.end_headers()
                            return
                    body = obs_service.export_prometheus_format()
                    self.send_response(200)
                    self.send_header('Content-Type', 'text/plain; version=0.0.4; charset=utf-8')
                    self.end_headers()
                    self.wfile.write(body.encode('utf-8'))
                elif self.path == '/health':
                    self.send_response(200)
                    self.send_header('Content-Type', 'application/json')
                    self.end_headers()
                    self.wfile.write(b'{"status":"ok"}')
                else:
                    self.send_response(404)
                    self.end_headers()

            def log_message(self, format, *args):
                pass  # Suppress HTTP log noise

        class BoundedServer(http.server.ThreadingHTTPServer):
            daemon_threads = True
            _slots = threading.BoundedSemaphore(PROMETHEUS_MAX_WORKERS)

            def process_request(self, request, client_address):
                if not self._slots.acquire(blocking=False):
                    self.shutdown_request(request)  # busy: refuse, never queue unbounded
                    return
                super().process_request(request, client_address)

            def process_request_thread(self, request, client_address):
                try:
                    super().process_request_thread(request, client_address)
                finally:
                    self._slots.release()

        self.stop_prometheus_endpoint()  # a second start replaces the old server
        server = BoundedServer((host, port), MetricsHandler)
        actual_port = server.server_address[1]

        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()

        with self._lock:
            self._prometheus_server = server
            self._prometheus_thread = thread

        return {
            'host': host,
            'port': actual_port,
            'endpoint': f'http://{host}:{actual_port}/metrics',
            'auth': token is not None,
        }

    def stop_prometheus_endpoint(self) -> None:
        """Stop the Prometheus scrape endpoint."""
        with self._lock:
            server, self._prometheus_server = self._prometheus_server, None
        if server:
            server.shutdown()
            server.server_close()

    def configure_log_shipping(self, log_dir: str,
                               max_file_size: int = 10 * 1024 * 1024,
                               max_files: int = 5,
                               format: str = 'json') -> Dict[str, Any]:
        """Configure log shipping with file rotation.

        Args:
            log_dir: Directory for log files.
            max_file_size: Max bytes per log file before rotation.
            max_files: Maximum number of rotated log files to keep.
            format: 'json' or 'text'.

        Returns:
            Configuration dict.
        """
        import os
        os.makedirs(log_dir, exist_ok=True)

        self._log_shipping = {
            'log_dir': log_dir,
            'max_file_size': max_file_size,
            'max_files': max_files,
            'format': format,
            'current_file': os.path.join(log_dir, 'db.log'),
            'shipped_count': 0,
        }
        return dict(self._log_shipping)

    def ship_logs(self) -> Dict[str, Any]:
        """Ship current logs to the configured log directory with rotation.

        Returns:
            Dict with logs_written count and file path.
        """
        import os

        if not hasattr(self, '_log_shipping') or not self._log_shipping:
            raise RuntimeError("Log shipping not configured. Call configure_log_shipping() first.")

        config = self._log_shipping
        log_file = config['current_file']
        max_size = config['max_file_size']
        max_files = config['max_files']
        fmt = config['format']

        # Check for rotation
        if os.path.exists(log_file) and os.path.getsize(log_file) >= max_size:
            self._rotate_logs(log_file, max_files)

        # Get traces/metrics to ship
        traces = self.get_traces() if hasattr(self, 'get_traces') else []
        metrics_data = self.get_metrics() if hasattr(self, 'get_metrics') else {}

        entries = []
        timestamp = time.time()

        for trace in traces:
            entry = {
                'timestamp': timestamp,
                'type': 'trace',
                'trace_id': trace.get('trace_id', ''),
                'operation': trace.get('operation', ''),
                'duration_ms': trace.get('duration_ms', 0),
                'status': trace.get('status', ''),
            }
            entries.append(entry)

        for name, metric in metrics_data.items():
            entry = {
                'timestamp': timestamp,
                'type': 'metric',
                'name': name,
                'value': metric.get('count', metric.get('value', 0)),
            }
            entries.append(entry)

        written = 0
        with open(log_file, 'a') as f:
            for entry in entries:
                if fmt == 'json':
                    f.write(json.dumps(entry) + '\n')
                else:
                    f.write(f"[{entry['timestamp']}] {entry['type']}: {entry}\n")
                written += 1

        config['shipped_count'] += written
        return {
            'logs_written': written,
            'file': log_file,
            'total_shipped': config['shipped_count'],
        }

    def _rotate_logs(self, log_file: str, max_files: int) -> None:
        """Rotate log files."""
        import os

        # Remove oldest if at limit
        for i in range(max_files - 1, 0, -1):
            older = f"{log_file}.{i}"
            newer = f"{log_file}.{i-1}" if i > 1 else log_file
            if os.path.exists(newer):
                if os.path.exists(older):
                    os.remove(older)
                os.rename(newer, older)

    def get_log_shipping_stats(self) -> Dict[str, Any]:
        """Return log shipping statistics."""
        if not hasattr(self, '_log_shipping') or not self._log_shipping:
            return {'configured': False}
        config = self._log_shipping
        import os
        file_size = 0
        if os.path.exists(config['current_file']):
            file_size = os.path.getsize(config['current_file'])
        return {
            'configured': True,
            'log_dir': config['log_dir'],
            'current_file_size': file_size,
            'total_shipped': config['shipped_count'],
            'max_file_size': config['max_file_size'],
            'max_files': config['max_files'],
        }

    def clear(self) -> None:
        """Clear all metrics, traces, logs, and stop any running endpoints."""
        with self._lock:
            self._metrics.clear()
            self._series.clear()
            self._entry_order.clear()
            self._stale.clear()
            self._prom_owner.clear()
            self._total_series = 0
            self._traces.clear()
            self._active_traces.clear()
            self._histograms.clear()
            self._logs.clear()
            for k in self._dropped:
                self._dropped[k] = 0
        self.stop_prometheus_endpoint()
        self._log_shipping = None
