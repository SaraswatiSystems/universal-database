"""
Monitoring Service - Phase 21

System health monitoring, metrics collection, and alerting.
"""

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Callable, Tuple
from datetime import datetime, timedelta, timezone
from collections import deque, OrderedDict
import logging
import threading
import uuid
import time

from .interface import (
    IMonitoringService, SystemMetrics, Alert, AlertSeverity
)

logger = logging.getLogger(__name__)

DEFAULT_STATS_PERIOD_SECONDS = 300


def _utcnow() -> datetime:
    """Timezone-aware UTC wall-clock time (for timestamps only)."""
    return datetime.now(timezone.utc)


def _as_utc(dt: datetime) -> datetime:
    """Normalise a datetime to aware UTC; naive values are local time."""
    return dt.astimezone(timezone.utc)


class TooManyMetricsError(ValueError):
    """Raised when the metric-name cap is reached and eviction is disabled."""


@dataclass
class AlertRule:
    """Alert rule definition."""
    name: str
    metric_name: str
    condition: str  # 'gt', 'lt', 'eq', 'gte', 'lte'
    threshold: float
    severity: AlertSeverity
    callback: Optional[Callable[[Alert], None]] = None
    cooldown_seconds: int = 300  # Min time between alerts (re-trigger after resolve)
    last_triggered: Optional[float] = None  # time.monotonic() value
    enabled: bool = True
    active_alert_id: Optional[str] = None

    def matches(self, value: float) -> bool:
        """Return True if value satisfies the rule's condition."""
        c, t = self.condition, self.threshold
        return ((c == 'gt' and value > t) or (c == 'lt' and value < t)
                or (c == 'eq' and value == t) or (c == 'gte' and value >= t)
                or (c == 'lte' and value <= t))


class MetricsCollector:
    """
    Collects and stores metrics over time.

    The number of distinct metric names is capped at ``max_metrics``. When
    ``evict_lru`` is True the least-recently-recorded metric is evicted;
    otherwise recording a new name past the cap raises TooManyMetricsError.
    """

    def __init__(self, max_history: int = 10000, max_metrics: int = 1000,
                 evict_lru: bool = True):
        if max_metrics < 1:
            raise ValueError("max_metrics must be >= 1")
        self._max_history = max_history
        self._max_metrics = max_metrics
        self._evict_lru = evict_lru
        self._metrics: "OrderedDict[str, deque]" = OrderedDict()
        self._current: Dict[str, float] = {}
        self._tags: Dict[str, Dict[str, str]] = {}
        self._lock = threading.RLock()

    def record(self, name: str, value: float, timestamp: Optional[datetime] = None,
               tags: Optional[Dict[str, str]] = None) -> None:
        """Record a metric value (optionally with tags)."""
        timestamp = _utcnow() if timestamp is None else _as_utc(timestamp)
        value = float(value)

        with self._lock:
            if name not in self._metrics:
                if len(self._metrics) >= self._max_metrics:
                    if not self._evict_lru:
                        raise TooManyMetricsError(
                            f"Metric limit reached ({self._max_metrics}); "
                            f"cannot record new metric '{name}'")
                    old, _ = self._metrics.popitem(last=False)
                    self._current.pop(old, None)
                    self._tags.pop(old, None)
                self._metrics[name] = deque(maxlen=self._max_history)
            else:
                self._metrics.move_to_end(name)

            self._metrics[name].append((timestamp, value))
            self._current[name] = value
            if tags is not None:
                self._tags[name] = dict(tags)

    def get(self, name: str) -> Optional[float]:
        """Get current value of a metric."""
        with self._lock:
            return self._current.get(name)

    def get_tags(self, name: str) -> Dict[str, str]:
        """Get the tags last recorded with a metric."""
        with self._lock:
            return dict(self._tags.get(name, {}))

    def list_metrics(self) -> List[str]:
        """List recorded metric names, sorted."""
        with self._lock:
            return sorted(self._metrics.keys())

    def has_data(self) -> bool:
        """True if any metric has been recorded."""
        with self._lock:
            return bool(self._current)

    def get_history(
        self,
        name: str,
        start_time: datetime,
        end_time: datetime
    ) -> List[Tuple[datetime, float]]:
        """Get metric history within time range (naive bounds = local time)."""
        start_time, end_time = _as_utc(start_time), _as_utc(end_time)
        with self._lock:
            if name not in self._metrics:
                return []

            return [
                (ts, val) for ts, val in self._metrics[name]
                if start_time <= ts <= end_time
            ]

    def get_all_current(self) -> Dict[str, float]:
        """Get all current metric values."""
        with self._lock:
            return self._current.copy()

    def get_statistics(self, name: str,
                       period_seconds: Optional[float] = None) -> Dict[str, float]:
        """
        Get statistics for a metric over a time period.

        Args:
            name: Metric name
            period_seconds: Time period in seconds (default 300)

        Returns:
            Dict with min, max, avg, count
        """
        if period_seconds is None:
            period_seconds = DEFAULT_STATS_PERIOD_SECONDS
        if period_seconds <= 0:
            raise ValueError("period_seconds must be positive")
        end_time = _utcnow()
        start_time = end_time - timedelta(seconds=period_seconds)

        history = self.get_history(name, start_time, end_time)

        if not history:
            return {'min': 0, 'max': 0, 'avg': 0, 'count': 0}

        values = [v for _, v in history]

        return {
            'min': min(values),
            'max': max(values),
            'avg': sum(values) / len(values),
            'count': len(values)
        }


def _validate_cap(name: str, value: int) -> int:
    """Validate a registration cap: positive int, not bool."""
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        raise ValueError(f"{name} must be a positive int")
    return value


class MonitoringService(IMonitoringService):
    """
    System monitoring service.

    Collects metrics, monitors health, and triggers alerts.
    """

    def __init__(
        self,
        metrics_providers: Optional[Dict[str, Callable[[], float]]] = None,
        collection_interval_seconds: float = 10.0,
        max_alerts: int = 1000,
        max_metrics: int = 1000,
        max_alert_rules: int = 1000,
        max_providers: int = 1000
    ):
        """
        Initialize monitoring service.

        Args:
            metrics_providers: Dict of metric name to provider function
            collection_interval_seconds: How often to collect metrics
            max_alerts: Max alerts kept in history (oldest resolved evicted first)
            max_metrics: Max distinct metric names (LRU eviction beyond)
            max_alert_rules: Max registered alert rules (AUD14-15)
            max_providers: Max registered metric providers (AUD14-15)

        Raises:
            ValueError: a cap is not a positive int, or more initial
                providers than ``max_providers``
        """
        self._max_alert_rules = _validate_cap("max_alert_rules", max_alert_rules)
        self._max_providers = _validate_cap("max_providers", max_providers)
        self._metrics_providers = dict(metrics_providers or {})
        if len(self._metrics_providers) > self._max_providers:
            raise ValueError(
                f"metric provider limit reached ({self._max_providers})")
        self._loop_errors = 0
        self._last_loop_error: Optional[str] = None
        self._collection_interval = collection_interval_seconds

        self._collector = MetricsCollector(max_metrics=max_metrics)
        self._max_alerts = max(1, max_alerts)
        self._alerts: "OrderedDict[str, Alert]" = OrderedDict()
        self._alert_rules: Dict[str, AlertRule] = {}
        self._lock = threading.RLock()

        # Background collection thread
        self._running = False
        self._collection_thread: Optional[threading.Thread] = None
        self._stop_event = threading.Event()

        # Cached system metrics
        self._cached_metrics: Optional[SystemMetrics] = None
        self._cache_time: Optional[float] = None  # time.monotonic()

    def start(self) -> None:
        """Start metrics collection."""
        if self._running:
            return

        self._running = True
        self._stop_event.clear()
        self._collection_thread = threading.Thread(
            target=self._collection_loop,
            daemon=True
        )
        self._collection_thread.start()

    def stop(self) -> None:
        """Stop metrics collection."""
        self._running = False
        self._stop_event.set()
        if self._collection_thread:
            self._collection_thread.join(timeout=5)
            self._collection_thread = None

    def _collection_loop(self) -> None:
        """Background metrics collection loop."""
        while self._running:
            try:
                self._collect_metrics()
                self._check_alert_rules()
            except Exception as e:  # noqa: BLE001 - keep the loop alive
                with self._lock:
                    self._loop_errors += 1
                    self._last_loop_error = type(e).__name__
                logger.warning("monitoring collection loop error: %s",
                               type(e).__name__)

            if self._stop_event.wait(self._collection_interval):
                break

    def _collect_metrics(self) -> None:
        """Collect all registered metrics."""
        with self._lock:
            providers = list(self._metrics_providers.items())
        for name, provider in providers:
            try:
                value = provider()
                self._collector.record(name, value)
            except Exception:
                pass

    def _check_alert_rules(self) -> None:
        """Evaluate alert rules: trigger on a new breach, auto-resolve when
        the condition clears, and never duplicate an active alert."""
        fired: List[Tuple[AlertRule, Alert]] = []
        with self._lock:
            for rule in self._alert_rules.values():
                if not rule.enabled:
                    continue

                value = self._collector.get(rule.metric_name)
                if value is None:
                    continue

                active = (self._alerts.get(rule.active_alert_id)
                          if rule.active_alert_id else None)
                if active is not None and active.resolved:
                    # Resolved manually; allow re-trigger after cooldown.
                    rule.active_alert_id = active = None

                if rule.matches(value):
                    if active is not None:
                        active.metric_value = value  # still firing; no duplicate
                        continue
                    if (rule.last_triggered is not None and
                            time.monotonic() - rule.last_triggered < rule.cooldown_seconds):
                        continue
                    fired.append((rule, self._trigger_alert(rule, value)))
                elif active is not None:
                    active.resolved = True
                    active.metric_value = value
                    rule.active_alert_id = None

        for rule, alert in fired:
            if rule.callback:
                try:
                    rule.callback(alert)
                except Exception:
                    pass

    def _trigger_alert(self, rule: AlertRule, value: float) -> Alert:
        """Create and store an alert for rule (caller holds the lock)."""
        alert = Alert(
            alert_id=uuid.uuid4().hex[:12],
            severity=rule.severity,
            title=f"Alert: {rule.name}",
            message=f"Metric '{rule.metric_name}' {rule.condition} {rule.threshold} (current: {value:.2f})",
            timestamp=_utcnow(),
            metric_name=rule.metric_name,
            metric_value=value,
            threshold=rule.threshold
        )
        self._alerts[alert.alert_id] = alert
        rule.last_triggered = time.monotonic()
        rule.active_alert_id = alert.alert_id
        self._bound_alerts()
        return alert

    def _bound_alerts(self) -> None:
        """Keep at most max_alerts, evicting the oldest resolved first."""
        while len(self._alerts) > self._max_alerts:
            victim = next((aid for aid, a in self._alerts.items() if a.resolved), None)
            if victim is None:
                victim = next(iter(self._alerts))
            del self._alerts[victim]

    def _refresh_if_idle(self) -> None:
        """Without a background thread, collect providers on demand."""
        if not self._running:
            self._collect_metrics()
            self._check_alert_rules()

    def register_metric_provider(self, name: str, provider: Callable[[], float]) -> None:
        """Register a metric provider function.

        Raises:
            ValueError: if a new name would exceed ``max_providers``
                (replacing an existing name is always allowed)
        """
        with self._lock:
            if (name not in self._metrics_providers
                    and len(self._metrics_providers) >= self._max_providers):
                raise ValueError(
                    f"metric provider limit reached ({self._max_providers})")
            self._metrics_providers[name] = provider

    def get_collection_stats(self) -> Dict[str, Any]:
        """Return collection-loop counters (errors are type names only)."""
        with self._lock:
            return {'loop_errors': self._loop_errors,
                    'last_loop_error': self._last_loop_error,
                    'providers': len(self._metrics_providers),
                    'alert_rules': len(self._alert_rules)}

    def record_metric(self, name: str, value: float,
                      tags: Optional[Dict[str, str]] = None) -> None:
        """Manually record a metric value (optionally tagged) and evaluate alerts."""
        self._collector.record(name, value, tags=tags)
        self._cached_metrics = None
        self._check_alert_rules()

    def list_metrics(self) -> List[str]:
        """List all recorded metric names."""
        return self._collector.list_metrics()

    def get_metrics(self) -> SystemMetrics:
        """
        Get current system metrics.

        Returns:
            SystemMetrics with current values
        """
        # Use cache if recent
        if self._cached_metrics and self._cache_time is not None:
            if time.monotonic() - self._cache_time < 5.0:
                return self._cached_metrics

        self._refresh_if_idle()
        current = self._collector.get_all_current()

        metrics = SystemMetrics(
            timestamp=_utcnow(),
            active_connections=int(current.get('active_connections', 0)),
            total_connections=int(current.get('total_connections', 0)),
            max_connections=int(current.get('max_connections', 100)),
            queries_per_second=current.get('queries_per_second', 0.0),
            avg_query_time_ms=current.get('avg_query_time_ms', 0.0),
            slow_queries=int(current.get('slow_queries', 0)),
            total_size_bytes=int(current.get('total_size_bytes', 0)),
            tables_count=int(current.get('tables_count', 0)),
            indexes_count=int(current.get('indexes_count', 0)),
            cache_hit_ratio=current.get('cache_hit_ratio', 0.0),
            buffer_pool_usage=current.get('buffer_pool_usage', 0.0),
            active_transactions=int(current.get('active_transactions', 0)),
            commits_per_second=current.get('commits_per_second', 0.0),
            rollbacks_per_second=current.get('rollbacks_per_second', 0.0),
            custom={k: v for k, v in current.items() if not hasattr(SystemMetrics, k)}
        )

        self._cached_metrics = metrics
        self._cache_time = time.monotonic()

        return metrics

    def get_metric_history(
        self,
        metric_name: str,
        start_time: datetime,
        end_time: datetime
    ) -> List[Dict[str, Any]]:
        """
        Get metric history.

        Args:
            metric_name: Name of metric
            start_time: Start of time range
            end_time: End of time range

        Returns:
            List of {timestamp, value} dicts
        """
        history = self._collector.get_history(metric_name, start_time, end_time)

        return [
            {'timestamp': ts.isoformat(), 'value': val}
            for ts, val in history
        ]

    def register_alert_rule(
        self,
        name: str,
        metric_name: str,
        condition: str,
        threshold: float,
        severity: AlertSeverity,
        callback: Optional[Callable[[Alert], None]] = None
    ) -> bool:
        """
        Register an alert rule.

        Args:
            name: Rule name
            metric_name: Metric to monitor
            condition: Condition ('gt', 'lt', 'eq', 'gte', 'lte')
            threshold: Threshold value
            severity: Alert severity
            callback: Optional callback on alert

        Returns:
            True if registered
        """
        if condition not in ('gt', 'lt', 'eq', 'gte', 'lte'):
            raise ValueError(f"Invalid condition: {condition}")

        rule = AlertRule(
            name=name,
            metric_name=metric_name,
            condition=condition,
            threshold=threshold,
            severity=severity,
            callback=callback
        )

        with self._lock:
            if (name not in self._alert_rules
                    and len(self._alert_rules) >= self._max_alert_rules):
                raise ValueError(
                    f"alert rule limit reached ({self._max_alert_rules})")
            self._alert_rules[name] = rule

        return True

    def list_alert_rules(self) -> List[Dict[str, Any]]:
        """Return registered alert rules as plain dicts (sorted by name)."""
        with self._lock:
            return [
                {'name': r.name, 'metric_name': r.metric_name,
                 'condition': r.condition, 'threshold': r.threshold,
                 'severity': r.severity.name, 'enabled': r.enabled,
                 'active_alert_id': r.active_alert_id}
                for r in sorted(self._alert_rules.values(), key=lambda r: r.name)
            ]

    def remove_alert_rule(self, name: str) -> bool:
        """Remove an alert rule."""
        with self._lock:
            if name in self._alert_rules:
                del self._alert_rules[name]
                return True
            return False

    def get_alerts(
        self,
        severity: Optional[AlertSeverity] = None,
        unresolved_only: bool = False
    ) -> List[Alert]:
        """
        Get alerts.

        Args:
            severity: Filter by severity
            unresolved_only: Only return unresolved alerts

        Returns:
            List of matching alerts
        """
        with self._lock:
            results = []

            for alert in self._alerts.values():
                if severity and alert.severity != severity:
                    continue
                if unresolved_only and alert.resolved:
                    continue
                results.append(alert)

            # Sort by timestamp, newest first
            results.sort(key=lambda a: a.timestamp, reverse=True)
            return results

    def acknowledge_alert(self, alert_id: str) -> bool:
        """
        Acknowledge an alert.

        Args:
            alert_id: Alert to acknowledge

        Returns:
            True if acknowledged
        """
        with self._lock:
            if alert_id in self._alerts:
                self._alerts[alert_id].acknowledged = True
                return True
            return False

    def resolve_alert(self, alert_id: str) -> bool:
        """
        Resolve an alert.

        Args:
            alert_id: Alert to resolve

        Returns:
            True if resolved
        """
        with self._lock:
            if alert_id in self._alerts:
                self._alerts[alert_id].resolved = True
                return True
            return False

    def get_alert(self, alert_id: str) -> Optional[Alert]:
        """Get specific alert."""
        with self._lock:
            return self._alerts.get(alert_id)

    def clear_resolved_alerts(self) -> int:
        """Remove resolved alerts. Returns count removed."""
        with self._lock:
            to_remove = [
                alert_id for alert_id, alert in self._alerts.items()
                if alert.resolved
            ]

            for alert_id in to_remove:
                del self._alerts[alert_id]

            return len(to_remove)

    def get_health_status(self) -> Dict[str, Any]:
        """
        Get overall system health status.

        Returns:
            Dict with health indicators
        """
        metrics = self.get_metrics()
        self._refresh_if_idle()

        with self._lock:
            active_alerts = len([a for a in self._alerts.values() if not a.resolved])
            critical_alerts = len([
                a for a in self._alerts.values()
                if not a.resolved and a.severity == AlertSeverity.CRITICAL
            ])

        # Determine overall status
        if critical_alerts > 0:
            status = 'CRITICAL'
        elif active_alerts > 0:
            status = 'WARNING'
        elif not self._collector.has_data():
            status = 'UNKNOWN'  # nothing collected yet: cannot claim healthy
        else:
            status = 'HEALTHY'

        return {
            'status': status,
            'active_alerts': active_alerts,
            'critical_alerts': critical_alerts,
            'metrics_summary': {
                'active_connections': metrics.active_connections,
                'queries_per_second': metrics.queries_per_second,
                'cache_hit_ratio': metrics.cache_hit_ratio,
                'active_transactions': metrics.active_transactions
            },
            'last_check': _utcnow().isoformat()
        }

    def get_metric_statistics(
        self,
        metric_name: str,
        period_seconds: Optional[float] = None
    ) -> Dict[str, float]:
        """Get statistics (min/max/avg/count) for a metric over period_seconds
        (default 300)."""
        return self._collector.get_statistics(metric_name, period_seconds)
