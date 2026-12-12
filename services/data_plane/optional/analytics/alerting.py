# Alerting System
# Phase 12.4: Alert management with rules and notifications

from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Optional
from datetime import datetime, timedelta, timezone
from enum import Enum
import threading
import time
import uuid



def _utcnow() -> datetime:
    """Timezone-aware UTC now for display timestamps (AUD26-OBS-10)."""
    return datetime.now(timezone.utc)


def _as_aware(dt: datetime) -> datetime:
    """Treat a naive datetime as UTC so it compares with aware timestamps."""
    return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt


def _validate_cap(name: str, value: int) -> int:
    """Validate a registration cap (AUD13-10..13): positive int, not bool."""
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        raise ValueError(f"{name} must be a positive int")
    return value

class AlertSeverity(Enum):
    """Severity levels for alerts."""
    INFO = "INFO"
    WARNING = "WARNING"
    ERROR = "ERROR"
    CRITICAL = "CRITICAL"


class AlertState(Enum):
    """States of an alert."""
    ACTIVE = "ACTIVE"
    ACKNOWLEDGED = "ACKNOWLEDGED"
    RESOLVED = "RESOLVED"
    SUPPRESSED = "SUPPRESSED"


@dataclass
class Alert:
    """An alert instance."""
    alert_id: str
    rule_id: str
    name: str
    severity: AlertSeverity
    state: AlertState
    message: str
    created_at: datetime
    updated_at: datetime
    acknowledged_at: Optional[datetime] = None
    resolved_at: Optional[datetime] = None
    acknowledged_by: Optional[str] = None
    metadata: Dict[str, Any] = field(default_factory=dict)


@dataclass
class AlertRule:
    """Definition of an alert rule."""
    rule_id: str
    name: str
    condition_fn: Callable[[], bool]
    severity: AlertSeverity
    message_template: str
    check_interval_seconds: int = 60
    cooldown_seconds: int = 300  # Time before re-alerting
    enabled: bool = True
    metadata: Dict[str, Any] = field(default_factory=dict)


class AlertManager:
    """Manages alerts based on configured rules.

    Monitors conditions and generates alerts when thresholds
    are breached.

    Example:
        manager = AlertManager()

        # Register an alert rule
        manager.register_rule(AlertRule(
            rule_id="high_memory",
            name="High Memory Usage",
            condition_fn=lambda: get_memory_pct() > 90,
            severity=AlertSeverity.WARNING,
            message_template="Memory usage is above 90%",
            check_interval_seconds=30
        ))

        # Register notification handler
        manager.on_alert(lambda alert: send_email(alert))

        # Start monitoring
        manager.start_monitoring()

        # Or check manually
        alerts = manager.check_all()
    """

    def __init__(self, max_alerts: int = 1000, max_rules: int = 1000):
        """Initialize alert manager.

        Args:
            max_alerts: Maximum alerts to retain in history
        """
        self._max_alerts = _validate_cap("max_alerts", max_alerts)
        # Cap on registered rules (AUD13-10..13)
        self._max_rules = _validate_cap("max_rules", max_rules)

        # Registered rules
        self._rules: Dict[str, AlertRule] = {}

        # Active alerts by rule
        self._active_alerts: Dict[str, Alert] = {}

        # Alert history
        self._alert_history: List[Alert] = []

        # Last check time per rule
        self._last_check: Dict[str, datetime] = {}

        # Last alert time per rule (for cooldown)
        # monotonic seconds, so a wall-clock step cannot stretch a cooldown
        self._last_alert: Dict[str, float] = {}

        # condition_fn failures per rule and in total (AUD13-9)
        self._condition_errors: Dict[str, int] = {}
        self._condition_errors_total = 0

        self._lock = threading.RLock()

        # Notification callbacks
        self._alert_callbacks: List[Callable[[Alert], None]] = []
        self._resolution_callbacks: List[Callable[[Alert], None]] = []

        # Background monitoring
        self._monitor_thread: Optional[threading.Thread] = None
        self._stop_monitoring = threading.Event()

    def register_rule(self, rule: AlertRule) -> None:
        """Register an alert rule.

        Args:
            rule: Alert rule to register

        Raises:
            ValueError: if a new rule would exceed ``max_rules``
                (replacing an existing rule_id is always allowed)
        """
        with self._lock:
            if (rule.rule_id not in self._rules
                    and len(self._rules) >= self._max_rules):
                raise ValueError(
                    f"alert rule limit reached ({self._max_rules})")
            self._rules[rule.rule_id] = rule

    def unregister_rule(self, rule_id: str) -> bool:
        """Unregister an alert rule.

        Args:
            rule_id: Rule ID to unregister

        The rule's active alert (any state) is resolved and its per-rule
        state is dropped (AUD13-8).

        Returns:
            True if rule was removed
        """
        resolved = None
        with self._lock:
            if rule_id not in self._rules:
                return False
            del self._rules[rule_id]
            for d in (self._last_check, self._last_alert, self._condition_errors):
                d.pop(rule_id, None)
            alert = self._active_alerts.pop(rule_id, None)
            if alert is not None:
                self._mark_resolved(alert, _utcnow())
                resolved = alert
        if resolved is not None:
            self._notify_resolution(resolved)
        return True

    @staticmethod
    def _mark_resolved(alert: Alert, now: datetime) -> None:
        alert.state = AlertState.RESOLVED
        alert.resolved_at = now
        alert.updated_at = now

    def enable_rule(self, rule_id: str) -> bool:
        """Enable an alert rule.

        Args:
            rule_id: Rule ID

        Returns:
            True if rule was enabled
        """
        with self._lock:
            rule = self._rules.get(rule_id)
            if rule:
                rule.enabled = True
                return True
            return False

    def disable_rule(self, rule_id: str) -> bool:
        """Disable an alert rule.

        Args:
            rule_id: Rule ID

        Returns:
            True if rule was disabled
        """
        with self._lock:
            rule = self._rules.get(rule_id)
            if rule:
                rule.enabled = False
                return True
            return False

    def check_rule(self, rule_id: str) -> Optional[Alert]:
        """Check a specific rule and generate alert if needed.

        Args:
            rule_id: Rule ID to check

        Returns:
            Generated alert or None
        """
        with self._lock:
            rule = self._rules.get(rule_id)
            if not rule or not rule.enabled:
                return None

        now = _utcnow()
        now_mono = time.monotonic()

        # Run condition check. A raising condition is NOT "cleared": the
        # alert (if any) is kept and the error counted (fail closed, AUD13-9).
        try:
            condition_met = rule.condition_fn()
        except Exception:
            with self._lock:
                self._last_check[rule_id] = now
                if rule_id in self._rules:
                    self._condition_errors[rule_id] = (
                        self._condition_errors.get(rule_id, 0) + 1)
                self._condition_errors_total += 1
            return None

        new_alert = None
        resolved = None
        with self._lock:
            if self._rules.get(rule_id) is not rule:
                return None  # unregistered/replaced while the check ran
            self._last_check[rule_id] = now

            existing_alert = self._active_alerts.get(rule_id)

            if condition_met:
                if not existing_alert:
                    # Check cooldown only when creating NEW alerts
                    last_alert = self._last_alert.get(rule_id)
                    if last_alert is not None:
                        if now_mono < last_alert + rule.cooldown_seconds:
                            return None

                    # Create new alert
                    alert = Alert(
                        alert_id=str(uuid.uuid4()),
                        rule_id=rule_id,
                        name=rule.name,
                        severity=rule.severity,
                        state=AlertState.ACTIVE,
                        message=rule.message_template,
                        created_at=now,
                        updated_at=now,
                        metadata=dict(rule.metadata)
                    )

                    self._active_alerts[rule_id] = alert
                    self._alert_history.append(alert)
                    self._last_alert[rule_id] = now_mono

                    # Trim history
                    if len(self._alert_history) > self._max_alerts:
                        self._alert_history = self._alert_history[-self._max_alerts:]

                    new_alert = alert
            else:
                # Condition cleared - resolve the alert whatever its state
                # (ACTIVE, ACKNOWLEDGED or SUPPRESSED; AUD13-7), so a
                # recurrence raises a new alert.
                if existing_alert:
                    self._mark_resolved(existing_alert, now)
                    del self._active_alerts[rule_id]
                    resolved = existing_alert

        # Callbacks run outside the manager lock (AUD13-11).
        if new_alert is not None:
            self._notify_alert(new_alert)
            return new_alert
        if resolved is not None:
            self._notify_resolution(resolved)
        return None

    def check_all(self) -> List[Alert]:
        """Check all enabled rules.

        Returns:
            List of newly generated alerts
        """
        with self._lock:
            rule_ids = list(self._rules.keys())

        alerts = []
        for rule_id in rule_ids:
            alert = self.check_rule(rule_id)
            if alert:
                alerts.append(alert)

        return alerts

    def acknowledge(self, alert_id: str, acknowledged_by: str) -> bool:
        """Acknowledge an alert.

        Args:
            alert_id: Alert ID
            acknowledged_by: User who acknowledged

        Returns:
            True if alert was acknowledged
        """
        with self._lock:
            for alert in self._active_alerts.values():
                if alert.alert_id == alert_id:
                    alert.state = AlertState.ACKNOWLEDGED
                    alert.acknowledged_at = _utcnow()
                    alert.acknowledged_by = acknowledged_by
                    alert.updated_at = _utcnow()
                    return True
            return False

    def resolve(self, alert_id: str) -> bool:
        """Manually resolve an alert.

        Args:
            alert_id: Alert ID

        Returns:
            True if alert was resolved
        """
        resolved = None
        with self._lock:
            for rule_id, alert in list(self._active_alerts.items()):
                if alert.alert_id == alert_id:
                    self._mark_resolved(alert, _utcnow())
                    del self._active_alerts[rule_id]
                    resolved = alert
                    break
        if resolved is None:
            return False
        self._notify_resolution(resolved)
        return True

    def suppress(self, alert_id: str) -> bool:
        """Suppress an alert.

        Args:
            alert_id: Alert ID

        Returns:
            True if alert was suppressed
        """
        with self._lock:
            for alert in self._active_alerts.values():
                if alert.alert_id == alert_id:
                    alert.state = AlertState.SUPPRESSED
                    alert.updated_at = _utcnow()
                    return True
            return False

    def get_active_alerts(self) -> List[Alert]:
        """Get all active alerts.

        Returns:
            List of active alerts
        """
        with self._lock:
            return list(self._active_alerts.values())

    def get_alert(self, alert_id: str) -> Optional[Alert]:
        """Get a specific alert.

        Args:
            alert_id: Alert ID

        Returns:
            Alert or None
        """
        with self._lock:
            # Check active alerts
            for alert in self._active_alerts.values():
                if alert.alert_id == alert_id:
                    return alert

            # Check history
            for alert in self._alert_history:
                if alert.alert_id == alert_id:
                    return alert

            return None

    def get_alert_history(
        self,
        limit: int = 100,
        severity: Optional[AlertSeverity] = None,
        since: Optional[datetime] = None
    ) -> List[Alert]:
        """Get alert history.

        Args:
            limit: Maximum alerts to return
            severity: Filter by severity
            since: Only return alerts after this time

        Returns:
            List of alerts
        """
        with self._lock:
            alerts = self._alert_history.copy()

        if severity:
            alerts = [a for a in alerts if a.severity == severity]

        if since:
            since = _as_aware(since)
            alerts = [a for a in alerts if _as_aware(a.created_at) >= since]

        return alerts[-limit:]

    def get_alerts_by_severity(self) -> Dict[AlertSeverity, int]:
        """Get count of active alerts by severity.

        Returns:
            Dict of severity -> count
        """
        with self._lock:
            counts = {s: 0 for s in AlertSeverity}
            for alert in self._active_alerts.values():
                counts[alert.severity] += 1
            return counts

    def on_alert(self, callback: Callable[[Alert], None]) -> None:
        """Register callback for new alerts.

        Args:
            callback: Function(alert)
        """
        self._alert_callbacks.append(callback)

    def on_resolution(self, callback: Callable[[Alert], None]) -> None:
        """Register callback for resolved alerts.

        Args:
            callback: Function(alert)
        """
        self._resolution_callbacks.append(callback)

    def _notify_alert(self, alert: Alert) -> None:
        """Notify callbacks of new alert (call without holding _lock)."""
        for callback in list(self._alert_callbacks):
            try:
                callback(alert)
            except Exception:
                pass

    def _notify_resolution(self, alert: Alert) -> None:
        """Notify callbacks of resolution (call without holding _lock)."""
        for callback in list(self._resolution_callbacks):
            try:
                callback(alert)
            except Exception:
                pass

    def start_monitoring(self, interval_seconds: int = 30) -> None:
        """Start background monitoring.

        Args:
            interval_seconds: Check interval
        """
        if self._monitor_thread and self._monitor_thread.is_alive():
            return

        self._stop_monitoring.clear()
        self._monitor_thread = threading.Thread(
            target=self._monitor_loop,
            args=(interval_seconds,),
            daemon=True
        )
        self._monitor_thread.start()

    def stop_monitoring(self) -> None:
        """Stop background monitoring."""
        self._stop_monitoring.set()
        if self._monitor_thread:
            self._monitor_thread.join(timeout=5)

    def _monitor_loop(self, interval: int) -> None:
        """Background monitoring loop."""
        while not self._stop_monitoring.is_set():
            self.check_all()
            self._stop_monitoring.wait(timeout=interval)

    def get_stats(self) -> Dict[str, Any]:
        """Get alert manager statistics.

        Returns:
            Statistics dict
        """
        with self._lock:
            severity_counts = self.get_alerts_by_severity()

            return {
                "registered_rules": len(self._rules),
                "enabled_rules": sum(
                    1 for r in self._rules.values() if r.enabled
                ),
                "active_alerts": len(self._active_alerts),
                "total_alerts_generated": len(self._alert_history),
                "condition_errors": self._condition_errors_total,
                "condition_errors_by_rule": dict(self._condition_errors),
                "alerts_by_severity": {
                    s.value: c for s, c in severity_counts.items()
                },
                "monitoring_active": (
                    self._monitor_thread is not None and
                    self._monitor_thread.is_alive()
                )
            }


def create_threshold_rule(
    name: str,
    get_value_fn: Callable[[], float],
    threshold: float,
    severity: AlertSeverity = AlertSeverity.WARNING,
    comparison: str = ">"
) -> AlertRule:
    """Create a threshold-based alert rule.

    Args:
        name: Rule name
        get_value_fn: Function to get current value
        threshold: Threshold value
        severity: Alert severity
        comparison: Comparison operator (>, <, >=, <=, ==)

    Returns:
        Alert rule
    """
    def condition():
        value = get_value_fn()
        if comparison == ">":
            return value > threshold
        elif comparison == "<":
            return value < threshold
        elif comparison == ">=":
            return value >= threshold
        elif comparison == "<=":
            return value <= threshold
        elif comparison == "==":
            return value == threshold
        return False

    return AlertRule(
        rule_id=f"threshold_{name}_{comparison}_{threshold}",
        name=name,
        condition_fn=condition,
        severity=severity,
        message_template=f"{name} {comparison} {threshold}"
    )
