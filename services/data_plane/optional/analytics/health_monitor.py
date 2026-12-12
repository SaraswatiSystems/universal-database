# Health Monitor
# Phase 12.2: Database health monitoring and status reporting

from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Optional, Union
from datetime import datetime, timedelta, timezone
from enum import Enum
import threading
import time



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

class _StillRunning(Exception):
    """The previous worker for this check has not finished (AUD13-5)."""


class HealthStatus(Enum):
    """Health status levels."""
    HEALTHY = "HEALTHY"
    DEGRADED = "DEGRADED"
    UNHEALTHY = "UNHEALTHY"
    UNKNOWN = "UNKNOWN"


@dataclass
class HealthCheck:
    """Individual health check definition."""
    name: str
    # May return bool, or a HealthStatus (UNKNOWN = no data, not a failure)
    check_fn: Callable[[], Union[bool, HealthStatus]]
    description: str = ""
    timeout_seconds: float = 5.0
    critical: bool = True  # If critical, failure makes overall status UNHEALTHY


@dataclass
class CheckResult:
    """Result of a health check."""
    name: str
    status: HealthStatus
    message: str
    duration_ms: float
    timestamp: datetime
    metadata: Dict[str, Any] = field(default_factory=dict)


@dataclass
class ComponentHealth:
    """Health status of a component."""
    name: str
    status: HealthStatus
    checks: List[CheckResult]
    last_check: datetime
    consecutive_failures: int = 0
    uptime_seconds: float = 0.0
    metadata: Dict[str, Any] = field(default_factory=dict)


class HealthMonitor:
    """Database health monitoring.

    Monitors health of database components and provides
    aggregated health status.

    Example:
        monitor = HealthMonitor()

        # Register health checks
        monitor.register_check(HealthCheck(
            name="storage",
            check_fn=lambda: storage.is_available(),
            description="Storage service availability"
        ))

        monitor.register_check(HealthCheck(
            name="connection_pool",
            check_fn=lambda: pool.available_connections() > 0,
            description="Connection pool has available connections"
        ))

        # Run checks
        status = monitor.check_health()
        print(f"Overall status: {status}")

        # Get detailed status
        components = monitor.get_component_health()
    """

    def __init__(
        self,
        check_interval_seconds: int = 30,
        failure_threshold: int = 3,
        auto_check: bool = False,
        query_analytics: Any = None,
        max_checks: int = 1000,
    ):
        """Initialize health monitor.

        Args:
            check_interval_seconds: Interval for automatic checks
            failure_threshold: Consecutive failures before UNHEALTHY
            auto_check: Whether to run automatic background checks
        """
        self._check_interval = check_interval_seconds
        self._failure_threshold = failure_threshold
        # Cap on registered checks (AUD13-10..13)
        self._max_checks = _validate_cap("max_checks", max_checks)

        # Registered checks
        self._checks: Dict[str, HealthCheck] = {}

        # Component health status
        self._components: Dict[str, ComponentHealth] = {}

        # Overall status
        self._overall_status = HealthStatus.UNKNOWN

        # Start time for uptime calculation
        self._start_time = _utcnow()
        self._start_mono = time.monotonic()

        self._lock = threading.RLock()

        # Live worker thread per check (AUD13-5): a hung check is not
        # re-run while its previous worker is still alive.
        self._workers: Dict[str, threading.Thread] = {}
        self._skipped_runs = 0

        # Background check thread
        self._check_thread: Optional[threading.Thread] = None
        self._stop_check = threading.Event()

        if query_analytics is not None:
            self.register_check(create_query_analytics_check(query_analytics))

        if auto_check:
            self.start_auto_check()

    def register_check(self, check: HealthCheck) -> None:
        """Register a health check.

        Args:
            check: Health check to register

        Raises:
            ValueError: if a new check would exceed ``max_checks``
                (replacing an existing name is always allowed)
        """
        with self._lock:
            if (check.name not in self._checks
                    and len(self._checks) >= self._max_checks):
                raise ValueError(
                    f"health check limit reached ({self._max_checks})")
            self._checks[check.name] = check
            self._components[check.name] = ComponentHealth(
                name=check.name,
                status=HealthStatus.UNKNOWN,
                checks=[],
                last_check=_utcnow()
            )

    def unregister_check(self, name: str) -> bool:
        """Unregister a health check.

        Args:
            name: Check name

        Returns:
            True if check was removed
        """
        with self._lock:
            if name in self._checks:
                del self._checks[name]
                del self._components[name]
                return True
            return False

    def run_check(self, name: str) -> CheckResult:
        """Run a specific health check.

        Args:
            name: Check name

        Returns:
            Check result

        Raises:
            ValueError: If check not found
        """
        with self._lock:
            check = self._checks.get(name)
            if not check:
                raise ValueError("Health check not found")

        start_time = time.time()
        reported = False  # check returned a HealthStatus itself

        try:
            # Run check with timeout
            result = self._run_with_timeout(check.check_fn, check.timeout_seconds,
                                            name)

            duration_ms = (time.time() - start_time) * 1000

            if isinstance(result, HealthStatus):
                reported = True
                status = result
                message = f"Check reported {result.value}"
            elif result:
                status = HealthStatus.HEALTHY
                message = "Check passed"
            else:
                status = HealthStatus.UNHEALTHY
                message = "Check failed"

        except _StillRunning:
            duration_ms = 0.0
            status = HealthStatus.UNHEALTHY
            message = "Previous check still running"

        except TimeoutError:
            duration_ms = check.timeout_seconds * 1000
            status = HealthStatus.UNHEALTHY
            message = "Check timed out"

        except Exception as e:
            duration_ms = (time.time() - start_time) * 1000
            status = HealthStatus.UNHEALTHY
            message = f"Check error: {str(e)}"

        check_result = CheckResult(
            name=name,
            status=status,
            message=message,
            duration_ms=duration_ms,
            timestamp=_utcnow()
        )

        # Update component health
        with self._lock:
            component = self._components[name]
            component.checks.append(check_result)

            # Keep only recent checks
            if len(component.checks) > 100:
                component.checks = component.checks[-100:]

            component.last_check = check_result.timestamp

            if status in (HealthStatus.HEALTHY, HealthStatus.UNKNOWN):
                component.status = status
                component.consecutive_failures = 0
            elif status == HealthStatus.UNHEALTHY and reported:
                # A signal check that measured UNHEALTHY is authoritative.
                component.status = HealthStatus.UNHEALTHY
                component.consecutive_failures += 1
            elif status == HealthStatus.DEGRADED and reported:
                component.status = HealthStatus.DEGRADED
                component.consecutive_failures += 1
            else:
                component.consecutive_failures += 1
                if component.consecutive_failures >= self._failure_threshold:
                    component.status = HealthStatus.UNHEALTHY
                else:
                    component.status = HealthStatus.DEGRADED

        return check_result

    def _run_with_timeout(
        self,
        fn: Callable[[], bool],
        timeout: float,
        name: Optional[str] = None
    ) -> bool:
        """Run function with timeout.

        Args:
            fn: Function to run
            timeout: Timeout in seconds

        Returns:
            Function result

        Raises:
            TimeoutError: If function times out
        """
        result = [None]
        error = [None]

        def wrapper():
            try:
                result[0] = fn()
            except Exception as e:
                error[0] = e

        thread = threading.Thread(target=wrapper)
        thread.daemon = True
        if name is not None:
            with self._lock:
                prev = self._workers.get(name)
                if prev is not None and prev.is_alive():
                    self._skipped_runs += 1
                    raise _StillRunning()
                self._workers[name] = thread
                thread.start()
        else:
            thread.start()
        thread.join(timeout=timeout)

        if thread.is_alive():
            raise TimeoutError("Check timed out")

        if error[0]:
            raise error[0]

        return result[0]

    def check_health(self) -> HealthStatus:
        """Run all health checks and return overall status.

        Returns:
            Overall health status
        """
        with self._lock:
            check_names = list(self._checks.keys())

        results = []
        for name in check_names:
            result = self.run_check(name)
            results.append(result)

        # Determine overall status
        with self._lock:
            critical_unhealthy = False
            any_unhealthy = False
            any_degraded = False
            any_known = False

            for name, check in self._checks.items():
                component = self._components[name]
                if component.status != HealthStatus.UNKNOWN:
                    any_known = True

                if component.status == HealthStatus.UNHEALTHY:
                    any_unhealthy = True
                    if check.critical:
                        critical_unhealthy = True
                elif component.status == HealthStatus.DEGRADED:
                    any_degraded = True

            if critical_unhealthy:
                self._overall_status = HealthStatus.UNHEALTHY
            elif any_unhealthy or any_degraded:
                self._overall_status = HealthStatus.DEGRADED
            elif not any_known:
                # No checks, or no check has data: cannot claim healthy.
                self._overall_status = HealthStatus.UNKNOWN
            else:
                self._overall_status = HealthStatus.HEALTHY

            return self._overall_status

    def get_status(self) -> HealthStatus:
        """Get current overall health status.

        Returns:
            Overall health status
        """
        with self._lock:
            return self._overall_status

    def get_component_health(self) -> Dict[str, ComponentHealth]:
        """Get health status of all components.

        Returns:
            Dict of component name -> health
        """
        with self._lock:
            return {name: comp for name, comp in self._components.items()}

    def get_component_status(self, name: str) -> Optional[ComponentHealth]:
        """Get health status of a specific component.

        Args:
            name: Component name

        Returns:
            Component health or None
        """
        with self._lock:
            return self._components.get(name)

    def get_uptime(self) -> timedelta:
        """Get monitor uptime.

        Returns:
            Uptime duration
        """
        return timedelta(seconds=time.monotonic() - self._start_mono)

    def start_auto_check(self) -> None:
        """Start automatic background health checks."""
        if self._check_thread and self._check_thread.is_alive():
            return

        self._stop_check.clear()
        self._check_thread = threading.Thread(
            target=self._auto_check_loop,
            daemon=True
        )
        self._check_thread.start()

    def stop_auto_check(self) -> None:
        """Stop automatic background health checks."""
        self._stop_check.set()
        if self._check_thread:
            self._check_thread.join(timeout=5)

    def _auto_check_loop(self) -> None:
        """Background loop for automatic health checks."""
        while not self._stop_check.is_set():
            self.check_health()
            self._stop_check.wait(timeout=self._check_interval)

    def get_recent_checks(
        self,
        name: str,
        limit: int = 10
    ) -> List[CheckResult]:
        """Get recent check results for a component.

        Args:
            name: Component name
            limit: Maximum results

        Returns:
            List of recent check results
        """
        with self._lock:
            component = self._components.get(name)
            if not component:
                return []
            return component.checks[-limit:]

    def get_stats(self) -> Dict[str, Any]:
        """Get health monitoring statistics.

        Returns:
            Statistics dict
        """
        with self._lock:
            status_counts = {s.value: 0 for s in HealthStatus}
            for component in self._components.values():
                status_counts[component.status.value] += 1

            return {
                "overall_status": self._overall_status.value,
                "registered_checks": len(self._checks),
                "component_statuses": status_counts,
                "uptime_seconds": self.get_uptime().total_seconds(),
                "check_interval_seconds": self._check_interval,
                "failure_threshold": self._failure_threshold,
                "skipped_runs": self._skipped_runs,
            }


def create_standard_checks(storage_service=None, transaction_service=None) -> List[HealthCheck]:
    """Create standard health checks for common services.

    Args:
        storage_service: Storage service to check
        transaction_service: Transaction service to check

    Returns:
        List of health checks
    """
    checks = []

    if storage_service:
        checks.append(HealthCheck(
            name="storage",
            check_fn=lambda: storage_service is not None,
            description="Storage service is available",
            critical=True
        ))

    if transaction_service:
        checks.append(HealthCheck(
            name="transactions",
            check_fn=lambda: transaction_service is not None,
            description="Transaction service is available",
            critical=True
        ))

    # Memory check (always available)
    def check_memory():
        import sys
        # Simple check - could be enhanced
        return True

    checks.append(HealthCheck(
        name="memory",
        check_fn=check_memory,
        description="Memory is available",
        critical=False
    ))

    return checks


def create_query_analytics_check(
    analytics: Any,
    window_seconds: float = 300,
    min_queries: int = 1,
    error_rate_degraded: float = 0.05,
    error_rate_unhealthy: float = 0.25,
    slow_ratio_degraded: float = 0.10,
    slow_ratio_unhealthy: float = 0.50,
    name: str = "query_analytics",
) -> HealthCheck:
    """Health check derived from recorded query signals.

    Returns UNKNOWN when fewer than ``min_queries`` queries were recorded in
    the window (no data is not healthy), otherwise UNHEALTHY / DEGRADED /
    HEALTHY from the error rate and the share of queries at or above the
    analytics slow-query threshold.
    """
    def check() -> HealthStatus:
        s = analytics.get_window_summary(window_seconds)
        if s["queries"] < max(1, min_queries):
            return HealthStatus.UNKNOWN
        if (s["error_rate"] >= error_rate_unhealthy
                or s["slow_ratio"] >= slow_ratio_unhealthy):
            return HealthStatus.UNHEALTHY
        if (s["error_rate"] >= error_rate_degraded
                or s["slow_ratio"] >= slow_ratio_degraded):
            return HealthStatus.DEGRADED
        return HealthStatus.HEALTHY

    return HealthCheck(
        name=name,
        check_fn=check,
        description="Query error rate and slow-query ratio",
        critical=True,
    )
