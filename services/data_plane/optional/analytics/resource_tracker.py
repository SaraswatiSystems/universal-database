# Resource Tracker
# Phase 12.3: Resource usage monitoring and tracking

from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Optional
from datetime import datetime, timedelta, timezone
from enum import Enum
import threading
import time
import math
import sys


def _utcnow() -> datetime:
    """Timezone-aware UTC now for display timestamps (AUD26-OBS-10)."""
    return datetime.now(timezone.utc)


def _as_aware(dt: datetime) -> datetime:
    """Treat a naive datetime as UTC so it compares with aware timestamps."""
    return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt


def _validate_value(value: Any) -> None:
    """Reject non-numbers, bools and NaN/inf (AUD13-6)."""
    if (isinstance(value, bool) or not isinstance(value, (int, float))
            or not math.isfinite(value)):
        raise ValueError("value must be a finite int or float")



def _validate_cap(name: str, value: int) -> int:
    """Validate a registration cap (AUD13-10..13): positive int, not bool."""
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        raise ValueError(f"{name} must be a positive int")
    return value

class ResourceType(Enum):
    """Types of resources to track."""
    MEMORY = "MEMORY"
    CPU = "CPU"
    DISK = "DISK"
    CONNECTIONS = "CONNECTIONS"
    QUERIES = "QUERIES"
    TRANSACTIONS = "TRANSACTIONS"
    CACHE = "CACHE"
    CUSTOM = "CUSTOM"


@dataclass
class ResourceMetrics:
    """Metrics for a resource at a point in time."""
    resource_type: ResourceType
    current: float
    maximum: float
    minimum: float
    average: float
    timestamp: datetime
    unit: str = ""
    metadata: Dict[str, Any] = field(default_factory=dict)

    @property
    def utilization(self) -> float:
        """Get utilization as a percentage."""
        if self.maximum == 0:
            return 0.0
        return (self.current / self.maximum) * 100


@dataclass
class ResourceSample:
    """A single resource measurement."""
    value: float
    timestamp: datetime


@dataclass
class ResourceConfig:
    """Configuration for resource tracking."""
    resource_type: ResourceType
    name: str
    max_value: Optional[float] = None
    unit: str = ""
    sample_fn: Optional[Callable[[], float]] = None
    warning_threshold: float = 80.0  # Percentage
    critical_threshold: float = 95.0  # Percentage


class ResourceTracker:
    """Tracks resource usage over time.

    Monitors system resources like memory, connections, and
    custom application metrics.

    Example:
        tracker = ResourceTracker()

        # Register resources to track
        tracker.register_resource(ResourceConfig(
            resource_type=ResourceType.MEMORY,
            name="heap_memory",
            max_value=1024 * 1024 * 1024,  # 1GB
            unit="bytes",
            sample_fn=lambda: get_memory_usage()
        ))

        tracker.register_resource(ResourceConfig(
            resource_type=ResourceType.CONNECTIONS,
            name="db_connections",
            max_value=100,
            sample_fn=lambda: pool.active_connections()
        ))

        # Record samples
        tracker.sample_all()

        # Get metrics
        metrics = tracker.get_metrics("heap_memory")
        print(f"Memory: {metrics.current}/{metrics.maximum} ({metrics.utilization}%)")
    """

    def __init__(
        self,
        history_size: int = 1000,
        sample_interval_seconds: int = 10,
        auto_sample: bool = False,
        max_resources: int = 1000
    ):
        """Initialize resource tracker.

        Args:
            history_size: Maximum samples to keep per resource
            sample_interval_seconds: Interval for automatic sampling
            auto_sample: Whether to start automatic sampling
        """
        self._history_size = history_size
        # Cap on registered resources (AUD13-10..13)
        self._max_resources = _validate_cap("max_resources", max_resources)
        self._sample_interval = sample_interval_seconds

        # Resource configurations
        self._configs: Dict[str, ResourceConfig] = {}

        # Sample history per resource
        self._samples: Dict[str, List[ResourceSample]] = {}

        self._lock = threading.RLock()

        # Background sampling
        self._sample_thread: Optional[threading.Thread] = None
        self._stop_sampling = threading.Event()

        # Callbacks for threshold breaches
        self._threshold_callbacks: List[Callable[[str, ResourceMetrics], None]] = []

        if auto_sample:
            self.start_auto_sample()

    def register_resource(self, config: ResourceConfig) -> None:
        """Register a resource to track.

        Args:
            config: Resource configuration

        Raises:
            ValueError: if a new resource would exceed ``max_resources``
                (replacing an existing name is always allowed)
        """
        with self._lock:
            if (config.name not in self._configs
                    and len(self._configs) >= self._max_resources):
                raise ValueError(
                    f"resource limit reached ({self._max_resources})")
            self._configs[config.name] = config
            self._samples[config.name] = []

    def unregister_resource(self, name: str) -> bool:
        """Unregister a resource.

        Args:
            name: Resource name

        Returns:
            True if resource was removed
        """
        with self._lock:
            if name in self._configs:
                del self._configs[name]
                del self._samples[name]
                return True
            return False

    def record(self, name: str, value: float) -> None:
        """Record a resource sample manually.

        Args:
            name: Resource name
            value: Current value (finite int/float, not bool)

        Raises:
            ValueError: unknown resource, or ``value`` is not a finite
                number (checked before anything is appended, AUD13-6).
        """
        _validate_value(value)
        with self._lock:
            if name not in self._configs:
                raise ValueError("Resource not registered")

            sample = ResourceSample(
                value=value,
                timestamp=_utcnow()
            )

            samples = self._samples[name]
            samples.append(sample)

            # Trim history
            if len(samples) > self._history_size:
                self._samples[name] = samples[-self._history_size:]

            # Check thresholds; callbacks run outside the lock (AUD13-11)
            breach = self._check_thresholds(name)
        if breach is not None:
            self._fire_threshold(name, breach)

    def sample(self, name: str) -> Optional[float]:
        """Sample a resource using its configured function.

        Args:
            name: Resource name

        Returns:
            Sampled value or None if no sample function
        """
        with self._lock:
            config = self._configs.get(name)
            if not config:
                raise ValueError("Resource not registered")

            if not config.sample_fn:
                return None

        # Run sample function outside lock
        try:
            value = config.sample_fn()
            _validate_value(value)  # AUD13-6: bad samples are dropped
            self.record(name, value)
            return value
        except Exception:
            return None

    def sample_all(self) -> Dict[str, float]:
        """Sample all registered resources.

        Returns:
            Dict of resource name -> sampled value
        """
        with self._lock:
            names = list(self._configs.keys())

        results = {}
        for name in names:
            value = self.sample(name)
            if value is not None:
                results[name] = value

        return results

    def get_metrics(self, name: str) -> Optional[ResourceMetrics]:
        """Get current metrics for a resource.

        Args:
            name: Resource name

        Returns:
            Resource metrics or None
        """
        with self._lock:
            config = self._configs.get(name)
            if not config:
                return None

            samples = self._samples.get(name, [])
            if not samples:
                return ResourceMetrics(
                    resource_type=config.resource_type,
                    current=0,
                    maximum=config.max_value or 0,
                    minimum=0,
                    average=0,
                    timestamp=_utcnow(),
                    unit=config.unit
                )

            values = [s.value for s in samples]
            current = values[-1]

            return ResourceMetrics(
                resource_type=config.resource_type,
                current=current,
                maximum=config.max_value or max(values),
                minimum=min(values),
                average=sum(values) / len(values),
                timestamp=samples[-1].timestamp,
                unit=config.unit
            )

    def get_all_metrics(self) -> Dict[str, ResourceMetrics]:
        """Get metrics for all resources.

        Returns:
            Dict of resource name -> metrics
        """
        with self._lock:
            names = list(self._configs.keys())

        results = {}
        for name in names:
            metrics = self.get_metrics(name)
            if metrics:
                results[name] = metrics

        return results

    def get_history(
        self,
        name: str,
        limit: int = 100,
        since: Optional[datetime] = None
    ) -> List[ResourceSample]:
        """Get sample history for a resource.

        Args:
            name: Resource name
            limit: Maximum samples to return
            since: Only return samples after this time

        Returns:
            List of samples
        """
        with self._lock:
            samples = self._samples.get(name, [])

            if since:
                since = _as_aware(since)
                samples = [s for s in samples if _as_aware(s.timestamp) >= since]

            return samples[-limit:]

    def _check_thresholds(self, name: str) -> Optional["ResourceMetrics"]:
        """Return breach metrics if the resource exceeds its warning
        threshold, else None. Called under the lock; does not notify."""
        config = self._configs.get(name)
        if not config or not config.max_value:
            return None

        samples = self._samples.get(name, [])
        if not samples:
            return None

        current = samples[-1].value
        utilization = (current / config.max_value) * 100

        if utilization >= config.warning_threshold:
            metrics = ResourceMetrics(
                resource_type=config.resource_type,
                current=current,
                maximum=config.max_value,
                minimum=min(s.value for s in samples),
                average=sum(s.value for s in samples) / len(samples),
                timestamp=samples[-1].timestamp,
                unit=config.unit
            )

            return metrics
        return None

    def _fire_threshold(self, name: str, metrics: "ResourceMetrics") -> None:
        """Invoke threshold callbacks (never under ``_lock``)."""
        for callback in list(self._threshold_callbacks):
            try:
                callback(name, metrics)
            except Exception:
                pass

    def on_threshold_breach(
        self,
        callback: Callable[[str, ResourceMetrics], None]
    ) -> None:
        """Register callback for threshold breaches.

        Args:
            callback: Function(resource_name, metrics)
        """
        self._threshold_callbacks.append(callback)

    def start_auto_sample(self) -> None:
        """Start automatic background sampling."""
        if self._sample_thread and self._sample_thread.is_alive():
            return

        self._stop_sampling.clear()
        self._sample_thread = threading.Thread(
            target=self._auto_sample_loop,
            daemon=True
        )
        self._sample_thread.start()

    def stop_auto_sample(self) -> None:
        """Stop automatic background sampling."""
        self._stop_sampling.set()
        if self._sample_thread:
            self._sample_thread.join(timeout=5)

    def _auto_sample_loop(self) -> None:
        """Background loop for automatic sampling."""
        while not self._stop_sampling.is_set():
            self.sample_all()
            self._stop_sampling.wait(timeout=self._sample_interval)

    def get_stats(self) -> Dict[str, Any]:
        """Get tracker statistics.

        Returns:
            Statistics dict
        """
        with self._lock:
            total_samples = sum(
                len(samples) for samples in self._samples.values()
            )

            return {
                "registered_resources": len(self._configs),
                "total_samples": total_samples,
                "history_size_limit": self._history_size,
                "sample_interval_seconds": self._sample_interval,
                "auto_sampling": (
                    self._sample_thread is not None and
                    self._sample_thread.is_alive()
                )
            }


def create_memory_tracker() -> ResourceConfig:
    """Create a memory tracking configuration.

    Returns:
        Resource config for memory tracking
    """
    def get_memory():
        # Simple Python memory estimate
        return sys.getsizeof([])  # Placeholder

    return ResourceConfig(
        resource_type=ResourceType.MEMORY,
        name="python_memory",
        unit="bytes",
        sample_fn=get_memory
    )
