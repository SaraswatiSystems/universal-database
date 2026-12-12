# Observability Service Interface

from abc import ABC, abstractmethod
from typing import Any, Dict, List, Optional
from enum import Enum


class MetricType(Enum):
    """Types of metrics."""
    COUNTER = "counter"
    GAUGE = "gauge"
    HISTOGRAM = "histogram"


class ObservabilityService(ABC):
    """Interface for observability (metrics and tracing)."""

    @abstractmethod
    def record_metric(self, name: str, value: float, metric_type: MetricType = MetricType.COUNTER,
                     tags: Optional[Dict[str, str]] = None) -> None:
        """Record a metric.

        Args:
            name: Metric name
            value: Metric value
            metric_type: Type of metric
            tags: Optional tags/labels
        """
        pass

    @abstractmethod
    def get_metrics(self, name: Optional[str] = None) -> Dict[str, Any]:
        """Get metrics.

        Args:
            name: Optional metric name filter

        Returns:
            Metrics data
        """
        pass

    @abstractmethod
    def start_trace(self, operation: str, tags: Optional[Dict[str, str]] = None) -> str:
        """Start a trace span.

        Args:
            operation: Operation name
            tags: Optional tags

        Returns:
            Trace ID
        """
        pass

    @abstractmethod
    def end_trace(self, trace_id: str, success: bool = True, error: Optional[str] = None) -> None:
        """End a trace span.

        Args:
            trace_id: Trace ID
            success: Whether operation succeeded
            error: Optional error message
        """
        pass

    @abstractmethod
    def get_traces(self, operation: Optional[str] = None, limit: int = 100) -> List[Dict[str, Any]]:
        """Get trace data.

        Args:
            operation: Optional operation filter
            limit: Maximum number of traces to return

        Returns:
            List of trace data
        """
        pass

    @abstractmethod
    def export_prometheus_format(self) -> str:
        """Export all metrics in Prometheus text exposition format.

        Returns:
            Metrics formatted as Prometheus text exposition.
        """
        pass

    @abstractmethod
    def create_histogram(self, name: str, buckets: List[float]) -> None:
        """Create a histogram metric with specified bucket boundaries.

        Args:
            name: Histogram metric name.
            buckets: Sorted list of upper-bound bucket boundaries.
        """
        pass

    @abstractmethod
    def observe_histogram(self, name: str, value: float) -> None:
        """Record an observation in a histogram.

        Args:
            name: Histogram metric name.
            value: Observed value.
        """
        pass

    @abstractmethod
    def get_histogram(self, name: str) -> Dict[str, Any]:
        """Get histogram data including bucket counts, sum, and count.

        Args:
            name: Histogram metric name.

        Returns:
            Dict with 'buckets' (dict of boundary->count), 'sum', 'count', and 'inf'.
        """
        pass

    @abstractmethod
    def export_otlp_format(self) -> Dict[str, Any]:
        """Export traces in OpenTelemetry Protocol (OTLP) JSON format.

        Returns:
            Dict in OTLP JSON format with resourceSpans.
        """
        pass

    @abstractmethod
    def log(self, level: str, message: str, metadata: Optional[Dict[str, Any]] = None) -> None:
        """Store a log entry.

        Args:
            level: Log level (e.g., 'DEBUG', 'INFO', 'WARNING', 'ERROR', 'CRITICAL').
            message: Log message text.
            metadata: Optional additional metadata.
        """
        pass

    @abstractmethod
    def search_logs(
        self,
        query: Optional[str] = None,
        level: Optional[str] = None,
        start_time: Optional[float] = None,
        end_time: Optional[float] = None,
        limit: int = 100
    ) -> List[Dict[str, Any]]:
        """Search and filter stored log entries.

        Args:
            query: Substring to search for in log messages.
            level: Filter by log level.
            start_time: Include only logs at or after this timestamp.
            end_time: Include only logs at or before this timestamp.
            limit: Maximum number of entries to return.

        Returns:
            List of matching log entries, most recent first.
        """
        pass

    @abstractmethod
    def get_log_stats(self) -> Dict[str, int]:
        """Get log entry counts grouped by level.

        Returns:
            Dict mapping log level to count.
        """
        pass

    @abstractmethod
    def get_stats(self) -> Dict[str, Any]:
        """Get observability statistics.

        Returns:
            Statistics
        """
        pass

    @abstractmethod
    def export_to_otlp(self, endpoint: str, timeout: float = 5.0) -> Dict[str, Any]:
        """Export traces to an OTLP-compatible collector via HTTP POST.

        Args:
            endpoint: OTLP collector URL (e.g., 'http://localhost:4318/v1/traces').
            timeout: Request timeout in seconds.

        Returns:
            Dict with status, traces_sent count, and any error.
        """
        pass

    @abstractmethod
    def start_prometheus_endpoint(self, host: str = '127.0.0.1',
                                  port: int = 9090,
                                  token: Optional[str] = None) -> Dict[str, Any]:
        """Start a minimal HTTP server exposing /metrics for Prometheus scraping.

        Args:
            host: Bind address (loopback unless ``token`` is given).
            port: Port number.
            token: Bearer token required on /metrics when set.

        Returns:
            Dict with host, port, and endpoint URL.
        """
        pass

    @abstractmethod
    def stop_prometheus_endpoint(self) -> None:
        """Stop the Prometheus scrape endpoint."""
        pass

    @abstractmethod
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
        pass

    @abstractmethod
    def ship_logs(self) -> Dict[str, Any]:
        """Ship current logs to the configured log directory with rotation.

        Returns:
            Dict with logs_written count and file path.
        """
        pass

    @abstractmethod
    def get_log_shipping_stats(self) -> Dict[str, Any]:
        """Return log shipping statistics.

        Returns:
            Dict with shipping configuration and statistics.
        """
        pass
