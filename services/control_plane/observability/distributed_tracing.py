# Distributed Tracing with Correlation IDs

import time
import uuid
import random
import threading
from typing import Any, Dict, List, Optional
from dataclasses import dataclass, field
from collections import deque

# AUD7-11: stored trace text is capped (strings truncated plus a marker).
MAX_TRACE_TEXT_LEN = 1024
MAX_SPAN_TAGS = 64
MAX_SPAN_EVENTS = 128
MAX_EVENT_ATTRS = 32
MAX_BAGGAGE_ITEMS = 32
TRUNCATED_MARKER = '...[truncated]'


def _cap_text(value: Any) -> str:
    """Return ``value`` as a string of at most MAX_TRACE_TEXT_LEN (+ marker)."""
    text = value if isinstance(value, str) else str(value)
    if len(text) <= MAX_TRACE_TEXT_LEN:
        return text
    return text[:MAX_TRACE_TEXT_LEN] + TRUNCATED_MARKER


def _cap_attr(value: Any) -> Any:
    """Keep scalars; cap strings; render anything else as capped text."""
    if value is None or isinstance(value, (bool, int, float)):
        return value
    return _cap_text(value)


def _cap_map(items: Optional[Dict[Any, Any]], limit: int) -> Dict[str, str]:
    """Cap a str->str mapping: at most ``limit`` items, keys and values capped."""
    out: Dict[str, str] = {}
    for k, v in (items or {}).items():
        if len(out) >= limit:
            break
        out[_cap_text(k)] = _cap_text(v)
    return out


@dataclass
class TraceContext:
    """Context propagated across service boundaries.

    Carries trace correlation IDs and baggage items that flow
    through the entire request path.

    Attributes:
        trace_id: Unique identifier for the entire trace.
        span_id: Unique identifier for the current span.
        parent_span_id: Span ID of the parent, or None for root spans.
        baggage: Propagated key-value pairs carried across boundaries.
        sample_rate: Fraction of traces to record (0.0 to 1.0).
    """
    trace_id: str
    span_id: str
    parent_span_id: Optional[str] = None
    baggage: Dict[str, str] = field(default_factory=dict)
    sample_rate: float = 1.0


@dataclass
class Span:
    """A single unit of work within a distributed trace.

    Represents a timed operation with metadata, tags, and log events.

    Attributes:
        span_id: Unique identifier for this span.
        trace_id: Trace this span belongs to.
        parent_span_id: Parent span ID, or None for root spans.
        operation_name: Name of the operation being traced.
        service_name: Name of the service executing this span.
        start_time: Epoch timestamp when the span started.
        end_time: Epoch timestamp when the span ended, or None if active.
        status: Span outcome, either 'ok' or 'error'.
        tags: Key-value metadata attached to the span.
        events: Log entries recorded during the span's lifetime.
    """
    span_id: str
    trace_id: str
    parent_span_id: Optional[str]
    operation_name: str
    service_name: str
    start_time: float
    end_time: Optional[float] = None
    status: str = 'ok'
    tags: Dict[str, str] = field(default_factory=dict)
    events: List[Dict[str, Any]] = field(default_factory=list)

    def add_event(self, name: str, attributes: Optional[Dict[str, Any]] = None) -> None:
        """Add a log event to this span.

        Args:
            name: Event name.
            attributes: Optional event attributes.
        """
        if len(self.events) >= MAX_SPAN_EVENTS:
            return
        attrs: Dict[str, Any] = {}
        for k, v in (attributes or {}).items():
            if len(attrs) >= MAX_EVENT_ATTRS:
                break
            attrs[_cap_text(k)] = _cap_attr(v)
        self.events.append({
            'name': _cap_text(name),
            'timestamp': time.time(),
            'attributes': attrs,
        })

    def set_tag(self, key: str, value: str) -> None:
        """Set a tag on this span.

        Args:
            key: Tag key.
            value: Tag value.
        """
        key = _cap_text(key)
        if key not in self.tags and len(self.tags) >= MAX_SPAN_TAGS:
            return
        self.tags[key] = _cap_text(value)

    @property
    def duration(self) -> Optional[float]:
        """Calculate span duration in seconds.

        Returns:
            Duration in seconds, or None if span has not ended.
        """
        if self.end_time is None:
            return None
        return self.end_time - self.start_time

    def to_dict(self) -> Dict[str, Any]:
        """Serialize span to a dictionary.

        Returns:
            Dictionary representation of the span.
        """
        return {
            'span_id': self.span_id,
            'trace_id': self.trace_id,
            'parent_span_id': self.parent_span_id,
            'operation_name': self.operation_name,
            'service_name': self.service_name,
            'start_time': self.start_time,
            'end_time': self.end_time,
            'duration': self.duration,
            'status': self.status,
            'tags': dict(self.tags),
            'events': list(self.events),
        }


# Header keys used for context propagation
_HEADER_TRACE_ID = 'X-Trace-Id'
_HEADER_SPAN_ID = 'X-Span-Id'
_HEADER_PARENT_SPAN_ID = 'X-Parent-Span-Id'
_HEADER_SAMPLE_RATE = 'X-Trace-Sample-Rate'
_HEADER_BAGGAGE_PREFIX = 'X-Baggage-'


class DistributedTracer:
    """Distributed tracing service with correlation ID propagation.

    Provides trace and span lifecycle management, context propagation
    via inject/extract, sampling, and in-memory span storage.

    Example:
        tracer = DistributedTracer(sample_rate=1.0)
        ctx = tracer.start_trace('handle_request', 'api-gateway')
        span = tracer.start_span(ctx, 'db_query', 'storage-service')
        # ... do work ...
        tracer.end_span(span)
        traces = tracer.get_trace(ctx.trace_id)
    """

    def __init__(
        self,
        sample_rate: float = 1.0,
        max_spans: int = 10000,
    ) -> None:
        """Initialize the distributed tracer.

        Args:
            sample_rate: Default fraction of traces to record (0.0 to 1.0).
            max_spans: Maximum number of completed spans to keep in memory.
        """
        if not 0.0 <= sample_rate <= 1.0:
            raise ValueError(f"sample_rate must be between 0.0 and 1.0, got {sample_rate}")

        self._sample_rate = sample_rate
        self._max_spans = max_spans
        self._completed_spans: deque = deque(maxlen=max_spans)
        self._active_spans: Dict[str, Span] = {}
        self._lock = threading.Lock()

    def _should_sample(self, sample_rate: float) -> bool:
        """Determine whether a trace should be sampled.

        Args:
            sample_rate: Sampling rate to evaluate.

        Returns:
            True if the trace should be recorded.
        """
        if sample_rate >= 1.0:
            return True
        if sample_rate <= 0.0:
            return False
        return random.random() < sample_rate

    def start_trace(
        self,
        operation: str,
        service_name: str,
        baggage: Optional[Dict[str, str]] = None,
        sample_rate: Optional[float] = None,
    ) -> TraceContext:
        """Start a new distributed trace and its root span.

        Creates a new TraceContext with a unique trace_id and starts
        the root span. If sampling decides this trace should not be
        recorded, the root span is still created but not stored.

        Args:
            operation: Name of the root operation.
            service_name: Name of the originating service.
            baggage: Optional key-value pairs to propagate across boundaries.
            sample_rate: Override default sample rate for this trace.

        Returns:
            TraceContext for the new trace.
        """
        effective_rate = sample_rate if sample_rate is not None else self._sample_rate
        trace_id = str(uuid.uuid4())
        span_id = str(uuid.uuid4())

        context = TraceContext(
            trace_id=trace_id,
            span_id=span_id,
            parent_span_id=None,
            baggage=_cap_map(baggage, MAX_BAGGAGE_ITEMS),
            sample_rate=effective_rate,
        )

        sampled = self._should_sample(effective_rate)

        span = Span(
            span_id=span_id,
            trace_id=trace_id,
            parent_span_id=None,
            operation_name=_cap_text(operation),
            service_name=_cap_text(service_name),
            start_time=time.time(),
            tags={'sampling.sampled': str(sampled)},
        )

        if sampled:
            with self._lock:
                self._active_spans[span_id] = span

        return context

    def start_span(
        self,
        context: TraceContext,
        operation: str,
        service_name: str,
        tags: Optional[Dict[str, str]] = None,
    ) -> Span:
        """Start a new child span within an existing trace.

        Args:
            context: Parent trace context.
            operation: Name of the operation for this span.
            service_name: Name of the service executing this span.
            tags: Optional tags to attach to the span.

        Returns:
            The newly created Span.
        """
        span_id = str(uuid.uuid4())
        sampled = self._should_sample(context.sample_rate)

        span = Span(
            span_id=span_id,
            trace_id=context.trace_id,
            parent_span_id=context.span_id,
            operation_name=_cap_text(operation),
            service_name=_cap_text(service_name),
            start_time=time.time(),
            tags=_cap_map(tags, MAX_SPAN_TAGS - 1),
        )
        span.tags['sampling.sampled'] = str(sampled)

        if sampled:
            with self._lock:
                self._active_spans[span_id] = span

        # Update context to point at the new span so further children
        # are nested correctly.
        context.span_id = span_id
        context.parent_span_id = context.span_id

        return span

    def end_span(
        self,
        span: Span,
        status: str = 'ok',
        error: Optional[str] = None,
    ) -> None:
        """End an active span and move it to completed storage.

        Args:
            span: The span to end.
            status: Outcome status, either 'ok' or 'error'.
            error: Optional error message if status is 'error'.
        """
        span.end_time = time.time()
        span.status = status

        if error is not None:
            span.set_tag('error.message', error)
            span.add_event('error', {'message': error})

        with self._lock:
            if span.span_id in self._active_spans:
                del self._active_spans[span.span_id]
                self._completed_spans.append(span)

    def inject_context(self, context: TraceContext) -> Dict[str, str]:
        """Serialize a TraceContext into headers for propagation.

        Encodes the trace context into a dictionary suitable for
        inclusion in HTTP headers or message metadata.

        Args:
            context: The trace context to propagate.

        Returns:
            Dictionary of header key-value pairs.
        """
        headers: Dict[str, str] = {
            _HEADER_TRACE_ID: context.trace_id,
            _HEADER_SPAN_ID: context.span_id,
            _HEADER_SAMPLE_RATE: str(context.sample_rate),
        }

        if context.parent_span_id is not None:
            headers[_HEADER_PARENT_SPAN_ID] = context.parent_span_id

        for key, value in context.baggage.items():
            headers[f"{_HEADER_BAGGAGE_PREFIX}{key}"] = value

        return headers

    def extract_context(self, headers: Dict[str, str]) -> TraceContext:
        """Deserialize a TraceContext from propagated headers.

        Reconstructs a TraceContext from header key-value pairs received
        from an upstream service.

        Args:
            headers: Dictionary of header key-value pairs.

        Returns:
            Reconstructed TraceContext.

        Raises:
            ValueError: If required trace headers are missing.
        """
        trace_id = headers.get(_HEADER_TRACE_ID)
        span_id = headers.get(_HEADER_SPAN_ID)

        if not trace_id or not span_id:
            raise ValueError(
                "Missing required trace headers: "
                f"{_HEADER_TRACE_ID} and {_HEADER_SPAN_ID} are required"
            )

        parent_span_id = headers.get(_HEADER_PARENT_SPAN_ID)

        try:
            sample_rate = float(headers.get(_HEADER_SAMPLE_RATE, str(self._sample_rate)))
        except (ValueError, TypeError):
            sample_rate = self._sample_rate

        # Extract baggage items
        baggage: Dict[str, str] = {}
        prefix_len = len(_HEADER_BAGGAGE_PREFIX)
        for key, value in headers.items():
            if key.startswith(_HEADER_BAGGAGE_PREFIX):
                baggage_key = key[prefix_len:]
                if len(baggage) >= MAX_BAGGAGE_ITEMS:
                    break
                baggage[_cap_text(baggage_key)] = _cap_text(value)

        return TraceContext(
            trace_id=trace_id,
            span_id=span_id,
            parent_span_id=parent_span_id,
            baggage=baggage,
            sample_rate=sample_rate,
        )

    def get_trace(self, trace_id: str) -> List[Span]:
        """Retrieve all spans belonging to a specific trace.

        Args:
            trace_id: The trace ID to look up.

        Returns:
            List of spans in the trace, ordered by start time.
        """
        with self._lock:
            spans = [
                s for s in self._completed_spans
                if s.trace_id == trace_id
            ]
            # Include any still-active spans for this trace
            spans.extend(
                s for s in self._active_spans.values()
                if s.trace_id == trace_id
            )

        spans.sort(key=lambda s: s.start_time)
        return spans

    def get_traces(
        self,
        service: Optional[str] = None,
        operation: Optional[str] = None,
        limit: int = 100,
    ) -> List[Dict[str, Any]]:
        """Retrieve trace summaries with optional filtering.

        Groups completed spans by trace_id and returns summary
        information for each trace.

        Args:
            service: Optional service name filter.
            operation: Optional operation name filter.
            limit: Maximum number of traces to return.

        Returns:
            List of trace summary dictionaries, most recent first.
        """
        with self._lock:
            all_spans = list(self._completed_spans)

        # Group spans by trace_id
        traces_map: Dict[str, List[Span]] = {}
        for span in all_spans:
            if service and span.service_name != service:
                continue
            if operation and span.operation_name != operation:
                continue
            traces_map.setdefault(span.trace_id, []).append(span)

        # Build trace summaries
        summaries: List[Dict[str, Any]] = []
        for trace_id, spans in traces_map.items():
            spans.sort(key=lambda s: s.start_time)
            root_span = spans[0]
            last_span = max(spans, key=lambda s: s.end_time or s.start_time)

            trace_start = root_span.start_time
            trace_end = last_span.end_time or last_span.start_time
            has_error = any(s.status == 'error' for s in spans)

            summaries.append({
                'trace_id': trace_id,
                'root_operation': root_span.operation_name,
                'root_service': root_span.service_name,
                'span_count': len(spans),
                'start_time': trace_start,
                'end_time': trace_end,
                'duration': trace_end - trace_start,
                'status': 'error' if has_error else 'ok',
                'services': list({s.service_name for s in spans}),
                'spans': [s.to_dict() for s in spans],
            })

        # Sort by start_time descending (most recent first)
        summaries.sort(key=lambda t: t['start_time'], reverse=True)
        return summaries[:limit]

    def get_active_spans(self) -> List[Span]:
        """Get all currently active (unfinished) spans.

        Returns:
            List of active spans.
        """
        with self._lock:
            return list(self._active_spans.values())

    def get_stats(self) -> Dict[str, Any]:
        """Get tracer statistics.

        Returns:
            Dictionary with tracer statistics.
        """
        with self._lock:
            completed = list(self._completed_spans)
            active_count = len(self._active_spans)

        error_count = sum(1 for s in completed if s.status == 'error')
        ok_count = sum(1 for s in completed if s.status == 'ok')
        total_completed = len(completed)

        durations = [s.duration for s in completed if s.duration is not None]
        avg_duration = sum(durations) / len(durations) if durations else 0.0

        unique_traces = len({s.trace_id for s in completed})
        unique_services = len({s.service_name for s in completed})

        return {
            'sample_rate': self._sample_rate,
            'max_spans': self._max_spans,
            'active_spans': active_count,
            'completed_spans': total_completed,
            'unique_traces': unique_traces,
            'unique_services': unique_services,
            'ok_count': ok_count,
            'error_count': error_count,
            'error_rate': error_count / total_completed if total_completed > 0 else 0.0,
            'avg_duration': avg_duration,
        }

    def clear(self) -> None:
        """Clear all span data."""
        with self._lock:
            self._completed_spans.clear()
            self._active_spans.clear()
