# Query Control: Cancellation, Timeouts, and Per-Query Resource Quotas

import threading
import time
import uuid
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional


# ---------------------------------------------------------------------------
# Exception classes
# ---------------------------------------------------------------------------

class QueryCancelled(Exception):
    """Raised when a query is explicitly cancelled by the user or system."""

    def __init__(self, query_id: str, message: Optional[str] = None):
        self.query_id = query_id
        super().__init__(message or f"Query '{query_id}' was cancelled")


class QueryTimeout(Exception):
    """Raised when a query exceeds its configured timeout."""

    def __init__(self, query_id: str, timeout_seconds: float):
        self.query_id = query_id
        self.timeout_seconds = timeout_seconds
        super().__init__(
            f"Query '{query_id}' timed out after {timeout_seconds:.2f}s"
        )


class ResourceLimitExceeded(Exception):
    """Raised when a query exceeds a per-query resource quota."""

    def __init__(self, query_id: str, resource: str, limit: Any, actual: Any):
        self.query_id = query_id
        self.resource = resource
        self.limit = limit
        self.actual = actual
        super().__init__(
            f"Query '{query_id}' exceeded {resource} limit: "
            f"{actual} > {limit}"
        )


# ---------------------------------------------------------------------------
# QueryContext dataclass
# ---------------------------------------------------------------------------

@dataclass
class QueryContext:
    """Holds runtime state for a single in-flight query.

    Attributes:
        query_id: Unique identifier for this query (UUID).
        started_at: Monotonic timestamp when the query was registered.
        timeout_seconds: Maximum wall-clock seconds allowed (None = unlimited).
        max_memory_bytes: Maximum memory budget in bytes (None = unlimited).
        max_rows: Maximum number of result rows allowed (None = unlimited).
        cancelled: Threading event set when the query is cancelled.
        status: Current lifecycle state of the query.
        rows_processed: Running count of rows processed so far.
        memory_used: Running estimate of memory consumed in bytes.
    """

    query_id: str = field(default_factory=lambda: str(uuid.uuid4()))
    started_at: float = field(default_factory=time.monotonic)
    timeout_seconds: Optional[float] = None
    max_memory_bytes: Optional[int] = None
    max_rows: Optional[int] = None
    cancelled: threading.Event = field(default_factory=threading.Event)
    status: str = "running"
    rows_processed: int = 0
    memory_used: int = 0


# ---------------------------------------------------------------------------
# QueryController
# ---------------------------------------------------------------------------

class QueryController:
    """Manages query lifecycle, cancellation, timeouts, and resource quotas.

    Provides:
        - Registration and tracking of active queries.
        - Explicit cancellation via ``cancel_query``.
        - Cooperative limit checking via ``check_limits``.
        - A background watchdog thread that enforces timeouts.
        - Introspection helpers (``list_active_queries``, ``get_query_stats``).

    Example::

        controller = QueryController()
        ctx = controller.register_query(timeout=5.0, max_rows=1000)
        try:
            for row in rows:
                ctx.rows_processed += 1
                controller.check_limits(ctx)
                process(row)
            controller.complete_query(ctx.query_id)
        except (QueryCancelled, QueryTimeout, ResourceLimitExceeded):
            ...
    """

    _WATCHDOG_INTERVAL: float = 0.25  # seconds between watchdog sweeps

    def __init__(self, watchdog_interval: Optional[float] = None) -> None:
        """Initialise the controller and start the watchdog thread.

        Args:
            watchdog_interval: Override the default watchdog sweep interval
                               (seconds).  Mainly useful for testing.
        """
        self._queries: Dict[str, QueryContext] = {}
        self._lock = threading.Lock()
        self._watchdog_interval = (
            watchdog_interval
            if watchdog_interval is not None
            else self._WATCHDOG_INTERVAL
        )

        # Daemon watchdog — dies automatically when the process exits.
        self._shutdown = threading.Event()
        self._watchdog_thread = threading.Thread(
            target=self._watchdog_loop,
            name="QueryController-watchdog",
            daemon=True,
        )
        self._watchdog_thread.start()

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def register_query(
        self,
        timeout: Optional[float] = None,
        max_memory: Optional[int] = None,
        max_rows: Optional[int] = None,
    ) -> QueryContext:
        """Register a new query and begin tracking it.

        Args:
            timeout: Maximum wall-clock seconds for the query (None = no limit).
            max_memory: Maximum memory in bytes (None = no limit).
            max_rows: Maximum result rows (None = no limit).

        Returns:
            A ``QueryContext`` representing the new query.
        """
        ctx = QueryContext(
            timeout_seconds=timeout,
            max_memory_bytes=max_memory,
            max_rows=max_rows,
        )
        with self._lock:
            self._queries[ctx.query_id] = ctx
        return ctx

    def cancel_query(self, query_id: str) -> bool:
        """Request cancellation of an active query.

        Args:
            query_id: The identifier returned by ``register_query``.

        Returns:
            ``True`` if the query was found and marked for cancellation,
            ``False`` if the query_id is unknown or already finished.
        """
        with self._lock:
            ctx = self._queries.get(query_id)
            if ctx is None or ctx.status != "running":
                return False
            ctx.cancelled.set()
            ctx.status = "cancelled"
            return True

    def check_limits(self, context: QueryContext) -> None:
        """Check all limits for a running query and raise on violation.

        This method is designed to be called cooperatively inside hot loops
        (e.g. per-row or per-batch).

        Args:
            context: The ``QueryContext`` to check.

        Raises:
            QueryTimeout: If the query exceeded its timeout.
            QueryCancelled: If the query was cancelled.
            ResourceLimitExceeded: If a resource quota was exceeded.
        """
        # 1. Timeout (check before cancellation so watchdog-driven timeouts
        #    are reported as QueryTimeout rather than QueryCancelled).
        if context.timeout_seconds is not None:
            elapsed = time.monotonic() - context.started_at
            if elapsed > context.timeout_seconds:
                context.status = "timed_out"
                raise QueryTimeout(context.query_id, context.timeout_seconds)

        # 2. Cancellation (also handles watchdog-set cancelled event when
        #    the status was already moved to 'timed_out' above).
        if context.cancelled.is_set():
            if context.status == "timed_out":
                raise QueryTimeout(context.query_id, context.timeout_seconds)
            context.status = "cancelled"
            raise QueryCancelled(context.query_id)

        # 3. Row limit
        if context.max_rows is not None and context.rows_processed > context.max_rows:
            context.status = "error"
            raise ResourceLimitExceeded(
                context.query_id,
                "max_rows",
                context.max_rows,
                context.rows_processed,
            )

        # 4. Memory limit
        if (
            context.max_memory_bytes is not None
            and context.memory_used > context.max_memory_bytes
        ):
            context.status = "error"
            raise ResourceLimitExceeded(
                context.query_id,
                "max_memory_bytes",
                context.max_memory_bytes,
                context.memory_used,
            )

    def complete_query(self, query_id: str) -> None:
        """Mark a query as successfully completed.

        Args:
            query_id: The identifier of the query to complete.

        Raises:
            ValueError: If the query_id is unknown.
        """
        with self._lock:
            ctx = self._queries.get(query_id)
            if ctx is None:
                raise ValueError(f"Unknown query_id: '{query_id}'")
            if ctx.status == "running":
                ctx.status = "completed"

    def list_active_queries(self) -> List[QueryContext]:
        """Return a snapshot of all currently running queries.

        Returns:
            List of ``QueryContext`` objects whose status is ``'running'``.
        """
        with self._lock:
            return [
                ctx for ctx in self._queries.values() if ctx.status == "running"
            ]

    def get_query_stats(self, query_id: str) -> Dict[str, Any]:
        """Return statistics for a tracked query.

        Args:
            query_id: The query identifier.

        Returns:
            A dictionary with query metadata and runtime counters.

        Raises:
            ValueError: If the query_id is unknown.
        """
        with self._lock:
            ctx = self._queries.get(query_id)
            if ctx is None:
                raise ValueError(f"Unknown query_id: '{query_id}'")

            elapsed = time.monotonic() - ctx.started_at
            return {
                "query_id": ctx.query_id,
                "status": ctx.status,
                "elapsed_seconds": round(elapsed, 4),
                "timeout_seconds": ctx.timeout_seconds,
                "max_memory_bytes": ctx.max_memory_bytes,
                "max_rows": ctx.max_rows,
                "rows_processed": ctx.rows_processed,
                "memory_used": ctx.memory_used,
            }

    def shutdown(self) -> None:
        """Stop the watchdog thread gracefully.

        Safe to call multiple times.
        """
        self._shutdown.set()
        self._watchdog_thread.join(timeout=2.0)

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _watchdog_loop(self) -> None:
        """Background loop that enforces timeouts on running queries."""
        while not self._shutdown.is_set():
            self._sweep_timeouts()
            self._shutdown.wait(timeout=self._watchdog_interval)

    def _sweep_timeouts(self) -> None:
        """Check all running queries for timeout expiry.

        When a timeout is detected the query's ``cancelled`` event is set and
        its status is changed to ``'timed_out'`` so that the next cooperative
        ``check_limits`` call (or any wait on the event) will observe it.
        """
        now = time.monotonic()
        with self._lock:
            for ctx in self._queries.values():
                if ctx.status != "running":
                    continue
                if ctx.timeout_seconds is None:
                    continue
                if now - ctx.started_at > ctx.timeout_seconds:
                    ctx.status = "timed_out"
                    ctx.cancelled.set()
