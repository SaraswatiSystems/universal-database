"""
Row TTL purge maintenance task (F9b, service side).

Periodically calls an injected ``purge_fn(table) -> int`` for every registered
table that has a TTL column. The task never touches storage itself: the facade
supplies ``purge_fn`` so deletes go through the normal write path.
"""

import logging
import random
import threading
import time
from typing import Any, Callable, Dict, List, Optional

from .interface import MaintenanceTask

logger = logging.getLogger(__name__)


class RowTTLPurgeTask:
    """Run ``purge_fn`` per registered TTL table on an interval with jitter.

    Can run on its own daemon thread (``start``/``stop``; stop is prompt via
    ``threading.Event.wait``) or be handed to ``BackgroundTaskScheduler`` via
    ``as_maintenance_task()``. Exceptions from ``purge_fn`` are logged and
    counted; they never kill the loop.
    """

    def __init__(
        self,
        purge_fn: Callable[[str], int],
        interval_seconds: float = 60.0,
        jitter_seconds: float = 0.0,
        task_id: str = "row_ttl_purge",
    ) -> None:
        if interval_seconds <= 0:
            raise ValueError("interval_seconds must be > 0")
        if jitter_seconds < 0:
            raise ValueError("jitter_seconds must be >= 0")
        self._purge_fn = purge_fn
        self._interval = float(interval_seconds)
        self._jitter = float(jitter_seconds)
        self.task_id = task_id
        self._tables: Dict[str, str] = {}
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self._metrics: Dict[str, Any] = {
            "last_run": None, "rows_purged": 0, "runs": 0,
            "errors": 0, "last_error": None, "per_table": {},
        }

    def register_table(self, table: str, ttl_column: str) -> None:
        """Register ``table`` (with its TTL column) for periodic purging."""
        with self._lock:
            self._tables[table] = ttl_column

    def unregister_table(self, table: str) -> bool:
        """Stop purging ``table``. Returns True if it was registered."""
        with self._lock:
            return self._tables.pop(table, None) is not None

    def list_tables(self) -> Dict[str, str]:
        """Return ``{table: ttl_column}`` for registered tables."""
        with self._lock:
            return dict(self._tables)

    def next_delay(self) -> float:
        """Seconds until the next run: interval plus uniform [0, jitter]."""
        return self._interval + (random.uniform(0, self._jitter) if self._jitter else 0.0)

    def run_once(self) -> int:
        """Purge every registered table once; returns rows purged this run."""
        total = 0
        for table in sorted(self.list_tables()):
            if self._stop.is_set():
                break
            try:
                n = int(self._purge_fn(table) or 0)
            except Exception as e:  # survive and keep going
                logger.warning("Row TTL purge of %r failed: %s", table, e)
                with self._lock:
                    self._metrics["errors"] += 1
                    self._metrics["last_error"] = f"{table}: {e}"
                continue
            total += n
            with self._lock:
                pt = self._metrics["per_table"]
                pt[table] = pt.get(table, 0) + n
        with self._lock:
            self._metrics["rows_purged"] += total
            self._metrics["runs"] += 1
            self._metrics["last_run"] = time.time()
        return total

    def _loop(self) -> None:
        while not self._stop.wait(self.next_delay()):
            try:
                self.run_once()
            except Exception as e:  # defensive; run_once already guards
                logger.error("Row TTL loop error: %s", e)

    def start(self) -> None:
        """Start the background thread (idempotent)."""
        if self._thread and self._thread.is_alive():
            return
        self._stop.clear()
        self._thread = threading.Thread(target=self._loop, daemon=True, name="row-ttl-purge")
        self._thread.start()

    def stop(self, timeout: Optional[float] = 5.0) -> None:
        """Signal stop and join; returns promptly even mid-wait."""
        self._stop.set()
        if self._thread:
            self._thread.join(timeout)
            self._thread = None

    def is_running(self) -> bool:
        """True while the background thread is alive."""
        return bool(self._thread and self._thread.is_alive())

    def get_metrics(self) -> Dict[str, Any]:
        """Return a copy of metrics (last_run, rows_purged, runs, errors, ...)."""
        with self._lock:
            m = dict(self._metrics)
            m["per_table"] = dict(m["per_table"])
            m["tables"] = sorted(self._tables)
            return m

    def as_maintenance_task(self) -> MaintenanceTask:
        """Wrap ``run_once`` for ``BackgroundTaskScheduler`` (no jitter there)."""
        return MaintenanceTask(
            task_id=self.task_id, name="Row TTL purge", task_fn=self.run_once,
            interval_seconds=max(1, int(self._interval)), enabled=True,
            metadata={"type": "row_ttl_purge", "jitter_seconds": self._jitter},
        )
