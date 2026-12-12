# Background Compaction Service

import time
import threading
from typing import Dict, Any, List, Callable
from pathlib import Path
from collections import deque


# AUD29-6: error lists keep only the most recent entries; ``errors_total`` counts all.
MAX_ERRORS_KEPT = 100


class BackgroundCompactionService:
    """Background compaction service for file-backed storage."""

    def __init__(self, storage_service, compaction_interval: int = 300):
        """Initialize background compaction service.

        Args:
            storage_service: File-backed storage service
            compaction_interval: Compaction interval in seconds (default: 5 minutes)
        """
        self._storage = storage_service
        self._compaction_interval = compaction_interval
        self._running = False
        self._thread = None
        self._compaction_stats = {
            'total_compactions': 0,
            'bytes_reclaimed': 0,
            'last_compaction_time': None,
            'errors': deque(maxlen=MAX_ERRORS_KEPT),
            'errors_total': 0,
        }
        self._lock = threading.Lock()

    def start(self) -> None:
        """Start background compaction thread."""
        if self._running:
            return

        self._running = True
        self._thread = threading.Thread(target=self._compaction_loop, daemon=True)
        self._thread.start()

    def stop(self) -> None:
        """Stop background compaction thread."""
        self._running = False
        if self._thread:
            self._thread.join(timeout=5)

    def _compaction_loop(self) -> None:
        """Main compaction loop."""
        while self._running:
            try:
                # Sleep first to avoid compacting immediately on startup
                time.sleep(self._compaction_interval)

                if not self._running:
                    break

                # Run compaction
                self._run_compaction()

            except Exception as e:
                with self._lock:
                    self._record_error(str(e))

    def _run_compaction(self) -> None:
        """Run compaction on all tables."""
        # Get list of tables from storage
        if not hasattr(self._storage, '_tables'):
            return

        tables = list(self._storage._tables.keys())

        for table_name in tables:
            try:
                # Check if table needs compaction
                if self._should_compact(table_name):
                    self._compact_table(table_name)
            except Exception as e:
                with self._lock:
                    self._record_error(
                        f"Failed to compact {table_name}: {e}"
                    )

    def _should_compact(self, table_name: str) -> bool:
        """Check if table should be compacted.

        Args:
            table_name: Table name

        Returns:
            True if table should be compacted
        """
        # Check for fragmentation by comparing file size to actual data size
        # For now, use a simple heuristic: compact if file size > 2x expected size

        try:
            table_info = self._storage._tables.get(table_name)
            if not table_info:
                return False

            table_path = table_info['table_path']
            if not table_path.exists():
                return False

            file_size = table_path.stat().st_size
            row_count = table_info['metadata']['row_count']

            # Estimate expected size (rough heuristic: 200 bytes per row)
            expected_size = row_count * 200

            # Compact if file is more than 50% larger than expected
            # or if file is larger than 1MB and has low density
            if file_size > expected_size * 1.5 and file_size > 1024 * 1024:
                return True

            return False

        except Exception:
            return False

    def _compact_table(self, table_name: str) -> None:
        """Compact a specific table.

        Args:
            table_name: Table name
        """
        table_info = self._storage._tables.get(table_name)
        if not table_info:
            return

        table_path = table_info['table_path']
        if not table_path.exists():
            return

        # Get file size before compaction
        size_before = table_path.stat().st_size

        # Run compaction
        self._storage.compact(table_name)

        # Get file size after compaction
        size_after = table_path.stat().st_size

        # Update stats
        with self._lock:
            self._compaction_stats['total_compactions'] += 1
            self._compaction_stats['bytes_reclaimed'] += (size_before - size_after)
            self._compaction_stats['last_compaction_time'] = time.time()

    def force_compact(self, table_name: str = None) -> Dict[str, Any]:
        """Force compaction of a table or all tables.

        Args:
            table_name: Table name (None for all tables)

        Returns:
            Compaction results
        """
        if table_name:
            # Compact specific table
            self._compact_table(table_name)
            return {'tables_compacted': [table_name]}
        else:
            # Compact all tables
            if not hasattr(self._storage, '_tables'):
                return {'tables_compacted': []}

            tables = list(self._storage._tables.keys())
            for table in tables:
                try:
                    self._compact_table(table)
                except Exception as e:
                    with self._lock:
                        self._record_error(
                            f"Failed to force compact {table}: {e}"
                        )

            return {'tables_compacted': tables}

    def _record_error(self, msg: str) -> None:
        """Record an error (caller holds ``_lock``): keep the last
        ``MAX_ERRORS_KEPT``, count all (AUD29-6)."""
        self._compaction_stats['errors'].append(msg)
        self._compaction_stats['errors_total'] += 1

    def get_stats(self) -> Dict[str, Any]:
        """Get compaction statistics.

        Returns:
            Compaction statistics
        """
        with self._lock:
            return {
                'running': self._running,
                'total_compactions': self._compaction_stats['total_compactions'],
                'bytes_reclaimed': self._compaction_stats['bytes_reclaimed'],
                'bytes_reclaimed_mb': self._compaction_stats['bytes_reclaimed'] / (1024 * 1024),
                'last_compaction_time': self._compaction_stats['last_compaction_time'],
                'errors': list(self._compaction_stats['errors']),
                'errors_total': self._compaction_stats['errors_total'],
            }

    def set_interval(self, interval_seconds: int) -> None:
        """Set compaction interval.

        Args:
            interval_seconds: Compaction interval in seconds
        """
        self._compaction_interval = interval_seconds
