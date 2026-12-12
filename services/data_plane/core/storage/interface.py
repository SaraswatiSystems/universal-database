# Storage Service Interface

from abc import ABC, abstractmethod
from typing import Any, Callable, Dict, Iterator, List, Optional, Tuple


class StorageService(ABC):
    @abstractmethod
    def create_table(self, table_name, schema):
        raise NotImplementedError

    @abstractmethod
    def insert(self, table_name, record):
        raise NotImplementedError

    @abstractmethod
    def read(self, table_name):
        raise NotImplementedError

    @abstractmethod
    def update(self, table_name, predicate, updates):
        raise NotImplementedError

    @abstractmethod
    def delete(self, table_name, predicate):
        raise NotImplementedError

    # ------------------------------------------------------------------
    # Priority 3: Extended Storage Interface
    # ------------------------------------------------------------------

    def get_table_stats(self, table_name: str) -> Dict[str, Any]:
        """Return statistics for the query planner.

        Returns:
            Dict with keys: row_count, avg_row_size, page_count,
            total_size_bytes, schema.
        """
        raise NotImplementedError

    def insert_batch(self, table_name: str, records: List[Dict[str, Any]]) -> int:
        """Bulk-insert multiple records efficiently.

        Returns:
            Number of records inserted.
        """
        # Default: loop insert (subclasses can optimize)
        for r in records:
            self.insert(table_name, r)
        return len(records)

    def begin_scan(self, table_name: str,
                   columns: Optional[List[str]] = None,
                   predicate: Optional[Callable] = None) -> 'ScanCursor':
        """Begin a streaming scan over a table.

        Returns a ScanCursor that yields records one at a time without
        materializing the full result set.

        Args:
            table_name: Table to scan.
            columns: Optional projection list.
            predicate: Optional filter function.
        """
        raise NotImplementedError

    def create_snapshot(self, snapshot_id: Optional[str] = None) -> 'StorageSnapshot':
        """Create a point-in-time snapshot of all tables.

        Args:
            snapshot_id: Optional identifier. Auto-generated if omitted.

        Returns:
            A StorageSnapshot object for reading consistent state.
        """
        raise NotImplementedError


class ScanCursor:
    """Iterator-based cursor for streaming table scans."""

    def __iter__(self) -> 'ScanCursor':
        return self

    def __next__(self) -> Dict[str, Any]:
        raise StopIteration

    def close(self) -> None:
        """Release resources held by this cursor."""
        pass

    def fetch_one(self) -> Optional[Dict[str, Any]]:
        """Fetch next record or None."""
        try:
            return next(self)
        except StopIteration:
            return None

    def fetch_many(self, n: int) -> List[Dict[str, Any]]:
        """Fetch up to *n* records."""
        results = []
        for _ in range(n):
            try:
                results.append(next(self))
            except StopIteration:
                break
        return results

    def fetch_all(self) -> List[Dict[str, Any]]:
        """Fetch all remaining records."""
        return list(self)


class BatchedScanCursor(ScanCursor):
    """Cursor that pulls rows from storage one bounded batch at a time.

    ``fetch_batch()`` returns the next list of rows (already copies with
    hidden fields stripped) or ``None`` at the end; it takes whatever storage
    lock it needs per call and never holds it between calls, so an abandoned
    cursor cannot block writers. ``on_close`` releases other resources (an
    open file handle). Used by the streaming ``begin_scan`` of the file,
    btree and lsm storage services (AUD15-8-F1).
    """

    def __init__(self, fetch_batch: Callable[[], Optional[List[Dict[str, Any]]]],
                 columns: Optional[List[str]] = None,
                 predicate: Optional[Callable] = None,
                 on_close: Optional[Callable[[], None]] = None):
        self._fetch = fetch_batch
        self._columns = columns
        self._predicate = predicate
        self._on_close = on_close
        self._buf: List[Dict[str, Any]] = []
        self._pos = 0
        self._closed = False
        #: number of batches pulled from storage (diagnostics / tests)
        self.batches = 0

    def __next__(self) -> Dict[str, Any]:
        while True:
            if self._closed:
                raise StopIteration
            if self._pos >= len(self._buf):
                self._buf = []
                self._pos = 0
                try:
                    batch = self._fetch()
                except BaseException:
                    self.close()
                    raise
                if batch is None:
                    self.close()
                    raise StopIteration
                self.batches += 1
                self._buf = batch
                continue
            row = self._buf[self._pos]
            self._buf[self._pos] = None  # drop the reference as we go
            self._pos += 1
            if self._predicate and not self._predicate(row):
                continue
            if self._columns:
                return {c: row.get(c) for c in self._columns}
            return row

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        self._buf = []
        if self._on_close is not None:
            try:
                self._on_close()
            except Exception:  # noqa: BLE001
                pass

    def __del__(self) -> None:
        try:
            self.close()
        except Exception:  # noqa: BLE001
            pass


class StorageSnapshot:
    """Read-only, point-in-time view of storage."""

    def __init__(self, snapshot_id: str, tables: Dict[str, List[Dict[str, Any]]]):
        self._id = snapshot_id
        self._tables = tables
        self._released = False

    @property
    def snapshot_id(self) -> str:
        return self._id

    def read(self, table_name: str) -> List[Dict[str, Any]]:
        """Read all records from the snapshot."""
        if self._released:
            raise RuntimeError("Snapshot has been released")
        if table_name not in self._tables:
            raise KeyError(f"Table '{table_name}' not in snapshot")
        return [dict(r) for r in self._tables[table_name]]

    def list_tables(self) -> List[str]:
        return list(self._tables.keys())

    def release(self) -> None:
        """Release snapshot resources."""
        self._tables.clear()
        self._released = True

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.release()
