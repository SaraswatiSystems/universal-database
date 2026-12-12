# Streaming and Paginated Query Result Service
#
# Provides lazy result iteration, pagination, and memory-budgeted
# query execution on top of the core execution service.

import sys
import math
import threading
from typing import Any, Callable, Dict, Iterator, List, Optional


class ResultIterator:
    """Lazily yields records from a query without materializing the full result set.

    Wraps the underlying storage read and applies a predicate one record at a
    time so that only the records currently being consumed occupy memory.

    Usage::

        it = ResultIterator(storage, catalog, "users", {"active": True})
        for record in it:
            process(record)
    """

    def __init__(
        self,
        storage_service: Any,
        catalog_service: Any,
        table_name: str,
        query: Any = None,
        max_memory_bytes: Optional[int] = None,
    ) -> None:
        """Initialise the iterator.

        Args:
            storage_service: Storage backend that exposes ``read(table_name)``.
            catalog_service: Catalog service used to validate the table exists.
            table_name: Name of the table to query.
            query: Optional predicate -- ``None`` (match all), ``dict``
                   (equality filter), or a callable.
            max_memory_bytes: Optional soft memory budget.  When the
                estimated cumulative size of yielded records exceeds this
                value the iterator stops early.
        """
        self._storage = storage_service
        self._catalog = catalog_service
        self._table_name = table_name
        self._predicate = self._build_predicate(query)
        self._max_memory_bytes = max_memory_bytes
        self._bytes_yielded: int = 0
        self._records_yielded: int = 0
        self._cancelled = False
        self._exhausted = False

    # -- public helpers -------------------------------------------------------

    @property
    def records_yielded(self) -> int:
        """Return the number of records yielded so far."""
        return self._records_yielded

    @property
    def bytes_yielded(self) -> int:
        """Return the estimated number of bytes yielded so far."""
        return self._bytes_yielded

    @property
    def is_cancelled(self) -> bool:
        """Return whether iteration was cancelled."""
        return self._cancelled

    @property
    def is_exhausted(self) -> bool:
        """Return whether all matching records have been yielded."""
        return self._exhausted

    def cancel(self) -> None:
        """Cancel iteration early.  Subsequent ``__next__`` calls will
        raise ``StopIteration``."""
        self._cancelled = True

    def fetch_all(self) -> List[Dict[str, Any]]:
        """Materialise all remaining records into a list.

        Returns:
            List of remaining matching records.
        """
        return list(self)

    # -- iterator protocol ----------------------------------------------------

    def __iter__(self) -> "ResultIterator":
        return self

    def __next__(self) -> Dict[str, Any]:
        if self._cancelled:
            raise StopIteration("Iterator cancelled")

        if not hasattr(self, "_inner"):
            self._catalog.get_schema(self._table_name)
            self._inner: Iterator[Dict[str, Any]] = iter(
                self._storage.read(self._table_name)
            )

        while True:
            if self._cancelled:
                raise StopIteration("Iterator cancelled")

            try:
                record = next(self._inner)
            except StopIteration:
                self._exhausted = True
                raise

            if self._predicate(record):
                size = sys.getsizeof(record)
                if (
                    self._max_memory_bytes is not None
                    and self._bytes_yielded + size > self._max_memory_bytes
                ):
                    self._cancelled = True
                    raise StopIteration("Memory budget exceeded")

                self._bytes_yielded += size
                self._records_yielded += 1
                return record

    # -- private helpers ------------------------------------------------------

    @staticmethod
    def _build_predicate(query: Any) -> Callable[[Dict[str, Any]], bool]:
        """Convert a query value into a callable predicate.

        Args:
            query: ``None``, ``dict``, or callable.

        Returns:
            A callable that accepts a record dict and returns ``bool``.

        Raises:
            TypeError: If *query* is not a supported type.
        """
        if query is None:
            def _always_true(row):
                return True
            return _always_true
        if isinstance(query, dict):
            def _dict_match(row):
                for key in query:
                    if row.get(key) != query.get(key):
                        return False
                return True
            return _dict_match
        # Assume callable
        return query


class PaginatedResult:
    """Provides page-based access to a query result set.

    Pages are numbered starting at **1**.  The result can be advanced
    forward with :meth:`next_page`, and any remaining records can be
    materialised with :meth:`fetch_all`.

    Usage::

        page = PaginatedResult(records, page_size=20, page=1)
        while page.has_next:
            page = page.next_page()
    """

    def __init__(
        self,
        records: List[Dict[str, Any]],
        page_size: int = 100,
        page: int = 1,
    ) -> None:
        """Initialise the paginated result.

        Args:
            records: The *full* list of matching records (already filtered).
            page_size: Maximum number of records per page.
            page: The page to view (1-indexed).

        Raises:
            ValueError: If *page_size* < 1 or *page* < 1.
        """
        if page_size < 1:
            raise ValueError("page_size must be >= 1")
        if page < 1:
            raise ValueError("page must be >= 1")

        self._records = records
        self._page_size = page_size
        self._current_page = page
        self._total_records = len(records)
        self._total_pages = max(1, math.ceil(self._total_records / self._page_size))

    # -- public properties ----------------------------------------------------

    @property
    def page_size(self) -> int:
        """Return the configured page size."""
        return self._page_size

    @property
    def current_page(self) -> int:
        """Return the current page number (1-indexed)."""
        return self._current_page

    @property
    def total_pages(self) -> int:
        """Return the total number of pages."""
        return self._total_pages

    @property
    def total_records(self) -> int:
        """Return the total number of records across all pages."""
        return self._total_records

    @property
    def has_next(self) -> bool:
        """Return ``True`` if there is a subsequent page."""
        return self._current_page < self._total_pages

    @property
    def has_previous(self) -> bool:
        """Return ``True`` if there is a preceding page."""
        return self._current_page > 1

    @property
    def data(self) -> List[Dict[str, Any]]:
        """Return the records for the current page."""
        start = (self._current_page - 1) * self._page_size
        end = start + self._page_size
        return self._records[start:end]

    # -- navigation -----------------------------------------------------------

    def next_page(self) -> "PaginatedResult":
        """Advance to the next page.

        Returns:
            A new :class:`PaginatedResult` pointing to the next page.

        Raises:
            StopIteration: If there is no next page.
        """
        if not self.has_next:
            raise StopIteration("No more pages")
        return PaginatedResult(
            self._records,
            page_size=self._page_size,
            page=self._current_page + 1,
        )

    def previous_page(self) -> "PaginatedResult":
        """Go back to the previous page.

        Returns:
            A new :class:`PaginatedResult` pointing to the previous page.

        Raises:
            StopIteration: If there is no previous page.
        """
        if not self.has_previous:
            raise StopIteration("No previous page")
        return PaginatedResult(
            self._records,
            page_size=self._page_size,
            page=self._current_page - 1,
        )

    def fetch_all(self) -> List[Dict[str, Any]]:
        """Materialise all records from the current page onwards.

        Returns:
            List of records starting from the current page through the
            last page.
        """
        start = (self._current_page - 1) * self._page_size
        return self._records[start:]

    def to_dict(self) -> Dict[str, Any]:
        """Serialise the page metadata and data into a plain dict.

        Returns:
            Dictionary with pagination metadata and the current page data.
        """
        return {
            "page": self._current_page,
            "page_size": self._page_size,
            "total_pages": self._total_pages,
            "total_records": self._total_records,
            "has_next": self.has_next,
            "has_previous": self.has_previous,
            "data": self.data,
        }


class StreamingQueryService:
    """High-level service that wraps the execution layer to provide
    streaming (lazy) and paginated query execution.

    This service follows the constructor-injection pattern used
    throughout the codebase.

    Usage::

        svc = StreamingQueryService(execution_service, storage_service, catalog_service)
        for record in svc.execute_streaming("users", {"active": True}):
            process(record)

        page = svc.execute_paginated("orders", None, page_size=50, page=2)
        print(page.data)
    """

    def __init__(
        self,
        execution_service: Any,
        storage_service: Any,
        catalog_service: Any,
    ) -> None:
        """Initialise the streaming query service.

        Args:
            execution_service: The core :class:`ExecutionService` instance.
            storage_service: The core storage service (exposes ``read``).
            catalog_service: The catalog service (exposes ``get_schema``).
        """
        self._execution = execution_service
        self._storage = storage_service
        self._catalog = catalog_service
        self._active_iterators: Dict[int, ResultIterator] = {}
        self._lock = threading.Lock()
        self._next_id: int = 0

    # -- streaming API --------------------------------------------------------

    def execute_streaming(
        self,
        table: str,
        query: Any = None,
        max_memory_bytes: Optional[int] = None,
    ) -> ResultIterator:
        """Execute a query and return a lazy :class:`ResultIterator`.

        Records are yielded one at a time without materialising the
        full result set in memory.

        Args:
            table: Table name.
            query: Optional predicate (``None``, ``dict``, or callable).
            max_memory_bytes: Optional soft memory budget in bytes.  The
                iterator will stop yielding once the cumulative estimated
                size of yielded records exceeds this value.

        Returns:
            A :class:`ResultIterator` over matching records.
        """
        it = ResultIterator(
            storage_service=self._storage,
            catalog_service=self._catalog,
            table_name=table,
            query=query,
            max_memory_bytes=max_memory_bytes,
        )
        with self._lock:
            iterator_id = self._next_id
            self._next_id += 1
            self._active_iterators[iterator_id] = it
        return it

    # -- paginated API --------------------------------------------------------

    def execute_paginated(
        self,
        table: str,
        query: Any = None,
        page_size: int = 100,
        page: int = 1,
    ) -> PaginatedResult:
        """Execute a query and return a :class:`PaginatedResult`.

        The full result set is materialised once, then sliced into
        pages of *page_size* records.

        Args:
            table: Table name.
            query: Optional predicate (``None``, ``dict``, or callable).
            page_size: Maximum records per page (default ``100``).
            page: Page number to return, 1-indexed (default ``1``).

        Returns:
            A :class:`PaginatedResult` for the requested page.
        """
        records = self._execution.select(table, query)
        return PaginatedResult(records, page_size=page_size, page=page)

    # -- cancellation ---------------------------------------------------------

    def cancel(self) -> int:
        """Cancel all active streaming iterators.

        Returns:
            The number of iterators that were cancelled.
        """
        with self._lock:
            count = 0
            for it in self._active_iterators.values():
                if not it.is_cancelled and not it.is_exhausted:
                    it.cancel()
                    count += 1
            self._active_iterators.clear()
            return count

    def cancel_iterator(self, iterator: ResultIterator) -> bool:
        """Cancel a specific streaming iterator.

        Args:
            iterator: The :class:`ResultIterator` to cancel.

        Returns:
            ``True`` if the iterator was found and cancelled, ``False``
            otherwise.
        """
        with self._lock:
            for key, it in list(self._active_iterators.items()):
                if it is iterator:
                    it.cancel()
                    del self._active_iterators[key]
                    return True
        return False

    # -- statistics -----------------------------------------------------------

    def get_stats(self) -> Dict[str, Any]:
        """Return statistics about the streaming query service.

        Returns:
            Dictionary containing active iterator count and related
            metrics.
        """
        with self._lock:
            active = [
                it
                for it in self._active_iterators.values()
                if not it.is_cancelled and not it.is_exhausted
            ]
            return {
                "active_iterators": len(active),
                "total_iterators_created": self._next_id,
                "total_bytes_yielded": sum(
                    it.bytes_yielded for it in self._active_iterators.values()
                ),
                "total_records_yielded": sum(
                    it.records_yielded for it in self._active_iterators.values()
                ),
            }
