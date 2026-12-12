"""
Buffer Pool - Phase 19

Page-level caching with LRU eviction (OrderedDict), dirty page tracking, and prefetching.
"""

from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Optional, Set, Tuple
from collections import OrderedDict
from datetime import datetime
import threading


@dataclass
class Page:
    """A cached page."""
    page_id: str
    table_name: str
    data: Any
    dirty: bool = False
    pin_count: int = 0
    access_count: int = 0
    created_at: datetime = field(default_factory=datetime.now)
    last_accessed: datetime = field(default_factory=datetime.now)


class PoolFullError(RuntimeError):
    """Raised when a page cannot be admitted: every resident page is pinned."""


class DirtyPageError(RuntimeError):
    """Raised when a dirty page would be dropped without a writer (AUD15-2)."""


PageKey = Tuple[str, int]


class BufferPool:
    """
    Buffer pool for caching table pages in memory.

    LRU eviction over an OrderedDict (oldest first). Pages are keyed by
    ``(table_name, page_id)`` tuples, so table names may contain ``:``.

    Dirty pages are never dropped silently (AUD15-2): if a ``writer``
    (``writer(table_name, page_id, data)``) is configured it is called
    before a dirty page is evicted or cleared; without one, eviction skips
    dirty pages and ``clear()`` raises ``DirtyPageError`` unless
    ``discard=True``. When no page can be evicted, ``PoolFullError`` is
    raised instead of exceeding ``max_pages`` (AUD15-3).
    """

    def __init__(
        self,
        max_pages: int = 1000,
        page_size: int = 4096,
        prefetch_distance: int = 4,
        writer: Optional[Callable[[str, int, Any], None]] = None,
    ):
        if max_pages < 1:
            raise ValueError("max_pages must be >= 1")
        self._max_pages = max_pages
        self._page_size = page_size
        self._prefetch_distance = prefetch_distance
        self._writer = writer

        self._pages: "OrderedDict[PageKey, Page]" = OrderedDict()
        self._dirty_pages: Set[PageKey] = set()
        self._lock = threading.RLock()

        # Statistics
        self._hits = 0
        self._misses = 0
        self._evictions = 0
        self._flushes = 0

    def _make_key(self, table_name: str, page_id: int) -> PageKey:
        """Create unique key for page."""
        return (table_name, page_id)

    def get_page(
        self,
        table_name: str,
        page_id: int,
        loader: Optional[Callable[[str, int], Any]] = None
    ) -> Optional[Any]:
        """
        Get a page from the buffer pool.

        Args:
            table_name: Table name
            page_id: Page identifier
            loader: Optional function to load page if not cached

        Returns:
            Page data or None

        Raises:
            PoolFullError: a loaded page cannot be admitted.
        """
        with self._lock:
            key = self._make_key(table_name, page_id)
            page = self._pages.get(key)
            if page is not None:
                self._hits += 1
                page.access_count += 1
                page.last_accessed = datetime.now()
                self._pages.move_to_end(key)
                return page.data

            self._misses += 1
            if loader:
                data = loader(table_name, page_id)
                if data is not None:
                    self._insert_page(table_name, page_id, data)
                    return data
            return None

    def put_page(
        self,
        table_name: str,
        page_id: int,
        data: Any,
        dirty: bool = False
    ) -> None:
        """
        Put a page into the buffer pool.

        Raises:
            PoolFullError: no page can be evicted to make room (all
                pinned, or dirty with no writer). A writer exception
                propagates and the dirty victim stays resident.
        """
        with self._lock:
            self._insert_page(table_name, page_id, data, dirty)

    def _insert_page(
        self,
        table_name: str,
        page_id: int,
        data: Any,
        dirty: bool = False
    ) -> None:
        """Insert page, evicting if necessary."""
        key = self._make_key(table_name, page_id)
        page = self._pages.get(key)
        if page is not None:
            page.data = data
            page.dirty = page.dirty or dirty
            page.last_accessed = datetime.now()
            self._pages.move_to_end(key)
            if dirty:
                self._dirty_pages.add(key)
            return

        while len(self._pages) >= self._max_pages:
            if not self._evict_one():
                raise PoolFullError(
                    f"buffer pool full ({self._max_pages} pages); no "
                    f"evictable page (all pinned"
                    f"{'' if self._writer else ' or dirty without a writer'})"
                )

        self._pages[key] = Page(
            page_id=str(page_id), table_name=table_name, data=data,
            dirty=dirty,
        )
        if dirty:
            self._dirty_pages.add(key)

    def _write(self, key: PageKey, page: Page,
               writer: Optional[Callable[[str, int, Any], None]]) -> None:
        """Write one dirty page with ``writer`` and mark it clean."""
        writer(key[0], key[1], page.data)
        page.dirty = False
        self._dirty_pages.discard(key)
        self._flushes += 1

    def _evict_one(self) -> bool:
        """Evict the least recently used unpinned page.

        A dirty victim is written with the pool writer first; without a
        writer dirty pages are skipped. Returns False if nothing can go.
        """
        for key, page in self._pages.items():
            if page.pin_count > 0:
                continue
            if page.dirty:
                if self._writer is None:
                    continue
                self._write(key, page, self._writer)
            del self._pages[key]
            self._dirty_pages.discard(key)
            self._evictions += 1
            return True
        return False

    def pin_page(self, table_name: str, page_id: int) -> bool:
        """Pin a page to prevent eviction. Returns True if pinned."""
        with self._lock:
            page = self._pages.get(self._make_key(table_name, page_id))
            if page is not None:
                page.pin_count += 1
                return True
            return False

    def unpin_page(self, table_name: str, page_id: int) -> None:
        """Unpin a page to allow eviction."""
        with self._lock:
            page = self._pages.get(self._make_key(table_name, page_id))
            if page is not None:
                page.pin_count = max(0, page.pin_count - 1)

    def mark_dirty(self, table_name: str, page_id: int) -> None:
        """Mark a page as dirty."""
        with self._lock:
            key = self._make_key(table_name, page_id)
            if key in self._pages:
                self._pages[key].dirty = True
                self._dirty_pages.add(key)

    def _resolve_writer(
        self, writer: Optional[Callable[[str, int, Any], None]]
    ) -> Callable[[str, int, Any], None]:
        w = writer or self._writer
        if w is None:
            raise DirtyPageError(
                "cannot flush dirty page: no writer given and the pool "
                "has none"
            )
        return w

    def flush_page(
        self,
        table_name: str,
        page_id: int,
        writer: Optional[Callable[[str, int, Any], None]] = None
    ) -> bool:
        """
        Flush a dirty page to storage.

        Args:
            writer: overrides the pool writer for this call.

        Returns:
            True if the page is resident (and now clean), False otherwise.

        Raises:
            DirtyPageError: page is dirty and no writer is available.
        """
        with self._lock:
            key = self._make_key(table_name, page_id)
            page = self._pages.get(key)
            if page is None:
                return False
            if not page.dirty:
                return True
            self._write(key, page, self._resolve_writer(writer))
            return True

    def _flush_keys(self, keys: List[PageKey],
                    writer: Optional[Callable[[str, int, Any], None]]) -> int:
        if not keys:
            return 0
        w = self._resolve_writer(writer)
        flushed = 0
        for key in keys:
            page = self._pages.get(key)
            if page is None:
                self._dirty_pages.discard(key)
                continue
            self._write(key, page, w)
            flushed += 1
        return flushed

    def flush_table(
        self,
        table_name: str,
        writer: Optional[Callable[[str, int, Any], None]] = None
    ) -> int:
        """Flush all dirty pages for a table. Returns pages written."""
        with self._lock:
            keys = [k for k in self._dirty_pages if k[0] == table_name]
            return self._flush_keys(keys, writer)

    def flush_all(
        self, writer: Optional[Callable[[str, int, Any], None]] = None
    ) -> int:
        """Flush all dirty pages. Returns pages written."""
        with self._lock:
            return self._flush_keys(list(self._dirty_pages), writer)

    def invalidate(self, table_name: str, page_id: int) -> bool:
        """Remove a page from the cache (dirty contents are discarded)."""
        with self._lock:
            key = self._make_key(table_name, page_id)
            page = self._pages.get(key)
            if page is None or page.pin_count > 0:
                return False
            del self._pages[key]
            self._dirty_pages.discard(key)
            return True

    def invalidate_table(self, table_name: str) -> int:
        """Remove all unpinned pages for a table (dirty contents discarded)."""
        with self._lock:
            keys = [k for k, p in self._pages.items()
                    if k[0] == table_name and p.pin_count == 0]
            for key in keys:
                del self._pages[key]
                self._dirty_pages.discard(key)
            return len(keys)

    def prefetch(
        self,
        table_name: str,
        start_page: int,
        loader: callable
    ) -> int:
        """
        Prefetch pages ahead of current position.

        Args:
            table_name: Table name
            start_page: Starting page ID
            loader: Function to load pages

        Returns:
            Number of pages prefetched
        """
        with self._lock:
            prefetched = 0
            for i in range(1, self._prefetch_distance + 1):
                page_id = start_page + i
                key = self._make_key(table_name, page_id)
                if key not in self._pages:
                    data = loader(table_name, page_id)
                    if data is not None:
                        self._insert_page(table_name, page_id, data)
                        prefetched += 1
            return prefetched

    def get_stats(self) -> Dict[str, Any]:
        """Get buffer pool statistics."""
        with self._lock:
            total_requests = self._hits + self._misses
            hit_ratio = self._hits / total_requests if total_requests > 0 else 0

            return {
                'max_pages': self._max_pages,
                'current_pages': len(self._pages),
                'dirty_pages': len(self._dirty_pages),
                'hits': self._hits,
                'misses': self._misses,
                'hit_ratio': hit_ratio,
                'evictions': self._evictions,
                'flushes': self._flushes,
                'utilization': len(self._pages) / self._max_pages
            }

    def clear(self, discard: bool = False) -> None:
        """Remove all pages.

        Dirty pages are written with the pool writer first. Without a
        writer, dirty pages raise ``DirtyPageError`` unless
        ``discard=True`` (explicitly drop them).
        """
        with self._lock:
            if self._dirty_pages and not discard:
                if self._writer is None:
                    raise DirtyPageError(
                        f"clear() would drop {len(self._dirty_pages)} dirty "
                        "page(s); configure a writer or pass discard=True"
                    )
                self._flush_keys(list(self._dirty_pages), self._writer)
            self._pages.clear()
            self._dirty_pages.clear()
