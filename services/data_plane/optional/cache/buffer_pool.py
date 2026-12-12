# Buffer Pool Service Implementation

import threading
from collections import OrderedDict
from typing import Any, Callable, Dict, Optional, Tuple

from services.data_plane.optional.cache.interface import BufferPoolService

WriteBackFn = Callable[[str, int, bytes], None]


class BufferPoolFullError(RuntimeError):
    """Raised when no page can be evicted because every page is pinned."""


class DirtyEvictionError(RuntimeError):
    """Raised when a dirty page would be dropped and no write-back callback exists."""


class LRUBufferPoolService(BufferPoolService):
    """Thread-safe LRU buffer pool with pinning and dirty-page write-back.

    Dirty pages are written back through ``write_back(table, page_id, data)``
    on eviction and flush. Without a callback, evicting or flushing a dirty
    page raises ``DirtyEvictionError`` rather than silently dropping data.
    """

    def __init__(self, pool_size: int = 100, page_size: int = 4096,
                 write_back: Optional[WriteBackFn] = None):
        """Initialize buffer pool.

        Args:
            pool_size: Maximum number of pages to cache
            page_size: Size of each page in bytes
            write_back: Optional storage callback ``(table, page_id, data)``
                used to persist dirty pages.

        Raises:
            ValueError: ``pool_size`` is not a positive int (bool refused).
        """
        if (isinstance(pool_size, bool) or not isinstance(pool_size, int)
                or pool_size < 1):
            raise ValueError("pool_size must be a positive int")
        self._pool_size = pool_size
        self._page_size = page_size
        self._write_back = write_back
        # (table, page_id) -> (data, dirty_flag)
        self._pool: "OrderedDict[Tuple[str, int], Tuple[Any, bool]]" = OrderedDict()
        self._pins: Dict[Tuple[str, int], int] = {}
        self._lock = threading.RLock()
        self._stats = {'hits': 0, 'misses': 0, 'evictions': 0, 'flushes': 0}

    def _write(self, key: Tuple[str, int], data: Any) -> None:
        if self._write_back is None:
            raise DirtyEvictionError(
                f"Dirty page {key} cannot be written back: no write_back callback")
        self._write_back(key[0], key[1], data)
        self._stats['flushes'] += 1

    def get_page(self, table: str, page_id: int) -> Optional[bytes]:
        """Get page from buffer pool, or None if not cached."""
        key = (table, page_id)
        with self._lock:
            if key not in self._pool:
                self._stats['misses'] += 1
                return None
            data, _ = self._pool[key]
            self._pool.move_to_end(key)
            self._stats['hits'] += 1
            return data

    def _evict_one(self) -> None:
        for victim in self._pool:
            if self._pins.get(victim, 0) == 0:
                break
        else:
            raise BufferPoolFullError("Buffer pool full: every page is pinned")
        data, dirty = self._pool[victim]
        if dirty:
            self._write(victim, data)  # raises before removal -> nothing lost
        del self._pool[victim]
        self._pins.pop(victim, None)
        self._stats['evictions'] += 1

    def put_page(self, table: str, page_id: int, data: bytes,
                 dirty: bool = True) -> None:
        """Put page in buffer pool.

        Args:
            table: Table name
            page_id: Page identifier
            data: Page data
            dirty: True (default) for new/modified data; pass False when the
                page was just loaded unchanged from storage.

        Raises:
            ValueError: ``data`` is not bytes or ``page_id`` is not an int
                (bool refused).
        """
        if not isinstance(data, bytes):
            raise ValueError("page data must be bytes")
        if isinstance(page_id, bool) or not isinstance(page_id, int):
            raise ValueError("page_id must be an int")
        key = (table, page_id)
        with self._lock:
            if key in self._pool:
                _, was_dirty = self._pool[key]
                self._pool[key] = (data, was_dirty or dirty)
                self._pool.move_to_end(key)
                return
            if len(self._pool) >= self._pool_size:
                self._evict_one()
            self._pool[key] = (data, dirty)

    def pin(self, table: str, page_id: int) -> bool:
        """Pin a cached page so it is never evicted. Returns False if absent."""
        key = (table, page_id)
        with self._lock:
            if key not in self._pool:
                return False
            self._pins[key] = self._pins.get(key, 0) + 1
            return True

    def unpin(self, table: str, page_id: int) -> bool:
        """Release one pin. Returns False if the page was not pinned."""
        key = (table, page_id)
        with self._lock:
            count = self._pins.get(key, 0)
            if count == 0:
                return False
            if count == 1 or key not in self._pool:
                # Never keep a pin entry for a page that is not cached.
                del self._pins[key]
            else:
                self._pins[key] = count - 1
            return True

    def is_pinned(self, table: str, page_id: int) -> bool:
        """Return True if the page has at least one pin."""
        with self._lock:
            return self._pins.get((table, page_id), 0) > 0

    def mark_dirty(self, table: str, page_id: int) -> bool:
        """Mark page as dirty (modified)."""
        key = (table, page_id)
        with self._lock:
            if key in self._pool:
                data, _ = self._pool[key]
                self._pool[key] = (data, True)
                return True
            return False

    def flush_page(self, table: str, page_id: int) -> bool:
        """Write a dirty page back to storage. Returns True if it was written."""
        key = (table, page_id)
        with self._lock:
            if key not in self._pool:
                return False
            data, dirty = self._pool[key]
            if not dirty:
                return False
            self._write(key, data)
            self._pool[key] = (data, False)
            return True

    def flush_all(self) -> int:
        """Write all dirty pages back to storage. Returns the number written."""
        flushed = 0
        with self._lock:
            for key, (data, dirty) in list(self._pool.items()):
                if dirty:
                    self._write(key, data)
                    self._pool[key] = (data, False)
                    flushed += 1
        return flushed

    def get_stats(self) -> Dict[str, Any]:
        """Get buffer pool statistics."""
        with self._lock:
            total = self._stats['hits'] + self._stats['misses']
            return {
                'pool_size': len(self._pool),
                'max_pool_size': self._pool_size,
                'hits': self._stats['hits'],
                'misses': self._stats['misses'],
                'hit_rate': self._stats['hits'] / total if total else 0.0,
                'evictions': self._stats['evictions'],
                'flushes': self._stats['flushes'],
                'dirty_pages': sum(1 for _, d in self._pool.values() if d),
                'pinned_pages': len(self._pins),
            }

    def clear(self) -> None:
        """Flush all dirty pages, then empty the pool."""
        with self._lock:
            self.flush_all()
            self._pool.clear()
            self._pins.clear()
