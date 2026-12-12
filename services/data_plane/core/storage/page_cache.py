# Page Buffer Pool with Clock-Sweep Eviction
#
# Provides a fixed-size, thread-safe page cache for FileBackedStorageService.
# Uses the CLOCK (second-chance) algorithm for eviction, which approximates
# LRU with lower overhead.

import threading
from dataclasses import dataclass
from typing import Any, Callable, Dict, List, Optional, Set, Tuple


class PoolFullError(RuntimeError):
    """Raised when no page can be evicted to admit a new one (PAGECACHE-DIRTY)."""


class DirtyPageError(RuntimeError):
    """Raised when dirty pages would be dropped without a writer (PAGECACHE-DIRTY)."""


@dataclass
class CachedPage:
    """A page resident in the buffer pool."""
    table_name: str
    page_id: int
    data: bytes              # Raw page bytes (full PAGE_SIZE)
    dirty: bool = False      # Modified since last flush to disk
    pin_count: int = 0       # >0 means page cannot be evicted
    ref_bit: bool = True     # Clock-sweep reference bit


class PageBufferPool:
    """Fixed-size page cache with clock-sweep (CLOCK) eviction.

    Features:
      - O(1) page lookup via dict
      - Clock-sweep eviction (second-chance LRU approximation)
      - Pin/unpin for pages in active use
      - Dirty page tracking with flush-to-disk callbacks
      - Thread-safe via reentrant lock

    Dirty pages are never dropped silently (PAGECACHE-DIRTY, same pattern
    as AUD15-2/3 in optimizer/buffer_pool.py): eviction writes a dirty
    victim back through ``writer`` first, or skips it when there is no
    writer; ``put()`` raises ``PoolFullError`` instead of growing past
    ``max_pages``; ``clear()`` raises ``DirtyPageError`` unless it can
    flush or ``discard=True``. ``invalidate*`` still discard by design.

    Args:
        max_pages: Maximum number of pages the pool can hold.
        writer: Optional ``writer(table_name, page_id, data)`` used to
            write back dirty pages on eviction and ``clear()``.
    """

    def __init__(self, max_pages: int = 256,
                 writer: Optional[Callable[[str, int, bytes], None]] = None):
        self._max_pages = max_pages
        self._writer = writer
        self._pages: Dict[Tuple[str, int], CachedPage] = {}
        self._clock_keys: List[Tuple[str, int]] = []
        self._clock_hand: int = 0
        self._lock = threading.RLock()
        self._stats = {
            'hits': 0,
            'misses': 0,
            'evictions': 0,
            'flushes': 0,
        }

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def get(self, table_name: str, page_id: int) -> Optional[bytes]:
        """Fetch page data from the cache.

        Args:
            table_name: Table the page belongs to.
            page_id: Page number within the table.

        Returns:
            Raw page bytes on hit, None on miss.
        """
        key = (table_name, page_id)
        with self._lock:
            entry = self._pages.get(key)
            if entry is None:
                self._stats['misses'] += 1
                return None
            entry.ref_bit = True
            self._stats['hits'] += 1
            return entry.data

    def put(self, table_name: str, page_id: int, data: bytes,
            dirty: bool = False) -> None:
        """Insert or update a page in the cache.

        If the pool is at capacity, evicts a page using clock-sweep
        before inserting the new one.

        Raises:
            PoolFullError: no page can be evicted (all pinned, or dirty
                with no writer). A writer exception propagates unchanged
                and the dirty page stays in the pool.

        Args:
            table_name: Table the page belongs to.
            page_id: Page number.
            data: Raw page bytes.
            dirty: Whether the page has been modified.
        """
        key = (table_name, page_id)
        with self._lock:
            if key in self._pages:
                self._pages[key].data = data
                self._pages[key].ref_bit = True
                if dirty:
                    self._pages[key].dirty = True
                return

            # Evict until there is room
            while len(self._pages) >= self._max_pages:
                if not self._evict_one():
                    raise PoolFullError(
                        f"page pool full ({self._max_pages} pages): no page "
                        f"can be evicted (pinned"
                        f"{'' if self._writer else ' or dirty without a writer'})"
                    )

            self._pages[key] = CachedPage(
                table_name=table_name,
                page_id=page_id,
                data=data,
                dirty=dirty,
            )
            self._clock_keys.append(key)

    def mark_dirty(self, table_name: str, page_id: int) -> None:
        """Mark a cached page as dirty (needs flush to disk)."""
        key = (table_name, page_id)
        with self._lock:
            entry = self._pages.get(key)
            if entry is not None:
                entry.dirty = True

    def pin(self, table_name: str, page_id: int) -> bool:
        """Pin a page so it cannot be evicted.

        Returns True if the page exists and was pinned.
        """
        key = (table_name, page_id)
        with self._lock:
            entry = self._pages.get(key)
            if entry is not None:
                entry.pin_count += 1
                return True
            return False

    def unpin(self, table_name: str, page_id: int) -> None:
        """Unpin a page, allowing it to be evicted again."""
        key = (table_name, page_id)
        with self._lock:
            entry = self._pages.get(key)
            if entry is not None:
                entry.pin_count = max(0, entry.pin_count - 1)

    # ------------------------------------------------------------------
    # Flush operations
    # ------------------------------------------------------------------

    def flush_page(self, table_name: str, page_id: int,
                   writer: Callable[[str, int, bytes], None]) -> bool:
        """Flush a single dirty page to disk via *writer*.

        Args:
            writer: Callable(table_name, page_id, data) that persists
                    the page bytes to storage.

        Returns:
            True if the page was dirty and flushed.
        """
        key = (table_name, page_id)
        with self._lock:
            entry = self._pages.get(key)
            if entry is None or not entry.dirty:
                return False
            writer(entry.table_name, entry.page_id, entry.data)
            entry.dirty = False
            self._stats['flushes'] += 1
            return True

    def flush_all(self, writer: Callable[[str, int, bytes], None]) -> int:
        """Flush every dirty page in the pool.

        Returns:
            Number of pages flushed.
        """
        flushed = 0
        with self._lock:
            for entry in list(self._pages.values()):
                if entry.dirty:
                    writer(entry.table_name, entry.page_id, entry.data)
                    entry.dirty = False
                    flushed += 1
                    self._stats['flushes'] += 1
        return flushed

    def flush_table(self, table_name: str,
                    writer: Callable[[str, int, bytes], None]) -> int:
        """Flush all dirty pages belonging to *table_name*.

        Returns:
            Number of pages flushed.
        """
        flushed = 0
        with self._lock:
            for entry in list(self._pages.values()):
                if entry.table_name == table_name and entry.dirty:
                    writer(table_name, entry.page_id, entry.data)
                    entry.dirty = False
                    flushed += 1
                    self._stats['flushes'] += 1
        return flushed

    # ------------------------------------------------------------------
    # Invalidation
    # ------------------------------------------------------------------

    def invalidate(self, table_name: str, page_id: int) -> bool:
        """Remove a page from the cache.

        Fails silently if the page is pinned.

        Returns:
            True if removed.
        """
        key = (table_name, page_id)
        with self._lock:
            entry = self._pages.get(key)
            if entry is None:
                return False
            if entry.pin_count > 0:
                return False
            del self._pages[key]
            try:
                self._clock_keys.remove(key)
            except ValueError:
                pass
            return True

    def invalidate_table(self, table_name: str) -> int:
        """Remove all non-pinned pages for *table_name*.

        Returns:
            Number of pages removed.
        """
        count = 0
        with self._lock:
            keys_to_remove = [
                k for k, e in self._pages.items()
                if e.table_name == table_name and e.pin_count == 0
            ]
            for key in keys_to_remove:
                del self._pages[key]
                try:
                    self._clock_keys.remove(key)
                except ValueError:
                    pass
                count += 1
        return count

    # ------------------------------------------------------------------
    # Introspection
    # ------------------------------------------------------------------

    def get_dirty_pages(self) -> List[Tuple[str, int]]:
        """Return list of (table_name, page_id) for all dirty pages."""
        with self._lock:
            return [
                (e.table_name, e.page_id)
                for e in self._pages.values()
                if e.dirty
            ]

    def get_stats(self) -> Dict[str, Any]:
        """Return buffer pool statistics."""
        with self._lock:
            total = self._stats['hits'] + self._stats['misses']
            dirty = sum(1 for e in self._pages.values() if e.dirty)
            pinned = sum(1 for e in self._pages.values() if e.pin_count > 0)
            return {
                'pool_size': len(self._pages),
                'max_pages': self._max_pages,
                'hits': self._stats['hits'],
                'misses': self._stats['misses'],
                'hit_ratio': self._stats['hits'] / total if total > 0 else 0.0,
                'evictions': self._stats['evictions'],
                'flushes': self._stats['flushes'],
                'dirty_pages': dirty,
                'pinned_pages': pinned,
            }

    def clear(self, discard: bool = False) -> None:
        """Remove all pages from the pool.

        Args:
            discard: Drop dirty pages without writing them back.

        Raises:
            DirtyPageError: dirty pages exist, no writer is configured and
                ``discard`` is False. Nothing is removed.
        """
        with self._lock:
            if not discard and any(e.dirty for e in self._pages.values()):
                if self._writer is None:
                    raise DirtyPageError(
                        "clear() would drop dirty pages: configure a writer, "
                        "flush first, or pass discard=True"
                    )
                self.flush_all(self._writer)
            self._pages.clear()
            self._clock_keys.clear()
            self._clock_hand = 0

    # ------------------------------------------------------------------
    # Private — clock-sweep eviction
    # ------------------------------------------------------------------

    def _evict_one(self) -> bool:
        """Evict one page using the clock-sweep algorithm.

        Must be called while holding ``self._lock``.

        Returns:
            True if a page was evicted.
        """
        if not self._clock_keys:
            return False

        n = len(self._clock_keys)
        # Scan at most 2*n entries to avoid infinite loop when all pinned
        for _ in range(2 * n):
            if self._clock_hand >= len(self._clock_keys):
                self._clock_hand = 0
            if not self._clock_keys:
                return False

            key = self._clock_keys[self._clock_hand]
            entry = self._pages.get(key)

            # Stale key — remove from clock ring
            if entry is None:
                self._clock_keys.pop(self._clock_hand)
                if self._clock_hand >= len(self._clock_keys) and self._clock_keys:
                    self._clock_hand = 0
                continue

            # Skip pinned pages
            if entry.pin_count > 0:
                self._clock_hand = (self._clock_hand + 1) % max(len(self._clock_keys), 1)
                continue

            # Second-chance: if recently referenced, clear bit and move on
            if entry.ref_bit:
                entry.ref_bit = False
                self._clock_hand = (self._clock_hand + 1) % max(len(self._clock_keys), 1)
                continue

            # Dirty victim: write back first, or skip it without a writer.
            # The dirty flag is cleared only after the writer succeeds; a
            # writer exception keeps the page and propagates.
            if entry.dirty:
                if self._writer is None:
                    self._clock_hand = (self._clock_hand + 1) % max(len(self._clock_keys), 1)
                    continue
                self._writer(entry.table_name, entry.page_id, entry.data)
                entry.dirty = False
                self._stats['flushes'] += 1

            # Evict this page
            del self._pages[key]
            self._clock_keys.pop(self._clock_hand)
            self._stats['evictions'] += 1
            if self._clock_hand >= len(self._clock_keys) and self._clock_keys:
                self._clock_hand = 0
            return True

        return False  # All pages pinned (or dirty with no writer)


# ---------------------------------------------------------------------------
# Phase 23 — Priority 14b: Sequential Scan Prefetch / Read-Ahead
# ---------------------------------------------------------------------------


class PrefetchManager:
    """Detects sequential scan patterns and prefetches upcoming pages.

    Monitors page access patterns per table. When consecutive page IDs
    are detected (indicating a sequential scan), the next N pages are
    prefetched into the buffer pool via a background daemon thread.

    Args:
        buffer_pool: The ``PageBufferPool`` to prefetch into.
        prefetch_depth: Number of pages to read ahead (default 4).
        page_loader: Callable(table_name, page_id) -> bytes that loads
            a page from disk.
    """

    def __init__(self, buffer_pool: 'PageBufferPool',
                 prefetch_depth: int = 4,
                 page_loader: Optional[Callable[[str, int], bytes]] = None):
        self._pool = buffer_pool
        self._depth = prefetch_depth
        self._loader = page_loader

        # Per-table tracking: table_name -> last page_id accessed
        self._last_page: Dict[str, int] = {}
        # Per-table consecutive access count
        self._seq_count: Dict[str, int] = {}

        self._lock = threading.Lock()
        self._stats = {
            'prefetches_issued': 0,
            'prefetch_hits': 0,
            'prefetch_misses': 0,
            'sequential_detected': 0,
        }

    def record_access(self, table_name: str, page_id: int) -> None:
        """Record a page access and trigger prefetch if sequential.

        Args:
            table_name: Table being accessed.
            page_id: Page number accessed.
        """
        with self._lock:
            last = self._last_page.get(table_name)
            if last is not None and page_id == last + 1:
                self._seq_count[table_name] = self._seq_count.get(table_name, 0) + 1
                if self._seq_count[table_name] >= 2:
                    self._stats['sequential_detected'] += 1
                    self._trigger_prefetch(table_name, page_id)
            else:
                self._seq_count[table_name] = 0
            self._last_page[table_name] = page_id

    def _trigger_prefetch(self, table_name: str, current_page: int) -> None:
        """Issue prefetch for the next N pages in a background thread."""
        if self._loader is None:
            return

        pages_to_fetch = list(range(current_page + 1,
                                     current_page + 1 + self._depth))
        loader = self._loader
        pool = self._pool

        def _do_prefetch() -> None:
            for pid in pages_to_fetch:
                # Skip if already cached
                if pool.get(table_name, pid) is not None:
                    continue
                try:
                    data = loader(table_name, pid)
                    if data:
                        pool.put(table_name, pid, data)
                        with self._lock:
                            self._stats['prefetches_issued'] += 1
                except Exception:
                    break  # Stop prefetching on error

        t = threading.Thread(target=_do_prefetch, daemon=True)
        t.start()

    def notify_hit(self, table_name: str, page_id: int) -> None:
        """Record that a prefetched page was actually used."""
        with self._lock:
            self._stats['prefetch_hits'] += 1

    def notify_miss(self, table_name: str, page_id: int) -> None:
        """Record that a prefetched page was not used."""
        with self._lock:
            self._stats['prefetch_misses'] += 1

    def get_stats(self) -> Dict[str, Any]:
        """Return prefetch statistics."""
        with self._lock:
            total = self._stats['prefetch_hits'] + self._stats['prefetch_misses']
            return {
                **self._stats,
                'hit_ratio': (self._stats['prefetch_hits'] / total
                              if total > 0 else 0.0),
            }
