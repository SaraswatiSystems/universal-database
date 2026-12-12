# LRU Cache Service Implementation
# Thread-safe version with Lock

import math
import threading
import time
from typing import Any, Callable, Dict, List, Optional
from collections import OrderedDict
from services.data_plane.optional.cache.interface import CacheService


def _check_ttl(ttl: Any, name: str = "ttl") -> None:
    """Validate a TTL: None or a finite int/float >= 0 (bool refused).

    ``0`` keeps its documented meaning (expired on the next read); negative,
    NaN and infinite values raise ``ValueError``.
    """
    if ttl is None:
        return
    if isinstance(ttl, bool) or not isinstance(ttl, (int, float)):
        raise ValueError(f"{name} must be None or a number of seconds")
    if not math.isfinite(ttl) or ttl < 0:
        raise ValueError(f"{name} must be a finite number >= 0")


def _check_positive_int(value: Any, name: str) -> None:
    """Raise ``ValueError`` unless ``value`` is an int (not bool) >= 1."""
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        raise ValueError(f"{name} must be a positive int")


class LRUCacheService(CacheService):
    """
    Thread-safe LRU (Least Recently Used) cache implementation.

    Uses a lock to protect all cache operations.
    """

    _VALID_WRITE_STRATEGIES = ('read-through', 'write-through', 'write-back')

    def __init__(self, max_size: int = 1000, default_ttl: Optional[int] = None,
                 max_bytes: Optional[int] = None,
                 sizeof: Optional[Callable[[Any], int]] = None):
        """Initialize LRU cache.

        Args:
            max_size: Maximum number of entries
            default_ttl: Default TTL in seconds (None = no expiration).
                A TTL of 0 (or negative) means the entry is already expired
                on the next read; use None for "never expires".
            max_bytes: Optional byte budget. When set, LRU entries are
                evicted until the summed size of values fits.
            sizeof: Size function for byte accounting (default: len() for
                bytes/str, else sys.getsizeof).

        Raises:
            ValueError: ``max_size`` is not a positive int (bool refused),
                ``default_ttl`` is not None / a finite number >= 0, or
                ``max_bytes`` is not None / a positive int.
        """
        _check_positive_int(max_size, "max_size")
        _check_ttl(default_ttl, "default_ttl")
        if max_bytes is not None:
            _check_positive_int(max_bytes, "max_bytes")
        self._closed = False
        self._on_remove: Optional[Callable[[str], None]] = None
        self._max_bytes = max_bytes
        self._sizeof = sizeof or self._default_sizeof
        self._sizes: Dict[str, int] = {}
        self._bytes = 0
        self._max_size = max_size
        self._default_ttl = default_ttl
        self._cache = OrderedDict()  # key -> (value, expiry_time)
        self._lock = threading.Lock()
        self._stats = {
            'hits': 0,
            'misses': 0,
            'evictions': 0,
            'expirations': 0,
            'write_through_writes': 0,
            'write_back_pending': 0,
        }

        # Write strategy fields
        self._write_strategy: str = 'read-through'
        self._write_back_buffer: OrderedDict = OrderedDict()  # key -> (value, timestamp)
        self._write_back_handler: Optional[Callable] = None
        self._write_back_lock = threading.Lock()
        self._key_locks: Dict[str, list] = {}
        self._key_locks_guard = threading.Lock()
        self._auto_flush_thread: Optional[threading.Thread] = None
        self._auto_flush_stop_event = threading.Event()

        # Adaptive sizing fields
        self._adaptive_enabled: bool = False
        self._adaptive_min_size: int = 0
        self._adaptive_max_size: int = 0
        self._adaptive_target_hit_rate: float = 0.8

    @staticmethod
    def _default_sizeof(value: Any) -> int:
        if isinstance(value, (bytes, bytearray, str)):
            return len(value)
        import sys
        return sys.getsizeof(value)

    def _drop(self, key: str) -> None:
        """Remove ``key`` and its byte accounting (lock held)."""
        del self._cache[key]
        self._bytes -= self._sizes.pop(key, 0)
        self._notify_remove(key)

    def _notify_remove(self, key: Optional[str]) -> None:
        """Tell the removal listener (lock held; ``None`` = everything)."""
        cb = self._on_remove
        if cb is not None:
            try:
                cb(key)
            except Exception:  # a listener must never break the cache
                pass

    def set_remove_listener(self, callback: Optional[Callable[[Optional[str]], None]]) -> None:
        """Register ``callback(key)`` called whenever an entry leaves the cache
        (eviction, expiry, invalidate, re-put, clear -> ``callback(None)``).

        It runs while the cache lock is held: it must be fast and must not call
        back into the cache (e.g. append to a deque and drain later).
        """
        self._on_remove = callback

    def _pop_lru(self) -> None:
        """Evict the least recently used entry (lock held)."""
        key, _ = self._cache.popitem(last=False)
        self._bytes -= self._sizes.pop(key, 0)
        self._notify_remove(key)
        self._stats['evictions'] += 1

    def get(self, key: str) -> Optional[Any]:
        """Get value from cache.

        Args:
            key: Cache key

        Returns:
            Cached value or None if not found/expired
        """
        with self._lock:
            if key not in self._cache:
                self._stats['misses'] += 1
                self._maybe_resize()
                return None

            value, expiry = self._cache[key]

            # Check if expired
            if expiry is not None and time.time() >= expiry:
                self._drop(key)
                self._stats['misses'] += 1
                self._stats['expirations'] += 1
                self._maybe_resize()
                return None

            # Move to end (most recently used)
            self._cache.move_to_end(key)
            self._stats['hits'] += 1
            self._maybe_resize()
            return value

    def put(self, key: str, value: Any, ttl: Optional[int] = None) -> None:
        """Put value in cache.

        Args:
            key: Cache key
            value: Value to cache
            ttl: Time-to-live in seconds (overrides default)

        Raises:
            ValueError: ``ttl`` is not None / a finite number >= 0.
        """
        _check_ttl(ttl)
        key_lock = self._acquire_key_lock(key)
        try:
            handler = None
            with self._lock:
                # Calculate expiry time (ttl=0 -> expired on next read)
                ttl_to_use = ttl if ttl is not None else self._default_ttl
                expiry = (time.time() + ttl_to_use
                          if ttl_to_use is not None else None)
                size = self._sizeof(value)

                if key in self._cache:
                    self._drop(key)
                oversized = (self._max_bytes is not None
                             and size > self._max_bytes)
                if not oversized:
                    # A value larger than the whole budget is never cached
                    # and never evicts other entries.
                    if len(self._cache) >= self._max_size and self._cache:
                        self._pop_lru()
                    if self._max_bytes is not None:
                        while (self._cache
                               and self._bytes + size > self._max_bytes):
                            self._pop_lru()
                    self._cache[key] = (value, expiry)
                    self._sizes[key] = size
                    self._bytes += size

                # Handle write strategies
                if self._write_strategy == 'write-through':
                    handler = self._write_back_handler
                    self._stats['write_through_writes'] += 1
                elif self._write_strategy == 'write-back':
                    with self._write_back_lock:
                        self._write_back_buffer[key] = (value, time.time())
                        self._stats['write_back_pending'] = len(
                            self._write_back_buffer)

                self._maybe_resize()

            # The handler runs outside the global cache lock (slow or
            # re-entrant handlers cannot block other keys) but under the
            # per-key lock, so the last cache write for a key is also the
            # last store write for it.
            if handler is not None:
                handler(key, value)
        finally:
            self._release_key_lock(key, key_lock)

    def _acquire_key_lock(self, key: str) -> threading.Lock:
        """Acquire (creating if needed) the per-key write lock."""
        with self._key_locks_guard:
            entry = self._key_locks.get(key)
            if entry is None:
                entry = [threading.Lock(), 0]
                self._key_locks[key] = entry
            entry[1] += 1
        entry[0].acquire()
        return entry[0]

    def _release_key_lock(self, key: str, lock: threading.Lock) -> None:
        """Release the per-key write lock, dropping it when unused."""
        lock.release()
        with self._key_locks_guard:
            entry = self._key_locks.get(key)
            if entry is not None:
                entry[1] -= 1
                if entry[1] <= 0:
                    del self._key_locks[key]

    def invalidate(self, key: str) -> bool:
        """Invalidate cache entry.

        Only the cached copy is removed. A pending write-back entry for
        ``key`` is NOT cancelled: the next flush still hands it to the
        write-back handler.

        Args:
            key: Cache key

        Returns:
            True if entry was removed
        """
        with self._lock:
            if key in self._cache:
                self._drop(key)
                return True
            return False

    def clear(self) -> None:
        """Clear all cache entries."""
        with self._lock:
            self._cache.clear()
            self._sizes.clear()
            self._bytes = 0
            self._notify_remove(None)

    def get_stats(self) -> Dict[str, Any]:
        """Get cache statistics.

        Returns:
            Cache statistics including write strategy info
        """
        with self._lock:
            total_requests = self._stats['hits'] + self._stats['misses']
            hit_rate = self._stats['hits'] / total_requests if total_requests > 0 else 0.0

            with self._write_back_lock:
                write_back_buffer_size = len(self._write_back_buffer)

            return {
                'size': len(self._cache),
                'max_size': self._max_size,
                'bytes': self._bytes,
                'max_bytes': self._max_bytes,
                'hits': self._stats['hits'],
                'misses': self._stats['misses'],
                'hit_rate': hit_rate,
                'evictions': self._stats['evictions'],
                'expirations': self._stats['expirations'],
                'write_strategy': self._write_strategy,
                'write_through_writes': self._stats['write_through_writes'],
                'write_back_pending': write_back_buffer_size,
                'write_back_buffer_size': write_back_buffer_size,
            }

    def cleanup_expired(self) -> int:
        """Remove all expired entries.

        Returns:
            Number of entries removed
        """
        with self._lock:
            now = time.time()
            expired_keys = []

            for key, (value, expiry) in self._cache.items():
                if expiry is not None and now >= expiry:
                    expired_keys.append(key)

            for key in expired_keys:
                self._drop(key)
                self._stats['expirations'] += 1

            return len(expired_keys)

    def warm(self, keys: List[str], loader: Callable) -> int:
        """Preload cache entries using a loader function.

        Args:
            keys: List of keys to preload
            loader: Callable that takes a key and returns its value

        Returns:
            Number of entries successfully loaded
        """
        count = 0
        for key in keys:
            try:
                value = loader(key)
                if value is not None:
                    self.put(key, value)
                    count += 1
            except Exception:
                # Skip keys that fail to load
                continue
        return count

    def set_write_strategy(self, strategy: str) -> None:
        """Set the cache write strategy.

        Args:
            strategy: One of 'read-through', 'write-through', 'write-back'

        Raises:
            ValueError: If strategy is not recognized
        """
        if strategy not in self._VALID_WRITE_STRATEGIES:
            raise ValueError(
                f"Invalid write strategy '{strategy}'. "
                f"Must be one of: {', '.join(self._VALID_WRITE_STRATEGIES)}"
            )

        old_strategy = self._write_strategy
        self._write_strategy = strategy

        # Start auto-flush thread when switching to write-back
        if strategy == 'write-back' and self._auto_flush_thread is None:
            self._auto_flush_stop_event.clear()
            self._auto_flush_thread = threading.Thread(
                target=self._auto_flush_loop,
                daemon=True,
                name="cache-write-back-flush"
            )
            self._auto_flush_thread.start()

        # Stop auto-flush thread when switching away from write-back
        if old_strategy == 'write-back' and strategy != 'write-back':
            self._stop_auto_flush_thread()

    def flush_write_back_buffer(self) -> int:
        """Flush all pending write-back entries to persistent storage.

        Returns:
            Number of entries flushed
        """
        with self._write_back_lock:
            if not self._write_back_buffer:
                return 0
            handler = self._write_back_handler
            if handler is None:
                # AUD24-TESTS-F1: no handler -> keep entries buffered
                return 0

            entries_to_flush = list(self._write_back_buffer.items())
            self._write_back_buffer.clear()

        count = 0
        for key, (value, timestamp) in entries_to_flush:
            try:
                handler(key, value)
                count += 1
            except Exception:
                # Re-add failed entries back to the buffer
                with self._write_back_lock:
                    if key not in self._write_back_buffer:
                        self._write_back_buffer[key] = (value, timestamp)

        with self._lock:
            self._stats['write_back_pending'] = len(self._write_back_buffer)

        return count

    def set_write_back_handler(self, handler: Callable) -> None:
        """Set the handler function used to persist write-back entries.

        Args:
            handler: Callable that takes (key, value) and persists the data
        """
        self._write_back_handler = handler

    def _auto_flush_loop(self) -> None:
        """Background loop that periodically flushes the write-back buffer."""
        while not self._auto_flush_stop_event.is_set():
            self._auto_flush_stop_event.wait(timeout=5.0)
            if not self._auto_flush_stop_event.is_set():
                self.flush_write_back_buffer()

    def close(self) -> None:
        """Stop and join the write-back auto-flush thread. Idempotent.

        If a write-back handler is set, pending write-back entries are
        flushed once (entries whose handler call fails stay buffered).
        Without a handler the buffer is left as is. The cache stays usable
        for get/put afterwards; a later ``set_write_strategy('write-back')``
        starts a new flush thread.
        """
        self._stop_auto_flush_thread()
        if self._write_back_handler is not None:
            self.flush_write_back_buffer()
        self._closed = True

    def _stop_auto_flush_thread(self) -> None:
        """Stop the auto-flush background thread."""
        if self._auto_flush_thread is not None:
            self._auto_flush_stop_event.set()
            self._auto_flush_thread.join(timeout=10.0)
            self._auto_flush_thread = None

    # ------------------------------------------------------------------
    # Adaptive cache sizing
    # ------------------------------------------------------------------

    def enable_adaptive_sizing(self, min_size: int, max_size: int,
                               target_hit_rate: float = 0.8) -> None:
        """Enable adaptive cache sizing based on hit-rate feedback.

        When enabled, the cache automatically adjusts ``_max_size`` between
        *min_size* and *max_size* on every ``get`` / ``put`` call:

        * If hit rate < *target_hit_rate* -> grow by 10 % (capped at *max_size*)
        * If hit rate > *target_hit_rate* + 0.1 -> shrink by 10 % (floor at *min_size*)

        Args:
            min_size: Minimum allowed cache capacity (must be > 0)
            max_size: Maximum allowed cache capacity (must be >= min_size)
            target_hit_rate: Desired hit rate in [0.0, 1.0]

        Raises:
            ValueError: If parameters are out of valid range
        """
        _check_positive_int(min_size, "min_size")
        _check_positive_int(max_size, "max_size")
        if max_size < min_size:
            raise ValueError("max_size must be >= min_size")
        if not (0.0 <= target_hit_rate <= 1.0):
            raise ValueError("target_hit_rate must be between 0.0 and 1.0")

        self._adaptive_enabled = True
        self._adaptive_min_size = min_size
        self._adaptive_max_size = max_size
        self._adaptive_target_hit_rate = target_hit_rate

        # Clamp current max_size into the allowed range
        self._max_size = max(min_size, min(self._max_size, max_size))

    def _maybe_resize(self) -> None:
        """Check hit rate and adjust max_size when adaptive sizing is enabled.

        Called from ``get`` and ``put`` while the main lock is already held.

        Growth/shrink strategy:
        * hit_rate < target  -> grow by 10 % (up to adaptive_max_size)
        * hit_rate > target + 0.1 -> shrink by 10 % (down to adaptive_min_size)

        After shrinking, excess entries are evicted from the front (LRU end).
        """
        if not self._adaptive_enabled:
            return

        total = self._stats['hits'] + self._stats['misses']
        if total < 10:
            # Too few samples to make a reliable decision
            return

        hit_rate = self._stats['hits'] / total

        if hit_rate < self._adaptive_target_hit_rate:
            # Grow by 10 %, capped at adaptive_max_size
            new_size = int(self._max_size * 1.1)
            # Ensure we grow by at least 1
            if new_size == self._max_size:
                new_size = self._max_size + 1
            self._max_size = min(new_size, self._adaptive_max_size)

        elif hit_rate > self._adaptive_target_hit_rate + 0.1:
            # Shrink by 10 %, floored at adaptive_min_size
            new_size = int(self._max_size * 0.9)
            # Ensure we shrink by at least 1
            if new_size == self._max_size:
                new_size = self._max_size - 1
            self._max_size = max(new_size, self._adaptive_min_size)

            # Evict excess entries after shrinking
            while len(self._cache) > self._max_size:
                self._pop_lru()
