# Cache Service Interface

from abc import ABC, abstractmethod
from typing import Any, Callable, Dict, Optional, List


class CacheService(ABC):
    """Interface for cache/buffer pool service."""

    @abstractmethod
    def get(self, key: str) -> Optional[Any]:
        """Get value from cache.

        Args:
            key: Cache key

        Returns:
            Cached value or None if not found
        """
        pass

    @abstractmethod
    def put(self, key: str, value: Any, ttl: Optional[int] = None) -> None:
        """Put value in cache.

        Args:
            key: Cache key
            value: Value to cache
            ttl: Time-to-live in seconds (optional)
        """
        pass

    @abstractmethod
    def invalidate(self, key: str) -> bool:
        """Invalidate cache entry.

        Args:
            key: Cache key

        Returns:
            True if entry was removed
        """
        pass

    @abstractmethod
    def clear(self) -> None:
        """Clear all cache entries."""
        pass

    @abstractmethod
    def get_stats(self) -> Dict[str, Any]:
        """Get cache statistics.

        Returns:
            Cache statistics (hits, misses, evictions, etc.)
        """
        pass

    @abstractmethod
    def warm(self, keys: List[str], loader: Callable) -> int:
        """Preload cache entries using a loader function.

        Args:
            keys: List of keys to preload
            loader: Callable that takes a key and returns its value

        Returns:
            Number of entries successfully loaded
        """
        pass

    @abstractmethod
    def set_write_strategy(self, strategy: str) -> None:
        """Set the cache write strategy.

        Args:
            strategy: One of 'read-through', 'write-through', 'write-back'

        Raises:
            ValueError: If strategy is not recognized
        """
        pass

    @abstractmethod
    def flush_write_back_buffer(self) -> int:
        """Flush all pending write-back entries to persistent storage.

        Returns:
            Number of entries flushed
        """
        pass

    @abstractmethod
    def set_write_back_handler(self, handler: Callable) -> None:
        """Set the handler function used to persist write-back entries.

        Args:
            handler: Callable that takes (key, value) and persists the data
        """
        pass

    @abstractmethod
    def enable_adaptive_sizing(self, min_size: int, max_size: int,
                               target_hit_rate: float = 0.8) -> None:
        """Enable adaptive cache sizing based on hit-rate feedback.

        When enabled, the cache will automatically grow or shrink its
        max_size between *min_size* and *max_size* based on the observed
        hit rate relative to *target_hit_rate*.

        Args:
            min_size: Minimum allowed cache capacity
            max_size: Maximum allowed cache capacity
            target_hit_rate: Desired hit rate (0.0 - 1.0). Cache grows when
                the actual hit rate is below target and shrinks when it
                exceeds target + 0.1.
        """
        pass


class BufferPoolService(ABC):
    """Interface for buffer pool (page cache) service."""

    @abstractmethod
    def get_page(self, table: str, page_id: int) -> Optional[bytes]:
        """Get page from buffer pool.

        Args:
            table: Table name
            page_id: Page identifier

        Returns:
            Page data or None if not in pool
        """
        pass

    @abstractmethod
    def put_page(self, table: str, page_id: int, data: bytes) -> None:
        """Put page in buffer pool.

        Args:
            table: Table name
            page_id: Page identifier
            data: Page data
        """
        pass

    @abstractmethod
    def flush_page(self, table: str, page_id: int) -> bool:
        """Flush page to disk.

        Args:
            table: Table name
            page_id: Page identifier

        Returns:
            True if page was flushed
        """
        pass

    @abstractmethod
    def flush_all(self) -> int:
        """Flush all dirty pages to disk.

        Returns:
            Number of pages flushed
        """
        pass

    @abstractmethod
    def get_stats(self) -> Dict[str, Any]:
        """Get buffer pool statistics.

        Returns:
            Buffer pool statistics
        """
        pass
