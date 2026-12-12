# Query Result Cache
# Phase 11.1: Intelligent query result caching

from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Optional, Set, Tuple
from datetime import datetime, timedelta
from collections import OrderedDict
import threading
import hashlib
import json


@dataclass
class CacheEntry:
    """Cached query result entry."""
    key: str
    query: str
    result: List[Dict[str, Any]]
    created_at: datetime
    accessed_at: datetime
    expires_at: Optional[datetime]
    hit_count: int = 0
    size_bytes: int = 0
    tables: Set[str] = field(default_factory=set)
    metadata: Dict[str, Any] = field(default_factory=dict)

    def is_expired(self) -> bool:
        """Check if entry has expired."""
        if self.expires_at is None:
            return False
        return datetime.utcnow() > self.expires_at


@dataclass
class CacheStats:
    """Cache statistics."""
    hits: int = 0
    misses: int = 0
    evictions: int = 0
    invalidations: int = 0
    total_entries: int = 0
    total_size_bytes: int = 0

    @property
    def hit_rate(self) -> float:
        """Calculate cache hit rate."""
        total = self.hits + self.misses
        return self.hits / total if total > 0 else 0.0


class QueryCache:
    """Query result cache with LRU eviction.

    Caches query results to avoid re-executing expensive queries.
    Supports TTL-based expiration, size limits, and smart invalidation.

    Example:
        cache = QueryCache(max_entries=1000, ttl_seconds=300)

        # Check cache before executing query
        key = cache.make_key("SELECT * FROM users WHERE active = 1")
        result = cache.get(key)

        if result is None:
            # Cache miss - execute query
            result = db.execute_sql("SELECT * FROM users WHERE active = 1")
            cache.put(key, "SELECT * FROM users WHERE active = 1", result, tables={"users"})

        # Invalidate when data changes
        cache.invalidate_table("users")
    """

    def __init__(
        self,
        max_entries: int = 10000,
        max_size_bytes: int = 100 * 1024 * 1024,  # 100MB
        ttl_seconds: int = 300,  # 5 minutes
        enable_stats: bool = True
    ):
        """Initialize query cache.

        Args:
            max_entries: Maximum number of cached entries
            max_size_bytes: Maximum total cache size in bytes
            ttl_seconds: Default TTL for cache entries
            enable_stats: Whether to collect statistics
        """
        self.max_entries = max_entries
        self.max_size_bytes = max_size_bytes
        self.default_ttl = ttl_seconds
        self.enable_stats = enable_stats

        # LRU cache using OrderedDict
        self._cache: OrderedDict[str, CacheEntry] = OrderedDict()

        # Table -> set of cache keys (for invalidation)
        self._table_keys: Dict[str, Set[str]] = {}

        # Statistics
        self._stats = CacheStats()

        self._lock = threading.RLock()
        self._current_size = 0

    def make_key(self, query: str, params: Optional[Dict] = None) -> str:
        """Generate cache key from query and parameters.

        Args:
            query: SQL query string
            params: Query parameters

        Returns:
            Cache key string
        """
        normalized = self._normalize_query(query)
        key_data = normalized
        if params:
            key_data += json.dumps(params, sort_keys=True)
        return hashlib.sha256(key_data.encode()).hexdigest()

    def _normalize_query(self, query: str) -> str:
        """Normalize query for consistent caching.

        Args:
            query: SQL query

        Returns:
            Normalized query string
        """
        # Basic normalization: lowercase, collapse whitespace
        normalized = ' '.join(query.lower().split())
        return normalized

    def get(self, key: str) -> Optional[List[Dict[str, Any]]]:
        """Get cached query result.

        Args:
            key: Cache key

        Returns:
            Cached result or None
        """
        with self._lock:
            entry = self._cache.get(key)

            if entry is None:
                if self.enable_stats:
                    self._stats.misses += 1
                return None

            # Check expiration
            if entry.is_expired():
                self._remove_entry(key)
                if self.enable_stats:
                    self._stats.misses += 1
                return None

            # Update access time and move to end (LRU)
            entry.accessed_at = datetime.utcnow()
            entry.hit_count += 1
            self._cache.move_to_end(key)

            if self.enable_stats:
                self._stats.hits += 1

            return entry.result

    def put(
        self,
        key: str,
        query: str,
        result: List[Dict[str, Any]],
        tables: Optional[Set[str]] = None,
        ttl_seconds: Optional[int] = None,
        metadata: Optional[Dict[str, Any]] = None
    ) -> bool:
        """Store query result in cache.

        Args:
            key: Cache key
            query: Original query
            result: Query result
            tables: Tables accessed by query (for invalidation)
            ttl_seconds: TTL override (None = use default)
            metadata: Additional metadata

        Returns:
            True if cached successfully
        """
        ttl = ttl_seconds if ttl_seconds is not None else self.default_ttl
        expires_at = datetime.utcnow() + timedelta(seconds=ttl) if ttl > 0 else None

        # Estimate size
        size = self._estimate_size(result)

        # Check if single entry is too large
        if size > self.max_size_bytes // 2:
            return False  # Don't cache very large results

        with self._lock:
            # Evict if necessary
            while (len(self._cache) >= self.max_entries or
                   self._current_size + size > self.max_size_bytes):
                if not self._evict_one():
                    return False  # Can't make room

            # Create entry
            now = datetime.utcnow()
            entry = CacheEntry(
                key=key,
                query=query,
                result=result,
                created_at=now,
                accessed_at=now,
                expires_at=expires_at,
                size_bytes=size,
                tables=tables or set(),
                metadata=metadata or {}
            )

            # Store entry
            self._cache[key] = entry
            self._current_size += size

            # Update table index
            for table in entry.tables:
                if table not in self._table_keys:
                    self._table_keys[table] = set()
                self._table_keys[table].add(key)

            if self.enable_stats:
                self._stats.total_entries = len(self._cache)
                self._stats.total_size_bytes = self._current_size

            return True

    def invalidate(self, key: str) -> bool:
        """Invalidate a specific cache entry.

        Args:
            key: Cache key to invalidate

        Returns:
            True if entry was invalidated
        """
        with self._lock:
            if key in self._cache:
                self._remove_entry(key)
                if self.enable_stats:
                    self._stats.invalidations += 1
                return True
            return False

    def invalidate_table(self, table: str) -> int:
        """Invalidate all cache entries for a table.

        Args:
            table: Table name

        Returns:
            Number of entries invalidated
        """
        with self._lock:
            keys = self._table_keys.get(table, set()).copy()
            count = 0

            for key in keys:
                if self._remove_entry(key):
                    count += 1

            if table in self._table_keys:
                del self._table_keys[table]

            if self.enable_stats:
                self._stats.invalidations += count

            return count

    def invalidate_tables(self, tables: Set[str]) -> int:
        """Invalidate cache entries for multiple tables.

        Args:
            tables: Set of table names

        Returns:
            Number of entries invalidated
        """
        total = 0
        for table in tables:
            total += self.invalidate_table(table)
        return total

    def invalidate_pattern(self, pattern: str) -> int:
        """Invalidate entries matching a query pattern.

        Args:
            pattern: Query pattern to match (simple substring match)

        Returns:
            Number of entries invalidated
        """
        with self._lock:
            keys_to_remove = []
            pattern_lower = pattern.lower()

            for key, entry in self._cache.items():
                if pattern_lower in entry.query.lower():
                    keys_to_remove.append(key)

            for key in keys_to_remove:
                self._remove_entry(key)

            if self.enable_stats:
                self._stats.invalidations += len(keys_to_remove)

            return len(keys_to_remove)

    def clear(self) -> None:
        """Clear all cache entries."""
        with self._lock:
            self._cache.clear()
            self._table_keys.clear()
            self._current_size = 0

            if self.enable_stats:
                self._stats.total_entries = 0
                self._stats.total_size_bytes = 0

    def _remove_entry(self, key: str) -> bool:
        """Remove a cache entry.

        Args:
            key: Cache key

        Returns:
            True if entry was removed
        """
        if key not in self._cache:
            return False

        entry = self._cache[key]

        # Update table index
        for table in entry.tables:
            if table in self._table_keys:
                self._table_keys[table].discard(key)

        # Remove entry
        self._current_size -= entry.size_bytes
        del self._cache[key]

        return True

    def _evict_one(self) -> bool:
        """Evict the least recently used entry.

        Returns:
            True if an entry was evicted
        """
        if not self._cache:
            return False

        # Get oldest (first) item
        key = next(iter(self._cache))
        self._remove_entry(key)

        if self.enable_stats:
            self._stats.evictions += 1

        return True

    def _estimate_size(self, result: List[Dict[str, Any]]) -> int:
        """Estimate size of result in bytes.

        Args:
            result: Query result

        Returns:
            Estimated size in bytes
        """
        try:
            return len(json.dumps(result).encode('utf-8'))
        except (TypeError, ValueError):
            # Fallback: rough estimate
            return len(result) * 100

    def cleanup_expired(self) -> int:
        """Remove all expired entries.

        Returns:
            Number of entries removed
        """
        with self._lock:
            expired_keys = []
            now = datetime.utcnow()

            for key, entry in self._cache.items():
                if entry.expires_at and now > entry.expires_at:
                    expired_keys.append(key)

            for key in expired_keys:
                self._remove_entry(key)

            if self.enable_stats:
                self._stats.evictions += len(expired_keys)

            return len(expired_keys)

    def get_entry(self, key: str) -> Optional[CacheEntry]:
        """Get cache entry metadata.

        Args:
            key: Cache key

        Returns:
            Cache entry or None
        """
        with self._lock:
            return self._cache.get(key)

    def get_stats(self) -> CacheStats:
        """Get cache statistics.

        Returns:
            Cache statistics
        """
        with self._lock:
            self._stats.total_entries = len(self._cache)
            self._stats.total_size_bytes = self._current_size
            return CacheStats(
                hits=self._stats.hits,
                misses=self._stats.misses,
                evictions=self._stats.evictions,
                invalidations=self._stats.invalidations,
                total_entries=self._stats.total_entries,
                total_size_bytes=self._stats.total_size_bytes
            )

    def reset_stats(self) -> None:
        """Reset cache statistics."""
        with self._lock:
            self._stats = CacheStats(
                total_entries=len(self._cache),
                total_size_bytes=self._current_size
            )

    def get_cached_queries(self, table: Optional[str] = None) -> List[str]:
        """Get list of cached queries.

        Args:
            table: Filter by table (optional)

        Returns:
            List of cached query strings
        """
        with self._lock:
            if table:
                keys = self._table_keys.get(table, set())
                return [self._cache[k].query for k in keys if k in self._cache]
            else:
                return [entry.query for entry in self._cache.values()]
