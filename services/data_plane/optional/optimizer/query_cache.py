"""
Query Cache - Phase 19

Caches query results with invalidation support and TTL expiration.
"""

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Set, Tuple
from collections import OrderedDict
from datetime import datetime, timedelta
import threading
import hashlib
import json
import copy


@dataclass
class CacheEntry:
    """A cached query result."""
    key: str
    result: Any
    tables: Set[str]  # Tables used in query (for invalidation)
    created_at: datetime = field(default_factory=datetime.now)
    expires_at: Optional[datetime] = None
    access_count: int = 0
    size_bytes: int = 0


class QueryCache:
    """
    Query result cache with table-based invalidation.

    Caches query results and automatically invalidates when
    underlying tables are modified.
    """

    def __init__(
        self,
        max_entries: int = 1000,
        max_size_bytes: int = 100 * 1024 * 1024,  # 100MB
        default_ttl_seconds: int = 300
    ):
        if default_ttl_seconds is None or default_ttl_seconds <= 0:
            raise ValueError("default_ttl_seconds must be > 0")
        self._max_entries = max_entries
        self._max_size = max_size_bytes
        self._default_ttl = default_ttl_seconds

        self._cache: OrderedDict[str, CacheEntry] = OrderedDict()
        self._table_index: Dict[str, Set[str]] = {}  # table -> cache keys
        self._current_size = 0
        self._lock = threading.RLock()

        # Statistics
        self._hits = 0
        self._misses = 0
        self._invalidations = 0
        self._expirations = 0
        self._evictions = 0

    def _make_key(self, query: str, params: Optional[Dict] = None) -> str:
        """Generate cache key from query and parameters."""
        key_str = query
        if params:
            key_str += json.dumps(params, sort_keys=True)
        return hashlib.sha256(key_str.encode()).hexdigest()[:32]

    def get(
        self,
        query: str,
        params: Optional[Dict] = None
    ) -> Optional[Any]:
        """
        Get cached query result.

        Args:
            query: SQL query string
            params: Query parameters

        Returns:
            Cached result or None
        """
        with self._lock:
            key = self._make_key(query, params)

            if key not in self._cache:
                self._misses += 1
                return None

            entry = self._cache[key]

            # Check expiration
            if entry.expires_at and datetime.now() > entry.expires_at:
                self._remove_entry(key)
                self._expirations += 1
                self._misses += 1
                return None

            self._hits += 1
            entry.access_count += 1
            # Move to end (most recently used)
            self._cache.move_to_end(key)
            try:
                return copy.deepcopy(entry.result)
            except Exception:  # AUD15-7 F2: never raise from get; drop the bad entry
                self._cache.pop(key, None)
                self._hits -= 1
                self._misses += 1
                return None

    def put(
        self,
        query: str,
        result: Any,
        tables: Set[str],
        params: Optional[Dict] = None,
        ttl_seconds: Optional[int] = None
    ) -> None:
        """
        Cache a query result.

        Args:
            query: SQL query string
            result: Query result to cache
            tables: Tables used in the query
            params: Query parameters
            ttl_seconds: Time-to-live in seconds
        """
        if ttl_seconds is not None and ttl_seconds <= 0:
            raise ValueError("ttl_seconds must be > 0")
        tables = {str(t).lower() for t in tables}
        try:
            result = copy.deepcopy(result)
        except Exception as e:  # AUD15-7 F1: clear error for non-copyable results
            raise ValueError(f"query cache result of type {type(result).__name__} "
                             f"is not copyable ({type(e).__name__})") from e
        with self._lock:
            key = self._make_key(query, params)

            # AUD15-7 F4: bound the dependency index. Too many deps -> one
            # wildcard dep ("*") that any table write invalidates; dep names
            # count toward the size cap.
            tables = {str(t).lower() for t in tables}
            if len(tables) > self.MAX_DEPS:
                tables = {self.WILDCARD}
            # Estimate result size
            size = self._estimate_size(result) + sum(len(t) + 16 for t in tables)

            # Skip if too large
            if size > self._max_size // 2:
                return

            # Remove existing entry if present
            if key in self._cache:
                self._remove_entry(key)

            # Evict until we have space
            while (
                len(self._cache) >= self._max_entries or
                self._current_size + size > self._max_size
            ):
                if not self._evict_one():
                    return  # Can't make room

            # Calculate expiration
            ttl = ttl_seconds if ttl_seconds is not None else self._default_ttl
            expires_at = datetime.now() + timedelta(seconds=ttl)

            # Create entry
            entry = CacheEntry(
                key=key,
                result=result,
                tables=tables.copy(),
                expires_at=expires_at,
                size_bytes=size
            )

            self._cache[key] = entry
            self._current_size += size

            # Update table index
            for table in tables:
                if table not in self._table_index:
                    self._table_index[table] = set()
                self._table_index[table].add(key)

    def _estimate_size(self, result: Any) -> int:
        """Estimate memory size of result."""
        try:
            if result is None:
                return 0
            if isinstance(result, (list, tuple)):
                if not result:
                    return 0
                # Estimate based on first row
                row_size = len(json.dumps(result[0])) if result else 0
                return row_size * len(result)
            return len(json.dumps(result))
        except:
            return 1000  # Default estimate

    def _remove_entry(self, key: str) -> None:
        """Remove an entry from cache."""
        if key in self._cache:
            entry = self._cache[key]
            self._current_size -= entry.size_bytes

            # Remove from table index
            for table in entry.tables:
                keys = self._table_index.get(table)
                if keys is not None:
                    keys.discard(key)
                    if not keys:            # AUD15-7 F5: drop empty dep keys
                        del self._table_index[table]

            del self._cache[key]

    def _evict_one(self) -> bool:
        """Evict the least recently used entry."""
        if not self._cache:
            return False

        # Remove oldest (first) entry
        key = next(iter(self._cache))
        self._remove_entry(key)
        self._evictions += 1
        return True

    #: Max dependency names kept per entry; beyond this the entry depends on "*".
    MAX_DEPS = 64
    WILDCARD = "*"

    def invalidate_table(self, table_name: str) -> int:
        """
        Invalidate all cache entries using a table.

        Args:
            table_name: Table that was modified

        Returns:
            Number of entries invalidated
        """
        table_name = str(table_name).lower()
        with self._lock:
            keys = list(self._table_index.get(table_name, ()))
            keys += [k for k in self._table_index.get(self.WILDCARD, ())
                     if k not in keys]
            if not keys:
                return 0
            for key in keys:
                self._remove_entry(key)
                self._invalidations += 1

            return len(keys)

    def invalidate(self, query: str, params: Optional[Dict] = None) -> bool:
        """Invalidate a specific cached query."""
        with self._lock:
            key = self._make_key(query, params)
            if key in self._cache:
                self._remove_entry(key)
                self._invalidations += 1
                return True
            return False

    def clear(self) -> None:
        """Clear all cached entries."""
        with self._lock:
            self._cache.clear()
            self._table_index.clear()
            self._current_size = 0

    def cleanup_expired(self) -> int:
        """Remove expired entries."""
        with self._lock:
            now = datetime.now()
            expired = []

            for key, entry in self._cache.items():
                if entry.expires_at and now > entry.expires_at:
                    expired.append(key)

            for key in expired:
                self._remove_entry(key)
                self._expirations += 1

            return len(expired)

    def get_stats(self) -> Dict[str, Any]:
        """Get cache statistics."""
        with self._lock:
            total_requests = self._hits + self._misses
            hit_ratio = self._hits / total_requests if total_requests > 0 else 0

            return {
                'max_entries': self._max_entries,
                'current_entries': len(self._cache),
                'max_size_bytes': self._max_size,
                'current_size_bytes': self._current_size,
                'hits': self._hits,
                'misses': self._misses,
                'hit_ratio': hit_ratio,
                'invalidations': self._invalidations,
                'expirations': self._expirations,
                'evictions': self._evictions,
                'tables_tracked': len(self._table_index)
            }


class PreparedStatementCache:
    """
    Cache for prepared statement execution plans.

    Caches compiled/optimized query plans to avoid repeated parsing
    and optimization.
    """

    def __init__(self, max_statements: int = 500):
        self._max_statements = max_statements
        self._cache: OrderedDict[str, Tuple[Any, datetime]] = OrderedDict()
        self._lock = threading.RLock()

        self._hits = 0
        self._misses = 0

    def get(self, sql: str) -> Optional[Any]:
        """Get cached plan for SQL statement."""
        with self._lock:
            if sql in self._cache:
                self._hits += 1
                plan, _ = self._cache[sql]
                self._cache.move_to_end(sql)
                return plan
            self._misses += 1
            return None

    def put(self, sql: str, plan: Any) -> None:
        """Cache a query plan."""
        with self._lock:
            if sql in self._cache:
                self._cache.move_to_end(sql)
                self._cache[sql] = (plan, datetime.now())
                return

            while len(self._cache) >= self._max_statements:
                self._cache.popitem(last=False)

            self._cache[sql] = (plan, datetime.now())

    def invalidate(self, sql: str) -> bool:
        """Invalidate a cached plan."""
        with self._lock:
            if sql in self._cache:
                del self._cache[sql]
                return True
            return False

    def clear(self) -> None:
        """Clear all cached plans."""
        with self._lock:
            self._cache.clear()

    def get_stats(self) -> Dict[str, Any]:
        """Get cache statistics."""
        with self._lock:
            total = self._hits + self._misses
            return {
                'max_statements': self._max_statements,
                'cached_statements': len(self._cache),
                'hits': self._hits,
                'misses': self._misses,
                'hit_ratio': self._hits / total if total > 0 else 0
            }
