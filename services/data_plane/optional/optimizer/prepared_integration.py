"""Prepared Statement Integration with Wire Protocol.

Bridges the gap between the prepared statement cache (Phase 19) and
the wire protocol (Phase 15) for server-side prepared statement caching.
"""

import hashlib
import time
from typing import Any, Callable, Dict, List, Optional, Tuple


class PreparedStatementRegistry:
    """Server-side prepared statement registry for the wire protocol.

    Manages the lifecycle of prepared statements:
    PREPARE -> BIND -> EXECUTE -> CLOSE

    Supports LRU eviction when the maximum number of active statements
    is reached, and tracks execution statistics for monitoring.
    """

    def __init__(self, max_statements: int = 1000):
        """Initialize the prepared statement registry.

        Args:
            max_statements: Maximum number of active prepared statements
                before LRU eviction kicks in.
        """
        self._statements: Dict[str, Dict[str, Any]] = {}
        self._max = max_statements
        self._stats = {
            'prepares': 0, 'executions': 0, 'cache_hits': 0,
            'evictions': 0, 'total_bind_time_ms': 0,
        }

    def prepare(self, stmt_name: str, query: str,
                param_types: List[str] = None) -> Dict[str, Any]:
        """Register a prepared statement.

        Args:
            stmt_name: Unique name for the statement.
            query: SQL query string with $1, $2, ... placeholders.
            param_types: Expected parameter types.

        Returns:
            Statement descriptor with name, param_count, and query_hash.
        """
        if len(self._statements) >= self._max and stmt_name not in self._statements:
            self._evict_lru()

        stmt = {
            'name': stmt_name,
            'query': query,
            'param_types': param_types or [],
            'query_hash': hashlib.md5(query.encode()).hexdigest(),
            'created_at': time.time(),
            'last_used': time.time(),
            'execution_count': 0,
        }
        self._statements[stmt_name] = stmt
        self._stats['prepares'] += 1
        return {
            'name': stmt_name,
            'param_count': len(param_types or []),
            'query_hash': stmt['query_hash'],
        }

    def bind(self, stmt_name: str, params: List[Any]) -> Dict[str, Any]:
        """Bind parameters to a prepared statement.

        Args:
            stmt_name: Name of a previously prepared statement.
            params: Parameter values to bind.

        Returns:
            Dict with bound_query (parameters substituted),
            original_query, and the params list.

        Raises:
            KeyError: If the statement name is not found.
        """
        start = time.perf_counter()
        stmt = self._statements.get(stmt_name)
        if not stmt:
            raise KeyError(f"Prepared statement '{stmt_name}' not found")

        query = stmt['query']
        for i, param in enumerate(params):
            placeholder = f"${i + 1}"
            if isinstance(param, str):
                replacement = f"'{param}'"
            elif param is None:
                replacement = 'NULL'
            else:
                replacement = str(param)
            query = query.replace(placeholder, replacement)

        elapsed_ms = (time.perf_counter() - start) * 1000
        self._stats['total_bind_time_ms'] += elapsed_ms

        return {
            'bound_query': query,
            'original_query': stmt['query'],
            'params': params,
        }

    def execute(self, stmt_name: str, params: List[Any],
                executor: Callable = None) -> Any:
        """Bind and execute a prepared statement.

        Args:
            stmt_name: Statement name.
            params: Parameter values.
            executor: Optional callable that takes a bound_query string
                and returns query results.

        Returns:
            Executor result if provided, otherwise the bound query dict.
        """
        bound = self.bind(stmt_name, params)
        stmt = self._statements[stmt_name]
        stmt['last_used'] = time.time()
        stmt['execution_count'] += 1
        self._stats['executions'] += 1

        if executor:
            return executor(bound['bound_query'])
        return bound

    def close(self, stmt_name: str) -> bool:
        """Close (deallocate) a prepared statement.

        Args:
            stmt_name: Name of the statement to close.

        Returns:
            True if the statement existed and was removed, False otherwise.
        """
        return self._statements.pop(stmt_name, None) is not None

    def list_statements(self) -> List[Dict[str, Any]]:
        """List all active prepared statements.

        Returns:
            List of statement descriptors with name, query_hash,
            execution_count, and last_used timestamp.
        """
        return [
            {
                'name': s['name'],
                'query_hash': s['query_hash'],
                'execution_count': s['execution_count'],
                'last_used': s['last_used'],
            }
            for s in self._statements.values()
        ]

    def _evict_lru(self) -> None:
        """Evict the least recently used statement."""
        if not self._statements:
            return
        lru_name = min(self._statements, key=lambda k: self._statements[k]['last_used'])
        del self._statements[lru_name]
        self._stats['evictions'] += 1

    def get_stats(self) -> Dict[str, Any]:
        """Return registry statistics.

        Returns:
            Dict with prepare/execution counts, evictions,
            bind timing, and active statement count.
        """
        return {
            **self._stats,
            'active_statements': len(self._statements),
            'max_statements': self._max,
        }
