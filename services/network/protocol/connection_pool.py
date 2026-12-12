"""
Connection Pool - Wire Protocol Extension

Provides connection pooling with idle eviction, configurable limits,
and pool metrics for the database wire protocol.

NOTE: this is a low-level RAW-SOCKET pool (no authentication, no DB-API
surface), kept for backward compatibility. The canonical client pool is
``services.network.pool.ConnectionPool``, which hands out authenticated
driver connections with execute/cursor/commit/rollback.
"""

from typing import Any, Callable, Dict, List, Optional
import socket
import threading
import time


class PoolExhaustedError(Exception):
    """Raised when the pool has no available connections and is at capacity."""
    pass


class PooledConnection:
    """
    Wrapper around a raw socket connection managed by a ConnectionPool.

    Tracks creation time, last-used time, and provides transparent
    release-back-to-pool semantics via ``close()``.

    Args:
        sock: The underlying socket.
        pool: The owning ConnectionPool (used for release).
        connection_id: Unique identifier assigned by the pool.
    """

    def __init__(
        self,
        sock: socket.socket,
        pool: 'ConnectionPool',
        connection_id: int,
    ):
        self._sock = sock
        self._pool = pool
        self._connection_id = connection_id
        self._created_at: float = time.monotonic()
        self._last_used_at: float = self._created_at
        self._closed: bool = False

    # ------------------------------------------------------------------
    # Public properties
    # ------------------------------------------------------------------

    @property
    def socket(self) -> socket.socket:
        """Return the underlying socket."""
        return self._sock

    @property
    def connection_id(self) -> int:
        """Unique connection identifier."""
        return self._connection_id

    @property
    def created_at(self) -> float:
        """Monotonic timestamp of connection creation."""
        return self._created_at

    @property
    def last_used_at(self) -> float:
        """Monotonic timestamp of last acquire/release cycle."""
        return self._last_used_at

    @property
    def is_closed(self) -> bool:
        """Whether the connection has been permanently closed."""
        return self._closed

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _touch(self) -> None:
        """Update the last-used timestamp."""
        self._last_used_at = time.monotonic()

    def _destroy(self) -> None:
        """Permanently close the underlying socket."""
        if not self._closed:
            self._closed = True
            try:
                self._sock.close()
            except OSError:
                pass

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def close(self) -> None:
        """
        Release the connection back to the pool.

        If the pool has already been shut down or the connection is
        unhealthy, the connection is destroyed instead.
        """
        if self._closed:
            return
        self._pool.release(self)

    def __enter__(self) -> 'PooledConnection':
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        self.close()

    def __repr__(self) -> str:
        state = "closed" if self._closed else "open"
        return (
            f"<PooledConnection id={self._connection_id} state={state}>"
        )


class ConnectionPool:
    """
    Thread-safe connection pool for database wire-protocol sockets.

    Manages a bounded set of reusable connections.  Idle connections
    that exceed ``max_idle_time`` are automatically evicted when the
    pool is accessed.

    Args:
        max_connections: Maximum number of simultaneous connections.
        max_idle_time: Seconds a connection may sit idle before eviction.
        connect_timeout: Timeout in seconds for creating new connections.
        connect_factory: Optional callable that returns a new
            ``socket.socket``.  If not supplied, callers must provide
            sockets via ``add_connection()``.
    """

    def __init__(
        self,
        max_connections: int = 10,
        max_idle_time: float = 300.0,
        connect_timeout: float = 5.0,
        connect_factory: Optional[Callable[[], socket.socket]] = None,
    ):
        if max_connections < 1:
            raise ValueError("max_connections must be >= 1")

        self._max_connections = max_connections
        self._max_idle_time = max_idle_time
        self._connect_timeout = connect_timeout
        self._connect_factory = connect_factory

        # Pool state (all guarded by _lock)
        self._lock = threading.Lock()
        self._idle: List[PooledConnection] = []
        self._active: Dict[int, PooledConnection] = {}
        self._next_id: int = 1
        self._closed: bool = False

        # Cumulative counters for stats
        self._total_created: int = 0
        self._total_released: int = 0
        self._total_evicted: int = 0

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _evict_stale(self) -> None:
        """Remove idle connections that have exceeded max_idle_time.

        Must be called while holding ``_lock``.
        """
        now = time.monotonic()
        surviving: List[PooledConnection] = []
        for conn in self._idle:
            if (now - conn.last_used_at) > self._max_idle_time:
                conn._destroy()
                self._total_evicted += 1
            else:
                surviving.append(conn)
        self._idle = surviving

    def _create_connection(self) -> PooledConnection:
        """Create a brand-new pooled connection.

        Must be called while holding ``_lock``.

        Returns:
            A new PooledConnection.

        Raises:
            PoolExhaustedError: If no factory is configured and the
                pool cannot create connections on its own.
        """
        if self._connect_factory is None:
            raise PoolExhaustedError(
                "No connect_factory configured and no idle connections available"
            )

        sock = self._connect_factory()
        sock.settimeout(self._connect_timeout)

        conn_id = self._next_id
        self._next_id += 1
        self._total_created += 1

        return PooledConnection(sock=sock, pool=self, connection_id=conn_id)

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def acquire(self) -> PooledConnection:
        """
        Acquire a connection from the pool.

        Reuses an idle connection when available; otherwise creates a
        new one if the pool has not reached ``max_connections``.

        Returns:
            A PooledConnection ready for use.

        Raises:
            PoolExhaustedError: If no connections are available and the
                pool is at capacity.
            RuntimeError: If the pool has been closed.
        """
        with self._lock:
            if self._closed:
                raise RuntimeError("ConnectionPool is closed")

            # Evict stale idle connections first
            self._evict_stale()

            # Try to reuse an idle connection
            while self._idle:
                conn = self._idle.pop()
                if conn.is_closed:
                    continue
                conn._touch()
                self._active[conn.connection_id] = conn
                return conn

            # Create a new connection if under limit
            total = len(self._active) + len(self._idle)
            if total < self._max_connections:
                conn = self._create_connection()
                conn._touch()
                self._active[conn.connection_id] = conn
                return conn

            raise PoolExhaustedError(
                f"Connection pool exhausted (max={self._max_connections})"
            )

    def release(self, connection: PooledConnection) -> None:
        """
        Return a connection to the pool.

        If the pool is closed or the connection is unhealthy the
        connection is destroyed instead of being returned.

        Args:
            connection: The PooledConnection to release.
        """
        with self._lock:
            self._active.pop(connection.connection_id, None)
            self._total_released += 1

            if self._closed or connection.is_closed:
                connection._destroy()
                return

            connection._touch()
            self._idle.append(connection)

    def add_connection(self, sock: socket.socket) -> PooledConnection:
        """
        Manually add an externally-created socket to the pool.

        This is useful when ``connect_factory`` is not set and the
        caller manages socket creation themselves.

        Args:
            sock: A connected socket to wrap and pool.

        Returns:
            The resulting PooledConnection (placed in idle state).

        Raises:
            RuntimeError: If the pool is closed.
            PoolExhaustedError: If the pool is at capacity.
        """
        with self._lock:
            if self._closed:
                raise RuntimeError("ConnectionPool is closed")

            total = len(self._active) + len(self._idle)
            if total >= self._max_connections:
                raise PoolExhaustedError(
                    f"Connection pool at capacity (max={self._max_connections})"
                )

            conn_id = self._next_id
            self._next_id += 1
            self._total_created += 1

            conn = PooledConnection(sock=sock, pool=self, connection_id=conn_id)
            self._idle.append(conn)
            return conn

    def close_all(self) -> None:
        """
        Drain the pool by closing all idle and active connections.

        After this call the pool is considered shut down and
        ``acquire()`` will raise ``RuntimeError``.
        """
        with self._lock:
            self._closed = True

            for conn in self._idle:
                conn._destroy()
            self._idle.clear()

            for conn in self._active.values():
                conn._destroy()
            self._active.clear()

    def get_stats(self) -> Dict[str, Any]:
        """
        Return current pool metrics.

        Returns:
            Dictionary with the following keys:
            - ``active_count``: Connections currently checked out.
            - ``idle_count``: Connections available for reuse.
            - ``total_count``: active + idle.
            - ``max_connections``: Pool capacity.
            - ``total_created``: Cumulative connections created.
            - ``total_released``: Cumulative release operations.
            - ``total_evicted``: Cumulative idle-timeout evictions.
            - ``pool_closed``: Whether close_all() has been called.
        """
        with self._lock:
            return {
                "active_count": len(self._active),
                "idle_count": len(self._idle),
                "total_count": len(self._active) + len(self._idle),
                "max_connections": self._max_connections,
                "total_created": self._total_created,
                "total_released": self._total_released,
                "total_evicted": self._total_evicted,
                "pool_closed": self._closed,
            }

    @property
    def active_count(self) -> int:
        """Number of connections currently checked out."""
        with self._lock:
            return len(self._active)

    @property
    def idle_count(self) -> int:
        """Number of idle connections available."""
        with self._lock:
            return len(self._idle)

    def __repr__(self) -> str:
        stats = self.get_stats()
        return (
            f"<ConnectionPool active={stats['active_count']} "
            f"idle={stats['idle_count']} "
            f"max={stats['max_connections']}>"
        )
