"""
Connection Pool - Phase 15

Client-side connection pooling for database connections.

This is the CANONICAL client pool: it hands out authenticated
``client.driver.Connection`` objects (execute/cursor/commit/rollback),
validates them on checkout and rolls back open transactions on release.
``protocol/connection_pool.py`` is a lower-level raw-socket pool kept for
backward compatibility; new code should use this one.
"""

from dataclasses import dataclass, field, InitVar
from collections import deque
from typing import Any, Deque, Dict, Optional, List
from enum import Enum
from datetime import datetime
import hmac
import secrets
import select
import weakref
import socket
import ssl as _ssl
import threading
import time

from ..client.driver import Connection, DEFAULT_FETCH_SIZE
from ..protocol.messages import TransactionMessage, TransactionResponseMessage
from ..client.exceptions import InterfaceError, OperationalError
from ..client.cursor import Cursor

# Pool-internal capability for validation/reset paths (never handed out).
_POOL_TOKEN = object()


class _AuthError(OperationalError):
    """Authentication rejected while creating a pooled connection."""


class PoolHandleReleasedError(OperationalError):
    """A :class:`PooledHandle` (or a view/cursor obtained through it) was used
    after its lease ended: the handle was released, or the connection was
    closed or checked out again by another borrower (AUD8-P-7)."""


class ConnectionState(Enum):
    """Connection lifecycle states."""
    IDLE = "idle"
    IN_USE = "in_use"
    STALE = "stale"
    CLOSED = "closed"
    # Reported by a released handle (AUD8-P-7 round 7); never a pool state.
    RELEASED = "released"


@dataclass
class PooledConnection:
    """
    A pooled database connection.

    Wraps an authenticated driver ``Connection`` (or, for legacy callers,
    a bare socket) with metadata for pool management.
    """
    connection_id: int
    socket: Optional[socket.socket]
    host: str
    port: int
    created_at: datetime = field(default_factory=datetime.now)
    last_used: datetime = field(default_factory=datetime.now)
    state: ConnectionState = ConnectionState.IDLE
    use_count: int = 0
    created_mono: float = field(default_factory=time.monotonic)

    # Session info
    session_id: Optional[str] = None
    authenticated: bool = False
    username: Optional[str] = None
    current_database: Optional[str] = None
    # AUD8-P-7 round 5: the raw driver lives in ``_drv``; the public
    # ``driver`` property (installed below the class) refuses while leased.
    driver: InitVar[Optional[Connection]] = None
    _drv: Optional[Connection] = field(default=None, init=False, repr=False,
                                       compare=False)
    # Unguessable per-checkout token (secrets.token_bytes); never public.
    _lease_tok: bytes = field(default_factory=lambda: secrets.token_bytes(16),
                              init=False, repr=False, compare=False)

    def __post_init__(self, driver: Optional[Connection]) -> None:
        self._drv = driver

    def _new_lease(self) -> None:
        self._lease_tok = secrets.token_bytes(16)

    # --- DB-API surface (delegates to the authenticated driver) ---
    #
    # AUD8-P-7 round 4: the lease is enforced HERE, in the object that runs
    # SQL, not only in the wrappers. Every operational method takes the
    # caller's ``lease`` (the value of ``lease`` at checkout). While the
    # connection is leased, a missing or stale lease raises
    # PoolHandleReleasedError. Pool-internal paths pass ``_POOL_TOKEN``.

    def _authorize(self, lease: Any) -> Connection:
        if self._drv is None:
            raise OperationalError("Pooled connection has no driver connection")
        if self.state == ConnectionState.CLOSED:
            raise OperationalError("Pooled connection is closed")
        if lease is _POOL_TOKEN:
            return self._drv
        if not _lease_ok(self, lease):
            raise PoolHandleReleasedError("connection returned to pool")
        return self._drv

    # Kept for callers of the old name; same rule as _authorize.
    _require_driver = _authorize

    def cursor(self, lease: Any = None) -> Any:
        """Create a cursor bound to ``lease``; it re-checks the lease on every
        execute and fetch, and its connection/stream references are guards."""
        driver = self._authorize(lease)
        return _PooledCursor(_LeaseGuard(driver, self, lease), self, lease)

    def execute(self, query: str, params: Optional[Any] = None,
                lease: Any = None) -> Any:
        """Execute a query and return a lease-bound cursor."""
        cur = self.cursor(lease)
        cur.execute(query, params)
        return cur

    def commit(self, lease: Any = None) -> None:
        """Commit the current transaction (lease required)."""
        self._authorize(lease).commit()

    def rollback(self, lease: Any = None) -> None:
        """Roll back the current transaction (lease required)."""
        self._authorize(lease).rollback()

    def is_in_transaction(self, lease: Any = None) -> bool:
        """True if the driver has an open transaction (lease required)."""
        return bool(self._authorize(lease)._in_transaction)

    @property
    def in_transaction(self) -> bool:
        """Driver transaction flag. Refused while the connection is leased
        (use the handle, which carries the lease)."""
        if self.state == ConnectionState.IN_USE:
            raise PoolHandleReleasedError("connection is leased; use the handle")
        return bool(self._drv is not None and self._drv._in_transaction)

    def ping(self, lease: Any = None) -> bool:
        """Round-trip liveness check (lease or pool token required)."""
        if self._drv is None:
            if lease is not _POOL_TOKEN and not _lease_ok(self, lease):
                raise PoolHandleReleasedError("connection returned to pool")
            return self.is_valid()
        driver = self._authorize(lease)
        return self.is_valid() and driver.ping()

    # ``_lease_tok`` is replaced on every checkout and release; a handle is
    # only valid for the token it was issued with, so stale handles stay dead
    # after re-acquisition, and the next token cannot be guessed.

    def mark_used(self) -> None:
        """Mark connection as in use."""
        self._new_lease()
        self.state = ConnectionState.IN_USE
        self.last_used = datetime.now()
        self.use_count += 1

    def mark_idle(self) -> None:
        """Return connection to idle state."""
        self.state = ConnectionState.IDLE
        self.last_used = datetime.now()

    def mark_stale(self) -> None:
        """Mark connection as stale (needs refresh)."""
        self.state = ConnectionState.STALE

    def is_valid(self) -> bool:
        """Cheap local liveness check; never blocks and never changes the
        socket's blocking mode or timeout (AUD8-P-2/3).

        An idle connection must have nothing to read: readability means EOF
        (server hung up) or an unsolicited frame (e.g. an idle-close error),
        and either leaves the protocol state unknown, so the connection is
        not reusable. Works for plain and TLS sockets (``MSG_PEEK`` raises on
        ``ssl.SSLSocket``). The authoritative check is the driver ping.
        """
        if self.state == ConnectionState.CLOSED or self.socket is None:
            return False
        if self._drv is not None and getattr(self._drv, "_socket", None) is not self.socket:
            return False  # the driver dropped (or replaced) its socket
        sock = self.socket
        try:
            if sock.fileno() < 0:
                return False
            if isinstance(sock, _ssl.SSLSocket) and sock.pending():
                return False  # decrypted bytes buffered on an idle connection
            readable, _, errored = select.select([sock], [], [sock], 0)
            return not readable and not errored
        except (OSError, ValueError):
            return False

    def close(self) -> None:
        """Close the connection."""
        self.state = ConnectionState.CLOSED
        if self._drv is not None:
            try:
                self._drv.close()
            except Exception:
                pass
        if self.socket is not None:
            try:
                self.socket.close()
            except Exception:
                pass


def _pc_driver_get(self: PooledConnection) -> Optional[Connection]:
    """Raw driver; refused while the connection is leased (AUD8-P-7 round 5).
    Leased callers use the handle; pool internals use ``_authorize(_POOL_TOKEN)``."""
    if self.state == ConnectionState.IN_USE:
        raise PoolHandleReleasedError("connection is leased; driver not exposed")
    return self._drv


def _pc_driver_set(self: PooledConnection, value: Optional[Connection]) -> None:
    if self.state == ConnectionState.IN_USE:
        raise PoolHandleReleasedError("connection is leased; driver not settable")
    self._drv = value


PooledConnection.driver = property(_pc_driver_get, _pc_driver_set)  # type: ignore[assignment]


class PoolServerBusyError(OperationalError):
    """The server refused new connections (``server_busy``) and no pooled
    connection became free within the acquire timeout. Distinct from
    ``TimeoutError`` (pool exhausted locally) so callers can shed load."""

    error_code = "server_busy"


class ConnectionPool:
    """
    Connection pool for database clients.

    Manages a pool of reusable connections with automatic connection
    creation, validation, and cleanup. Waiters are served FIFO through a
    condition variable; a returned connection is fully reset (server-side
    transaction rolled back, driver defaults restored) before reuse.
    """

    _BACKOFF_INITIAL = 0.05
    _BACKOFF_MAX = 1.0

    def __init__(
        self,
        host: str = "127.0.0.1",
        port: int = 5432,
        min_connections: int = 1,
        max_connections: int = 10,
        connection_timeout: float = 30.0,
        idle_timeout: float = 300.0,
        max_lifetime: float = 3600.0,
        validation_interval: float = 30.0,
        username: Optional[str] = None,
        password: Optional[str] = None,
        database: Optional[str] = None,
        ssl: Any = None,
        server_hostname: Optional[str] = None,
        auth_method: str = "auto",
        autocommit: bool = False,
        fetch_size: int = DEFAULT_FETCH_SIZE,
    ):
        """``ssl`` (True or an ssl.SSLContext) and ``server_hostname`` are
        passed through to every driver Connection. ``autocommit`` and
        ``fetch_size`` are the driver defaults restored on every release."""
        self._ssl = ssl
        self._auth_method = auth_method
        self._server_hostname = server_hostname
        self._host = host
        self._port = port
        self._min_connections = min_connections
        self._max_connections = max_connections
        self._connection_timeout = connection_timeout
        self._idle_timeout = idle_timeout
        self._max_lifetime = max_lifetime
        self._validation_interval = validation_interval
        self._default_autocommit = bool(autocommit)
        self._default_fetch_size = int(fetch_size)

        # Auth defaults
        self._username = username
        self._password = password
        self._database = database

        # Pool state (all guarded by self._lock / self._cond)
        self._lock = threading.Lock()
        self._cond = threading.Condition(self._lock)
        self._idle: Deque[PooledConnection] = deque()
        self._waiters: Deque[object] = deque()
        self._all_connections: Dict[int, PooledConnection] = {}
        self._connection_counter = 0
        self._closed = False
        # Connections being created outside the lock (reserved capacity)
        self._pending_creates = 0
        # POOL-DROPPED-HANDLE: finalizers of live handles keyed by
        # connection_id, and (pc, tok) pairs queued by finalizers of handles
        # dropped without release(). deque.append is atomic; the finalizer
        # takes no lock and does no I/O (GC may run on any thread).
        self._handle_fins: Dict[int, Any] = {}
        self._dropped: Deque[Any] = deque()

        # Statistics
        self._total_created = 0
        self._total_closed = 0
        self._total_acquired = 0
        self._total_released = 0
        self._wait_count = 0
        self._wait_time_total = 0.0
        self._timeouts = 0
        self._resets_failed = 0

        # Maintenance thread
        self._maintenance_thread: Optional[threading.Thread] = None
        self._maintenance_interval = validation_interval
        self._stop_event = threading.Event()

    # ------------------------------------------------------------------ open/close

    def open(self) -> None:
        """Open the pool and create initial connections."""
        if self._closed:
            raise RuntimeError("Pool is closed")

        # Create minimum connections. Transient connect failures are
        # tolerated (acquire() retries), but auth/config errors never heal.
        for _ in range(self._min_connections):
            try:
                conn = self._create_connection()
            except (_AuthError, InterfaceError):
                self.close()
                raise
            except Exception:
                continue
            self._put_idle(conn)

        self._maintenance_thread = threading.Thread(
            target=self._maintenance_loop,
            name="pool-maintenance",
            daemon=True
        )
        self._maintenance_thread.start()

    def close(self) -> None:
        """Close the pool and all connections; stops and joins maintenance."""
        with self._cond:
            self._closed = True
            conns = list(self._all_connections.values())
            self._all_connections.clear()
            self._idle.clear()
            fins = list(self._handle_fins.values())
            self._handle_fins.clear()
            self._dropped.clear()
            self._cond.notify_all()
        for fin in fins:
            fin.detach()
        self._stop_event.set()
        for conn in conns:  # network I/O outside the lock
            conn.close()
        t = self._maintenance_thread
        if t is not None and t is not threading.current_thread():
            t.join(timeout=max(5.0, self._connection_timeout))

    # ------------------------------------------------------------------ acquire

    def acquire(self, timeout: Optional[float] = None) -> 'PooledHandle':
        """
        Acquire a connection from the pool.

        Waiters are served in arrival order. ``timeout=0`` never waits.

        Args:
            timeout: Max time to wait for connection (None = use default)

        Returns:
            PooledHandle ready for use

        Raises:
            RuntimeError: If pool is closed
            TimeoutError: If no connection available within timeout
            PoolServerBusyError: If the server kept refusing new connections
                (``server_busy``) until the timeout
        """
        timeout = self._connection_timeout if timeout is None else max(0.0, float(timeout))
        start = time.monotonic()
        deadline = start + timeout
        last_error: Optional[BaseException] = None
        backoff = self._BACKOFF_INITIAL
        next_create_at = 0.0
        waited = False
        me = object()

        self._drain_dropped()
        with self._cond:
            if self._closed:
                raise RuntimeError("Pool is closed")
            self._waiters.append(me)
        try:
            while True:
                with self._cond:
                    action = None
                    while action is None:
                        if self._closed:
                            raise RuntimeError("Pool is closed")
                        now = time.monotonic()
                        if self._waiters and self._waiters[0] is me:
                            if self._idle:
                                conn = self._idle.pop()  # LIFO: cold ones idle out
                                action = "reuse"
                                break
                            if (now >= next_create_at and
                                    len(self._all_connections) + self._pending_creates
                                    < self._max_connections):
                                self._pending_creates += 1
                                action = "create"
                                break
                        remaining = deadline - now
                        if remaining <= 0:
                            self._timeouts += 1
                            if waited:
                                self._wait_count += 1
                                self._wait_time_total += now - start
                            raise self._timeout_error(timeout, last_error)
                        waited = True
                        wait_for = remaining
                        if now < next_create_at:
                            wait_for = min(wait_for, next_create_at - now)
                        self._cond.wait(wait_for)
                    # Leave the head so the next waiter can proceed while we do I/O.
                    self._waiters.popleft()
                    self._cond.notify_all()

                if action == "reuse":
                    ok = False
                    try:
                        age = time.monotonic() - conn.created_mono
                        ok = age <= self._max_lifetime and conn.ping(_POOL_TOKEN)
                    except Exception:
                        ok = False
                    if not ok:
                        self._close_connection(conn)
                else:
                    conn = None
                    try:
                        conn = self._create_connection()
                    except _AuthError as e:
                        raise OperationalError(str(e)) from None  # never heals
                    except InterfaceError:
                        raise  # configuration error (e.g. bad auth_method)
                    except RuntimeError as e:
                        if str(e) == "Pool is closed":
                            raise
                        last_error = e
                    except OperationalError as e:
                        last_error = e
                    except Exception as e:
                        last_error = e
                    finally:
                        with self._cond:
                            self._pending_creates -= 1
                            self._cond.notify_all()
                    if conn is None:
                        next_create_at = time.monotonic() + backoff
                        backoff = min(backoff * 2, self._BACKOFF_MAX)
                    ok = conn is not None

                with self._cond:
                    if ok:
                        if self._closed:
                            closing = conn
                        else:
                            closing = None
                            conn.mark_used()
                            self._total_acquired += 1
                            if waited:
                                self._wait_count += 1
                                self._wait_time_total += time.monotonic() - start
                            handle = PooledHandle(conn)
                            old = self._handle_fins.pop(conn.connection_id, None)
                            if old is not None:
                                old.detach()
                            fin = weakref.finalize(
                                handle, ConnectionPool._reclaim_dropped,
                                weakref.ref(self), conn, conn._lease_tok)
                            fin.atexit = False
                            self._handle_fins[conn.connection_id] = fin
                            return handle
                    else:
                        closing = None
                        self._waiters.appendleft(me)  # keep our place in line
                if closing is not None:
                    self._close_connection(closing)
                    raise RuntimeError("Pool is closed")
                if timeout == 0 and not ok and action == "create":
                    with self._cond:
                        self._timeouts += 1
                    raise self._timeout_error(timeout, last_error)
        finally:
            with self._cond:
                try:
                    self._waiters.remove(me)
                except ValueError:
                    pass
                self._cond.notify_all()

    @staticmethod
    def _reclaim_dropped(pool_ref: Any, pc: 'PooledConnection', tok: bytes) -> None:
        """weakref.finalize callback for a handle dropped without release().

        Must not reference the handle, take ``_cond`` or do I/O: GC can run
        on any thread, including one already holding the pool lock. It only
        queues the pair; acquire/release/maintenance drain the queue.
        """
        pool = pool_ref()
        if pool is not None:
            pool._dropped.append((pc, tok))

    def _drain_dropped(self) -> None:
        """Close connections whose handle was dropped while still leased.

        Only an entry whose lease token is unchanged (the connection was never
        released or re-leased since) is reclaimed, so each dropped handle frees
        at most one slot, once.
        """
        reclaim: List[PooledConnection] = []
        while True:
            try:
                pc, tok = self._dropped.popleft()
            except IndexError:
                break
            with self._cond:
                if (pc.state != ConnectionState.IN_USE
                        or not hmac.compare_digest(pc._lease_tok, tok)):
                    continue  # released or re-leased since: not ours
                fin = self._handle_fins.get(pc.connection_id)
                if fin is not None and not fin.alive:
                    self._handle_fins.pop(pc.connection_id, None)
                pc._new_lease()  # the token can never match again
                pc.state = ConnectionState.STALE
                reclaim.append(pc)
        for pc in reclaim:
            try:
                self._close_connection(pc)  # not reset: session state unknown
            except Exception:
                pass

    @staticmethod
    def _timeout_error(timeout: float, last_error: Optional[BaseException]) -> BaseException:
        if getattr(last_error, "error_code", None) == "server_busy":
            exc = PoolServerBusyError(
                f"server busy: no connection available within {timeout}s ({last_error})")
            exc.__cause__ = last_error
            return exc
        msg = f"No connection available within {timeout}s"
        if last_error is not None:
            msg += f" (last connect error: {last_error})"
        exc2 = TimeoutError(msg)
        exc2.__cause__ = last_error
        return exc2

    # ------------------------------------------------------------------ release

    def release(self, conn: PooledConnection) -> None:
        """
        Return a connection to the pool.

        The server-side session is always reset (ROLLBACK of any open
        transaction, including one opened with SQL ``BEGIN`` under
        autocommit) and the driver defaults are restored. If the reset fails
        or the state is unknown, the connection is closed instead.

        Args:
            conn: Connection (or handle) to return
        """
        if isinstance(conn, _LeasedConnectionView):
            conn = object.__getattribute__(conn, '_handle')
        if isinstance(conn, PooledHandle):
            handle = conn
            conn = _HANDLE_CONN.get(handle)
            if conn is None or not hmac.compare_digest(
                    object.__getattribute__(handle, '_lease'), conn._lease_tok):
                raise ValueError("Connection is not checked out (double release?)")
        try:
            return self._release_inner(conn)
        finally:
            self._drain_dropped()

    def _release_inner(self, conn: PooledConnection) -> None:
        with self._cond:
            fin = self._handle_fins.pop(conn.connection_id, None)
        if fin is not None:
            fin.detach()
        if conn.state == ConnectionState.CLOSED and self._closed:
            conn._new_lease()  # pool.close() already closed it: late release is a no-op
            return
        if conn.state != ConnectionState.IN_USE:
            raise ValueError("Connection is not checked out (double release?)")
        conn._new_lease()  # invalidate the handle that is being returned
        conn.state = ConnectionState.STALE  # not usable until back in idle
        with self._cond:
            self._total_released += 1
            closed = self._closed
        if closed:
            self._close_connection(conn)
            return

        if not conn.is_valid():
            self._close_connection(conn)
            return
        if conn._drv is not None:
            # AUD8-P-7 round 7: rotate FIRST, then reset the new driver. The
            # old driver object is dead before any reset I/O, so a stale
            # reference (driver, cursor, stream, bound method) cannot BEGIN or
            # write in a gap between reset and rotation; anything it managed
            # to send before rotation is rolled back by the reset below, which
            # runs on the new driver that only the pool holds.
            try:
                conn._drv = conn._drv._handoff()
            except Exception:
                self._close_connection(conn)
                return
        if not self._reset_connection(conn):
            self._close_connection(conn)  # reset failed: close, never reuse
            return

        # Idle time is measured from release (mark_idle sets last_used).
        conn.mark_idle()
        self._put_idle(conn)

    def _reset_connection(self, conn: PooledConnection) -> bool:
        """Reset server and driver session state; False if unknown/failed."""
        driver = conn._drv
        if driver is None:
            return True  # legacy raw socket: nothing to reset
        try:
            # Unconditional: the driver flag misses SQL BEGIN under autocommit.
            # The server's rollback is a no-op when no transaction is open.
            resp = driver._send_receive(TransactionMessage(action="rollback"))
            if not isinstance(resp, TransactionResponseMessage) or not resp.success:
                raise OperationalError("session reset failed")
            driver._in_transaction = False
            driver._active_stream = None
            driver._autocommit = self._default_autocommit
            driver.fetch_size = self._default_fetch_size
            # Forget the previous borrower's statements (the wire protocol
            # has no DEALLOCATE; ids are never reused by this driver).
            if hasattr(driver, "_clear_prepared"):
                driver._clear_prepared()
            else:
                driver._prepared.clear()
            return True
        except Exception:
            with self._cond:
                self._resets_failed += 1
            return False

    def _put_idle(self, conn: PooledConnection) -> None:
        """Queue an idle connection, or close it if the pool is closed."""
        with self._cond:
            if not self._closed and conn.connection_id in self._all_connections:
                self._idle.append(conn)
                self._cond.notify_all()
                return
        self._close_connection(conn)

    # ------------------------------------------------------------------ create/close

    def _create_connection(self) -> PooledConnection:
        """Create a new authenticated pooled connection (called without the lock).

        Raises RuntimeError("Pool is closed") (after closing the new
        connection) if the pool was closed meanwhile.
        """
        if self._closed:
            raise RuntimeError("Pool is closed")
        driver = Connection(
            host=self._host,
            port=self._port,
            user=self._username or "default",
            password=self._password or "",
            database=self._database or "default",
            timeout=self._connection_timeout,
            autocommit=self._default_autocommit,
            ssl=self._ssl,
            server_hostname=self._server_hostname,
            fetch_size=self._default_fetch_size,
            auth_method=self._auth_method,
        )
        try:
            driver.connect()
            # No reconnect path uses it: keep the secret off the live driver so
            # nothing reachable from a pooled connection carries it (AUD8-P-7).
            driver._password = None
        except OperationalError as e:
            driver.close()
            if str(e).startswith("Authentication failed"):
                raise _AuthError(str(e)) from e
            if getattr(e, "error_code", None) == "server_busy":
                raise
            raise RuntimeError(f"Failed to connect to {self._host}:{self._port}: {e}")
        except InterfaceError:
            driver.close()
            raise
        except Exception as e:
            driver.close()
            raise RuntimeError(f"Failed to connect to {self._host}:{self._port}: {e}")

        with self._cond:
            if self._closed:
                late = True
            else:
                late = False
                self._connection_counter += 1
                conn_id = self._connection_counter
                conn = PooledConnection(
                    connection_id=conn_id,
                    socket=driver._socket,
                    host=self._host,
                    port=self._port,
                    session_id=driver._session_id,
                    authenticated=True,
                    username=self._username,
                    current_database=self._database,
                    driver=driver,
                )
                self._all_connections[conn_id] = conn
                self._total_created += 1
        if late:
            driver.close()
            raise RuntimeError("Pool is closed")
        return conn

    def _close_connection(self, conn: PooledConnection) -> None:
        """Close and remove a connection."""
        with self._cond:
            self._all_connections.pop(conn.connection_id, None)
            try:
                self._idle.remove(conn)
            except ValueError:
                pass
            self._total_closed += 1
            self._cond.notify_all()  # capacity freed
        conn.close()

    # ------------------------------------------------------------------ maintenance

    def _maintenance_loop(self) -> None:
        """Periodic maintenance; the sleep is interrupted by close()."""
        while not self._stop_event.wait(self._maintenance_interval):
            if self._closed:
                break
            try:
                self._perform_maintenance()
            except Exception:
                pass  # never kill the maintenance thread

    def _perform_maintenance(self) -> None:
        """Evict idle/expired/broken idle connections and top up to min.

        Only the connections being evicted leave the idle queue (selected
        under the lock), so concurrent acquirers never see a drained pool.
        """
        now = datetime.now()
        now_mono = time.monotonic()
        evict: List[PooledConnection] = []
        self._drain_dropped()
        with self._cond:
            if self._closed:
                return
            live = len(self._all_connections)
            for conn in list(self._idle):
                idle_time = (now - conn.last_used).total_seconds()
                age = now_mono - conn.created_mono
                broken = not conn.is_valid()  # non-blocking local check
                expired = idle_time > self._idle_timeout or age > self._max_lifetime
                if broken or (expired and live - len(evict) > self._min_connections):
                    self._idle.remove(conn)
                    evict.append(conn)
        for conn in evict:
            try:
                self._close_connection(conn)
            except Exception:
                pass

        # Ensure minimum connections (reserve capacity, connect outside lock)
        with self._cond:
            if self._closed:
                return
            deficit = max(0, self._min_connections - len(self._all_connections)
                          - self._pending_creates)
            deficit = min(deficit, self._max_connections - len(self._all_connections)
                          - self._pending_creates)
            self._pending_creates += max(0, deficit)
        for _ in range(max(0, deficit)):
            try:
                conn = self._create_connection()
            except Exception:
                conn = None
            finally:
                with self._cond:
                    self._pending_creates -= 1
                    self._cond.notify_all()
            if conn is not None:
                self._put_idle(conn)

    # ------------------------------------------------------------------ stats

    def get_size(self) -> int:
        """Get current pool size."""
        with self._lock:
            return len(self._all_connections)

    def get_available(self) -> int:
        """Get number of available connections."""
        with self._lock:
            return len(self._idle)

    def get_stats(self) -> Dict[str, Any]:
        """Get pool statistics (one consistent snapshot)."""
        with self._lock:
            size = len(self._all_connections)
            avail = len(self._idle)
            st = {
                'total_created': self._total_created,
                'total_closed': self._total_closed,
                'total_acquired': self._total_acquired,
                'total_released': self._total_released,
                'wait_count': self._wait_count,
                'wait_time_total': self._wait_time_total,
                'avg_wait_time': (self._wait_time_total / self._wait_count
                                  if self._wait_count else 0.0),
                'timeouts': self._timeouts,
                'resets_failed': self._resets_failed,
                'waiting': len(self._waiters),
            }
        st.update({
            'host': self._host,
            'port': self._port,
            'min_connections': self._min_connections,
            'max_connections': self._max_connections,
            'current_size': size,
            'available': avail,
            'in_use': size - avail,
            'closed': self._closed,
        })
        return st

    def __enter__(self) -> 'ConnectionPool':
        self.open()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        self.close()


# Plain metadata a handle / view may read without a live lease (no secrets,
# no I/O, nothing that reaches the driver or socket).
_METADATA = frozenset({
    'connection_id', 'host', 'port', 'created_at', 'last_used', 'state',
    'use_count', 'created_mono', 'session_id', 'authenticated', 'username',
    'current_database',
})

# PooledConnection operations that take the caller's lease.
_LEASED_OPS = frozenset({'cursor', 'execute', 'commit', 'rollback', 'ping',
                         'is_in_transaction'})


def _lease_ok(pc: 'PooledConnection', lease: Any) -> bool:
    if not isinstance(lease, bytes) or pc.state != ConnectionState.IN_USE:
        return False
    return hmac.compare_digest(lease, pc._lease_tok)


# AUD8-P-7 round 5: handle -> raw PooledConnection. Module-private; the
# handle has no attribute or method that returns the raw connection.
_HANDLE_CONN: 'weakref.WeakKeyDictionary[PooledHandle, PooledConnection]' = \
    weakref.WeakKeyDictionary()


def _test_only_driver(handle: Any) -> Any:
    """Test-only: the live driver behind a *currently leased* handle."""
    if isinstance(handle, _LeasedConnectionView):
        handle = object.__getattribute__(handle, '_handle')
    pc = _HANDLE_CONN[handle]
    return pc._authorize(object.__getattribute__(handle, '_lease'))


class _LeaseGuard:
    """Lease-bound proxy (AUD8-P-7 round 4).

    Every ordinary attribute read, write and call made through the guard
    first checks that the lease it was created with is still current, so a
    reference kept past release (``h._conn``, ``cursor._connection``,
    ``cursor._stream``) is dead: it raises PoolHandleReleasedError and never
    reaches a callable that runs SQL. Callables are re-checked at call time,
    so a bound method saved during the lease is dead after release too.
    For a guarded :class:`PooledConnection` the lease-taking operations get
    the guard's lease injected.

    Limit (documented): Python cannot hide memory. ``object.__getattribute__``,
    ``gc.get_referents`` or a raw object the borrower copied out *while it
    held the lease* (e.g. ``h._conn.driver``) still reach the underlying
    objects. Those are deliberate escapes, not ordinary attribute paths."""

    __slots__ = ('_target', '_pc', '_lease')

    def __init__(self, target: Any, pc: 'PooledConnection', lease: Any) -> None:
        object.__setattr__(self, '_target', target)
        object.__setattr__(self, '_pc', pc)
        object.__setattr__(self, '_lease', lease)

    def _guard_check(self) -> Any:
        pc = object.__getattribute__(self, '_pc')
        lease = object.__getattribute__(self, '_lease')
        if not _lease_ok(pc, lease):
            raise PoolHandleReleasedError("connection returned to pool")
        return object.__getattribute__(self, '_target')

    def __getattribute__(self, name: str) -> Any:
        target = _LeaseGuard._guard_check(self)
        pc = object.__getattribute__(self, '_pc')
        lease = object.__getattribute__(self, '_lease')
        if target is pc and name in _LEASED_OPS:
            fn = getattr(pc, name)

            def leased_call(*a: Any, **kw: Any) -> Any:
                kw['lease'] = lease
                return fn(*a, **kw)
            return leased_call
        if target is pc and name in ('_lease_tok', '_new_lease', '_authorize',
                                     '_require_driver', '_drv'):
            raise AttributeError(f"{name} is not exposed")
        attr = getattr(target, name)
        if callable(attr) and not isinstance(attr, type):
            def call(*a: Any, **kw: Any) -> Any:
                if not _lease_ok(pc, lease):
                    raise PoolHandleReleasedError("connection returned to pool")
                return attr(*a, **kw)
            return call
        return attr

    def __setattr__(self, name: str, value: Any) -> None:
        setattr(_LeaseGuard._guard_check(self), name, value)

    def __delattr__(self, name: str) -> None:
        delattr(_LeaseGuard._guard_check(self), name)

    def __repr__(self) -> str:
        return "<lease-bound pooled object>"


class _PooledCursor(Cursor):
    """Driver cursor bound to the lease that created it. Its ``_connection``
    and any result stream are :class:`_LeaseGuard` proxies, and every
    execute/fetch re-checks the lease, so a cursor kept past release cannot
    run statements or read rows in the next borrower's session. There is no
    raw driver cursor behind it."""

    def __init__(self, guarded_driver: _LeaseGuard, pc: 'PooledConnection',
                 lease: Any) -> None:
        super().__init__(guarded_driver)  # type: ignore[arg-type]
        self.__dict__['_pool_pc'] = _LeaseGuard(pc, pc, lease)

    def _lease_check(self) -> None:
        # Any attribute read on the guard checks the lease.
        self.__dict__['_pool_pc'].connection_id

    def execute(self, operation: str, parameters: Any = None, *a: Any, **kw: Any) -> Any:
        self._lease_check()
        super().execute(operation, parameters, *a, **kw)
        st = self.__dict__.get('_stream')
        if st is not None and not isinstance(st, _LeaseGuard):
            g = self.__dict__['_pool_pc']
            self._stream = _LeaseGuard(st, object.__getattribute__(g, '_pc'),
                                       object.__getattribute__(g, '_lease'))
        return self

    def executemany(self, *a: Any, **kw: Any) -> Any:
        self._lease_check()
        return super().executemany(*a, **kw)

    def callproc(self, *a: Any, **kw: Any) -> Any:
        self._lease_check()
        return super().callproc(*a, **kw)

    def fetchone(self) -> Any:
        self._lease_check()
        return super().fetchone()

    def fetchmany(self, size: Optional[int] = None) -> Any:
        self._lease_check()
        return super().fetchmany(size)

    def fetchall(self) -> Any:
        self._lease_check()
        return super().fetchall()

    def scroll(self, *a: Any, **kw: Any) -> Any:
        self._lease_check()
        return super().scroll(*a, **kw)

    def __iter__(self) -> Any:
        self._lease_check()
        return self

    def __exit__(self, *exc: Any) -> None:
        self.close()  # close does no I/O; always allowed


class PooledHandle:
    """What :meth:`ConnectionPool.acquire` returns: a per-checkout lease on a
    :class:`PooledConnection`. Every operation passes the lease to the
    connection, which enforces it (AUD8-P-7 round 4); after release (or once
    the connection is checked out again by someone else) it raises
    :class:`PoolHandleReleasedError`. ``_conn`` is a lease-bound guard, not the
    raw connection, and cursors are lease-bound. The driver and socket are not
    exposed by the handle itself."""

    __slots__ = ('_conn', '_lease', '__weakref__')

    def __init__(self, conn: PooledConnection) -> None:
        tok = conn._lease_tok
        object.__setattr__(self, '_lease', tok)
        object.__setattr__(self, '_conn', _LeaseGuard(conn, conn, tok))
        _HANDLE_CONN[self] = conn

    def __setattr__(self, name: str, value: Any) -> None:
        raise AttributeError("PooledHandle is read-only")

    def _guarded(self) -> Any:
        # Lease-bound guard over the connection (raises after release).
        return object.__getattribute__(self, '_conn')

    def cursor(self) -> Any:
        """Create a lease-bound cursor."""
        return self._guarded().cursor()

    def execute(self, query: str, params: Optional[Any] = None) -> Any:
        """Execute a query and return a lease-bound cursor."""
        return self._guarded().execute(query, params)

    def commit(self) -> None:
        """Commit the current transaction."""
        self._guarded().commit()

    def rollback(self) -> None:
        """Roll back the current transaction."""
        self._guarded().rollback()

    @property
    def in_transaction(self) -> bool:
        """True if the driver has an open transaction (lease-checked)."""
        return self._guarded().is_in_transaction()

    def ping(self) -> bool:
        """Liveness check (lease-checked)."""
        return self._guarded().ping()

    def is_valid(self) -> bool:
        """Idle-socket validity check (lease-checked)."""
        return self._guarded().is_valid()

    @property
    def connection(self) -> '_LeasedConnectionView':
        """A lease-checked view of the pooled connection (metadata plus the
        DB-API methods); never the raw :class:`PooledConnection`."""
        return _LeasedConnectionView(self)

    def __getattr__(self, name: str) -> Any:  # read-only metadata passthrough
        if name in _METADATA:
            pc = _HANDLE_CONN[self]
            if name == 'state' and not _lease_ok(
                    pc, object.__getattribute__(self, '_lease')):
                # Never report the next borrower's state (AUD8-P-7 round 7).
                # A closed connection is never leased again, so CLOSED is safe.
                if pc.state == ConnectionState.CLOSED:
                    return ConnectionState.CLOSED
                return ConnectionState.RELEASED
            return getattr(pc, name)
        raise AttributeError(
            f"PooledHandle does not expose {name!r}; use the handle's methods")

    def __repr__(self) -> str:
        return f"PooledHandle(conn={_HANDLE_CONN[self].connection_id})"


class _LeasedConnectionView:
    """``PooledHandle.connection``: metadata reads plus lease-checked methods.
    The driver, socket, lease counter and the handle are not reachable through
    ordinary attribute access."""

    __slots__ = ('_handle',)

    def __init__(self, handle: PooledHandle) -> None:
        object.__setattr__(self, '_handle', handle)

    def __setattr__(self, name: str, value: Any) -> None:
        raise AttributeError("pooled connection view is read-only")

    def __getattribute__(self, name: str) -> Any:
        if name in ('__class__', '__repr__', '__setattr__', '__getattribute__'):
            return object.__getattribute__(self, name)
        h = object.__getattribute__(self, '_handle')
        if name in _METADATA:
            return getattr(h, name)
        if name in ('cursor', 'execute', 'commit', 'rollback', 'ping',
                    'is_valid', 'in_transaction'):
            return getattr(h, name)
        raise AttributeError(
            f"pooled connection view does not expose {name!r}")

    def __repr__(self) -> str:
        return f"<pooled connection view of {object.__getattribute__(self, '_handle')!r}>"


class PooledConnectionContext:
    """Context manager for acquiring/releasing pooled connections."""

    def __init__(self, pool: ConnectionPool, timeout: Optional[float] = None):
        self._pool = pool
        self._timeout = timeout
        self._connection: Optional[PooledConnection] = None

    def __enter__(self) -> PooledConnection:
        self._connection = self._pool.acquire(self._timeout)
        return self._connection

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        if self._connection:
            self._pool.release(self._connection)
