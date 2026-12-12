"""
TCP Database Server - Phase 15

Main server that accepts client connections.
"""

from typing import Any, Optional, Callable, List
import socket
import ssl
import threading
import time

from ..protocol.wire import WireProtocol
from ..protocol.messages import ErrorMessage
from .session import SessionManager
from .handler import ConnectionHandler


class DatabaseServer:
    """
    TCP server for database connections.

    Listens for client connections and spawns handlers for each.
    """

    def __init__(
        self,
        database_engine: Any,
        host: str = "127.0.0.1",
        port: int = 5432,
        max_connections: int = 100,
        auth_handler: Optional[Callable[[str, str], bool]] = None,
        session_timeout: float = 3600.0,
        idle_timeout: float = 300.0,
        ssl_context: Optional[ssl.SSLContext] = None,
        tls_certfile: Optional[str] = None,
        tls_keyfile: Optional[str] = None,
        handshake_timeout: float = 5.0,
        credential_store: Optional[Any] = None,
        allow_plaintext_auth: Optional[bool] = None,
        auth_limiter: Optional[Any] = None,
        auth_lockout: bool = True,
        max_idle_authenticated: Optional[float] = None
    ):
        """Create a server.

        TLS is optional: pass a server-side ``ssl_context`` or
        ``tls_certfile``/``tls_keyfile`` (PEM). When set, every accepted
        socket is TLS-wrapped; clients that do not speak TLS fail the
        handshake and are disconnected.

        ``handshake_timeout`` bounds the TLS handshake of each accepted
        socket. Note: a connection occupies a ``max_connections`` slot from
        accept() on, so idle pre-handshake sockets can hold slots for up to
        ``handshake_timeout`` seconds each (slow-loris); keep it short.

        Auth-failure lockout (NET-6) is on by default: 5 failures per user /
        20 per client IP within 15 min lock that key for 30 s doubling up to
        15 min; a locked attempt gets the ordinary "Invalid credentials"
        reply. Pass ``auth_limiter=AuthFailureLimiter(...)`` to tune it, or
        ``auth_lockout=False`` to disable it.

        NET-5: ``max_idle_authenticated`` closes an authenticated connection
        (error ``idle_timeout``) after that many seconds without a frame,
        rolling back any open transaction; default ``idle_timeout`` (300 s).
        AUD11-F1: ``session_timeout`` is an idle bound too (time since the
        last request started or completed), not a session-age bound; a
        session with a request in flight is never expired by cleanup.
        ``max_connections`` (>= 1) caps connections per server; extra clients
        are refused with ``server_busy`` (``ServerBusyError`` on the session
        path, ``OperationalError`` with ``error_code`` on the client).
        """
        if not isinstance(max_connections, int) or isinstance(max_connections, bool) \
                or max_connections < 1:
            raise ValueError("max_connections must be an int >= 1")
        if max_idle_authenticated is None:
            max_idle_authenticated = idle_timeout
        if not (isinstance(max_idle_authenticated, (int, float))
                and not isinstance(max_idle_authenticated, bool)
                and max_idle_authenticated > 0):
            raise ValueError("max_idle_authenticated must be a number > 0")
        self._max_idle_authenticated = float(max_idle_authenticated)
        if auth_limiter is None and auth_lockout:
            from .auth_limiter import AuthFailureLimiter
            auth_limiter = AuthFailureLimiter()
        self._auth_limiter = auth_limiter if auth_lockout else None
        self._handshake_timeout = handshake_timeout
        if ssl_context is None and tls_certfile:
            ssl_context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            ssl_context.minimum_version = ssl.TLSVersion.TLSv1_2
            ssl_context.load_cert_chain(tls_certfile, tls_keyfile)
        self._ssl_context = ssl_context
        self._db = database_engine
        self._host = host
        self._port = port
        self._max_connections = max_connections
        self._auth_handler = auth_handler
        # SCRAM-SHA-256 verifier source (ICredentialStore). Plaintext AUTH
        # defaults to allowed only when no store is configured.
        self._credential_store = credential_store
        self._allow_plaintext_auth = (credential_store is None
                                      if allow_plaintext_auth is None
                                      else allow_plaintext_auth)
        import secrets as _secrets
        self._server_secret = _secrets.token_bytes(32)

        # Components
        self._wire_protocol = WireProtocol()
        self._session_manager = SessionManager(
            max_sessions=max_connections,
            session_timeout_seconds=session_timeout,
            idle_timeout_seconds=idle_timeout
        )

        # Server state
        self._socket: Optional[socket.socket] = None
        self._running = False
        self._accept_thread: Optional[threading.Thread] = None
        self._handlers: List[ConnectionHandler] = []
        self._handler_threads: List[threading.Thread] = []
        self._lock = threading.Lock()

        # Maintenance
        self._cleanup_thread: Optional[threading.Thread] = None
        self._cleanup_interval = 60.0  # seconds
        # Set by stop() so the cleanup loop wakes immediately.
        self._stop_event = threading.Event()

        # Statistics
        self._total_connections = 0
        self._start_time: Optional[float] = None

    @property
    def host(self) -> str:
        return self._host

    @property
    def port(self) -> int:
        return self._port

    @property
    def tls_enabled(self) -> bool:
        """Whether accepted connections are TLS-wrapped."""
        return self._ssl_context is not None

    @property
    def is_running(self) -> bool:
        return self._running

    def start(self) -> None:
        """Start the server."""
        if self._running:
            raise RuntimeError("Server is already running")

        # Create server socket
        self._socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._socket.settimeout(1.0)  # For clean shutdown

        try:
            self._socket.bind((self._host, self._port))
            self._socket.listen(self._max_connections)
            # Report the real port when bound to 0 (OS-assigned).
            self._port = self._socket.getsockname()[1]
        except OSError as e:
            self._socket.close()
            raise RuntimeError(f"Failed to bind to {self._host}:{self._port}: {e}")

        self._running = True
        self._stop_event = threading.Event()
        self._start_time = time.time()

        # Start accept thread
        self._accept_thread = threading.Thread(
            target=self._accept_loop,
            name="db-server-accept",
            daemon=True
        )
        self._accept_thread.start()

        # Start cleanup thread
        self._cleanup_thread = threading.Thread(
            target=self._cleanup_loop,
            name="db-server-cleanup",
            daemon=True
        )
        self._cleanup_thread.start()

    def stop(self, timeout: float = 5.0) -> None:
        """Stop the server gracefully."""
        if not self._running:
            return

        self._running = False
        self._stop_event.set()

        # Stop accepting new connections
        if self._socket:
            try:
                self._socket.close()
            except Exception:
                pass
            self._socket = None

        # Stop all handlers
        with self._lock:
            for handler in self._handlers:
                handler.stop()

        # Wait for accept thread
        if self._accept_thread:
            self._accept_thread.join(timeout=timeout)

        # Wait for handler threads
        deadline = time.time() + timeout
        for thread in self._handler_threads:
            remaining = max(0.1, deadline - time.time())
            thread.join(timeout=remaining)

        if self._cleanup_thread:
            self._cleanup_thread.join(timeout=timeout)
            self._cleanup_thread = None

        # Cleanup
        with self._lock:
            self._handlers.clear()
            self._handler_threads.clear()

    def _reject_busy(self, client_socket: socket.socket) -> None:
        """Tell an over-limit client why it is refused, then hang up.

        Sent in plaintext framing before any TLS handshake would complete;
        on a TLS listener the client sees a handshake failure instead.
        """
        try:
            client_socket.settimeout(1.0)
            if self._ssl_context is None:
                err = ErrorMessage(error_code="server_busy",
                                   error_message="server busy: max connections")
                client_socket.sendall(self._wire_protocol.encode_message(err))
                client_socket.shutdown(socket.SHUT_WR)
                # Drain briefly so close() does not RST away the error frame.
                try:
                    while client_socket.recv(4096):
                        pass
                except OSError:
                    pass
        except OSError:
            pass
        finally:
            try:
                client_socket.close()
            except OSError:
                pass

    def _accept_loop(self) -> None:
        """Accept incoming connections."""
        while self._running:
            try:
                client_socket, client_address = self._socket.accept()

                # Check connection limit
                with self._lock:
                    busy = len(self._handlers) >= self._max_connections
                if busy:
                    threading.Thread(target=self._reject_busy,
                                     args=(client_socket,), daemon=True,
                                     name="db-server-reject").start()
                    continue

                if self._ssl_context is not None:
                    # Handshake runs in the handler thread (see _run_handler)
                    # so a slow/plaintext client cannot stall accept().
                    try:
                        client_socket = self._ssl_context.wrap_socket(
                            client_socket, server_side=True,
                            do_handshake_on_connect=False)
                    except (OSError, ssl.SSLError):
                        client_socket.close()
                        continue

                # Create handler
                handler = ConnectionHandler(
                    client_socket=client_socket,
                    client_address=client_address,
                    session_manager=self._session_manager,
                    database_engine=self._db,
                    # Each connection gets its own decoder buffer.
                    wire_protocol=WireProtocol(
                        compression_enabled=self._wire_protocol.compression_enabled),
                    auth_handler=self._auth_handler,
                    auth_timeout=self._handshake_timeout,
                    credential_store=self._credential_store,
                    allow_plaintext_auth=self._allow_plaintext_auth,
                    server_secret=self._server_secret,
                    auth_limiter=self._auth_limiter,
                    max_idle_authenticated=self._max_idle_authenticated,
                )

                # Start handler thread
                thread = threading.Thread(
                    target=self._run_handler,
                    args=(handler,),
                    name=f"db-handler-{client_address}",
                    daemon=True
                )

                with self._lock:
                    self._handlers.append(handler)
                    self._handler_threads.append(thread)
                    self._total_connections += 1

                thread.start()

            except socket.timeout:
                continue
            except OSError:
                if self._running:
                    # Unexpected error
                    pass
                break

    def _run_handler(self, handler: ConnectionHandler) -> None:
        """Run a connection handler and clean up when done."""
        try:
            sock = handler._socket
            if isinstance(sock, ssl.SSLSocket):
                try:
                    sock.settimeout(self._handshake_timeout)
                    sock.do_handshake()
                except (OSError, ssl.SSLError):
                    # Plaintext or bad client: drop it cleanly.
                    try:
                        sock.close()
                    except OSError:
                        pass
                    return
            handler.start()
        finally:
            with self._lock:
                if handler in self._handlers:
                    self._handlers.remove(handler)

    def _cleanup_loop(self) -> None:
        """Periodically clean up expired sessions."""
        stop_event = self._stop_event
        while not stop_event.wait(self._cleanup_interval):
            if not self._running:
                break

            # Clean up expired sessions
            cleaned = self._session_manager.cleanup_expired()

            # Remove dead threads
            with self._lock:
                self._handler_threads = [
                    t for t in self._handler_threads
                    if t.is_alive()
                ]

    def get_connection_count(self) -> int:
        """Get current connection count."""
        with self._lock:
            return len(self._handlers)

    def get_stats(self) -> dict:
        """Get server statistics."""
        session_stats = self._session_manager.get_stats()

        uptime = 0.0
        if self._start_time:
            uptime = time.time() - self._start_time

        return {
            'host': self._host,
            'port': self._port,
            'running': self._running,
            'uptime_seconds': uptime,
            'max_connections': self._max_connections,
            'max_idle_authenticated': self._max_idle_authenticated,
            'current_connections': self.get_connection_count(),
            'total_connections': self._total_connections,
            'sessions': session_stats
        }

    def get_sessions(self) -> list:
        """Get all active sessions."""
        return self._session_manager.get_all_sessions()

    def kill_session(self, session_id: str) -> bool:
        """Kill a specific session."""
        return self._session_manager.kill_session(session_id)

    def kill_user_sessions(self, username: str) -> int:
        """Kill all sessions for a user."""
        return self._session_manager.kill_user_sessions(username)


class DatabaseServerContext:
    """Context manager for database server."""

    def __init__(self, server: DatabaseServer):
        self._server = server

    def __enter__(self) -> DatabaseServer:
        self._server.start()
        return self._server

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        self._server.stop()
