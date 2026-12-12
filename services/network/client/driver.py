"""
DB-API 2.0 Driver - Phase 15

Database driver with connection management.
"""

from typing import Any, Dict, Optional, List
import ipaddress
import socket
import ssl as _ssl
import threading
import warnings

from ..protocol.messages import (
    Message, MessageType,
    AuthMessage, AuthResponseMessage,
    QueryMessage, QueryResponseMessage,
    TransactionMessage, TransactionResponseMessage,
    PrepareMessage, PrepareResponseMessage,
    ExecuteMessage, ExecuteResponseMessage,
    PingMessage, PongMessage,
    CloseMessage, ErrorMessage,
    ScramClientFirstMessage, ScramServerFirstMessage,
    ScramClientFinalMessage, ScramServerFinalMessage,
)
from ..protocol import scram as _scram
from ..protocol.wire import WireProtocol
from .cursor import Cursor
from .exceptions import (
    DatabaseError,
    InterfaceError,
    OperationalError,
    ProgrammingError,
    AuthenticationError,
    error_from_response
)


# DB-API 2.0 module globals
apilevel = "2.0"
threadsafety = 1  # Module-level thread safety
paramstyle = "named"  # :name style parameters

DEFAULT_FETCH_SIZE = 1000


class InsecurePasswordWarning(UserWarning):
    """Password sent in cleartext over a non-TLS, non-loopback connection."""


class InsecureChannelWarning(UserWarning):
    """Connected to a non-loopback host without TLS (NETC-9)."""


def leading_keywords(query: str, n: int = 2) -> List[str]:
    """First ``n`` upper-cased words of ``query``, skipping whitespace,
    ``--`` / ``/* */`` comments and parentheses (NETC-10). Stops at the
    first non-word token, so string literals are never read as keywords."""
    words: List[str] = []
    i, L = 0, len(query)
    while i < L and len(words) < n:
        c = query[i]
        if c.isspace() or c == "(":
            i += 1
        elif query.startswith("--", i):
            j = query.find("\n", i)
            i = L if j < 0 else j + 1
        elif query.startswith("/*", i):
            j = query.find("*/", i + 2)
            i = L if j < 0 else j + 2
        elif c.isalpha() or c == "_":
            j = i
            while j < L and (query[j].isalnum() or query[j] == "_"):
                j += 1
            words.append(query[i:j].upper())
            i = j
        else:
            break
    return words


def txn_effect(query: str) -> Optional[bool]:
    """True for a SQL BEGIN / START TRANSACTION, False for COMMIT / END /
    ROLLBACK (not ``ROLLBACK TO``), else None."""
    kw = leading_keywords(query)
    if not kw:
        return None
    if kw[0] == "BEGIN" or (kw[0] == "START" and kw[1:2] == ["TRANSACTION"]):
        return True
    if kw[0] in ("COMMIT", "END"):
        return False
    if kw[0] in ("ROLLBACK", "ABORT") and kw[1:2] != ["TO"]:
        return False
    return None


class ResultStream:
    """Lazy reader for a chunked (``has_more``) query result.

    Normally holds no rows itself; each ``next_batch()`` reads one frame.

    The wire protocol has one in-flight response per connection, so when
    another request (a second cursor's query, ``commit()``, ``ping()`` ...)
    is sent while this stream still has unread frames, the connection
    reads the remaining frames and *buffers* them here instead of
    discarding them. The owning cursor then returns them from memory, so
    no rows are ever lost; the cost is client memory proportional to the
    unread remainder. A ``ResourceWarning`` is emitted when more than
    ``BUFFER_WARN_ROWS`` rows get buffered this way.
    """

    BUFFER_WARN_ROWS = 100_000

    def __init__(self, connection: 'Connection', first: Any):
        self._conn = connection
        self.first_rows: List[Any] = first.rows or []
        self.columns: List[str] = first.columns or []
        self.row_count: int = first.row_count
        self._frames_done = not first.has_more
        self._pending: List[List[Any]] = []
        self._pending_error: Optional[Exception] = None
        # NETC-5: set by abandon(); unread frames are then discarded one at
        # a time instead of buffered.
        self._abandoned = False

    @property
    def done(self) -> bool:
        """True once every frame was read and every buffered batch consumed."""
        return (self._frames_done and not self._pending
                and self._pending_error is None)

    def next_batch(self) -> List[Any]:
        """Return the next batch of rows ([] when exhausted)."""
        if self._pending:
            return self._pending.pop(0)
        if self._pending_error is not None:
            err, self._pending_error = self._pending_error, None
            raise err
        if self._frames_done:
            return []
        with self._conn._lock:
            if self._pending or self._pending_error is not None:
                return self.next_batch()  # drained while we waited
            if self._frames_done:
                return []
            return self._read_locked()

    def _read_locked(self) -> List[Any]:
        msg = self._conn._recv_locked()
        if not isinstance(msg, QueryResponseMessage) or not msg.success:
            self._frames_done = True
            if self._conn._active_stream is self:
                self._conn._active_stream = None
            if isinstance(msg, QueryResponseMessage):
                raise error_from_response(msg, "Query failed")
            raise InterfaceError(f"Unexpected response in stream: {type(msg)}")
        if not msg.has_more:
            self._frames_done = True
            if self._conn._active_stream is self:
                self._conn._active_stream = None
        return msg.rows or []

    def abandon(self) -> None:
        """Give up on the rest of this result (NETC-5: ``Cursor.close()``).

        Drops buffered batches now. Frames still in flight are read and
        discarded one frame at a time by the next request on the connection
        (the protocol has no cancel), so memory stays bounded by one frame.
        """
        self._abandoned = True
        self._pending = []
        self._pending_error = None

    def _discard_locked(self) -> None:
        """Read and drop every remaining frame (caller holds the lock)."""
        while not self._frames_done:
            try:
                self._read_locked()
            except Exception:
                if not self._frames_done or self._conn._broken:
                    raise  # transport failure (poisoned): connection is unusable
                break  # typed error ending the abandoned stream: nobody wants it
        if self._conn._active_stream is self:
            self._conn._active_stream = None

    def drain_locked(self) -> None:
        """Read all remaining frames into memory (caller holds the lock).

        Rows are kept for the owning cursor; a server error mid-stream is
        kept too and raised to the cursor when it reaches that point. An
        abandoned stream is discarded instead (never buffered).
        """
        if self._abandoned:
            self._discard_locked()
            return
        buffered = sum(len(b) for b in self._pending)
        while not self._frames_done:
            try:
                batch = self._read_locked()
            except Exception as e:
                if not self._frames_done or self._conn._broken:
                    raise  # transport failure (poisoned): connection is unusable
                self._pending_error = e  # typed error ending this stream
                break
            if batch:
                self._pending.append(batch)
                before = buffered
                buffered += len(batch)
                if before <= self.BUFFER_WARN_ROWS < buffered:
                    warnings.warn(
                        f"Buffered over {self.BUFFER_WARN_ROWS} unread rows of an "
                        "open result stream to send a new request on the same "
                        "connection; finish or close cursors to avoid this",
                        ResourceWarning, stacklevel=4)


class QueryRows(list):
    """Row list of a non-streamed SELECT, carrying the server's ``columns``.

    A plain ``list`` subclass, so existing callers see no change; the cursor
    uses ``columns`` for ``description`` (NETC-6), also when there are no rows.
    """

    def __init__(self, rows: Any, columns: Optional[List[str]] = None):
        super().__init__(rows or [])
        self.columns: List[str] = list(columns or [])


def connect(
    host: str = "127.0.0.1",
    port: int = 5432,
    user: str = "default",
    password: str = "",
    database: str = "default",
    timeout: float = 30.0,
    **kwargs
) -> 'Connection':
    """
    Create a database connection.

    Args:
        host: Server hostname or IP
        port: Server port
        user: Username
        password: Password
        database: Database name
        timeout: Connection timeout in seconds
        ssl: ``True`` (default verifying context) or an ``ssl.SSLContext``
            to connect over TLS (``ssl_context=`` is accepted too)
        server_hostname: TLS SNI / hostname to verify (default: host)
        fetch_size: Rows per streamed result batch (default 1000; 0 = one frame)
        auth_method: 'auto' (SCRAM-SHA-256, falling back to legacy plaintext
            for servers without SCRAM), 'scram' or 'plaintext'

    Returns:
        Connection object

    Raises:
        OperationalError: If connection fails
    """
    conn = Connection(
        host=host,
        port=port,
        user=user,
        password=password,
        database=database,
        timeout=timeout,
        autocommit=bool(kwargs.get("autocommit", False)),
        ssl=kwargs.get("ssl", kwargs.get("ssl_context")),
        server_hostname=kwargs.get("server_hostname"),
        fetch_size=int(kwargs.get("fetch_size", DEFAULT_FETCH_SIZE)),
        auth_method=kwargs.get("auth_method", "auto"),
    )
    conn.connect()
    return conn


class Connection:
    """
    DB-API 2.0 compliant database connection.

    Manages the socket connection and provides cursor factory.
    """

    def __init__(
        self,
        host: str = "127.0.0.1",
        port: int = 5432,
        user: str = "default",
        password: str = "",
        database: str = "default",
        timeout: float = 30.0,
        autocommit: bool = False,
        ssl: Any = None,
        server_hostname: Optional[str] = None,
        fetch_size: int = DEFAULT_FETCH_SIZE,
        auth_method: str = "auto"
    ):
        if auth_method not in ("auto", "scram", "plaintext"):
            raise InterfaceError(f"Unknown auth_method: {auth_method!r}")
        self._auth_method = auth_method
        self._host = host
        self._port = port
        self._user = user
        self._password = password
        self._database = database
        self._timeout = timeout
        self._autocommit = autocommit
        if ssl is True:
            ssl = _ssl.create_default_context()
        self._ssl_context: Optional[_ssl.SSLContext] = ssl or None
        self._server_hostname = server_hostname or host
        self.fetch_size = fetch_size
        self._active_stream: Optional[ResultStream] = None

        self._socket: Optional[socket.socket] = None
        self._wire = WireProtocol()
        self._session_id: Optional[str] = None
        self._server_version: Optional[str] = None
        self._capabilities: List[str] = []

        self._closed = False
        self._broken = False
        self._broken_reason: Optional[str] = None
        self._in_transaction = False
        # Re-entrant so the implicit BEGIN check-then-set can hold it across
        # ``_send_receive`` (NETC-8). Connections are still not meant to be
        # shared across threads (``threadsafety = 1``).
        self._lock = threading.RLock()

        # Prepared statements; ``_prepared_by_query`` reuses a handle for
        # the same SQL text (NETC-3: the server caps handles at 1000).
        self._prepared_counter = 0
        self._prepared: Dict[str, str] = {}
        self._prepared_by_query: Dict[str, str] = {}

    @property
    def autocommit(self) -> bool:
        """Get autocommit mode."""
        return self._autocommit

    @autocommit.setter
    def autocommit(self, value: bool) -> None:
        """Set autocommit mode."""
        if self._in_transaction and value:
            # Commit current transaction when enabling autocommit
            self.commit()
        self._autocommit = value

    def connect(self) -> None:
        """Establish connection to server."""
        if self._socket:
            return
        self._open_socket()
        # Authenticate
        self._authenticate()

    def _open_socket(self) -> None:
        """Open (and TLS-wrap) the TCP socket."""
        self._wire = WireProtocol()
        self._clear_prepared()  # a new socket is a new server session
        try:
            # create_connection resolves IPv4 and IPv6 (NETC-9).
            self._socket = socket.create_connection(
                (self._host, self._port), timeout=self._timeout)
            self._socket.settimeout(self._timeout)
            if self._ssl_context is None and not self.is_secure:
                warnings.warn(
                    f"Connection to {self._host}:{self._port} is not "
                    "encrypted; use ssl=True for non-loopback hosts",
                    InsecureChannelWarning, stacklevel=4)
            if self._ssl_context is not None:
                self._socket = self._ssl_context.wrap_socket(
                    self._socket, server_hostname=self._server_hostname)
        except (socket.error, _ssl.SSLError) as e:
            if self._socket:
                try:
                    self._socket.close()
                except OSError:
                    pass
            self._socket = None
            raise OperationalError(f"Failed to connect to {self._host}:{self._port}: {e}")

    @property
    def is_secure(self) -> bool:
        """True if the channel is TLS or the peer is a loopback address."""
        if isinstance(self._socket, _ssl.SSLSocket):
            return True
        try:
            peer = self._socket.getpeername()[0]
            return ipaddress.ip_address(peer).is_loopback
        except (OSError, ValueError, AttributeError):
            return False

    def _clear_prepared(self) -> None:
        """Forget every prepared handle and the query-text cache (NETC-3)."""
        self._prepared = {}
        self._prepared_by_query = {}

    def _drop_socket(self) -> None:
        if self._socket is not None:
            try:
                self._socket.close()
            except OSError:
                pass
        self._socket = None

    #: ``error_code`` of the error raised after a transport failure (NETC-4).
    CONNECTION_LOST = "connection_lost"

    def _poison(self, cause: str, outcome_unknown: bool = False) -> OperationalError:
        """Mark the connection broken after a transport failure (NETC-1/4).

        A timeout or a partial/failed send or receive leaves requests and
        responses out of step (a late reply would be read as the answer to
        the next request), so the socket is closed and every later call
        raises. There is no automatic reconnect or retry. Returns the error
        to raise (``error_code`` ``connection_lost``).
        """
        unknown = outcome_unknown or self._in_transaction
        self._drop_socket()
        self._closed = True
        self._broken = True
        self._in_transaction = False
        self._clear_prepared()
        stream, self._active_stream = self._active_stream, None
        if stream is not None:
            stream._frames_done = True
        msg = "connection lost"
        if unknown:
            msg += "; transaction outcome unknown"
        msg += f" ({cause})"
        if self._broken_reason is None:
            self._broken_reason = msg
        exc = OperationalError(msg)
        exc.error_code = self.CONNECTION_LOST
        return exc

    def _check_open(self) -> None:
        """Raise OperationalError (broken) or InterfaceError (closed)."""
        if self._broken:
            exc = OperationalError(self._broken_reason or "connection lost")
            exc.error_code = self.CONNECTION_LOST
            raise exc
        if self._closed:
            raise InterfaceError("Connection is closed")

    def is_valid(self) -> bool:
        """Local check without I/O: False once closed or broken."""
        return not self._closed and not self._broken and self._socket is not None

    def _authenticate(self) -> None:
        """Authenticate with SCRAM-SHA-256, or legacy plaintext per auth_method."""
        if self._auth_method in ("auto", "scram"):
            try:
                supported = self._authenticate_scram()
            except Exception:
                self._drop_socket()
                raise
            if supported:
                return
            if self._auth_method == "scram":
                self._drop_socket()
                raise AuthenticationError(
                    "Authentication failed: server does not support SCRAM-SHA-256")
            if self._socket is None:  # old server closed on the unknown frame
                self._open_socket()
            # Fail closed: an attacker can fake "no SCRAM" to force a downgrade.
            if self._password and not self.is_secure:
                self._drop_socket()
                raise AuthenticationError(
                    f"Authentication failed: {self._host}:{self._port} did not "
                    "complete SCRAM-SHA-256 and the channel is neither TLS nor "
                    "loopback; refusing to send the password in cleartext. "
                    "Connect with ssl=..., or pass auth_method='plaintext' "
                    "explicitly to accept the risk")
        self._authenticate_plaintext()

    def _authenticate_scram(self) -> bool:
        """Run the SCRAM-SHA-256 handshake.

        Returns:
            False if the server does not speak SCRAM (caller may fall back).

        Raises:
            AuthenticationError: Bad credentials, protocol error, or a server
                signature mismatch (socket is closed).
        """
        import secrets
        cnonce = secrets.token_urlsafe(18)
        try:
            first = self._send_receive(ScramClientFirstMessage(
                user=self._user, database=self._database, cnonce=cnonce))
        except OperationalError as e:
            if getattr(e, "error_code", None) == "server_busy":
                raise
            # Pre-SCRAM servers reject the unknown frame type and hang up.
            self._drop_socket()
            return False
        if isinstance(first, ErrorMessage):
            if first.error_code in ("unknown_message", "protocol_error"):
                if first.error_code == "protocol_error":
                    self._drop_socket()
                return False
            exc = error_from_response(first, "SCRAM failed")
            raise AuthenticationError(f"Authentication failed: {exc}")
        if isinstance(first, ScramServerFinalMessage) and not first.success:
            raise self._scram_error(first)
        if not isinstance(first, ScramServerFirstMessage):
            raise AuthenticationError(
                f"Authentication failed: unexpected SCRAM reply {type(first).__name__}")
        nonce = first.nonce
        try:
            salt = _scram.b64d(first.salt_b64)
            iterations = int(first.iterations)
        except (ValueError, TypeError, AttributeError):
            raise AuthenticationError("Authentication failed: malformed server-first")
        if (not isinstance(nonce, str) or not nonce.startswith(cnonce)
                or len(nonce) <= len(cnonce) or iterations < _scram.MIN_ITERATIONS):
            raise AuthenticationError("Authentication failed: invalid server-first")
        auth_msg = _scram.auth_message(self._user, cnonce, nonce, salt, iterations)
        proof = _scram.client_proof(self._password, salt, iterations, auth_msg)
        final = self._send_receive(ScramClientFinalMessage(
            nonce=nonce, proof_b64=_scram.b64e(proof)))
        if not isinstance(final, ScramServerFinalMessage):
            raise AuthenticationError(
                f"Authentication failed: unexpected SCRAM reply {type(final).__name__}")
        if not final.success:
            raise self._scram_error(final)
        expected = _scram.client_server_signature(self._password, salt, iterations, auth_msg)
        try:
            got = _scram.b64d(final.server_sig_b64)
        except (ValueError, TypeError, AttributeError):
            got = b""
        if not _scram.signatures_equal(expected, got):
            self._drop_socket()
            raise AuthenticationError(
                "Authentication failed: server signature mismatch (server not trusted)")
        self._session_id = final.session_id
        self._server_version = final.server_version
        self._capabilities = ["prepared_statements", "transactions", "cursors"]
        return True

    @staticmethod
    def _scram_error(msg: Message) -> AuthenticationError:
        exc = AuthenticationError(
            f"Authentication failed: {getattr(msg, 'error_message', '') or 'SCRAM failed'}")
        exc.error_code = getattr(msg, "error_code", "") or None
        return exc

    def _authenticate_plaintext(self) -> None:
        """Send legacy plaintext authentication message.

        The protocol has no challenge/salt, so the password travels as-is in
        the (historically misnamed) ``password_hash`` field. That is only
        safe over TLS or loopback; otherwise an InsecurePasswordWarning is
        issued.
        """
        if self._password and not self.is_secure:
            warnings.warn(
                f"Sending password in cleartext to {self._host}:{self._port}; "
                "use ssl=... to protect credentials",
                InsecurePasswordWarning, stacklevel=3)
        auth_msg = AuthMessage(
            username=self._user,
            password_hash=self._password,
            database=self._database
        )

        response = self._send_receive(auth_msg)

        if not isinstance(response, AuthResponseMessage):
            raise InterfaceError(f"Unexpected response type: {type(response)}")

        if not response.success:
            code = getattr(response, "error_code", "") or ""
            exc_cls = AuthenticationError if code else OperationalError
            exc = exc_cls(f"Authentication failed: {response.error_message}")
            exc.error_code = code or None
            raise exc

        self._session_id = response.session_id
        self._server_version = response.server_version
        self._capabilities = response.capabilities or []

    def _handoff(self) -> 'Connection':
        """Move the live session into a fresh Connection and kill this one.

        Used by the pool on release (AUD8-P-7 round 6): every reference to
        this object (cursors, streams, bound methods, copied-out drivers)
        then fails with "Connection is closed", while the returned object,
        held only by the caller, keeps the socket, wire codec, settings,
        TLS context and authenticated state. No I/O except draining an
        unfinished stream.
        """
        with self._lock:
            if self._closed or self._socket is None:
                raise InterfaceError("Connection is closed")
            if self._active_stream is not None:
                self._active_stream.drain_locked()
            new = Connection.__new__(Connection)
            new.__dict__.update(self.__dict__)
            new._lock = threading.RLock()
            new._active_stream = None
            # Same server session, so the handles stay valid (NETC-3).
            new._prepared = dict(self._prepared)
            new._prepared_by_query = dict(self._prepared_by_query)
            self._clear_prepared()
            new._capabilities = list(self._capabilities)
            self._closed = True
            self._socket = None
            self._active_stream = None
            self._password = ""
            self._prepared = {}
        return new

    def _send_receive(self, message: Message) -> Message:
        """Send a message and receive response."""
        with self._lock:
            self._check_open()
            if not self._socket:
                raise InterfaceError("Connection is closed")
            # Any request that may have written (DML, commit, execute ...)
            # has an unknown outcome if its reply is lost; pings, prepares
            # and the handshake (no session yet) do not.
            commit_like = (self._session_id is not None
                           and not isinstance(message, (PingMessage, PrepareMessage)))

            # An unfinished streamed result still has frames in flight.
            if self._active_stream is not None:
                self._active_stream.drain_locked()

            try:
                data = self._wire.encode_message(message)
                self._socket.sendall(data)
            except socket.timeout:
                raise self._poison("send timed out", commit_like)
            except socket.error as e:
                if self._session_id is not None:
                    # Partial send: poison at once, never read a reply.
                    raise self._poison(f"socket error: {e}", commit_like)
                # Handshake only: the server may have rejected us (max
                # connections) with an error frame before hanging up.
                try:
                    self._recv_locked()
                except OperationalError as busy:
                    if getattr(busy, "error_code", None) == "server_busy":
                        raise
                except Exception:
                    pass
                raise self._poison(f"socket error: {e}", commit_like)
            try:
                return self._recv_locked()
            except OperationalError as e:
                if (commit_like and self._broken
                        and "outcome unknown" not in str(e)):
                    exc = OperationalError(
                        "connection lost; transaction outcome unknown")
                    exc.error_code = self.CONNECTION_LOST
                    self._broken_reason = str(exc)
                    raise exc from e
                raise

    def _recv_locked(self) -> Message:
        """Receive one message (caller holds ``self._lock``).

        Raises OperationalError (error_code ``server_busy``) when the server
        refused the connection because it is at its connection limit.
        """
        msg = self._recv_raw_locked()
        if isinstance(msg, ErrorMessage) and msg.error_code == "server_busy":
            self._drop_socket()
            exc = OperationalError(msg.error_message or "server busy: max connections")
            exc.error_code = "server_busy"
            raise exc
        return msg

    def _recv_raw_locked(self) -> Message:
        """Receive one frame without interpreting it."""
        self._check_open()
        if not self._socket:
            raise InterfaceError("Connection is closed")
        try:
            response, _ = self._wire.decode_message(b"")  # drain already-buffered reply
            if response:
                return response
            while True:
                chunk = self._socket.recv(65536)
                if not chunk:
                    raise self._poison("connection closed by server")

                response, _ = self._wire.decode_message(chunk)
                if response:
                    return response

        except socket.timeout:
            raise self._poison("timed out")
        except (OperationalError, InterfaceError):
            raise
        except socket.error as e:
            raise self._poison(f"socket error: {e}")
        except Exception as e:  # undecodable frame: stream state unknown
            raise self._poison(f"protocol error: {type(e).__name__}")

    def _execute_query(
        self,
        query: str,
        params: Optional[Dict[str, Any]] = None,
        timeout_s: Optional[float] = None
    ) -> Any:
        """Execute a query and return result (``timeout_s``: server deadline)."""
        if self._closed or self._broken:
            self._check_open()

        msg = QueryMessage(query=query, parameters=params or {},
                           fetch_size=max(0, int(self.fetch_size or 0)),
                           timeout_s=timeout_s)
        # Implicit BEGIN + query under one lock hold, so two threads cannot
        # both see "no txn" and double-BEGIN (NETC-8).
        effect = txn_effect(query)
        with self._lock:
            if (effect is None and not self._autocommit
                    and not self._in_transaction):
                self._begin_transaction()
            response = self._send_receive(msg)
            # Track SQL BEGIN/COMMIT/ROLLBACK in the driver flag (NETC-10).
            # The server ends the txn even when COMMIT/ROLLBACK fails, so an
            # end statement clears the flag on any reply; a transport failure
            # raised (and poisoned) above. BEGIN sets it only on success.
            if isinstance(response, (QueryResponseMessage, ErrorMessage)):
                if effect is False:
                    self._in_transaction = False
                elif effect is True and isinstance(
                        response, QueryResponseMessage) and response.success:
                    self._in_transaction = True

        if isinstance(response, QueryResponseMessage):
            if not response.success:
                raise error_from_response(response, "Query failed")

            if response.has_more:
                stream = ResultStream(self, response)
                self._active_stream = stream
                return stream

            if response.rows is not None:
                return QueryRows(response.rows, response.columns)
            return response.affected_rows or 0

        raise InterfaceError(f"Unexpected response: {type(response)}")

    def _begin_transaction(self) -> None:
        """Begin a transaction."""
        msg = TransactionMessage(action="begin")
        response = self._send_receive(msg)

        if isinstance(response, TransactionResponseMessage):
            if not response.success:
                raise error_from_response(response, "Failed to begin transaction")
            self._in_transaction = True
        else:
            raise InterfaceError(f"Unexpected response: {type(response)}")

    def close(self) -> None:
        """Close the connection."""
        if self._closed:
            return

        try:
            # Rollback any active transaction
            if self._in_transaction:
                try:
                    self.rollback()
                except Exception:
                    pass

            # Send close message
            if self._socket:
                try:
                    close_msg = CloseMessage()
                    data = self._wire.encode_message(close_msg)
                    self._socket.sendall(data)
                except Exception:
                    pass

                try:
                    self._socket.close()
                except Exception:
                    pass

        finally:
            self._socket = None
            self._closed = True

    def commit(self) -> None:
        """Commit current transaction."""
        if self._closed or self._broken:
            self._check_open()

        if not self._in_transaction:
            return  # No-op if not in transaction

        msg = TransactionMessage(action="commit")
        response = self._send_receive(msg)

        if isinstance(response, TransactionResponseMessage):
            # The server ends the txn even on failure (handler finally).
            self._in_transaction = False
            if not response.success:
                raise error_from_response(response, "Commit failed")
        else:
            raise InterfaceError(f"Unexpected response: {type(response)}")

    def rollback(self) -> None:
        """Rollback current transaction."""
        if self._closed or self._broken:
            self._check_open()

        if not self._in_transaction:
            return  # No-op if not in transaction

        msg = TransactionMessage(action="rollback")
        response = self._send_receive(msg)

        if isinstance(response, TransactionResponseMessage):
            # The server ends the txn even on failure (handler finally).
            self._in_transaction = False
            if not response.success:
                raise error_from_response(response, "Rollback failed")
        else:
            raise InterfaceError(f"Unexpected response: {type(response)}")

    def cursor(self) -> Cursor:
        """
        Create a new cursor.

        Returns:
            Cursor object for query execution
        """
        if self._closed or self._broken:
            self._check_open()

        return Cursor(self)

    def ping(self) -> bool:
        """
        Check if connection is alive.

        Returns:
            True if connection is alive (False once closed or broken)
        """
        if self._closed or self._broken:
            return False

        try:
            msg = PingMessage(data="ping")
            response = self._send_receive(msg)
            return isinstance(response, PongMessage)
        except Exception:
            return False

    def prepare(self, query: str) -> str:
        """
        Prepare a statement for repeated execution.

        Args:
            query: SQL query with :name parameters

        Returns:
            Statement ID for use with execute_prepared. The same query
            text returns the same ID (cached per connection, NETC-3);
            handles are never freed, and the server allows at most 1000
            distinct prepared statements per connection.
        """
        if self._closed or self._broken:
            self._check_open()

        with self._lock:
            cached = self._prepared_by_query.get(query)
            if cached is not None and self._prepared.get(cached) == query:
                return cached
            self._prepared_by_query.pop(query, None)
            self._prepared_counter += 1
            stmt_id = f"stmt_{self._prepared_counter}"

            msg = PrepareMessage(statement_id=stmt_id, query=query)
            response = self._send_receive(msg)

            if isinstance(response, PrepareResponseMessage):
                if not response.success:
                    raise ProgrammingError(
                        response.error_message or "Failed to prepare statement"
                    )
                self._prepared[stmt_id] = query
                self._prepared_by_query[query] = stmt_id
                return stmt_id

        raise InterfaceError(f"Unexpected response: {type(response)}")

    def execute_prepared(
        self,
        statement_id: str,
        params: Optional[Dict[str, Any]] = None,
        timeout_s: Optional[float] = None
    ) -> Any:
        """
        Execute a prepared statement.

        Args:
            statement_id: Statement ID from prepare()
            params: Parameter values
            timeout_s: Optional server-side deadline in seconds (NET-4); same
                validation as ``Cursor.execute`` (bad values raise
                ProgrammingError, a timeout raises QueryTimeoutError)

        Returns:
            Query result: a list of row dicts, or the affected row count.
            The whole result is fetched; ``Cursor.execute_prepared`` streams.
        """
        result = self._execute_prepared(statement_id, params, timeout_s,
                                        stream=False)
        if isinstance(result, QueryRows):
            return list(result)
        return result

    def _execute_prepared(
        self,
        statement_id: str,
        params: Optional[Dict[str, Any]] = None,
        timeout_s: Optional[float] = None,
        stream: bool = True
    ) -> Any:
        """Run a prepared statement; with ``stream`` a result larger than
        ``fetch_size`` comes back as a ``ResultStream`` (NETC-7)."""
        if self._closed or self._broken:
            self._check_open()

        if statement_id not in self._prepared:
            raise ProgrammingError(f"Unknown statement: {statement_id}")

        fetch_size = max(0, int(self.fetch_size or 0)) if stream else 0
        msg = ExecuteMessage(statement_id=statement_id, parameters=params or {},
                             timeout_s=timeout_s, fetch_size=fetch_size)
        response = self._send_receive(msg)

        if isinstance(response, QueryResponseMessage):
            # Streamed prepared result: the server sends QUERY_RESULT frames
            # (also when an unbatched result overflows one frame).
            if not response.success:
                raise error_from_response(response, "Execution failed")
            if response.has_more:
                rs = ResultStream(self, response)
                if stream:
                    self._active_stream = rs
                    return rs
                rows = list(rs.first_rows)
                while not rs.done:
                    rows.extend(rs.next_batch())
                return QueryRows(rows, response.columns)
            if response.rows is not None:
                return QueryRows(response.rows, response.columns)
            return response.affected_rows or 0

        if isinstance(response, ExecuteResponseMessage):
            if not response.success:
                raise error_from_response(response, "Execution failed")

            if response.rows is not None:
                return QueryRows(response.rows, response.columns)
            return response.affected_rows or 0

        raise InterfaceError(f"Unexpected response: {type(response)}")

    def get_server_info(self) -> Dict[str, Any]:
        """Get server information."""
        return {
            'session_id': self._session_id,
            'server_version': self._server_version,
            'capabilities': self._capabilities,
            'host': self._host,
            'port': self._port,
            'database': self._database
        }

    def __enter__(self) -> 'Connection':
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        if exc_type is not None:
            # Exception occurred, rollback
            try:
                self.rollback()
            except Exception:
                pass
        else:
            # No exception, commit; a commit failure propagates (NETC-2)
            try:
                self.commit()
            except BaseException:
                self.close()
                raise

        self.close()
