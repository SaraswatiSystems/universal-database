"""
Connection Handler - Phase 15

Handles individual client connections and processes requests.
"""

from typing import Any, Dict, List, Optional, Callable, Tuple
import inspect
import re
import socket
import threading
import time
import traceback

from ..protocol.messages import (
    Message, MessageType,
    AuthMessage, AuthResponseMessage,
    QueryMessage, QueryResponseMessage, validate_timeout_s,
    contains_non_finite, NON_FINITE_MESSAGE,
    ResultMessage, ErrorMessage,
    PingMessage, PongMessage,
    PrepareMessage, PrepareResponseMessage,
    ExecuteMessage, ExecuteResponseMessage,
    TransactionMessage, TransactionResponseMessage,
    CloseMessage,
    ScramClientFirstMessage, ScramServerFirstMessage,
    ScramClientFinalMessage, ScramServerFinalMessage,
)
from ..protocol import scram as _scram
from ..protocol.wire import ProtocolError, WireProtocol
from ..protocol.errors import DATA, PROGRAMMING, TransactionStateError, classify_exception, generic_internal
from .session import ServerBusyError, Session, SessionManager, SessionState


class ConnectionHandler:
    """
    Handles a single client connection.

    Processes messages, manages authentication, and executes queries.
    """

    # AUD11-4: payload cap before authentication (AUTH / SCRAM frames are
    # well under 1 KiB; 64 KiB leaves ample headroom).
    PREAUTH_MAX_PAYLOAD = 64 * 1024
    # AUD11-5: per-connection prepared statement caps.
    MAX_PREPARED = 1000
    MAX_PREPARED_BYTES = 16 * 1024 * 1024
    MAX_STATEMENT_ID_LEN = 256
    _TXN_ACTIONS = frozenset(("begin", "commit", "rollback"))

    def __init__(
        self,
        client_socket: socket.socket,
        client_address: tuple,
        session_manager: SessionManager,
        database_engine: Any,
        wire_protocol: WireProtocol,
        auth_handler: Optional[Callable[[str, str], bool]] = None,
        auth_timeout: Optional[float] = None,
        credential_store: Optional[Any] = None,
        allow_plaintext_auth: Optional[bool] = None,
        server_secret: Optional[bytes] = None,
        auth_limiter: Optional[Any] = None,
        max_idle_authenticated: Optional[float] = None
    ):
        # SCRAM-SHA-256: verifiers come from credential_store. Legacy
        # plaintext AUTH is allowed by default only when no store is set.
        self._credential_store = credential_store
        self._allow_plaintext_auth = (credential_store is None
                                      if allow_plaintext_auth is None
                                      else allow_plaintext_auth)
        import secrets as _secrets
        self._server_secret = server_secret or _secrets.token_bytes(32)
        # One pending SCRAM exchange: (nonce, auth_message, verifier|None, user, db).
        # Cleared after a single client-final, pass or fail (replay guard).
        self._scram_pending: Optional[Tuple[Any, ...]] = None
        # NET-6 failure lockout (AuthFailureLimiter or None = no lockout).
        self._auth_limiter = auth_limiter
        # Close connections that haven't authenticated within this many seconds
        # (slow-loris guard for plaintext and TLS alike). None = no limit.
        self._auth_timeout = auth_timeout
        # NET-5: close an authenticated connection that sends no frame for
        # this many seconds. None = no limit (DatabaseServer passes 300 s).
        self._max_idle_authenticated = max_idle_authenticated
        self._last_msg = time.monotonic()
        self._socket = client_socket
        self._address = client_address
        self._session_manager = session_manager
        self._db = database_engine
        # Never share a decoder buffer between connections: one client's
        # partial or malformed frame must not corrupt another's stream.
        self._wire = WireProtocol(
            compression_enabled=getattr(wire_protocol, 'compression_enabled', False))
        self._auth_handler = auth_handler or self._default_auth

        self._session: Optional[Session] = None
        # Security principal of the authenticated user (None until auth; every
        # query is refused without one: fail closed).
        self._principal: Optional[Any] = None
        self._running = False
        self._lock = threading.Lock()

        # Prepared statements for this connection (AUD11-5: capped).
        self._prepared: Dict[str, Dict[str, Any]] = {}
        self._prepared_bytes = 0
        # AUD11-3: set when the session manager closes our session.
        self._killed = False

    def _bind_user(self, user: str) -> bool:
        """Resolve the session principal after authentication; False = deny.

        Uses ``database_engine.security_principal_for(user)`` when available,
        else a role-less Principal. Any error or a None result fails closed.
        """
        try:
            resolve = getattr(self._db, 'security_principal_for', None)
            if resolve is not None:
                principal = resolve(user)
            else:
                from services.data_plane.optional.security.context import Principal
                principal = Principal(user)
        except Exception:  # noqa: BLE001 - fail closed
            principal = None
        self._principal = principal
        return principal is not None

    def _call_auth_handler(self, username: str, password: str) -> Any:
        """Call auth_handler, passing ``source=<client ip>`` when it accepts
        one (e.g. ``DatabaseEngine.user_authenticate``; AUD14-8-ENG), so
        failure counting is per client and a remote client cannot lock out
        others. Two-argument handlers are called as before."""
        import inspect
        h = self._auth_handler
        try:
            params = inspect.signature(h).parameters
        except (TypeError, ValueError):
            params = {}
        if 'source' in params or any(
                p.kind is inspect.Parameter.VAR_KEYWORD for p in params.values()):
            return h(username, password, source=self._client_ip())
        return h(username, password)

    def _client_ip(self) -> Optional[str]:
        try:
            return str(self._address[0])
        except (TypeError, IndexError):
            return None

    def _auth_locked(self, user: Any) -> bool:
        lim = self._auth_limiter
        return lim is not None and lim.is_locked(
            user if isinstance(user, str) else None, self._client_ip())

    def _auth_failed(self, user: Any) -> None:
        if self._auth_limiter is not None:
            self._auth_limiter.record_failure(
                user if isinstance(user, str) else None, self._client_ip())

    def _auth_succeeded(self, user: Any) -> None:
        if self._auth_limiter is not None:
            self._auth_limiter.record_success(user)

    def _default_auth(self, username: str, password: str) -> bool:
        """Default authentication: fail closed when no auth_handler is configured.

        Set ``auth_handler`` on DatabaseServer, or pass
        ``auth_handler=lambda u, p: True`` explicitly for an open dev server.
        """
        return False

    def start(self) -> None:
        """Start handling the connection."""
        try:
            self._session = self._session_manager.create_session(self._address)
            self._session.on_close = self._on_session_closed
            self._running = True
            self._handle_connection()
        except ServerBusyError:
            self._send_error("server_busy", "server busy: max connections")
        except Exception as e:
            self._send_error("connection_error", generic_internal(e, "connection"))
        finally:
            self._cleanup()

    def stop(self) -> None:
        """Stop handling the connection."""
        with self._lock:
            self._running = False

    def _on_session_closed(self) -> None:
        """AUD11-3: the manager closed our session (kill / expiry).

        Flag the handler (checked on every frame and every loop turn) and
        shut the socket down so a blocked recv/send returns. The handler
        thread then runs ``_cleanup``, which rolls back any open txn.
        """
        self._killed = True
        self._running = False
        try:
            self._socket.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass

    def _handle_connection(self) -> None:
        """Main connection handling loop."""
        # Short recv timeout so stop() is noticed on idle connections.
        try:
            self._socket.settimeout(1.0)
        except OSError:
            pass

        import time as _time
        started = _time.monotonic()
        self._last_msg = started
        while self._running and not self._killed:
            if (self._auth_timeout is not None and not self._session.authenticated
                    and _time.monotonic() - started > self._auth_timeout):
                self._send_error("auth_timeout", "authentication not completed in time")
                break
            if (self._max_idle_authenticated is not None and self._session.authenticated
                    and _time.monotonic() - self._last_msg > self._max_idle_authenticated):
                self._send_error("idle_timeout", "connection idle too long")
                break
            try:
                # Read data from socket
                data = self._socket.recv(4096)
                if not data:
                    break

                self._session.bytes_received += len(data)

                # The wire protocol buffers internally: feed only new bytes,
                # then drain any further complete messages already buffered.
                if not self._drain_frames(data):
                    break

            except socket.timeout:
                continue
            except ConnectionResetError:
                break
            except Exception as e:
                self._send_error("protocol_error", generic_internal(e, "protocol"))
                break

    def _drain_frames(self, data: bytes) -> bool:
        """Decode and process every complete frame buffered so far.

        A recoverable ProtocolError (bad payload in a well-formed frame)
        sends an error and keeps the session; lost framing (bad magic,
        oversized length) sends an error and returns False to close it.
        """
        while True:
            if self._killed:
                return False
            # AUD11-1/4: small frames and no compression before auth.
            if self._session is not None and self._session.authenticated:
                self._wire.set_inbound_limits(WireProtocol.MAX_MESSAGE_SIZE, True)
            else:
                self._wire.set_inbound_limits(self.PREAUTH_MAX_PAYLOAD, False)
            try:
                message, _ = self._wire.decode_message(data)
            except ProtocolError as e:
                # AUD11-6: fixed text, never the parser's exception message.
                self._send_error("protocol_error",
                                 "Malformed message" if e.recoverable
                                 else "Invalid frame",
                                 getattr(e, 'request_id', 0))
                if not e.recoverable:
                    return False
                data = b""
                continue
            data = b""
            if message is None:
                return True
            self._process_message(message)
            if self._killed or not self._running:
                return False

    def _process_message(self, message: Message) -> None:
        """Process a single message."""
        # NET-5 idle clock: only a complete decoded client message counts
        # (partial frames / single bytes do not keep a session alive).
        self._last_msg = time.monotonic()
        self._session.begin_request()  # AUD11-F1: in flight, not expirable
        try:
            self._session.touch()

            handlers = {
                MessageType.AUTH: self._handle_auth,
                MessageType.SCRAM_CLIENT_FIRST: self._handle_scram_first,
                MessageType.SCRAM_CLIENT_FINAL: self._handle_scram_final,
                MessageType.QUERY: self._handle_query,
                MessageType.PREPARE: self._handle_prepare,
                MessageType.EXECUTE: self._handle_execute,
                MessageType.TRANSACTION: self._handle_transaction,
                MessageType.PING: self._handle_ping,
                MessageType.CLOSE: self._handle_close,
            }

            handler = handlers.get(message.message_type)
            if handler:
                handler(message)
            else:
                self._send_error("unknown_message", "Unknown message type")

        except Exception as e:
            self._session.record_query(error=True)
            self._send_error("internal_error", generic_internal(e, "message"))
        finally:
            # Time spent serving the request is not idle time.
            self._last_msg = time.monotonic()
            self._session.end_request()

    def _protocol_error(self, request_id: int = 0) -> None:
        """AUD11-7: typed, fixed-text reply for a malformed payload field."""
        self._send_error("protocol_error", "Malformed message", request_id)

    def _handle_auth(self, message: AuthMessage) -> None:
        """Handle authentication request."""
        # AUD11-2: no re-authentication on an authenticated session (would
        # switch user while keeping the open txn / prepared statements).
        if self._session.authenticated:
            self._send_message(AuthResponseMessage(
                success=False, error_code="protocol_error",
                error_message="Session already authenticated"))
            return
        username = message.username
        password = message.password
        database = message.database
        # AUD11-7: type-check payload fields.
        if (not isinstance(username, str) or not isinstance(password, str)
                or not (database is None or isinstance(database, str))
                or not username or len(username) > 256):
            self._send_message(AuthResponseMessage(
                success=False, error_code="protocol_error",
                error_message="Malformed AUTH message"))
            return

        if not self._allow_plaintext_auth:
            self._send_message(AuthResponseMessage(
                success=False, error_code="plaintext_auth_disabled",
                error_message="Plaintext authentication is disabled; use SCRAM-SHA-256"))
            return

        # Locked: do the same work, answer exactly like a wrong password.
        locked = self._auth_locked(username)
        try:
            ok = bool(self._call_auth_handler(username, password)) and self._bind_user(username)
        except Exception:  # noqa: BLE001 - AUD11-7: handler error == failure
            self._principal = None
            ok = False
        if ok and locked:
            self._principal = None
            ok = False
        if ok:
            self._auth_succeeded(username)
            self._session.authenticate(username)
            self._session.current_database = database
            self._session.activate()

            response = AuthResponseMessage(
                success=True,
                session_id=self._session.session_id,
                server_version="1.0.0",
                capabilities=["prepared_statements", "transactions", "cursors"]
            )
        else:
            if not locked:
                self._auth_failed(username)
            response = AuthResponseMessage(
                success=False,
                error_message="Invalid credentials"
            )

        self._send_message(response)

    def _scram_fail(self, code: str, text: str) -> None:
        self._send_message(ScramServerFinalMessage(
            success=False, error_code=code, error_message=text))

    _DUMMY_VERIFIER: Any = None

    @classmethod
    def _dummy_verifier(cls) -> Any:
        if cls._DUMMY_VERIFIER is None:
            import secrets as _secrets
            cls._DUMMY_VERIFIER = _scram.derive_verifier(
                _secrets.token_urlsafe(24), iterations=_scram.DEFAULT_ITERATIONS)
        return cls._DUMMY_VERIFIER

    def _handle_scram_first(self, message: Any) -> None:
        """SCRAM client-first: reply with combined nonce, salt and iterations."""
        if self._session.authenticated:
            # AUD11-2: refuse without touching session state.
            self._scram_fail("scram_protocol", "Malformed SCRAM client-first")
            return
        self._scram_pending = None
        if self._credential_store is None:
            self._send_error("unknown_message", "SCRAM authentication not configured")
            return
        user, cnonce = message.user, message.cnonce
        if (not isinstance(user, str) or not isinstance(cnonce, str) or not user
                or not cnonce or len(cnonce) > 256 or "," in cnonce or self._session.authenticated):
            self._scram_fail("scram_protocol", "Malformed SCRAM client-first")
            return
        verifier = self._credential_store.get_scram_verifier(user)
        if verifier is not None:
            salt, iterations = verifier.salt, verifier.iterations
        else:
            # Unknown user: deterministic fake salt so replies don't leak existence.
            import hmac as _hmac, hashlib as _hashlib
            salt = _hmac.new(self._server_secret, user.encode("utf-8"),
                             _hashlib.sha256).digest()[:16]
            iterations = getattr(self._credential_store, "iterations",
                                 _scram.DEFAULT_ITERATIONS)
        import secrets as _secrets
        nonce = cnonce + _secrets.token_urlsafe(18)
        auth_msg = _scram.auth_message(user, cnonce, nonce, salt, iterations)
        self._scram_pending = (nonce, auth_msg, verifier, user, message.database)
        self._send_message(ScramServerFirstMessage(
            nonce=nonce, salt_b64=_scram.b64e(salt), iterations=iterations))

    def _handle_scram_final(self, message: Any) -> None:
        """SCRAM client-final: verify proof, reply with server signature."""
        pending, self._scram_pending = self._scram_pending, None
        if pending is None:
            self._scram_fail("scram_nonce_mismatch", "No SCRAM exchange in progress")
            return
        nonce, auth_msg, verifier, user, database = pending
        import hmac as _hmac
        if not isinstance(message.nonce, str) or not _hmac.compare_digest(
                message.nonce.encode("utf-8"), nonce.encode("utf-8")):
            self._scram_fail("scram_nonce_mismatch", "SCRAM nonce mismatch")
            return
        if message.channel_binding != _scram.CHANNEL_BINDING:
            self._scram_fail("scram_protocol", "Unsupported channel binding")
            return
        try:
            proof = _scram.b64d(message.proof_b64)
        except (ValueError, TypeError, AttributeError):
            self._scram_fail("scram_protocol", "Malformed SCRAM proof")
            return
        locked = self._auth_locked(user)
        # Same HMAC work for unknown users (dummy verifier) and locked keys.
        proof_ok = _scram.verify_proof(verifier or self._dummy_verifier(), auth_msg, proof)
        if verifier is None or not proof_ok or locked or not self._bind_user(user):
            self._principal = None
            if not locked:
                self._auth_failed(user)
            self._scram_fail("scram_unknown_user_or_proof", "Invalid credentials")
            return
        self._auth_succeeded(user)
        self._session.authenticate(user)
        self._session.current_database = database
        self._session.activate()
        self._send_message(ScramServerFinalMessage(
            success=True, session_id=self._session.session_id,
            server_sig_b64=_scram.b64e(_scram.server_signature(verifier, auth_msg))))

    def _handle_query(self, message: QueryMessage) -> None:
        """Handle direct query execution."""
        if not self._session.authenticated:
            self._send_error("auth_required", "Authentication required",
                             message.request_id)
            return

        query = message.query
        params = message.parameters
        if not isinstance(query, str):
            self._protocol_error(message.request_id)
            return
        self._session.state = SessionState.ACTIVE

        try:
            timeout_s = validate_timeout_s(getattr(message, 'timeout_s', None))
        except ValueError as e:
            self._session.record_query(error=True)
            self._send_message(QueryResponseMessage(
                success=False, error_code=PROGRAMMING, error_message=str(e)))
            self._session.state = SessionState.IDLE
            return

        if contains_non_finite(params):
            self._session.record_query(error=True)
            self._send_message(QueryResponseMessage(
                success=False, error_code=PROGRAMMING,
                error_message=NON_FINITE_MESSAGE))
            self._session.state = SessionState.IDLE
            return

        try:
            # Parse and execute query
            result = self._execute_query(query, params, timeout_s=timeout_s)

            fetch_size = getattr(message, 'fetch_size', 0) or 0
            if (isinstance(result, list) and fetch_size > 0
                    and len(result) > fetch_size):
                # Chunked result: client opted in via fetch_size.
                self._session.record_query()
                self._stream_rows(result, fetch_size)
                self._session.state = SessionState.IDLE
                return

            if isinstance(result, list):
                # SELECT result
                response = QueryResponseMessage(
                    success=True,
                    rows=result,
                    row_count=len(result),
                    columns=self._result_columns(result)
                )
            elif isinstance(result, dict):
                # Single row or metadata
                response = QueryResponseMessage(
                    success=True,
                    rows=[result] if result else [],
                    row_count=1 if result else 0,
                    columns=list(result.keys()) if result else []
                )
            else:
                # DML result (affected rows count). rows=None marks "no
                # result set" so the client can tell it from an empty
                # SELECT (NETC-6/7).
                response = QueryResponseMessage(
                    success=True,
                    rows=None,
                    affected_rows=result if isinstance(result, int) else 1
                )

            self._session.record_query()

        except Exception as e:

            _code, _msg = classify_exception(e)
            response = QueryResponseMessage(
                success=False,
                error_code=_code,
                error_message=_msg
            )
            self._session.record_query(error=True)

        data = self._wire.encode_message(response)
        if len(data) > self._FRAME_LIMIT:
            rows = response.rows if response.success else None
            if rows:
                # fetch_size=0 / unbatched result too big for one frame:
                # fall back to streaming (single oversized rows -> error).
                self._stream_rows(rows, len(rows))
                self._session.state = SessionState.IDLE
                return
            data = self._wire.encode_message(QueryResponseMessage(
                success=False, error_code=DATA,
                error_message="Result exceeds maximum message size"))
        if not self._send_interruptible(data):
            self._running = False
        self._session.state = SessionState.IDLE

    _FRAME_LIMIT = WireProtocol.MAX_MESSAGE_SIZE - 1024

    def _stream_rows(self, rows: List[Any], batch_size: int) -> None:
        """Send ``rows`` as a sequence of QUERY_RESULT frames.

        Every frame but the last has ``has_more=True``; ``row_count`` is the
        total. A batch whose encoding would exceed the wire frame cap is
        split further, so no single frame is over MAX_MESSAGE_SIZE.
        """
        columns = list(rows[0].keys()) if rows and isinstance(rows[0], dict) else []
        total = len(rows)
        limit = self._FRAME_LIMIT
        start = 0
        while start < total and self._running:
            size = batch_size
            while True:
                end = min(start + size, total)
                msg = QueryResponseMessage(
                    success=True, rows=rows[start:end], row_count=total,
                    columns=columns, has_more=end < total)
                data = self._wire.encode_message(msg)
                if len(data) <= limit:
                    break
                if size == 1:
                    # One row alone overflows a frame: never send it. End
                    # the stream with a typed error; the connection stays
                    # in sync and usable.
                    err = QueryResponseMessage(
                        success=False, error_code=DATA,
                        error_message=(f"Row {start} exceeds maximum message "
                                       f"size ({WireProtocol.MAX_MESSAGE_SIZE} bytes)"))
                    if not self._send_interruptible(self._wire.encode_message(err)):
                        self._running = False
                    return
                size = max(1, size // 2)
            if not self._send_interruptible(data):
                self._running = False
                return
            start = end

    def _send_interruptible(self, data: bytes) -> bool:
        """Send all of ``data``, waiting on a slow reader (TCP back-pressure)
        across the 1s socket timeout until sent or the handler is stopped."""
        view = memoryview(data)
        try:
            while view:
                try:
                    n = self._socket.send(view)
                except socket.timeout:
                    if not self._running:
                        return False
                    continue
                if n == 0:
                    return False
                view = view[n:]
                self._session.bytes_sent += n
        except Exception:
            return False
        return True

    def _handle_prepare(self, message: PrepareMessage) -> None:
        """Handle prepared statement creation."""
        if not self._session.authenticated:
            self._send_error("auth_required", "Authentication required",
                             message.request_id)
            return

        stmt_id = message.statement_id
        query = message.query
        if (not isinstance(stmt_id, str) or not stmt_id
                or len(stmt_id) > self.MAX_STATEMENT_ID_LEN
                or not isinstance(query, str)):
            self._protocol_error(message.request_id)
            return

        # AUD11-5: bound count and total query bytes; re-prepare of an
        # existing id replaces it.
        size = len(query.encode('utf-8', 'surrogatepass'))
        old = self._prepared.get(stmt_id)
        old_size = old['size'] if old else 0
        limit_msg = None
        if old is None and len(self._prepared) >= self.MAX_PREPARED:
            limit_msg = "Too many prepared statements"
        elif self._prepared_bytes - old_size + size > self.MAX_PREPARED_BYTES:
            limit_msg = "Prepared statements exceed size limit"
        if limit_msg is not None:
            self._send_message(PrepareResponseMessage(
                success=False, statement_id=stmt_id,
                error_code="prepared_limit", error_message=limit_msg))
            return

        try:
            self._prepared[stmt_id] = {
                'query': query,
                'size': size,
                'created_at': message.timestamp
            }
            self._prepared_bytes += size - old_size

            response = PrepareResponseMessage(
                success=True,
                statement_id=stmt_id
            )

        except Exception as e:

            _code, _msg = classify_exception(e)
            response = PrepareResponseMessage(
                success=False,
                statement_id=stmt_id,
                error_code=_code,
                error_message=_msg
            )

        self._send_message(response)

    def _handle_execute(self, message: ExecuteMessage) -> None:
        """Handle prepared statement execution."""
        if not self._session.authenticated:
            self._send_error("auth_required", "Authentication required",
                             message.request_id)
            return

        stmt_id = message.statement_id
        params = message.parameters
        if not isinstance(stmt_id, str):
            self._protocol_error(message.request_id)
            return

        if stmt_id not in self._prepared:
            self._send_error("invalid_statement", "Unknown statement")
            return

        self._session.state = SessionState.ACTIVE
        stmt = self._prepared[stmt_id]

        try:
            timeout_s = validate_timeout_s(getattr(message, 'timeout_s', None))
        except ValueError as e:
            self._session.record_query(error=True)
            self._send_message(ExecuteResponseMessage(
                success=False, statement_id=stmt_id, error_code=PROGRAMMING,
                error_message=str(e)))
            self._session.state = SessionState.IDLE
            return

        if contains_non_finite(params):
            self._session.record_query(error=True)
            self._send_message(ExecuteResponseMessage(
                success=False, statement_id=stmt_id, error_code=PROGRAMMING,
                error_message=NON_FINITE_MESSAGE))
            self._session.state = SessionState.IDLE
            return

        try:
            result = self._execute_query(stmt['query'], params,
                                         timeout_s=timeout_s)

            fetch_size = getattr(message, 'fetch_size', 0)
            if not isinstance(fetch_size, int) or isinstance(fetch_size, bool):
                fetch_size = 0
            if (isinstance(result, list) and fetch_size > 0
                    and len(result) > fetch_size):
                # NETC-7: chunked result as QUERY_RESULT frames, like QUERY.
                self._session.record_query()
                self._stream_rows(result, fetch_size)
                self._session.state = SessionState.IDLE
                return

            if isinstance(result, list):
                response = ExecuteResponseMessage(
                    success=True,
                    statement_id=stmt_id,
                    rows=result,
                    row_count=len(result),
                    columns=self._result_columns(result)
                )
            else:
                response = ExecuteResponseMessage(
                    success=True,
                    statement_id=stmt_id,
                    affected_rows=result if isinstance(result, int) else 1
                )

            self._session.record_query()

        except Exception as e:

            _code, _msg = classify_exception(e)
            response = ExecuteResponseMessage(
                success=False,
                statement_id=stmt_id,
                error_code=_code,
                error_message=_msg
            )
            self._session.record_query(error=True)

        self._send_message(response)
        self._session.state = SessionState.IDLE

    def _handle_transaction(self, message: TransactionMessage) -> None:
        """Handle transaction control."""
        if not self._session.authenticated:
            self._send_error("auth_required", "Authentication required",
                             message.request_id)
            return

        raw = message.action
        if not isinstance(raw, str):
            self._protocol_error(message.request_id)
            return
        action = raw.lower()
        if action not in self._TXN_ACTIONS:
            # AUD11-6: never echo the client's action string.
            self._send_message(TransactionResponseMessage(
                success=False, action="",
                error_message="Unknown transaction action"))
            return

        try:
            if action == "begin":
                self._txn_begin()
                response = TransactionResponseMessage(
                    success=True,
                    action=action,
                    transaction_id=self._session.active_transaction
                )

            elif action == "commit":
                self._txn_commit()
                response = TransactionResponseMessage(success=True, action=action)

            elif action == "rollback":
                self._txn_rollback()
                response = TransactionResponseMessage(success=True, action=action)

        except Exception as e:

            _code, _msg = classify_exception(e)
            response = TransactionResponseMessage(
                success=False,
                action=action,
                error_code=_code,
                error_message=_msg
            )

        self._send_message(response)

    def _handle_ping(self, message: PingMessage) -> None:
        """Handle ping request."""
        response = PongMessage(echo_data=message.data)
        self._send_message(response)

    def _handle_close(self, message: CloseMessage) -> None:
        """Handle connection close request."""
        self._running = False

    def _txn_begin(self) -> None:
        """Open the session's engine transaction."""
        if self._session.active_transaction:
            raise TransactionStateError("Transaction already in progress")
        from services.data_plane.optional.security.context import bind_principal
        # BEGIN runs as the session principal so the txn is owned by it.
        with bind_principal(self._principal):
            txn = self._db.begin_transaction()
        self._session.begin_transaction(txn.id if hasattr(txn, 'id') else str(txn))

    def _txn_commit(self) -> None:
        """Commit the session's transaction (no-op if none is open)."""
        txn = self._session.active_transaction
        if txn:
            try:
                self._db.commit_transaction(txn)
            finally:
                self._session.end_transaction()

    def _txn_rollback(self) -> None:
        """Roll back the session's transaction (no-op if none is open)."""
        txn = self._session.active_transaction
        if txn:
            try:
                self._db.rollback_transaction(txn)
            finally:
                self._session.end_transaction()

    _TXN_STATEMENTS = {
        "BEGIN": "begin", "BEGIN TRANSACTION": "begin", "BEGIN WORK": "begin",
        "START TRANSACTION": "begin",
        "COMMIT": "commit", "COMMIT TRANSACTION": "commit", "COMMIT WORK": "commit",
        "END": "commit", "END TRANSACTION": "commit",
        "ROLLBACK": "rollback", "ROLLBACK TRANSACTION": "rollback",
        "ROLLBACK WORK": "rollback", "ABORT": "rollback",
    }

    @staticmethod
    def _bind_params(query: str, params: Any) -> Tuple[str, List[Any]]:
        """Rewrite ``?``, ``:name``, ``%s`` and ``%(name)s`` placeholders to
        ``?`` and return the ordered value list. Values are never spliced
        into SQL text; quoted literals, quoted identifiers and comments are
        skipped.

        Raises:
            ValueError: If a placeholder has no matching parameter.
        """
        if not params:
            return query, []
        seq = list(params) if isinstance(params, (list, tuple)) else None
        mapping = params if isinstance(params, dict) else None
        out: List[str] = []
        values: List[Any] = []
        positional = 0

        def lookup(name: Optional[str]) -> Any:
            nonlocal positional
            if name is None:
                idx = positional
                positional += 1
                if seq is not None:
                    if idx >= len(seq):
                        raise ValueError(f"Missing parameter #{idx + 1}")
                    return seq[idx]
                name = str(idx)
            if mapping is not None and name in mapping:
                return mapping[name]
            if seq is not None and name.isdigit() and int(name) < len(seq):
                return seq[int(name)]
            raise ValueError(f"Missing parameter :{name}")

        i, n = 0, len(query)
        while i < n:
            c = query[i]
            if c in ("'", '"'):
                j = i + 1
                while j < n:
                    if query[j] == c:
                        if j + 1 < n and query[j + 1] == c:  # '' escape
                            j += 2
                            continue
                        break
                    j += 1
                out.append(query[i:j + 1])
                i = j + 1
            elif c == '-' and query.startswith('--', i):
                j = query.find('\n', i)
                j = n if j < 0 else j
                out.append(query[i:j])
                i = j
            elif c == '/' and query.startswith('/*', i):
                j = query.find('*/', i + 2)
                j = n if j < 0 else j + 2
                out.append(query[i:j])
                i = j
            elif c == '$' and re.match(r'\$(\w*)\$', query[i:]):
                tag = re.match(r'\$(\w*)\$', query[i:]).group(0)  # $$...$$ / $tag$...$tag$
                j = query.find(tag, i + len(tag))
                j = n if j < 0 else j + len(tag)
                out.append(query[i:j])
                i = j
            elif c == '?':
                values.append(lookup(None))
                out.append('?')
                i += 1
            elif (c == ':' and i + 1 < n
                  and (query[i + 1].isalnum() or query[i + 1] == '_')
                  and not (i > 0 and query[i - 1] == ':')):
                j = i + 1
                while j < n and (query[j].isalnum() or query[j] == '_'):
                    j += 1
                values.append(lookup(query[i + 1:j]))
                out.append('?')
                i = j
            elif c == '%' and query.startswith('%s', i):
                values.append(lookup(None))
                out.append('?')
                i += 2
            elif c == '%' and query.startswith('%(', i):
                j = query.find(')s', i)
                if j < 0:
                    raise ValueError("Malformed %(name)s placeholder")
                values.append(lookup(query[i + 2:j]))
                out.append('?')
                i = j + 2
            else:
                out.append(c)
                i += 1
        if seq is not None and positional and positional < len(seq):
            raise ValueError(f"Too many parameters: {len(seq)} given, {positional} used")
        return ''.join(out), values

    # NET-4: whether the last query's timeout_s reached the engine. False when
    # the engine's execute_sql has no ``timeout_s`` parameter (until
    # SQL-TIMEOUT-b): the deadline is then not applied.
    last_timeout_applied: Optional[bool] = None
    timeouts_not_applied: int = 0

    @staticmethod
    def _engine_accepts_timeout(fn: Any) -> bool:
        """True if ``fn`` (engine execute_sql) accepts a ``timeout_s`` kwarg."""
        try:
            sig = inspect.signature(fn)
        except (TypeError, ValueError):
            return False
        # Only an explicit parameter counts: a **kwargs wrapper may forward
        # to an engine that rejects timeout_s.
        return 'timeout_s' in sig.parameters

    def _execute_query(self, query: str, params: Optional[Any] = None,
                       timeout_s: Optional[float] = None) -> Any:
        """Execute a query against the engine inside the session's transaction.

        Parameters are bound by the engine via ``?`` placeholders.
        """
        normalized = " ".join(query.strip().rstrip(";").split()).upper()
        action = self._TXN_STATEMENTS.get(normalized)
        if action == "begin":
            self._txn_begin()
            return 0
        if action == "commit":
            self._txn_commit()
            return 0
        if action == "rollback":
            self._txn_rollback()
            return 0

        if not hasattr(self._db, 'execute_sql'):
            raise ValueError(f"Unsupported query type: {query[:20]}...")
        if self._principal is None:
            raise PermissionError("no authenticated principal for this session")
        from services.data_plane.optional.security.context import bind_principal
        sql, values = self._bind_params(query, params)
        from engine import sql_txn
        txn = self._session.active_transaction if self._session else None
        st = getattr(self, '_sql_state', None)
        if st is None:
            st = self._sql_state = sql_txn.new_state()
        if st['txn_id'] != txn:
            st['txn_id'], st['savepoints'] = txn, []
        self._empty_columns = []
        try:
            res = self._run_sql_in_txn(bind_principal, sql_txn, st, sql, values,
                                       timeout_s)
        except Exception as exc:
            if type(exc).__name__ == "TransactionTimedOutError" and txn:
                # NET-IDLE-ERR: the engine reaped the session txn; forget it
                # so the next statement runs in autocommit.
                st['txn_id'], st['savepoints'] = None, []
                if self._session:
                    self._session.end_transaction()
            raise
        if st['txn_id'] != txn:  # e.g. BEGIN ISOLATION LEVEL ... ran in the engine
            if st['txn_id']:
                self._session.begin_transaction(st['txn_id'])
            else:
                self._session.end_transaction()
        return res

    def _run_sql_in_txn(self, bind_principal, sql_txn, st, sql, values, timeout_s):
        """Run one SQL statement bound to the principal and txn state."""
        with bind_principal(self._principal), sql_txn.bind(self._db, st):
            # SAVEPOINT / RELEASE / ROLLBACK TO run inside the session txn.
            fn = self._db.execute_sql
            if timeout_s is not None and self._engine_accepts_timeout(fn):
                self.last_timeout_applied = True
                res = fn(sql, values or None, timeout_s=timeout_s)
            else:
                if timeout_s is not None:
                    self.last_timeout_applied = False
                    self.timeouts_not_applied += 1
                res = fn(sql, values or None)
            # NETC-6-F1: an empty SELECT still reports its column names
            # (computed under the same principal: hidden == missing).
            self._empty_columns = []
            if isinstance(res, list) and not res:
                cols_fn = getattr(self._db, '_sql_result_columns', None)
                if cols_fn is not None:
                    try:
                        self._empty_columns = list(cols_fn(sql, values or None))
                    except Exception:  # noqa: BLE001 - names are best effort
                        self._empty_columns = []
        return res

    _empty_columns: List[str] = []

    def _result_columns(self, result: List[Any]) -> List[str]:
        """Column names of a SELECT result list (empty: from the engine)."""
        if result:
            return list(result[0].keys()) if isinstance(result[0], dict) else []
        return list(self._empty_columns)

    def _send_message(self, message: Message) -> None:
        """Send a message to the client."""
        try:
            data = self._wire.encode_message(message)
            self._socket.sendall(data)
            self._session.bytes_sent += len(data)
        except Exception:
            self._running = False

    def _send_error(self, code: str, message: str, request_id: int = 0) -> None:
        """Send an error message."""
        error = ErrorMessage(error_code=code, error_message=message)
        error.request_id = request_id
        self._send_message(error)

    def _cleanup(self) -> None:
        """Clean up connection resources."""
        if self._session is not None:
            self._session.on_close = None  # our own close: no self-shutdown
        try:
            # Rollback any active transaction
            if self._session and self._session.active_transaction:
                try:
                    self._db.rollback_transaction(self._session.active_transaction)
                except Exception:
                    pass

            # Close session
            if self._session:
                self._session_manager.close_session(self._session.session_id)

            # Close socket
            try:
                self._socket.close()
            except Exception:
                pass

        except Exception:
            pass
