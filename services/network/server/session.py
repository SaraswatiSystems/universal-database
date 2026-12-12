"""
Session Management - Phase 15

Client session tracking and management.
"""

from dataclasses import dataclass, field
from typing import Callable, Dict, Any, Optional, Set
from enum import Enum
from datetime import datetime
import threading
import uuid

from ..protocol.connection_pool import PoolExhaustedError


class ServerBusyError(PoolExhaustedError, RuntimeError):
    """The server is at its ``max_connections`` session cap (NET-5).

    Typed OPERATIONAL on the wire via the PoolExhaustedError base; the
    connection is refused with error code ``server_busy`` (fail closed).
    Still a RuntimeError for callers written against the old behaviour.
    """


class SessionState(Enum):
    """Session lifecycle states."""
    CREATED = "created"
    AUTHENTICATED = "authenticated"
    ACTIVE = "active"
    IDLE = "idle"
    CLOSING = "closing"
    CLOSED = "closed"


@dataclass
class Session:
    """
    Represents a client connection session.

    Tracks authentication state, active transactions, and session variables.
    """
    session_id: str
    client_address: tuple
    created_at: datetime = field(default_factory=datetime.now)
    last_activity: datetime = field(default_factory=datetime.now)
    state: SessionState = SessionState.CREATED

    # Authentication
    username: Optional[str] = None
    authenticated: bool = False

    # Session context
    current_database: Optional[str] = None
    active_transaction: Optional[str] = None
    session_variables: Dict[str, Any] = field(default_factory=dict)

    # Statistics
    queries_executed: int = 0
    bytes_sent: int = 0
    bytes_received: int = 0
    errors: int = 0

    # Internal - use RLock to allow reentrant locking
    _lock: threading.RLock = field(default_factory=threading.RLock, repr=False)
    # AUD11-3: set by the connection handler; called when the manager closes
    # the session (kill_session / kill_user_sessions / cleanup_expired) so the
    # live connection is actually stopped, not just forgotten.
    on_close: Optional[Callable[[], None]] = field(default=None, repr=False, compare=False)
    # AUD11-F1: number of requests currently being served. A session with a
    # request in flight is never expired by cleanup.
    in_flight: int = field(default=0, repr=False, compare=False)

    def _notify_closed(self) -> None:
        cb, self.on_close = self.on_close, None
        if cb is not None:
            try:
                cb()
            except Exception:  # noqa: BLE001 - never break manager bookkeeping
                pass

    def touch(self) -> None:
        """Update last activity timestamp."""
        with self._lock:
            self.last_activity = datetime.now()

    def begin_request(self) -> None:
        """AUD11-F1: mark a request as in flight (blocks expiry)."""
        with self._lock:
            self.in_flight += 1
            self.last_activity = datetime.now()

    def end_request(self) -> None:
        """AUD11-F1: mark a request complete; idle time restarts now."""
        with self._lock:
            if self.in_flight > 0:
                self.in_flight -= 1
            self.last_activity = datetime.now()

    def authenticate(self, username: str) -> None:
        """Mark session as authenticated."""
        with self._lock:
            self.username = username
            self.authenticated = True
            self.state = SessionState.AUTHENTICATED
            self.touch()

    def activate(self) -> None:
        """Set session to active state."""
        with self._lock:
            if self.authenticated:
                self.state = SessionState.ACTIVE

    def set_idle(self) -> None:
        """Set session to idle state."""
        with self._lock:
            if self.state == SessionState.ACTIVE:
                self.state = SessionState.IDLE

    def begin_transaction(self, txn_id: str) -> None:
        """Associate a transaction with this session."""
        with self._lock:
            self.active_transaction = txn_id

    def end_transaction(self) -> None:
        """Clear active transaction."""
        with self._lock:
            self.active_transaction = None

    def record_query(self, bytes_in: int = 0, bytes_out: int = 0, error: bool = False) -> None:
        """Record query statistics."""
        with self._lock:
            self.queries_executed += 1
            self.bytes_received += bytes_in
            self.bytes_sent += bytes_out
            if error:
                self.errors += 1
            self.touch()

    def set_variable(self, name: str, value: Any) -> None:
        """Set a session variable."""
        with self._lock:
            self.session_variables[name] = value

    def get_variable(self, name: str, default: Any = None) -> Any:
        """Get a session variable."""
        with self._lock:
            return self.session_variables.get(name, default)

    def get_info(self) -> Dict[str, Any]:
        """Get session information dictionary."""
        with self._lock:
            return {
                'session_id': self.session_id,
                'client_address': self.client_address,
                'username': self.username,
                'state': self.state.value,
                'current_database': self.current_database,
                'active_transaction': self.active_transaction,
                'queries_executed': self.queries_executed,
                'bytes_sent': self.bytes_sent,
                'bytes_received': self.bytes_received,
                'errors': self.errors,
                'created_at': self.created_at.isoformat(),
                'last_activity': self.last_activity.isoformat(),
                'idle_time_seconds': (datetime.now() - self.last_activity).total_seconds()
            }

    def close(self) -> None:
        """Mark session as closing."""
        with self._lock:
            self.state = SessionState.CLOSING


class SessionManager:
    """
    Manages all active client sessions.

    Provides session creation, lookup, cleanup, and monitoring.
    """

    def __init__(
        self,
        max_sessions: int = 100,
        session_timeout_seconds: float = 3600.0,
        idle_timeout_seconds: float = 300.0
    ):
        self._max_sessions = max_sessions
        self._session_timeout = session_timeout_seconds
        self._idle_timeout = idle_timeout_seconds

        self._sessions: Dict[str, Session] = {}
        self._sessions_by_address: Dict[tuple, Set[str]] = {}
        self._lock = threading.RLock()

        # Statistics
        self._total_created = 0
        self._total_closed = 0

    def create_session(self, client_address: tuple) -> Session:
        """
        Create a new session for a client connection.

        Args:
            client_address: Tuple of (host, port)

        Returns:
            New Session instance

        Raises:
            ServerBusyError: If max sessions reached (a RuntimeError)
        """
        with self._lock:
            if len(self._sessions) >= self._max_sessions:
                # Try to clean up expired sessions first
                self._cleanup_expired_locked()

                if len(self._sessions) >= self._max_sessions:
                    raise ServerBusyError(
                        f"Maximum sessions ({self._max_sessions}) reached"
                    )

            session_id = str(uuid.uuid4())
            session = Session(
                session_id=session_id,
                client_address=client_address
            )

            self._sessions[session_id] = session

            if client_address not in self._sessions_by_address:
                self._sessions_by_address[client_address] = set()
            self._sessions_by_address[client_address].add(session_id)

            self._total_created += 1

            return session

    def get_session(self, session_id: str) -> Optional[Session]:
        """Get a session by ID."""
        with self._lock:
            return self._sessions.get(session_id)

    def get_sessions_by_address(self, address: tuple) -> list:
        """Get all sessions from a client address."""
        with self._lock:
            session_ids = self._sessions_by_address.get(address, set())
            return [self._sessions[sid] for sid in session_ids if sid in self._sessions]

    def get_sessions_by_user(self, username: str) -> list:
        """Get all sessions for a username."""
        with self._lock:
            return [
                s for s in self._sessions.values()
                if s.username == username
            ]

    def close_session(self, session_id: str) -> bool:
        """
        Close and remove a session.

        Args:
            session_id: Session to close

        Returns:
            True if session was closed
        """
        with self._lock:
            session = self._sessions.pop(session_id, None)
            if session:
                session.close()
                session.state = SessionState.CLOSED
                session._notify_closed()

                # Remove from address index
                if session.client_address in self._sessions_by_address:
                    self._sessions_by_address[session.client_address].discard(session_id)
                    if not self._sessions_by_address[session.client_address]:
                        del self._sessions_by_address[session.client_address]

                self._total_closed += 1
                return True
            return False

    def cleanup_expired(self) -> int:
        """
        Remove expired and idle sessions.

        Returns:
            Number of sessions cleaned up
        """
        with self._lock:
            return self._cleanup_expired_locked()

    def _cleanup_expired_locked(self) -> int:
        """Internal cleanup (must hold lock)."""
        now = datetime.now()
        expired = []

        for session_id, session in self._sessions.items():
            # AUD11-F1: expiry is idle-based, never age-based, and a session
            # serving a request is never expired. last_activity is stamped at
            # request start and completion (same points as the NET-5 clock).
            with session._lock:
                if session.in_flight > 0:
                    continue
                idle = (now - session.last_activity).total_seconds()
                state = session.state
            if idle > self._session_timeout:
                expired.append(session_id)
            elif idle > self._idle_timeout and state == SessionState.IDLE:
                expired.append(session_id)

        for session_id in expired:
            session = self._sessions.pop(session_id, None)
            if session:
                session.state = SessionState.CLOSED
                session._notify_closed()
                if session.client_address in self._sessions_by_address:
                    self._sessions_by_address[session.client_address].discard(session_id)
                self._total_closed += 1

        return len(expired)

    def get_active_count(self) -> int:
        """Get number of active sessions."""
        with self._lock:
            return len(self._sessions)

    def get_all_sessions(self) -> list:
        """Get info for all sessions."""
        with self._lock:
            return [s.get_info() for s in self._sessions.values()]

    def get_stats(self) -> Dict[str, Any]:
        """Get session manager statistics."""
        with self._lock:
            states = {}
            for session in self._sessions.values():
                state = session.state.value
                states[state] = states.get(state, 0) + 1

            return {
                'active_sessions': len(self._sessions),
                'max_sessions': self._max_sessions,
                'total_created': self._total_created,
                'total_closed': self._total_closed,
                'sessions_by_state': states,
                'unique_clients': len(self._sessions_by_address)
            }

    def kill_session(self, session_id: str, reason: str = "killed by admin") -> bool:
        """Forcibly terminate a session."""
        return self.close_session(session_id)

    def kill_user_sessions(self, username: str) -> int:
        """Kill all sessions for a user."""
        with self._lock:
            sessions = self.get_sessions_by_user(username)
            count = 0
            for session in sessions:
                if self.close_session(session.session_id):
                    count += 1
            return count
