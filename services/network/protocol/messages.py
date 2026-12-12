"""
Protocol Messages - Phase 15

Defines message types for client-server communication.
"""

import math
from dataclasses import dataclass, field
from enum import IntEnum
from typing import Any, Dict, List, Optional, Union
import json
import struct
import hashlib


class MessageType(IntEnum):
    """Message type codes."""
    # Authentication
    AUTH = 0x01
    AUTH_RESPONSE = 0x02
    AUTH_OK = 0x03
    AUTH_ERROR = 0x04
    SCRAM_CLIENT_FIRST = 0x05
    SCRAM_SERVER_FIRST = 0x06
    SCRAM_CLIENT_FINAL = 0x07
    SCRAM_SERVER_FINAL = 0x08

    # Queries
    QUERY = 0x10
    QUERY_RESULT = 0x11
    QUERY_RESPONSE = 0x11  # Alias for QUERY_RESULT
    QUERY_ERROR = 0x12
    ERROR = 0x12  # Alias for QUERY_ERROR

    # Prepared statements
    PREPARE = 0x20
    PREPARE_RESPONSE = 0x22
    EXECUTE = 0x21
    EXECUTE_RESPONSE = 0x23

    # Transactions
    BEGIN = 0x30
    COMMIT = 0x31
    ROLLBACK = 0x32
    TXN_OK = 0x33
    TXN_ERROR = 0x34
    TRANSACTION = 0x35
    TRANSACTION_RESPONSE = 0x36

    # Connection
    PING = 0x40
    PONG = 0x41
    CLOSE = 0x42
    CLOSE_ACK = 0x43

    # Metadata
    GET_TABLES = 0x50
    GET_COLUMNS = 0x51
    METADATA_RESULT = 0x52


@dataclass
class Message:
    """Base message class."""
    msg_type: MessageType = field(default=None)
    request_id: int = 0

    @property
    def message_type(self) -> MessageType:
        """Message type (subclasses override; base returns the raw msg_type)."""
        return self.msg_type

    def to_bytes(self) -> bytes:
        """Serialize message to bytes."""
        payload = self._get_payload()
        payload_bytes = json.dumps(payload).encode('utf-8')

        # Header: type (1 byte) + request_id (4 bytes) + length (4 bytes)
        header = struct.pack(
            '>BII',  # Big-endian: byte, uint32, uint32
            self.msg_type.value,
            self.request_id,
            len(payload_bytes)
        )

        return header + payload_bytes

    def _get_payload(self) -> Dict[str, Any]:
        """Get payload for serialization. Override in subclasses."""
        return {}

    @classmethod
    def from_bytes(cls, data: bytes) -> 'Message':
        """Deserialize message from bytes."""
        if len(data) < 9:  # Minimum header size
            raise ValueError("Message too short")

        msg_type_val, request_id, length = struct.unpack('>BII', data[:9])
        msg_type = MessageType(msg_type_val)
        payload_bytes = data[9:9+length]
        payload = json.loads(payload_bytes.decode('utf-8')) if payload_bytes else {}

        return cls._create_message(msg_type, request_id, payload)

    @classmethod
    def _create_message(
        cls,
        msg_type: MessageType,
        request_id: int,
        payload: Dict[str, Any]
    ) -> 'Message':
        """Factory method to create specific message types."""
        type_map = {
            MessageType.AUTH: AuthMessage,
            MessageType.AUTH_RESPONSE: AuthResponseMessage,
            MessageType.SCRAM_CLIENT_FIRST: ScramClientFirstMessage,
            MessageType.SCRAM_SERVER_FIRST: ScramServerFirstMessage,
            MessageType.SCRAM_CLIENT_FINAL: ScramClientFinalMessage,
            MessageType.SCRAM_SERVER_FINAL: ScramServerFinalMessage,
            MessageType.QUERY: QueryMessage,
            MessageType.QUERY_RESULT: ResultMessage,
            MessageType.QUERY_ERROR: ErrorMessage,
            MessageType.PING: PingMessage,
            MessageType.PONG: PongMessage,
            MessageType.CLOSE: CloseMessage,
            MessageType.PREPARE: PrepareMessage,
            MessageType.PREPARE_RESPONSE: PrepareResponseMessage,
            MessageType.EXECUTE: ExecuteMessage,
            MessageType.EXECUTE_RESPONSE: ExecuteResponseMessage,
            MessageType.TRANSACTION: TransactionMessage,
            MessageType.TRANSACTION_RESPONSE: TransactionResponseMessage,
        }

        msg_class = type_map.get(msg_type, Message)
        return msg_class._from_payload(msg_type, request_id, payload)

    @classmethod
    def _from_payload(
        cls,
        msg_type: MessageType,
        request_id: int,
        payload: Dict[str, Any]
    ) -> 'Message':
        """Create message from payload. Override in subclasses."""
        return cls(msg_type=msg_type, request_id=request_id)


@dataclass
class AuthMessage(Message):
    """Authentication request message."""
    username: str = ""
    password_hash: str = ""
    database: str = ""
    protocol_version: int = 1

    def __post_init__(self):
        self.msg_type = MessageType.AUTH

    @property
    def message_type(self) -> MessageType:
        return self.msg_type

    @property
    def password(self) -> str:
        """Alias for password_hash for compatibility."""
        return self.password_hash

    @password.setter
    def password(self, value: str) -> None:
        self.password_hash = value

    def _get_payload(self) -> Dict[str, Any]:
        return {
            "username": self.username,
            "password_hash": self.password_hash,
            "database": self.database,
            "protocol_version": self.protocol_version,
        }

    @classmethod
    def _from_payload(cls, msg_type, request_id, payload):
        return cls(
            request_id=request_id,
            username=payload.get("username", ""),
            password_hash=payload.get("password_hash", payload.get("password", "")),
            database=payload.get("database", ""),
            protocol_version=payload.get("protocol_version", 1),
        )

    @staticmethod
    def hash_password(password: str, salt: str = "") -> str:
        """Hash password for transmission."""
        return hashlib.sha256((password + salt).encode()).hexdigest()


@dataclass
class AuthResponseMessage(Message):
    """Authentication response message."""
    success: bool = False
    session_id: str = ""
    error_message: str = ""
    error_code: str = ""
    server_version: str = "1.0.0"
    capabilities: List[str] = field(default_factory=list)

    def __post_init__(self):
        self.msg_type = MessageType.AUTH_RESPONSE

    @property
    def message_type(self) -> MessageType:
        return self.msg_type

    def _get_payload(self) -> Dict[str, Any]:
        return {
            "success": self.success,
            "session_id": self.session_id,
            "error_message": self.error_message,
            "error_code": self.error_code,
            "server_version": self.server_version,
            "capabilities": self.capabilities,
        }

    @classmethod
    def _from_payload(cls, msg_type, request_id, payload):
        return cls(
            request_id=request_id,
            success=payload.get("success", False),
            session_id=payload.get("session_id", ""),
            error_message=payload.get("error_message", ""),
            error_code=payload.get("error_code", ""),
            server_version=payload.get("server_version", "1.0.0"),
            capabilities=payload.get("capabilities", []),
        )


def _scram_message(name: str, mtype: MessageType, fields: Dict[str, Any], doc: str) -> type:
    """Build a simple JSON-payload SCRAM message dataclass."""
    def __post_init__(self):
        self.msg_type = mtype

    def _get_payload(self) -> Dict[str, Any]:
        return {k: getattr(self, k) for k in fields}

    @classmethod
    def _from_payload(cls, msg_type, request_id, payload):
        kw = {k: payload.get(k, d) for k, d in fields.items()}
        return cls(request_id=request_id, **kw)

    ns = {
        "__annotations__": {k: type(d) for k, d in fields.items()},
        "__post_init__": __post_init__,
        "message_type": property(lambda self: self.msg_type),
        "_get_payload": _get_payload,
        "_from_payload": _from_payload,
        "__doc__": doc,
        "__module__": __name__,
    }
    ns.update(fields)
    return dataclass(type(name, (Message,), ns))


ScramClientFirstMessage = _scram_message(
    "ScramClientFirstMessage", MessageType.SCRAM_CLIENT_FIRST,
    {"user": "", "database": "", "cnonce": ""}, "SCRAM client-first.")
ScramServerFirstMessage = _scram_message(
    "ScramServerFirstMessage", MessageType.SCRAM_SERVER_FIRST,
    {"nonce": "", "salt_b64": "", "iterations": 0}, "SCRAM server-first.")
ScramClientFinalMessage = _scram_message(
    "ScramClientFinalMessage", MessageType.SCRAM_CLIENT_FINAL,
    {"nonce": "", "proof_b64": "", "channel_binding": "c=biws"}, "SCRAM client-final.")
ScramServerFinalMessage = _scram_message(
    "ScramServerFinalMessage", MessageType.SCRAM_SERVER_FINAL,
    {"server_sig_b64": "", "success": False, "session_id": "",
     "error_code": "", "error_message": "", "server_version": "1.0.0"},
    "SCRAM server-final.")


@dataclass
class QueryMessage(Message):
    """SQL query message."""
    query: str = ""
    parameters: Union[List[Any], Dict[str, Any]] = field(default_factory=dict)
    fetch_size: int = 0  # 0 = fetch all
    timeout_s: Optional[float] = None  # per-request deadline (NET-4); None = none

    def __post_init__(self):
        self.msg_type = MessageType.QUERY

    @property
    def message_type(self) -> MessageType:
        return self.msg_type

    def _get_payload(self) -> Dict[str, Any]:
        return {
            "query": self.query,
            "parameters": self.parameters,
            "fetch_size": self.fetch_size,
            **({"timeout_s": self.timeout_s} if self.timeout_s is not None else {}),
        }

    @classmethod
    def _from_payload(cls, msg_type, request_id, payload):
        return cls(
            request_id=request_id,
            query=payload.get("query", ""),
            parameters=payload.get("parameters", {}),
            fetch_size=payload.get("fetch_size", 0),
            timeout_s=payload.get("timeout_s"),
        )


# Fixed refusal text for non-finite numbers (never echoes input; AUD16-10-F2).
NON_FINITE_MESSAGE = "non-finite number (NaN or Infinity) not allowed in parameters"


def contains_non_finite(value: Any, _depth: int = 0) -> bool:
    """Return True if ``value`` (decoded JSON) holds a NaN or infinite float.

    Checked after decode, per field, so other fields (e.g. ``timeout_s``) keep
    their own errors. JSON decodes ``NaN``/``Infinity`` and overflowing
    literals such as ``1e999`` to non-finite floats; all are caught here.
    Nesting beyond 100 levels is treated as non-finite (fail closed).
    """
    if _depth > 100:
        return True
    if isinstance(value, float):
        return not math.isfinite(value)
    if isinstance(value, dict):
        return any(contains_non_finite(v, _depth + 1) for v in value.values())
    if isinstance(value, (list, tuple)):
        return any(contains_non_finite(v, _depth + 1) for v in value)
    return False


# Upper bound for a client-requested per-query deadline (seconds).
MAX_QUERY_TIMEOUT_S = 3600.0


def validate_timeout_s(value: Any, max_s: float = MAX_QUERY_TIMEOUT_S) -> Optional[float]:
    """Validate a query ``timeout_s`` field.

    Args:
        value: None (no deadline) or a number with 0 < value <= max_s.
        max_s: Server maximum.

    Returns:
        The deadline as float, or None.

    Raises:
        ValueError: if the value is not a finite number in (0, max_s].
    """
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError("timeout_s must be a number")
    v = float(value)
    if not math.isfinite(v) or v <= 0 or v > max_s:
        raise ValueError(f"timeout_s must be finite and in (0, {max_s:g}]")
    return v


@dataclass
class ResultMessage(Message):
    """Query result message."""
    success: bool = True
    columns: List[str] = field(default_factory=list)
    rows: List[Any] = field(default_factory=list)  # List of dicts or lists
    row_count: int = 0
    affected_rows: int = 0
    has_more: bool = False
    execution_time_ms: float = 0.0
    error_message: str = ""
    error_code: str = ""

    def __post_init__(self):
        self.msg_type = MessageType.QUERY_RESULT

    @property
    def message_type(self) -> MessageType:
        return self.msg_type

    def _get_payload(self) -> Dict[str, Any]:
        return {
            "success": self.success,
            "columns": self.columns,
            "rows": self.rows,
            "row_count": self.row_count,
            "affected_rows": self.affected_rows,
            "has_more": self.has_more,
            "execution_time_ms": self.execution_time_ms,
            "error_message": self.error_message,
            "error_code": self.error_code,
        }

    @classmethod
    def _from_payload(cls, msg_type, request_id, payload):
        return cls(
            request_id=request_id,
            success=payload.get("success", True),
            columns=payload.get("columns", []),
            rows=payload.get("rows", []),
            row_count=payload.get("row_count", 0),
            affected_rows=payload.get("affected_rows", 0),
            has_more=payload.get("has_more", False),
            execution_time_ms=payload.get("execution_time_ms", 0.0),
            error_message=payload.get("error_message", ""),
            error_code=payload.get("error_code", ""),
        )


@dataclass
class ErrorMessage(Message):
    """Error message."""
    error_code: str = ""
    error_message: str = ""
    sql_state: str = ""
    details: Dict[str, Any] = field(default_factory=dict)

    def __post_init__(self):
        self.msg_type = MessageType.QUERY_ERROR

    @property
    def message_type(self) -> MessageType:
        return self.msg_type

    def _get_payload(self) -> Dict[str, Any]:
        return {
            "error_code": self.error_code,
            "error_message": self.error_message,
            "sql_state": self.sql_state,
            "details": self.details,
        }

    @classmethod
    def _from_payload(cls, msg_type, request_id, payload):
        return cls(
            request_id=request_id,
            error_code=payload.get("error_code", ""),
            error_message=payload.get("error_message", ""),
            sql_state=payload.get("sql_state", ""),
            details=payload.get("details", {}),
        )


@dataclass
class PingMessage(Message):
    """Ping message for connection keep-alive."""
    timestamp: float = 0.0
    data: str = ""

    def __post_init__(self):
        self.msg_type = MessageType.PING

    @property
    def message_type(self) -> MessageType:
        return self.msg_type

    def _get_payload(self) -> Dict[str, Any]:
        return {"timestamp": self.timestamp, "data": self.data}

    @classmethod
    def _from_payload(cls, msg_type, request_id, payload):
        return cls(
            request_id=request_id,
            timestamp=payload.get("timestamp", 0.0),
            data=payload.get("data", ""),
        )


@dataclass
class PongMessage(Message):
    """Pong response to ping."""
    timestamp: float = 0.0
    server_time: float = 0.0
    echo_data: str = ""

    def __post_init__(self):
        self.msg_type = MessageType.PONG

    @property
    def message_type(self) -> MessageType:
        return self.msg_type

    def _get_payload(self) -> Dict[str, Any]:
        return {
            "timestamp": self.timestamp,
            "server_time": self.server_time,
            "echo_data": self.echo_data,
        }

    @classmethod
    def _from_payload(cls, msg_type, request_id, payload):
        return cls(
            request_id=request_id,
            timestamp=payload.get("timestamp", 0.0),
            server_time=payload.get("server_time", 0.0),
            echo_data=payload.get("echo_data", ""),
        )


@dataclass
class CloseMessage(Message):
    """Connection close message."""
    reason: str = ""

    def __post_init__(self):
        self.msg_type = MessageType.CLOSE

    @property
    def message_type(self) -> MessageType:
        return self.msg_type

    def _get_payload(self) -> Dict[str, Any]:
        return {"reason": self.reason}

    @classmethod
    def _from_payload(cls, msg_type, request_id, payload):
        return cls(
            request_id=request_id,
            reason=payload.get("reason", ""),
        )


# Alias for compatibility
QueryResponseMessage = ResultMessage


@dataclass
class PrepareMessage(Message):
    """Prepared statement creation request."""
    statement_id: str = ""
    query: str = ""
    timestamp: float = 0.0

    def __post_init__(self):
        self.msg_type = MessageType.PREPARE

    @property
    def message_type(self) -> MessageType:
        return self.msg_type

    def _get_payload(self) -> Dict[str, Any]:
        return {
            "statement_id": self.statement_id,
            "query": self.query,
            "timestamp": self.timestamp,
        }

    @classmethod
    def _from_payload(cls, msg_type, request_id, payload):
        return cls(
            request_id=request_id,
            statement_id=payload.get("statement_id", ""),
            query=payload.get("query", ""),
            timestamp=payload.get("timestamp", 0.0),
        )


@dataclass
class PrepareResponseMessage(Message):
    """Prepared statement response."""
    success: bool = False
    statement_id: str = ""
    error_message: str = ""
    error_code: str = ""

    def __post_init__(self):
        self.msg_type = MessageType.PREPARE_RESPONSE

    @property
    def message_type(self) -> MessageType:
        return self.msg_type

    def _get_payload(self) -> Dict[str, Any]:
        return {
            "success": self.success,
            "statement_id": self.statement_id,
            "error_message": self.error_message,
            "error_code": self.error_code,
        }

    @classmethod
    def _from_payload(cls, msg_type, request_id, payload):
        return cls(
            request_id=request_id,
            success=payload.get("success", False),
            statement_id=payload.get("statement_id", ""),
            error_message=payload.get("error_message", ""),
            error_code=payload.get("error_code", ""),
        )


@dataclass
class ExecuteMessage(Message):
    """Execute prepared statement."""
    statement_id: str = ""
    parameters: Dict[str, Any] = field(default_factory=dict)
    timeout_s: Optional[float] = None  # per-request deadline (NET-4); None = none
    fetch_size: int = 0  # NETC-7: >0 streams rows as QUERY_RESULT frames

    def __post_init__(self):
        self.msg_type = MessageType.EXECUTE

    @property
    def message_type(self) -> MessageType:
        return self.msg_type

    def _get_payload(self) -> Dict[str, Any]:
        return {
            "statement_id": self.statement_id,
            "parameters": self.parameters,
            # Omitted when unset: old servers and clients see the same payload.
            **({"timeout_s": self.timeout_s} if self.timeout_s is not None else {}),
            # Omitted when 0: old servers see the same payload.
            **({"fetch_size": self.fetch_size} if self.fetch_size else {}),
        }

    @classmethod
    def _from_payload(cls, msg_type, request_id, payload):
        return cls(
            request_id=request_id,
            statement_id=payload.get("statement_id", ""),
            parameters=payload.get("parameters", {}),
            timeout_s=payload.get("timeout_s"),
            fetch_size=payload.get("fetch_size", 0),
        )


@dataclass
class ExecuteResponseMessage(Message):
    """Execute response."""
    success: bool = False
    statement_id: str = ""
    rows: Optional[List[Dict[str, Any]]] = None
    row_count: int = 0
    affected_rows: int = 0
    error_message: str = ""
    error_code: str = ""
    columns: List[str] = field(default_factory=list)  # NETC-6

    def __post_init__(self):
        self.msg_type = MessageType.EXECUTE_RESPONSE

    @property
    def message_type(self) -> MessageType:
        return self.msg_type

    def _get_payload(self) -> Dict[str, Any]:
        return {
            "success": self.success,
            "statement_id": self.statement_id,
            "rows": self.rows,
            "row_count": self.row_count,
            "affected_rows": self.affected_rows,
            "error_message": self.error_message,
            "error_code": self.error_code,
            **({"columns": self.columns} if self.columns else {}),
        }

    @classmethod
    def _from_payload(cls, msg_type, request_id, payload):
        return cls(
            request_id=request_id,
            success=payload.get("success", False),
            statement_id=payload.get("statement_id", ""),
            rows=payload.get("rows"),
            row_count=payload.get("row_count", 0),
            affected_rows=payload.get("affected_rows", 0),
            error_message=payload.get("error_message", ""),
            error_code=payload.get("error_code", ""),
            columns=payload.get("columns") or [],
        )


@dataclass
class TransactionMessage(Message):
    """Transaction control message."""
    action: str = ""  # begin, commit, rollback

    def __post_init__(self):
        self.msg_type = MessageType.TRANSACTION

    @property
    def message_type(self) -> MessageType:
        return self.msg_type

    def _get_payload(self) -> Dict[str, Any]:
        return {"action": self.action}

    @classmethod
    def _from_payload(cls, msg_type, request_id, payload):
        return cls(
            request_id=request_id,
            action=payload.get("action", ""),
        )


@dataclass
class TransactionResponseMessage(Message):
    """Transaction response."""
    success: bool = False
    action: str = ""
    transaction_id: Optional[str] = None
    error_message: str = ""
    error_code: str = ""

    def __post_init__(self):
        self.msg_type = MessageType.TRANSACTION_RESPONSE

    @property
    def message_type(self) -> MessageType:
        return self.msg_type

    def _get_payload(self) -> Dict[str, Any]:
        return {
            "success": self.success,
            "action": self.action,
            "transaction_id": self.transaction_id,
            "error_message": self.error_message,
            "error_code": self.error_code,
        }

    @classmethod
    def _from_payload(cls, msg_type, request_id, payload):
        return cls(
            request_id=request_id,
            success=payload.get("success", False),
            action=payload.get("action", ""),
            transaction_id=payload.get("transaction_id"),
            error_message=payload.get("error_message", ""),
            error_code=payload.get("error_code", ""),
        )
