"""
Wire Protocol Module - Phase 15

Binary protocol for client-server communication.
"""

from .messages import (
    Message,
    MessageType,
    QueryMessage,
    ResultMessage,
    QueryResponseMessage,
    ErrorMessage,
    AuthMessage,
    AuthResponseMessage,
    PingMessage,
    PongMessage,
    CloseMessage,
    PrepareMessage,
    PrepareResponseMessage,
    ExecuteMessage,
    ExecuteResponseMessage,
    TransactionMessage,
    TransactionResponseMessage,
)
from .wire import (
    WireProtocol,
    ProtocolError,
)
from .connection_pool import (
    ConnectionPool,
    PooledConnection,
    PoolExhaustedError,
)

__all__ = [
    'Message',
    'MessageType',
    'QueryMessage',
    'ResultMessage',
    'QueryResponseMessage',
    'ErrorMessage',
    'AuthMessage',
    'AuthResponseMessage',
    'PingMessage',
    'PongMessage',
    'CloseMessage',
    'PrepareMessage',
    'PrepareResponseMessage',
    'ExecuteMessage',
    'ExecuteResponseMessage',
    'TransactionMessage',
    'TransactionResponseMessage',
    'WireProtocol',
    'ProtocolError',
    'ConnectionPool',
    'PooledConnection',
    'PoolExhaustedError',
]
