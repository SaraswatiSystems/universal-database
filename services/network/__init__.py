"""
Network Module - Phase 15

Provides client-server architecture with wire protocol, TCP server,
connection pooling, and DB-API 2.0 client driver.

Also provides a general-purpose TCP transport layer for distributed
services (replication, Raft consensus, sharding).
"""

from .protocol import (
    WireProtocol,
    Message,
    MessageType,
    QueryMessage,
    ResultMessage,
    ErrorMessage,
    AuthMessage,
)
from .server import (
    DatabaseServer,
    ConnectionHandler,
    SessionManager,
    Session,
)
from .pool import (
    ConnectionPool,
    PooledConnection,
)
from .client import (
    Connection,
    Cursor,
    connect,
)
from .transport import (
    RPCMessage,
    TCPTransport,
    RPCClient,
    NetworkedReplicationTransport,
    NetworkedRaftTransport,
    NetworkedShardTransport,
)

__all__ = [
    # Protocol
    'WireProtocol',
    'Message',
    'MessageType',
    'QueryMessage',
    'ResultMessage',
    'ErrorMessage',
    'AuthMessage',
    # Server
    'DatabaseServer',
    'ConnectionHandler',
    'SessionManager',
    'Session',
    # Pool
    'ConnectionPool',
    'PooledConnection',
    # Client
    'Connection',
    'Cursor',
    'connect',
    # Transport (distributed services)
    'RPCMessage',
    'TCPTransport',
    'RPCClient',
    'NetworkedReplicationTransport',
    'NetworkedRaftTransport',
    'NetworkedShardTransport',
]
