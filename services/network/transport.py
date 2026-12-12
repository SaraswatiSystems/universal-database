"""TCP Transport Layer for distributed database services.

Provides a simple, pure-Python TCP server and client for RPC communication
between nodes. Uses JSON-over-TCP with length-prefix framing.

Wire format: [4-byte big-endian length][JSON payload bytes]
"""

import json
import socket
import struct
import threading
import time
from typing import Any, Callable, Dict, List, Optional, Tuple


class RPCMessage:
    """A single RPC request or response."""
    def __init__(self, method: str, params: Dict[str, Any] = None,
                 msg_id: str = None, is_response: bool = False,
                 result: Any = None, error: str = None):
        self.method = method
        self.params = params or {}
        self.msg_id = msg_id or str(time.monotonic_ns())
        self.is_response = is_response
        self.result = result
        self.error = error

    def to_bytes(self) -> bytes:
        """Serialize the message to length-prefixed JSON bytes."""
        payload = json.dumps({
            'method': self.method, 'params': self.params,
            'msg_id': self.msg_id, 'is_response': self.is_response,
            'result': self.result, 'error': self.error,
        }).encode('utf-8')
        return struct.pack('>I', len(payload)) + payload

    @classmethod
    def from_bytes(cls, data: bytes) -> 'RPCMessage':
        """Deserialize a message from JSON bytes (without length prefix)."""
        d = json.loads(data.decode('utf-8'))
        return cls(**d)


class TCPTransport:
    """TCP server that accepts connections and dispatches RPC calls.

    Args:
        host: Bind address for the server socket.
        port: Bind port. Use 0 for OS-assigned ephemeral port.
    """

    def __init__(self, host: str = '127.0.0.1', port: int = 0):
        self._host = host
        self._port = port
        self._handlers: Dict[str, Callable] = {}
        self._server_socket: Optional[socket.socket] = None
        self._running = False
        self._accept_thread: Optional[threading.Thread] = None
        self._connections: List[socket.socket] = []
        self._stats = {'messages_sent': 0, 'messages_received': 0, 'errors': 0,
                       'connections_accepted': 0, 'bytes_sent': 0, 'bytes_received': 0}
        self._lock = threading.Lock()

    @property
    def address(self) -> Tuple[str, int]:
        """Return the bound (host, port) of the server socket."""
        if self._server_socket:
            return self._server_socket.getsockname()
        return (self._host, self._port)

    def register_handler(self, method: str, handler: Callable) -> None:
        """Register an RPC method handler.

        Args:
            method: The RPC method name.
            handler: Callable that takes a params dict and returns a result.
        """
        self._handlers[method] = handler

    def start(self) -> Tuple[str, int]:
        """Start the TCP server and begin accepting connections.

        Returns:
            Tuple of (host, port) the server is bound to.
        """
        self._server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._server_socket.bind((self._host, self._port))
        self._server_socket.listen(16)
        self._server_socket.settimeout(1.0)
        self._running = True
        self._accept_thread = threading.Thread(target=self._accept_loop, daemon=True)
        self._accept_thread.start()
        return self._server_socket.getsockname()

    def stop(self) -> None:
        """Stop the server and close all connections."""
        self._running = False
        for conn in self._connections:
            try:
                conn.close()
            except Exception:
                pass
        self._connections.clear()
        if self._server_socket:
            try:
                self._server_socket.close()
            except Exception:
                pass
            self._server_socket = None
        if self._accept_thread:
            self._accept_thread.join(timeout=3)

    def _accept_loop(self) -> None:
        """Accept incoming connections in a loop."""
        while self._running:
            try:
                conn, addr = self._server_socket.accept()
                with self._lock:
                    self._connections.append(conn)
                    self._stats['connections_accepted'] += 1
                t = threading.Thread(target=self._handle_connection, args=(conn,), daemon=True)
                t.start()
            except socket.timeout:
                continue
            except OSError:
                break

    def _handle_connection(self, conn: socket.socket) -> None:
        """Handle a single client connection, reading and dispatching messages."""
        try:
            conn.settimeout(30.0)
            while self._running:
                msg = self._recv_message(conn)
                if msg is None:
                    break
                self._stats['messages_received'] += 1
                response = self._dispatch(msg)
                data = response.to_bytes()
                conn.sendall(data)
                self._stats['messages_sent'] += 1
                self._stats['bytes_sent'] += len(data)
        except (ConnectionError, OSError, socket.timeout):
            self._stats['errors'] += 1
        finally:
            try:
                conn.close()
            except Exception:
                pass
            with self._lock:
                if conn in self._connections:
                    self._connections.remove(conn)

    def _recv_message(self, conn: socket.socket) -> Optional[RPCMessage]:
        """Read a length-prefixed message from a connection.

        Returns:
            The decoded RPCMessage, or None if the connection was closed.
        """
        header = self._recv_exact(conn, 4)
        if header is None:
            return None
        length = struct.unpack('>I', header)[0]
        if length > 16 * 1024 * 1024:  # 16MB max
            return None
        payload = self._recv_exact(conn, length)
        if payload is None:
            return None
        self._stats['bytes_received'] += 4 + length
        return RPCMessage.from_bytes(payload)

    @staticmethod
    def _recv_exact(conn: socket.socket, n: int) -> Optional[bytes]:
        """Read exactly n bytes from a socket.

        Returns:
            The bytes read, or None if the connection was closed.
        """
        data = bytearray()
        while len(data) < n:
            chunk = conn.recv(n - len(data))
            if not chunk:
                return None
            data.extend(chunk)
        return bytes(data)

    def _dispatch(self, msg: RPCMessage) -> RPCMessage:
        """Dispatch an incoming RPC message to the registered handler."""
        handler = self._handlers.get(msg.method)
        if handler is None:
            return RPCMessage(method=msg.method, msg_id=msg.msg_id,
                              is_response=True, error=f"Unknown method: {msg.method}")
        try:
            result = handler(msg.params)
            return RPCMessage(method=msg.method, msg_id=msg.msg_id,
                              is_response=True, result=result)
        except Exception as e:
            return RPCMessage(method=msg.method, msg_id=msg.msg_id,
                              is_response=True, error=str(e))

    def get_stats(self) -> Dict[str, Any]:
        """Return server statistics.

        Returns:
            Dict with message counts, byte counts, error counts, etc.
        """
        return dict(self._stats)


class RPCClient:
    """Client for making RPC calls to a TCPTransport server.

    Args:
        host: Server host to connect to.
        port: Server port to connect to.
        timeout: Socket timeout in seconds.
    """

    def __init__(self, host: str, port: int, timeout: float = 5.0):
        self._host = host
        self._port = port
        self._timeout = timeout
        self._conn: Optional[socket.socket] = None
        self._lock = threading.Lock()

    def connect(self) -> None:
        """Establish a TCP connection to the server."""
        self._conn = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._conn.settimeout(self._timeout)
        self._conn.connect((self._host, self._port))

    def call(self, method: str, params: Dict[str, Any] = None) -> Any:
        """Make a synchronous RPC call.

        Args:
            method: The RPC method name to invoke.
            params: Parameters to pass to the method.

        Returns:
            The result from the server handler.

        Raises:
            ConnectionError: If the connection fails.
            RuntimeError: If the server returns an error.
        """
        with self._lock:
            if self._conn is None:
                self.connect()
            msg = RPCMessage(method=method, params=params or {})
            data = msg.to_bytes()
            try:
                self._conn.sendall(data)
                response = self._recv_response()
            except (ConnectionError, OSError, socket.timeout) as e:
                self.close()
                raise ConnectionError(f"RPC call to {self._host}:{self._port} failed: {e}")
            if response.error:
                raise RuntimeError(f"RPC error: {response.error}")
            return response.result

    def _recv_response(self) -> RPCMessage:
        """Read a length-prefixed response from the server."""
        header = self._recv_exact(4)
        length = struct.unpack('>I', header)[0]
        payload = self._recv_exact(length)
        return RPCMessage.from_bytes(payload)

    def _recv_exact(self, n: int) -> bytes:
        """Read exactly n bytes from the connection.

        Raises:
            ConnectionError: If the connection is closed before all bytes are read.
        """
        data = bytearray()
        while len(data) < n:
            chunk = self._conn.recv(n - len(data))
            if not chunk:
                raise ConnectionError("Connection closed")
            data.extend(chunk)
        return bytes(data)

    def close(self) -> None:
        """Close the connection."""
        if self._conn:
            try:
                self._conn.close()
            except Exception:
                pass
            self._conn = None

    def __del__(self):
        self.close()


class NetworkedReplicationTransport:
    """Network transport adapter for the replication service.

    Wraps TCPTransport + RPCClient to provide real network
    replication of WAL entries to follower nodes.
    """

    def __init__(self):
        self._server: Optional[TCPTransport] = None
        self._clients: Dict[str, RPCClient] = {}
        self._stats = {'entries_sent': 0, 'entries_received': 0,
                       'acks_received': 0, 'send_errors': 0}

    def start_server(self, host: str = '127.0.0.1', port: int = 0) -> Tuple[str, int]:
        """Start the replication server.

        Args:
            host: Bind address.
            port: Bind port (0 for ephemeral).

        Returns:
            Tuple of (host, port) the server is listening on.
        """
        self._server = TCPTransport(host, port)
        return self._server.start()

    def register_handler(self, method: str, handler: Callable) -> None:
        """Register an RPC handler on the server.

        Args:
            method: The RPC method name.
            handler: Callable that processes incoming requests.
        """
        if self._server:
            self._server.register_handler(method, handler)

    def add_follower(self, follower_id: str, host: str, port: int) -> None:
        """Connect to a follower node.

        Args:
            follower_id: Unique identifier for the follower.
            host: Follower's host address.
            port: Follower's port.
        """
        client = RPCClient(host, port)
        client.connect()
        self._clients[follower_id] = client

    def remove_follower(self, follower_id: str) -> None:
        """Disconnect from a follower node.

        Args:
            follower_id: The follower to disconnect.
        """
        client = self._clients.pop(follower_id, None)
        if client:
            client.close()

    def send_to_follower(self, follower_id: str, method: str,
                         params: Dict[str, Any]) -> Any:
        """Send an RPC call to a specific follower.

        Args:
            follower_id: Target follower identifier.
            method: RPC method name.
            params: Parameters for the call.

        Returns:
            The result from the follower.

        Raises:
            ValueError: If the follower is unknown.
        """
        client = self._clients.get(follower_id)
        if not client:
            raise ValueError(f"Unknown follower: {follower_id}")
        try:
            result = client.call(method, params)
            self._stats['entries_sent'] += 1
            self._stats['acks_received'] += 1
            return result
        except Exception:
            self._stats['send_errors'] += 1
            raise

    def broadcast(self, method: str, params: Dict[str, Any]) -> Dict[str, Any]:
        """Broadcast an RPC call to all connected followers.

        Args:
            method: RPC method name.
            params: Parameters for the call.

        Returns:
            Dict mapping follower_id to result (or error dict).
        """
        results = {}
        for fid, client in self._clients.items():
            try:
                results[fid] = client.call(method, params)
                self._stats['entries_sent'] += 1
                self._stats['acks_received'] += 1
            except Exception as e:
                results[fid] = {'error': str(e)}
                self._stats['send_errors'] += 1
        return results

    def stop(self) -> None:
        """Stop the server and disconnect all followers."""
        for client in self._clients.values():
            client.close()
        self._clients.clear()
        if self._server:
            self._server.stop()

    def get_stats(self) -> Dict[str, Any]:
        """Return replication transport statistics.

        Returns:
            Dict with entry counts, ack counts, error counts, and
            the number of connected followers.
        """
        stats = dict(self._stats)
        stats['followers_connected'] = len(self._clients)
        if self._server:
            stats.update(self._server.get_stats())
        return stats


class NetworkedRaftTransport:
    """Network transport adapter for the Raft consensus protocol.

    Provides RequestVote and AppendEntries RPCs over TCP.
    """

    def __init__(self):
        self._server: Optional[TCPTransport] = None
        self._peers: Dict[str, RPCClient] = {}
        self._stats = {'votes_sent': 0, 'votes_received': 0,
                       'append_sent': 0, 'append_received': 0, 'rpc_errors': 0}

    def start_server(self, host: str = '127.0.0.1', port: int = 0) -> Tuple[str, int]:
        """Start the Raft RPC server.

        Args:
            host: Bind address.
            port: Bind port (0 for ephemeral).

        Returns:
            Tuple of (host, port) the server is listening on.
        """
        self._server = TCPTransport(host, port)
        return self._server.start()

    def register_handler(self, method: str, handler: Callable) -> None:
        """Register an RPC handler on the server.

        Args:
            method: The RPC method name.
            handler: Callable that processes incoming requests.
        """
        if self._server:
            self._server.register_handler(method, handler)

    def add_peer(self, peer_id: str, host: str, port: int) -> None:
        """Connect to a Raft peer node.

        Args:
            peer_id: Unique identifier for the peer.
            host: Peer's host address.
            port: Peer's port.
        """
        client = RPCClient(host, port)
        client.connect()
        self._peers[peer_id] = client

    def remove_peer(self, peer_id: str) -> None:
        """Disconnect from a Raft peer node.

        Args:
            peer_id: The peer to disconnect.
        """
        client = self._peers.pop(peer_id, None)
        if client:
            client.close()

    def request_vote(self, peer_id: str, params: Dict[str, Any]) -> Dict[str, Any]:
        """Send a RequestVote RPC to a peer.

        Args:
            peer_id: Target peer identifier.
            params: Vote request parameters (term, candidate_id, etc.).

        Returns:
            Vote response from the peer.

        Raises:
            ValueError: If the peer is unknown.
        """
        client = self._peers.get(peer_id)
        if not client:
            raise ValueError(f"Unknown peer: {peer_id}")
        try:
            result = client.call('request_vote', params)
            self._stats['votes_sent'] += 1
            return result
        except Exception:
            self._stats['rpc_errors'] += 1
            raise

    def append_entries(self, peer_id: str, params: Dict[str, Any]) -> Dict[str, Any]:
        """Send an AppendEntries RPC to a peer.

        Args:
            peer_id: Target peer identifier.
            params: Append entries parameters (term, entries, etc.).

        Returns:
            Append entries response from the peer.

        Raises:
            ValueError: If the peer is unknown.
        """
        client = self._peers.get(peer_id)
        if not client:
            raise ValueError(f"Unknown peer: {peer_id}")
        try:
            result = client.call('append_entries', params)
            self._stats['append_sent'] += 1
            return result
        except Exception:
            self._stats['rpc_errors'] += 1
            raise

    def install_snapshot(self, peer_id: str, params: Dict[str, Any]) -> Dict[str, Any]:
        """Send an InstallSnapshot RPC to a peer (optional Raft RPC).

        Args:
            peer_id: Target peer identifier.
            params: Snapshot parameters (see RaftNode.install_snapshot_to_dict).

        Returns:
            InstallSnapshot response from the peer.

        Raises:
            ValueError: If the peer is unknown.
        """
        client = self._peers.get(peer_id)
        if not client:
            raise ValueError(f"Unknown peer: {peer_id}")
        try:
            result = client.call('install_snapshot', params)
            self._stats['snapshot_sent'] = self._stats.get('snapshot_sent', 0) + 1
            return result
        except Exception:
            self._stats['rpc_errors'] += 1
            raise

    def broadcast_append_entries(self, params: Dict[str, Any]) -> Dict[str, Any]:
        """Broadcast AppendEntries to all connected peers.

        Args:
            params: Append entries parameters.

        Returns:
            Dict mapping peer_id to result (or error dict).
        """
        results = {}
        for pid, client in self._peers.items():
            try:
                results[pid] = client.call('append_entries', params)
                self._stats['append_sent'] += 1
            except Exception as e:
                results[pid] = {'error': str(e)}
                self._stats['rpc_errors'] += 1
        return results

    def stop(self) -> None:
        """Stop the server and disconnect all peers."""
        for client in self._peers.values():
            client.close()
        self._peers.clear()
        if self._server:
            self._server.stop()

    def get_stats(self) -> Dict[str, Any]:
        """Return Raft transport statistics.

        Returns:
            Dict with vote counts, append counts, error counts,
            and the number of connected peers.
        """
        stats = dict(self._stats)
        stats['peers_connected'] = len(self._peers)
        if self._server:
            stats.update(self._server.get_stats())
        return stats


class NetworkedShardTransport:
    """Network transport for cross-shard queries and data migration."""

    def __init__(self):
        self._server: Optional[TCPTransport] = None
        self._shard_clients: Dict[str, RPCClient] = {}
        self._stats = {'queries_sent': 0, 'data_transferred_bytes': 0, 'migration_count': 0}

    def start_server(self, host: str = '127.0.0.1', port: int = 0) -> Tuple[str, int]:
        """Start the shard transport server.

        Args:
            host: Bind address.
            port: Bind port (0 for ephemeral).

        Returns:
            Tuple of (host, port) the server is listening on.
        """
        self._server = TCPTransport(host, port)
        return self._server.start()

    def register_handler(self, method: str, handler: Callable) -> None:
        """Register an RPC handler on the server.

        Args:
            method: The RPC method name.
            handler: Callable that processes incoming requests.
        """
        if self._server:
            self._server.register_handler(method, handler)

    def add_shard(self, shard_id: str, host: str, port: int) -> None:
        """Connect to a remote shard node.

        Args:
            shard_id: Unique identifier for the shard.
            host: Shard's host address.
            port: Shard's port.
        """
        client = RPCClient(host, port)
        client.connect()
        self._shard_clients[shard_id] = client

    def remove_shard(self, shard_id: str) -> None:
        """Disconnect from a shard node.

        Args:
            shard_id: The shard to disconnect.
        """
        client = self._shard_clients.pop(shard_id, None)
        if client:
            client.close()

    def query_shard(self, shard_id: str, query: Dict[str, Any]) -> Any:
        """Send a query to a specific shard.

        Args:
            shard_id: Target shard identifier.
            query: Query parameters.

        Returns:
            Query result from the shard.

        Raises:
            ValueError: If the shard is unknown.
        """
        client = self._shard_clients.get(shard_id)
        if not client:
            raise ValueError(f"Unknown shard: {shard_id}")
        result = client.call('query', query)
        self._stats['queries_sent'] += 1
        return result

    def migrate_data(self, from_shard: str, to_shard: str,
                     data: List[Dict[str, Any]]) -> Dict[str, Any]:
        """Migrate data from one shard to another.

        Args:
            from_shard: Source shard identifier.
            to_shard: Destination shard identifier.
            data: List of records to migrate.

        Returns:
            Migration result from the destination shard.

        Raises:
            ValueError: If the target shard is unknown.
        """
        client = self._shard_clients.get(to_shard)
        if not client:
            raise ValueError(f"Unknown target shard: {to_shard}")
        result = client.call('receive_migration', {
            'from_shard': from_shard, 'data': data,
        })
        self._stats['migration_count'] += 1
        self._stats['data_transferred_bytes'] += len(json.dumps(data))
        return result

    def stop(self) -> None:
        """Stop the server and disconnect all shards."""
        for client in self._shard_clients.values():
            client.close()
        self._shard_clients.clear()
        if self._server:
            self._server.stop()

    def get_stats(self) -> Dict[str, Any]:
        """Return shard transport statistics.

        Returns:
            Dict with query counts, bytes transferred, and migration counts.
        """
        return dict(self._stats)
