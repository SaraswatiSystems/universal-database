"""
Wire Protocol - Phase 15

Handles serialization, framing, and transmission of messages.
Supports optional zlib compression for payloads exceeding the
compression threshold.
"""

from typing import Optional, Tuple
import struct
import socket
import zlib


class ProtocolError(Exception):
    """Protocol-level error.

    ``recoverable`` is True when the bad frame was fully consumed and the
    stream is still aligned on a frame boundary (e.g. a corrupt payload);
    False when framing is lost (bad magic, oversized length).
    """

    def __init__(self, message: str = "", recoverable: bool = False) -> None:
        super().__init__(message)
        self.recoverable = recoverable


class WireProtocol:
    """
    Binary wire protocol for database communication.

    Frame format:
    +--------+------------+-------+------------+-------------+
    | Magic  | Msg Type   | Flags | Request ID | Payload Len |
    | 2 bytes| 1 byte     | 1 byte| 4 bytes    | 4 bytes     |
    +--------+------------+-------+------------+-------------+
    |                  Payload                                |
    |              (variable length)                          |
    +--------------------------------------------------------+

    Flags byte:
      bit 0: compressed (1 = payload is zlib-compressed)
      bits 1-7: reserved

    Features:
    - Message framing with length prefix
    - Magic bytes for protocol identification
    - Request/response correlation via request_id
    - Version negotiation
    - Optional zlib compression for large payloads
    """

    MAGIC = b'\xDB\x01'  # Database protocol v1
    HEADER_SIZE = 12  # 2 (magic) + 1 (type) + 1 (flags) + 4 (request_id) + 4 (length)
    MAX_MESSAGE_SIZE = 16 * 1024 * 1024  # 16 MB
    VERSION = 1

    # Compression constants
    COMPRESSION_THRESHOLD = 1024  # 1 KB minimum payload size for compression
    FLAG_COMPRESSED = 0x01

    def __init__(self, compression_enabled: bool = False):
        """
        Initialize the wire protocol.

        Args:
            compression_enabled: Whether to compress payloads larger than
                the compression threshold (default: False).
        """
        self._buffer = bytearray()
        self._next_request_id = 1
        self._compression_enabled = compression_enabled
        # AUD11-1/4: inbound limits. A peer (server handler) narrows these
        # before authentication: small frames, no compressed payloads.
        self._max_inbound_payload = self.MAX_MESSAGE_SIZE
        self._accept_compressed = True

    def set_inbound_limits(self, max_payload: int, accept_compressed: bool) -> None:
        """Bound the next decoded frames (AUD11-1/AUD11-4).

        Args:
            max_payload: Largest accepted on-wire payload length (<= MAX_MESSAGE_SIZE).
            accept_compressed: Whether FLAG_COMPRESSED frames are accepted at
                all; they are also refused unless ``compression_enabled``.
        """
        self._max_inbound_payload = min(int(max_payload), self.MAX_MESSAGE_SIZE)
        self._accept_compressed = bool(accept_compressed)

    @property
    def compression_enabled(self) -> bool:
        """Whether compression is currently enabled."""
        return self._compression_enabled

    @compression_enabled.setter
    def compression_enabled(self, value: bool) -> None:
        """Enable or disable compression."""
        self._compression_enabled = value

    def get_next_request_id(self) -> int:
        """Get next request ID."""
        req_id = self._next_request_id
        self._next_request_id += 1
        return req_id

    @staticmethod
    def compress_payload(data: bytes) -> bytes:
        """
        Compress payload data using zlib.

        Args:
            data: Raw payload bytes to compress.

        Returns:
            Zlib-compressed bytes.
        """
        return zlib.compress(data)

    @staticmethod
    def decompress_payload(data: bytes, max_size: Optional[int] = None) -> bytes:
        """
        Decompress a zlib-compressed payload, bounded to ``max_size`` bytes
        of output (default MAX_MESSAGE_SIZE; AUD11-1 zlib-bomb guard).

        Args:
            data: Zlib-compressed bytes.
            max_size: Maximum decompressed size.

        Returns:
            Original uncompressed bytes.

        Raises:
            ProtocolError: If decompression fails.
        """
        limit = WireProtocol.MAX_MESSAGE_SIZE if max_size is None else int(max_size)
        try:
            d = zlib.decompressobj()
            out = d.decompress(data, limit)
        except zlib.error:
            raise ProtocolError("Payload decompression failed")
        if d.unconsumed_tail or not d.eof or d.unused_data:
            raise ProtocolError("Decompressed payload too large or malformed")
        return out

    def encode(self, message) -> bytes:
        """
        Encode a message for transmission.

        If compression is enabled and the payload exceeds the compression
        threshold, the payload is zlib-compressed and the compressed flag
        is set in the frame header.

        Args:
            message: Message object to encode.

        Returns:
            Bytes ready for transmission.
        """
        # Get message payload
        payload = message.to_bytes()

        # Determine compression
        flags = 0x00
        if (self._compression_enabled
                and len(payload) > self.COMPRESSION_THRESHOLD):
            compressed = self.compress_payload(payload)
            # Only use compressed version if it is actually smaller
            if len(compressed) < len(payload):
                payload = compressed
                flags |= self.FLAG_COMPRESSED

        # Build frame
        frame = bytearray()
        frame.extend(self.MAGIC)
        frame.append(message.msg_type.value)
        frame.append(flags)
        frame.extend(struct.pack('>I', message.request_id))
        frame.extend(struct.pack('>I', len(payload)))
        frame.extend(payload)

        return bytes(frame)

    def decode(self, data: bytes) -> Tuple[Optional[object], bytes]:
        """
        Decode a message from received data.

        Handles both compressed and uncompressed payloads transparently.

        Args:
            data: Received bytes.

        Returns:
            (message, remaining_data) - message is None if incomplete.
        """
        from .messages import Message, MessageType

        # Accumulate data
        self._buffer.extend(data)

        # Check for complete header
        if len(self._buffer) < self.HEADER_SIZE:
            return None, bytes()

        # Validate magic
        if self._buffer[:2] != self.MAGIC:
            self._buffer = bytearray()
            raise ProtocolError("Invalid protocol magic bytes")

        # Parse header
        msg_type_val = self._buffer[2]
        flags = self._buffer[3]
        request_id = struct.unpack('>I', self._buffer[4:8])[0]
        payload_len = struct.unpack('>I', self._buffer[8:12])[0]

        # Validate payload length
        if payload_len > min(self.MAX_MESSAGE_SIZE, self._max_inbound_payload):
            self._buffer = bytearray()
            raise ProtocolError("Message too large")

        # Check for complete message
        total_len = self.HEADER_SIZE + payload_len
        if len(self._buffer) < total_len:
            return None, bytes()

        # Extract payload
        payload = bytes(self._buffer[self.HEADER_SIZE:total_len])

        # Remove processed data from buffer
        remaining = bytes(self._buffer[total_len:])
        # Keep any pipelined bytes buffered for the next decode() call.
        self._buffer = bytearray(remaining)

        # The frame is consumed: any error below leaves framing in sync.
        try:
            if flags & self.FLAG_COMPRESSED:
                # AUD11-1: only when compression is on for this endpoint
                # and the peer currently allows it (never pre-auth).
                if not (self._compression_enabled and self._accept_compressed):
                    raise ProtocolError("Compressed frame not negotiated")
                payload = self.decompress_payload(payload)
            message = Message.from_bytes(payload)
        except Exception as exc:
            err = ProtocolError(f"Malformed message payload: {exc}",
                                recoverable=True)
            err.request_id = request_id
            raise err from exc

        return message, remaining

    def send_message(self, sock: socket.socket, message) -> None:
        """
        Send a message over a socket.

        Args:
            sock: Socket to send on.
            message: Message to send.
        """
        data = self.encode(message)
        total_sent = 0

        while total_sent < len(data):
            sent = sock.send(data[total_sent:])
            if sent == 0:
                raise ConnectionError("Socket connection broken")
            total_sent += sent

    def receive_message(self, sock: socket.socket, timeout: float = None) -> Optional[object]:
        """
        Receive a message from a socket.

        Args:
            sock: Socket to receive from.
            timeout: Receive timeout in seconds.

        Returns:
            Received message or None on timeout.
        """
        if timeout:
            sock.settimeout(timeout)

        try:
            while True:
                # Try to decode from buffer first
                message, _ = self.decode(b'')
                if message:
                    return message

                # Receive more data
                data = sock.recv(4096)
                if not data:
                    raise ConnectionError("Connection closed")

                message, _ = self.decode(data)
                if message:
                    return message

        except socket.timeout:
            return None
        finally:
            if timeout:
                sock.settimeout(None)

    def reset(self) -> None:
        """Reset protocol state."""
        self._buffer = bytearray()

    # Method aliases for compatibility
    def encode_message(self, message) -> bytes:
        """Alias for encode()."""
        return self.encode(message)

    def decode_message(self, data: bytes) -> Tuple[Optional[object], bytes]:
        """Alias for decode()."""
        return self.decode(data)
