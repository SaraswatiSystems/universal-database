# Record Codec Service Interface

from abc import ABC, abstractmethod
from typing import Any, Dict


class CodecError(ValueError):
    """Raised when a record cannot be encoded or a blob cannot be decoded.

    Covers wrong-typed values, out-of-range integers, truncated or corrupt
    input, decompression limits and JSON nesting limits. Subclasses
    ValueError so existing ``except ValueError`` callers keep working.
    """


class RecordCodecService(ABC):
    """Abstract base class for record encoding/decoding services."""

    @abstractmethod
    def encode(self, model: str, record: Dict[str, Any]) -> bytes:
        """Encode a record to bytes for storage.

        Args:
            model: Model name/type identifier
            record: Record to encode

        Returns:
            Encoded bytes
        """
        raise NotImplementedError

    @abstractmethod
    def decode(self, model: str, blob: bytes) -> Dict[str, Any]:
        """Decode bytes back to a record.

        Args:
            model: Model name/type identifier
            blob: Encoded bytes

        Returns:
            Decoded record
        """
        raise NotImplementedError

    @abstractmethod
    def register_codec(self, model: str, codec_type: str) -> None:
        """Register a codec type for a model.

        Args:
            model: Model name
            codec_type: Codec type. Supported values:
                - 'json': JSON text encoding (default, no schema required)
                - 'row': Fixed-width row-based binary (requires schema)
                - 'pickle': Python pickle serialization (no schema required)
                - 'msgpack': MessagePack encoding (requires msgpack package)
                - 'delta': Delta encoding storing only changed fields (requires schema)
                - 'binary': Compact Avro/Protobuf-style binary encoding (requires schema).
                    Uses varint and zigzag encoding for integers, IEEE 754 for floats,
                    varint-prefixed UTF-8 for strings, and explicit null tags.
                    Header includes magic bytes (0xB1 0x4A), version, field count,
                    and a CRC32 schema hash for validation.
        """
        raise NotImplementedError

    @abstractmethod
    def set_base_record(self, model: str, record: Dict[str, Any]) -> None:
        """Manually set the base record for delta encoding.

        Args:
            model: Model name
            record: The base record to use for delta computation
        """
        raise NotImplementedError

    @abstractmethod
    def clear_base_record(self, model: str) -> None:
        """Clear the base record for delta encoding.

        The next delta encode will produce a full record.

        Args:
            model: Model name
        """
        raise NotImplementedError

    @abstractmethod
    def set_compression(self, model: str, algorithm: str, level: int = -1) -> None:
        """Set compression for a model's encoded records.

        Compression is applied after encoding and decompression before decoding.

        Args:
            model: Model name
            algorithm: Compression algorithm. Supported values:
                - 'none': No compression
                - 'zlib': zlib/deflate (stdlib)
                - 'gzip': gzip (stdlib)
                - 'bz2': bzip2 (stdlib)
                - 'lz4': LZ4 fast compression (pure Python or native)
                - 'snappy': Snappy fast compression (pure Python or native)
                - 'zstd': Zstandard compression (pure Python or native)
            level: Compression level (-1 for default, 0-9 for zlib/gzip, 1-9 for bz2)
        """
        raise NotImplementedError
