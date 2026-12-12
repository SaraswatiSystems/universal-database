# In-process Record Codec Service implementation
#
# TRUST MODEL (AUD9-6/7/8): the engine registers codecs per table but never
# calls encode()/decode() (see README). Every decoder here still treats its
# input as hostile: bounds-checked reads, a restricted unpickler, bounded
# decompression and a JSON nesting cap. All failures raise CodecError
# (a ValueError subclass).

import bz2
import io
import json
import pickle
import struct
import zlib
from typing import Any, Dict, List, Tuple

from services.data_plane.core.record_codec.interface import CodecError, RecordCodecService

# Signed 64-bit range: every integer codec refuses values outside it.
INT64_MIN = -(1 << 63)
INT64_MAX = (1 << 63) - 1
# Maximum JSON nesting depth accepted on decode (and produced on encode).
MAX_JSON_DEPTH = 64
# Maximum decompressed payload size (bytes).
MAX_DECOMPRESSED_BYTES = 64 * 1024 * 1024
# A 64-bit value needs at most 10 varint bytes.
MAX_VARINT_BYTES = 10

# Explicit little-endian standard-size formats. On x86-64 these are
# byte-identical to the native single-field formats used before, so any
# previously written blob still decodes.
_U8 = struct.Struct('<B')
_U16 = struct.Struct('<H')
_U32 = struct.Struct('<I')
_I32 = struct.Struct('<i')
_I64 = struct.Struct('<q')
_F64 = struct.Struct('<d')
_BOOL = struct.Struct('<?')
_BE_U16 = struct.Struct('>H')
_BE_U32 = struct.Struct('>I')
_BE_F64 = struct.Struct('>d')

_PASSTHROUGH_ERRORS = (CodecError, ImportError)
_WRAPPED_ERRORS = (ValueError, TypeError, struct.error, IndexError, KeyError,
                   UnicodeError, RecursionError, OverflowError, EOFError,
                   zlib.error, OSError, AttributeError, pickle.UnpicklingError,
                   pickle.PicklingError, MemoryError)


def _delta_changed(a: Any, b: Any) -> bool:
    """Type-aware change test for delta encoding (1 vs True vs 1.0 differ)."""
    if type(a) is not type(b):
        return True
    if isinstance(a, dict):
        return a.keys() != b.keys() or any(_delta_changed(a[k], b[k]) for k in a)
    if isinstance(a, (list, tuple)):
        return len(a) != len(b) or any(_delta_changed(x, y) for x, y in zip(a, b))
    if isinstance(a, float) and a != a and b != b:
        return False  # NaN == NaN for change detection
    return a != b


def _type_name(field_type: Any) -> str:
    """Normalise a schema type (type object or name) to its name."""
    if isinstance(field_type, str):
        return field_type
    return getattr(field_type, '__name__', str(field_type))


def _need(blob: bytes, offset: int, n: int, what: str) -> None:
    """Raise CodecError unless ``n`` bytes are available at ``offset``."""
    if n < 0 or offset < 0 or offset + n > len(blob):
        raise CodecError(
            f"Truncated input: need {n} byte(s) for {what} at offset {offset}, "
            f"have {max(0, len(blob) - offset)}")


def _unpack(st: struct.Struct, blob: bytes, offset: int, what: str) -> Any:
    """Bounds-checked single-value unpack."""
    _need(blob, offset, st.size, what)
    return st.unpack_from(blob, offset)[0]


def _check_json_depth(text: str) -> None:
    """Raise CodecError if the JSON text nests deeper than MAX_JSON_DEPTH."""
    depth = 0
    in_str = False
    esc = False
    for ch in text:
        if in_str:
            if esc:
                esc = False
            elif ch == '\\':
                esc = True
            elif ch == '"':
                in_str = False
        elif ch == '"':
            in_str = True
        elif ch in '[{':
            depth += 1
            if depth > MAX_JSON_DEPTH:
                raise CodecError(f"JSON nesting deeper than {MAX_JSON_DEPTH}")
        elif ch in ']}':
            depth -= 1


def _json_loads(data: Any) -> Any:
    """Depth-capped json.loads over bytes or str."""
    if isinstance(data, (bytes, bytearray, memoryview)):
        data = bytes(data).decode('utf-8')
    _check_json_depth(data)
    return json.loads(data)


def _value_depth_ok(value: Any, depth: int = 0) -> bool:
    """True if a Python value nests no deeper than MAX_JSON_DEPTH."""
    if isinstance(value, (dict, list, tuple)):
        if depth + 1 > MAX_JSON_DEPTH:
            return False
        children = value.values() if isinstance(value, dict) else value
        return all(_value_depth_ok(c, depth + 1) for c in children)
    return True


def _json_dumps(value: Any) -> bytes:
    """json.dumps with the same depth cap the decoder enforces."""
    if not _value_depth_ok(value):
        raise CodecError(f"JSON nesting deeper than {MAX_JSON_DEPTH}")
    try:
        return json.dumps(value, separators=(',', ':')).encode('utf-8')
    except (TypeError, ValueError) as e:
        raise CodecError(f"Value is not JSON-serialisable: {e}") from e


def _validate_value(field_name: str, value: Any, field_type: Any) -> Any:
    """Check a value against its schema type; return the value to encode.

    None is always allowed (it is encoded as an explicit null). ints must be
    real ints (not bool) within signed 64 bits; floats accept int/float (not
    bool); str and bool must match exactly. Other schema types fall back to
    JSON and must be JSON-serialisable.
    """
    if value is None:
        return None
    tn = _type_name(field_type)
    if tn == 'int':
        if isinstance(value, bool) or not isinstance(value, int):
            raise CodecError(
                f"Field '{field_name}' expects int, got {type(value).__name__}")
        if value < INT64_MIN or value > INT64_MAX:
            raise CodecError(
                f"Field '{field_name}': integer out of signed 64-bit range")
        return value
    if tn == 'float':
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise CodecError(
                f"Field '{field_name}' expects float, got {type(value).__name__}")
        try:
            return float(value)
        except OverflowError as e:
            raise CodecError(f"Field '{field_name}': value too large for float") from e
    if tn == 'str':
        if not isinstance(value, str):
            raise CodecError(
                f"Field '{field_name}' expects str, got {type(value).__name__}")
        return value
    if tn == 'bool':
        if not isinstance(value, bool):
            raise CodecError(
                f"Field '{field_name}' expects bool, got {type(value).__name__}")
        return value
    return value


def _check_int_range(value: int) -> int:
    if value < INT64_MIN or value > INT64_MAX:
        raise CodecError("Decoded integer out of signed 64-bit range")
    return value


class _RestrictedUnpickler(pickle.Unpickler):
    """Unpickler that refuses every global lookup.

    Only primitive opcodes (dict, list, tuple, set, frozenset, str, bytes,
    int, float, bool, None) can be reconstructed; any class, function or
    reduce target (os.system, builtins.eval, ...) is refused.
    """

    def find_class(self, module: str, name: str) -> Any:
        raise CodecError(
            f"pickle codec refuses global {module}.{name}: only primitive "
            f"values are allowed")

    def persistent_load(self, pid: Any) -> Any:
        raise CodecError("pickle codec refuses persistent ids")


def _bounded_zlib(data: bytes, limit: int, wbits: int = zlib.MAX_WBITS) -> bytes:
    """Decompress a zlib/gzip stream producing at most ``limit`` bytes."""
    d = zlib.decompressobj(wbits)
    out = d.decompress(data, limit + 1)
    if len(out) > limit or d.unconsumed_tail:
        raise CodecError(f"Decompressed data exceeds limit of {limit} bytes")
    if not d.eof:
        raise CodecError("Truncated compressed stream")
    return out


def _bounded_bz2(data: bytes, limit: int) -> bytes:
    """Decompress a bz2 stream producing at most ``limit`` bytes."""
    d = bz2.BZ2Decompressor()
    out = d.decompress(data, max_length=limit + 1)
    if len(out) > limit:
        raise CodecError(f"Decompressed data exceeds limit of {limit} bytes")
    if not d.eof:
        raise CodecError("Truncated compressed stream")
    return out


class InProcessRecordCodecService(RecordCodecService):
    """In-process implementation supporting JSON, row-based, and pickle encoding.

    The 'pickle' codec is for TRUSTED input only and is restricted to
    primitive values: decode uses an unpickler that refuses every global, so
    a crafted blob cannot import or call anything. Prefer 'json'.
    """

    def __init__(self):
        self._codecs = {}  # model -> codec_type mapping
        self._schemas = {}  # model -> schema mapping (for row encoding)
        self._base_records = {}  # model -> last_encoded_record for delta computation
        self._compression = {}  # model -> {'algorithm': str, 'level': int}

    def register_codec(self, model: str, codec_type: str, schema: Dict[str, type] = None) -> None:
        """Register a codec type for a model.

        Args:
            model: Model name
            codec_type: 'json', 'row', 'pickle' (trusted, primitives only),
                'msgpack', 'delta', 'binary', 'columnar'
            schema: Schema dict for row encoding (field_name -> type)
        """
        if codec_type not in ('json', 'row', 'pickle', 'msgpack', 'delta', 'binary', 'columnar'):
            raise ValueError(f"Unknown codec type: {codec_type}")

        self._codecs[model] = codec_type

        if codec_type in ('row', 'delta', 'binary', 'columnar') and schema:
            self._schemas[model] = schema

    def _schema_for(self, model: str, codec_type: str) -> Dict[str, Any]:
        schema = self._schemas.get(model)
        if not schema:
            label = 'row-based' if codec_type == 'row' else codec_type
            raise CodecError(f"No schema registered for {label} model: {model}")
        return schema

    def encode(self, model: str, record: Dict[str, Any]) -> bytes:
        """Encode record to bytes, applying compression if configured.

        Raises:
            CodecError: wrong-typed value, int outside signed 64 bits,
                non-serialisable value or JSON nested too deeply.
        """
        if not isinstance(record, dict):
            raise CodecError(f"Record must be a dict, got {type(record).__name__}")
        try:
            return self._encode_impl(model, record)
        except _PASSTHROUGH_ERRORS:
            raise
        except _WRAPPED_ERRORS as e:
            raise CodecError(f"Cannot encode record for '{model}': {e}") from e

    def _encode_impl(self, model: str, record: Dict[str, Any]) -> bytes:
        codec_type = self._codecs.get(model, 'json')  # Default to JSON

        if codec_type == 'json':
            encoded = self._encode_json(record)
        elif codec_type == 'row':
            encoded = self._encode_row(record, self._schema_for(model, codec_type))
        elif codec_type == 'pickle':
            encoded = self._encode_pickle(record)
        elif codec_type == 'msgpack':
            encoded = self._encode_msgpack(record)
        elif codec_type == 'delta':
            encoded = self._encode_delta(model, record, self._schema_for(model, codec_type))
        elif codec_type == 'binary':
            encoded = self._encode_binary(record, self._schema_for(model, codec_type))
        elif codec_type == 'columnar':
            encoded = self._encode_columnar(record, self._schema_for(model, codec_type))
        else:
            raise CodecError(f"Unsupported codec: {codec_type}")

        # Apply compression if configured for this model
        comp = self._compression.get(model)
        if comp and comp['algorithm'] != 'none':
            encoded = self._compress(encoded, comp['algorithm'], comp['level'])

        return encoded

    def decode(self, model: str, blob: bytes) -> Dict[str, Any]:
        """Decode bytes to record, detecting and decompressing if needed.

        Raises:
            CodecError: truncated/corrupt input, decompression over the
                limit, JSON nested too deeply, refused pickle globals.
        """
        if isinstance(blob, (bytearray, memoryview)):
            blob = bytes(blob)
        if not isinstance(blob, bytes):
            raise CodecError(f"Blob must be bytes, got {type(blob).__name__}")
        try:
            return self._decode_impl(model, blob)
        except _PASSTHROUGH_ERRORS:
            raise
        except _WRAPPED_ERRORS as e:
            raise CodecError(f"Cannot decode blob for '{model}': {e}") from e

    def _decode_impl(self, model: str, blob: bytes) -> Dict[str, Any]:
        # Detect compression magic bytes (0xC0 0x3D) and decompress first
        if len(blob) >= 7 and blob[0] == 0xC0 and blob[1] == 0x3D:
            blob = self._decompress(blob)

        codec_type = self._codecs.get(model, 'json')

        if codec_type == 'json':
            return self._decode_json(blob)
        elif codec_type == 'row':
            return self._decode_row(blob, self._schema_for(model, codec_type))
        elif codec_type == 'pickle':
            return self._decode_pickle(blob)
        elif codec_type == 'msgpack':
            return self._decode_msgpack(blob)
        elif codec_type == 'delta':
            return self._decode_delta(model, blob, self._schema_for(model, codec_type))
        elif codec_type == 'binary':
            return self._decode_binary(blob, self._schema_for(model, codec_type))
        elif codec_type == 'columnar':
            return self._decode_columnar(blob, self._schema_for(model, codec_type))
        else:
            raise CodecError(f"Unsupported codec: {codec_type}")

    def _encode_json(self, record: Dict[str, Any]) -> bytes:
        """Encode using JSON (depth-capped)."""
        return _json_dumps(record)

    def _decode_json(self, blob: bytes) -> Dict[str, Any]:
        """Decode from JSON (depth-capped)."""
        return _json_loads(blob)

    # --- Row format ---
    # [field_count: u16 LE] then per field in sorted name order:
    #   0x00 null (no data)        -- new in AUD9-7; never written before
    #   0x01 int  i64 LE
    #   0x02 float f64 LE
    #   0x03 str  u32 LE length + UTF-8
    #   0x04 bool 1 byte
    #   0xFF json u32 LE length + UTF-8 JSON
    _ROW_TAG_NULL = 0x00
    _ROW_TAG_FOR_TYPE = {'int': 0x01, 'float': 0x02, 'str': 0x03, 'bool': 0x04}

    def _encode_row(self, record: Dict[str, Any], schema: Dict[str, type]) -> bytes:
        """Encode using the row-based binary format (see layout above).

        None is encoded as an explicit null tag, so it round-trips as None.
        """
        if len(schema) > 0xFFFF:
            raise CodecError("Too many fields for row codec")
        parts = [_U16.pack(len(schema))]

        for field_name in sorted(schema.keys()):
            field_type = schema[field_name]
            value = _validate_value(field_name, record.get(field_name), field_type)
            tn = _type_name(field_type)

            if value is None:
                parts.append(bytes([self._ROW_TAG_NULL]))
            elif tn == 'int':
                parts.append(b'\x01' + _I64.pack(value))
            elif tn == 'float':
                parts.append(b'\x02' + _F64.pack(value))
            elif tn == 'str':
                data = value.encode('utf-8')
                parts.append(b'\x03' + _U32.pack(len(data)) + data)
            elif tn == 'bool':
                parts.append(b'\x04' + _BOOL.pack(value))
            else:
                data = _json_dumps(value)
                parts.append(b'\xFF' + _U32.pack(len(data)) + data)

        return b''.join(parts)

    def _decode_row(self, blob: bytes, schema: Dict[str, type]) -> Dict[str, Any]:
        """Decode from row-based binary format with bounds and tag checks."""
        offset = 0
        field_count = _unpack(_U16, blob, offset, 'field count')
        offset += 2
        sorted_fields = sorted(schema.keys())
        if field_count != len(sorted_fields):
            raise CodecError(
                f"Row field count {field_count} does not match schema "
                f"({len(sorted_fields)} fields)")

        record = {}
        for field_name in sorted_fields:
            tn = _type_name(schema[field_name])
            type_tag = _unpack(_U8, blob, offset, f"tag of '{field_name}'")
            offset += 1
            expected = self._ROW_TAG_FOR_TYPE.get(tn, 0xFF)
            if type_tag != self._ROW_TAG_NULL and type_tag != expected:
                raise CodecError(
                    f"Row field '{field_name}': tag 0x{type_tag:02X} does not "
                    f"match schema type {tn}")

            if type_tag == self._ROW_TAG_NULL:
                record[field_name] = None
            elif type_tag == 0x01:
                record[field_name] = _unpack(_I64, blob, offset, field_name)
                offset += 8
            elif type_tag == 0x02:
                record[field_name] = _unpack(_F64, blob, offset, field_name)
                offset += 8
            elif type_tag == 0x03:
                length = _unpack(_U32, blob, offset, f"length of '{field_name}'")
                offset += 4
                _need(blob, offset, length, field_name)
                record[field_name] = blob[offset:offset + length].decode('utf-8')
                offset += length
            elif type_tag == 0x04:
                record[field_name] = _unpack(_BOOL, blob, offset, field_name)
                offset += 1
            else:  # 0xFF JSON fallback
                length = _unpack(_U32, blob, offset, f"length of '{field_name}'")
                offset += 4
                _need(blob, offset, length, field_name)
                record[field_name] = _json_loads(blob[offset:offset + length])
                offset += length

        if offset != len(blob):
            raise CodecError(f"Trailing {len(blob) - offset} byte(s) after row record")
        return record

    def _encode_pickle(self, record: Dict[str, Any]) -> bytes:
        """Encode using pickle; refuses anything the restricted decoder cannot load."""
        data = pickle.dumps(record, protocol=pickle.HIGHEST_PROTOCOL)
        self._decode_pickle(data)  # same rules on both sides
        return data

    def _decode_pickle(self, blob: bytes) -> Dict[str, Any]:
        """Decode pickle with an unpickler that refuses every global (AUD9-6)."""
        return _RestrictedUnpickler(io.BytesIO(blob)).load()

    # --- Compression support ---

    # Magic bytes to identify compressed data
    _COMPRESSION_MAGIC = b'\xC0\x3D'

    # Algorithm tag mapping
    _ALGORITHM_TAGS = {
        'none': 0x00,
        'zlib': 0x01,
        'gzip': 0x02,
        'bz2': 0x03,
        'lz4': 0x04,
        'snappy': 0x05,
        'zstd': 0x06,
    }
    _TAG_TO_ALGORITHM = {v: k for k, v in _ALGORITHM_TAGS.items()}

    def set_compression(self, model: str, algorithm: str, level: int = -1) -> None:
        """Set compression for a model's encoded records.

        Compression is applied after encoding and decompression before decoding.

        Args:
            model: Model name
            algorithm: Compression algorithm ('none', 'zlib', 'gzip', 'bz2',
                       'lz4', 'snappy', 'zstd')
            level: Compression level (-1 for default)
        """
        if algorithm not in self._ALGORITHM_TAGS:
            raise ValueError(
                f"Unknown compression algorithm: {algorithm}. "
                f"Supported: {list(self._ALGORITHM_TAGS.keys())}"
            )
        self._compression[model] = {'algorithm': algorithm, 'level': level}

    def _compress(self, data: bytes, algorithm: str, level: int) -> bytes:
        """Compress data using the specified algorithm.

        Format: [magic: 2B = 0xC0 0x3D] [algorithm: 1B] [uncompressed_size: 4B LE] [compressed_data]
        """
        uncompressed_size = len(data)
        if uncompressed_size > MAX_DECOMPRESSED_BYTES:
            raise CodecError(
                f"Record of {uncompressed_size} bytes exceeds the "
                f"{MAX_DECOMPRESSED_BYTES}-byte compression limit")
        algo_tag = self._ALGORITHM_TAGS[algorithm]

        if algorithm == 'zlib':
            compressed = zlib.compress(data) if level == -1 else zlib.compress(data, level)
        elif algorithm == 'gzip':
            import gzip
            compressed = (gzip.compress(data) if level == -1
                          else gzip.compress(data, compresslevel=level))
        elif algorithm == 'bz2':
            compressed = bz2.compress(data) if level == -1 else bz2.compress(data, compresslevel=level)
        elif algorithm == 'lz4':
            compressed = self._lz4_compress(data)
        elif algorithm == 'snappy':
            compressed = self._snappy_compress(data)
        elif algorithm == 'zstd':
            compressed = self._zstd_compress(data, level)
        else:
            raise ValueError(f"Cannot compress with algorithm: {algorithm}")

        header = self._COMPRESSION_MAGIC + _U8.pack(algo_tag) + _U32.pack(uncompressed_size)
        return header + compressed

    def _decompress(self, data: bytes) -> bytes:
        """Decompress data by reading the compression header.

        Output is bounded by the declared size, itself capped at
        MAX_DECOMPRESSED_BYTES; a stream that would expand further raises
        CodecError before the excess is materialised (AUD9-8).
        """
        if data[:2] != self._COMPRESSION_MAGIC:
            raise CodecError("Invalid compression magic bytes")

        algo_tag = _unpack(_U8, data, 2, 'compression algorithm')
        uncompressed_size = _unpack(_U32, data, 3, 'uncompressed size')
        compressed_data = data[7:]

        algorithm = self._TAG_TO_ALGORITHM.get(algo_tag)
        if algorithm is None:
            raise CodecError(f"Unknown compression algorithm tag: 0x{algo_tag:02X}")
        if uncompressed_size > MAX_DECOMPRESSED_BYTES:
            raise CodecError(
                f"Declared uncompressed size {uncompressed_size} exceeds limit "
                f"{MAX_DECOMPRESSED_BYTES}")
        limit = uncompressed_size

        if algorithm == 'zlib':
            decompressed = _bounded_zlib(compressed_data, limit)
        elif algorithm == 'gzip':
            decompressed = _bounded_zlib(compressed_data, limit, wbits=16 + zlib.MAX_WBITS)
        elif algorithm == 'bz2':
            decompressed = _bounded_bz2(compressed_data, limit)
        elif algorithm == 'lz4':
            decompressed = self._lz4_decompress(compressed_data, limit)
        elif algorithm == 'snappy':
            decompressed = self._snappy_decompress(compressed_data, limit)
        elif algorithm == 'zstd':
            decompressed = self._zstd_decompress(compressed_data, limit)
        elif algorithm == 'none':
            decompressed = compressed_data
        else:
            raise CodecError(f"Cannot decompress with algorithm: {algorithm}")

        if len(decompressed) != uncompressed_size:
            raise CodecError(
                f"Decompressed size mismatch: expected {uncompressed_size}, "
                f"got {len(decompressed)}"
            )

        return decompressed

    # --- LZ4 compression (pure Python with optional native fallback) ---

    @staticmethod
    def _lz4_compress(data: bytes) -> bytes:
        """LZ4-style fast compression; native lz4 if installed, else pure Python."""
        try:
            import lz4.frame
            return lz4.frame.compress(data)
        except ImportError:
            pass
        return _PureLZ4.compress(data)

    @staticmethod
    def _lz4_decompress(data: bytes, limit: int = MAX_DECOMPRESSED_BYTES) -> bytes:
        """Decompress LZ4-compressed data producing at most ``limit`` bytes."""
        try:
            import lz4.frame
            d = lz4.frame.LZ4FrameDecompressor()
            try:
                out = d.decompress(data, max_length=limit + 1)
            except RuntimeError as e:  # lz4 raises RuntimeError on bad frames
                raise CodecError(f"Invalid LZ4 data: {e}") from e
            if len(out) > limit:
                raise CodecError(f"Decompressed data exceeds limit of {limit} bytes")
            return out
        except ImportError:
            pass
        return _PureLZ4.decompress(data, limit)

    # --- Snappy compression (pure Python with optional native fallback) ---

    @staticmethod
    def _snappy_compress(data: bytes) -> bytes:
        """Snappy-style compression; native snappy if installed, else pure Python."""
        try:
            import snappy
            return snappy.compress(data)
        except ImportError:
            pass
        return _PureSnappy.compress(data)

    @staticmethod
    def _snappy_decompress(data: bytes, limit: int = MAX_DECOMPRESSED_BYTES) -> bytes:
        """Decompress Snappy-compressed data producing at most ``limit`` bytes."""
        try:
            import snappy
            # Raw snappy carries its length up front; check before expanding.
            # Raw snappy starts with the uncompressed length as a varint;
            # parse it here (python-snappy 0.7.x dropped uncompressed_length).
            def ulen(buf: bytes) -> int:
                n = shift = 0
                for i, b in enumerate(buf[:5]):
                    n |= (b & 0x7F) << shift
                    if not b & 0x80:
                        return n
                    shift += 7
                raise CodecError("Invalid Snappy data: bad length header")
            bad = tuple(c for c in (getattr(snappy, "UncompressError", None),
                                    ValueError) if c)
            try:
                n = ulen(data)
                if n > limit:
                    raise CodecError(f"Decompressed data exceeds limit of {limit} bytes")
                return snappy.decompress(data)
            except CodecError:
                raise
            except bad as e:  # only decode errors; API errors stay visible
                raise CodecError(f"Invalid Snappy data: {e}") from e
        except ImportError:
            pass
        return _PureSnappy.decompress(data, limit)

    # --- ZSTD compression (pure Python with optional native fallback) ---

    @staticmethod
    def _zstd_compress(data: bytes, level: int = -1) -> bytes:
        """Zstandard compression; native zstandard if installed, else pure Python."""
        try:
            import zstandard
            cctx = zstandard.ZstdCompressor(level=level if level >= 0 else 3)
            return cctx.compress(data)
        except ImportError:
            pass
        return _PureZstd.compress(data, level)

    @staticmethod
    def _zstd_decompress(data: bytes, limit: int = MAX_DECOMPRESSED_BYTES) -> bytes:
        """Decompress Zstandard data producing at most ``limit`` bytes."""
        try:
            import zstandard
            try:
                with zstandard.ZstdDecompressor().stream_reader(io.BytesIO(data)) as r:
                    out = r.read(limit + 1)
            except zstandard.ZstdError as e:
                raise CodecError(f"Invalid Zstandard data: {e}") from e
            if len(out) > limit:
                raise CodecError(f"Decompressed data exceeds limit of {limit} bytes")
            return out
        except ImportError:
            pass
        return _PureZstd.decompress(data, limit)

    # --- Delta encoding/decoding ---

    _DELTA_MAGIC = 0xDE17
    # Delta field tags (length-prefixed). 0x05 null is new in AUD9-7.
    _DELTA_TAG_NULL = 0x05

    def set_base_record(self, model: str, record: Dict[str, Any]) -> None:
        """Manually set the base record for delta encoding.

        Args:
            model: Model name
            record: The base record to use for delta computation
        """
        self._base_records[model] = dict(record)

    def clear_base_record(self, model: str) -> None:
        """Clear the base record for delta encoding.

        The next delta encode will produce a full record.

        Args:
            model: Model name
        """
        self._base_records.pop(model, None)

    def _encode_field_value(self, value: Any, field_type: type, field_name: str = '?') -> bytes:
        """Encode one delta field: [type_tag: 1B] [length: u32 LE] [data]."""
        value = _validate_value(field_name, value, field_type)
        tn = _type_name(field_type)
        if value is None:
            tag, data = self._DELTA_TAG_NULL, b''
        elif tn == 'int':
            tag, data = 0x01, _I64.pack(value)
        elif tn == 'float':
            tag, data = 0x02, _F64.pack(value)
        elif tn == 'str':
            tag, data = 0x03, value.encode('utf-8')
        elif tn == 'bool':
            tag, data = 0x04, _BOOL.pack(value)
        else:
            tag, data = 0xFF, _json_dumps(value)
        return _U8.pack(tag) + _U32.pack(len(data)) + data

    _DELTA_FIXED_LEN = {0x01: 8, 0x02: 8, 0x04: 1, 0x05: 0}

    def _decode_field_value(self, blob: bytes, offset: int) -> tuple:
        """Decode one delta field; returns (value, new_offset)."""
        type_tag = _unpack(_U8, blob, offset, 'delta field tag')
        offset += 1
        length = _unpack(_U32, blob, offset, 'delta field length')
        offset += 4
        fixed = self._DELTA_FIXED_LEN.get(type_tag)
        if fixed is not None and length != fixed:
            raise CodecError(f"Delta field tag 0x{type_tag:02X} has bad length {length}")
        _need(blob, offset, length, 'delta field data')
        raw = blob[offset:offset + length]

        if type_tag == 0x01:
            value = _I64.unpack(raw)[0]
        elif type_tag == 0x02:
            value = _F64.unpack(raw)[0]
        elif type_tag == 0x03:
            value = raw.decode('utf-8')
        elif type_tag == 0x04:
            value = _BOOL.unpack(raw)[0]
        elif type_tag == self._DELTA_TAG_NULL:
            value = None
        elif type_tag == 0xFF:
            value = _json_loads(raw)
        else:
            raise CodecError(f"Unknown type tag in delta blob: {type_tag}")

        return value, offset + length

    def _encode_delta(self, model: str, record: Dict[str, Any], schema: Dict[str, type]) -> bytes:
        """Encode using delta format, storing only changed fields.

        Format (all little-endian):
            [magic: u16 = 0xDE17] [flags: u8, bit 0 = full record]
            [num_changed: u16]
            per changed field: [field_index: u16] [type_tag: u8] [length: u32] [data]
        """
        sorted_fields = sorted(schema.keys())
        base_record = self._base_records.get(model)
        is_full = base_record is None
        flags = 0x01 if is_full else 0x00

        changed = []
        for idx, field_name in enumerate(sorted_fields):
            if is_full or _delta_changed(record.get(field_name), base_record.get(field_name)):
                changed.append((idx, field_name))

        parts = [_U16.pack(self._DELTA_MAGIC), _U8.pack(flags), _U16.pack(len(changed))]
        for field_index, field_name in changed:
            parts.append(_U16.pack(field_index))
            parts.append(self._encode_field_value(record.get(field_name),
                                                  schema[field_name], field_name))

        # Update base record only after the whole record encoded cleanly
        self._base_records[model] = dict(record)
        return b''.join(parts)

    def _decode_delta(self, model: str, blob: bytes, schema: Dict[str, type]) -> Dict[str, Any]:
        """Decode a delta-encoded blob back to a full record."""
        sorted_fields = sorted(schema.keys())
        offset = 0

        magic = _unpack(_U16, blob, offset, 'delta magic')
        offset += 2
        if magic != self._DELTA_MAGIC:
            raise CodecError(
                f"Invalid delta magic: expected 0x{self._DELTA_MAGIC:04X}, "
                f"got 0x{magic:04X}"
            )
        flags = _unpack(_U8, blob, offset, 'delta flags')
        offset += 1
        is_full = bool(flags & 0x01)
        num_changed = _unpack(_U16, blob, offset, 'delta field count')
        offset += 2

        if is_full:
            record = {}
        else:
            base_record = self._base_records.get(model)
            if base_record is None:
                raise CodecError(
                    f"No base record for model '{model}' but delta blob "
                    f"is not a full record"
                )
            record = dict(base_record)

        for _ in range(num_changed):
            field_index = _unpack(_U16, blob, offset, 'delta field index')
            offset += 2
            if field_index >= len(sorted_fields):
                raise CodecError(
                    f"Field index {field_index} out of range "
                    f"(schema has {len(sorted_fields)} fields)"
                )
            value, offset = self._decode_field_value(blob, offset)
            record[sorted_fields[field_index]] = value

        if offset != len(blob):
            raise CodecError(f"Trailing {len(blob) - offset} byte(s) after delta record")
        # Update base record only after a fully successful decode
        self._base_records[model] = dict(record)
        return record

    # --- Binary (Avro/Protobuf-style compact) encoding/decoding ---

    _BINARY_MAGIC = bytes([0xB1, 0x4A])
    _BINARY_VERSION = 1

    # Type tags for binary encoding
    _BIN_TAG_INT = 0x01
    _BIN_TAG_FLOAT = 0x02
    _BIN_TAG_STR = 0x03
    _BIN_TAG_BOOL = 0x04
    _BIN_TAG_NULL = 0x05
    _BIN_TAG_JSON = 0xFF
    _BIN_TAG_FOR_TYPE = {'int': 0x01, 'float': 0x02, 'str': 0x03, 'bool': 0x04}

    @staticmethod
    def _encode_varint(value: int) -> bytes:
        """Encode an unsigned integer (< 2**64) as a little-endian base-128 varint."""
        if value < 0:
            raise CodecError(f"Varint encodes unsigned integers, got {value}")
        if value >= (1 << 64):
            raise CodecError("Varint value exceeds 64 bits")
        buf = bytearray()
        while value > 0x7F:
            buf.append((value & 0x7F) | 0x80)
            value >>= 7
        buf.append(value & 0x7F)
        return bytes(buf)

    @staticmethod
    def _decode_varint(blob: bytes, offset: int) -> Tuple[int, int]:
        """Decode a varint (at most 10 bytes / 64 bits); returns (value, new_offset)."""
        result = 0
        shift = 0
        for _ in range(MAX_VARINT_BYTES):
            if offset >= len(blob):
                raise CodecError("Truncated input: unexpected end of data while decoding varint")
            byte = blob[offset]
            offset += 1
            result |= (byte & 0x7F) << shift
            if (byte & 0x80) == 0:
                if result >= (1 << 64):
                    raise CodecError("Varint value exceeds 64 bits")
                return result, offset
            shift += 7
        raise CodecError(f"Varint longer than {MAX_VARINT_BYTES} bytes")

    @staticmethod
    def _zigzag_encode(n: int) -> int:
        """Zigzag-encode a signed 64-bit integer (0->0, -1->1, 1->2, ...)."""
        if n < INT64_MIN or n > INT64_MAX:
            raise CodecError("Integer out of signed 64-bit range")
        return ((n << 1) ^ (n >> 63)) & 0xFFFFFFFFFFFFFFFF

    @staticmethod
    def _zigzag_decode(z: int) -> int:
        """Decode a zigzag-encoded unsigned integer back to a signed integer."""
        return (z >> 1) ^ -(z & 1)

    @staticmethod
    def _compute_schema_hash(schema: Dict[str, type]) -> int:
        """CRC32 of the sorted field names, for schema validation."""
        field_str = ','.join(sorted(schema.keys()))
        return zlib.crc32(field_str.encode('utf-8')) & 0xFFFFFFFF

    def _encode_tagged_value(self, field_name: str, value: Any, field_type: Any) -> List[bytes]:
        """Shared binary/columnar value encoding: [type_tag][value_data]."""
        value = _validate_value(field_name, value, field_type)
        tn = _type_name(field_type)
        if value is None:
            return [bytes([self._BIN_TAG_NULL])]
        if tn == 'int':
            return [bytes([self._BIN_TAG_INT]), self._encode_varint(self._zigzag_encode(value))]
        if tn == 'float':
            return [bytes([self._BIN_TAG_FLOAT]), _BE_F64.pack(value)]
        if tn == 'str':
            data = value.encode('utf-8')
            return [bytes([self._BIN_TAG_STR]), self._encode_varint(len(data)), data]
        if tn == 'bool':
            return [bytes([self._BIN_TAG_BOOL]), bytes([0x01 if value else 0x00])]
        data = _json_dumps(value)
        return [bytes([self._BIN_TAG_JSON]), self._encode_varint(len(data)), data]

    def _decode_tagged_value(self, blob: bytes, offset: int, field_name: str,
                             field_type: Any) -> Tuple[Any, int]:
        """Shared binary/columnar value decoding with bounds and type checks."""
        type_tag = _unpack(_U8, blob, offset, f"tag of '{field_name}'")
        offset += 1
        if type_tag == self._BIN_TAG_NULL:
            return None, offset
        expected = self._BIN_TAG_FOR_TYPE.get(_type_name(field_type), self._BIN_TAG_JSON)
        if type_tag != expected:
            raise CodecError(
                f"Field '{field_name}': tag 0x{type_tag:02X} does not match "
                f"schema type {_type_name(field_type)}")
        if type_tag == self._BIN_TAG_INT:
            z, offset = self._decode_varint(blob, offset)
            return _check_int_range(self._zigzag_decode(z)), offset
        if type_tag == self._BIN_TAG_FLOAT:
            return _unpack(_BE_F64, blob, offset, field_name), offset + 8
        if type_tag == self._BIN_TAG_BOOL:
            return _unpack(_U8, blob, offset, field_name) != 0x00, offset + 1
        n, offset = self._decode_varint(blob, offset)
        _need(blob, offset, n, field_name)
        raw = blob[offset:offset + n]
        if type_tag == self._BIN_TAG_STR:
            return raw.decode('utf-8'), offset + n
        return _json_loads(raw), offset + n

    def _encode_binary(self, record: Dict[str, Any], schema: Dict[str, type]) -> bytes:
        """Encode a record using compact binary format (Avro/Protobuf-style).

        Wire format:
            Header: [magic: 2B = 0xB1 0x4A] [version: 1B]
                    [field_count: 2B BE] [schema_hash: 4B BE CRC32 of sorted names]
            Per field (sorted name order): [field_index: varint] [type_tag: 1B] [value]

        Type tags: 0x01 int (zigzag varint, signed 64-bit), 0x02 float (8B BE),
        0x03 str (varint length + UTF-8), 0x04 bool (1B), 0x05 null,
        0xFF json (varint length + JSON).
        """
        sorted_fields = sorted(schema.keys())
        if len(sorted_fields) > 0xFFFF:
            raise CodecError("Too many fields for binary codec")
        parts: List[bytes] = [
            self._BINARY_MAGIC,
            _U8.pack(self._BINARY_VERSION),
            _BE_U16.pack(len(sorted_fields)),
            _BE_U32.pack(self._compute_schema_hash(schema)),
        ]
        for idx, field_name in enumerate(sorted_fields):
            parts.append(self._encode_varint(idx))
            parts.extend(self._encode_tagged_value(field_name, record.get(field_name),
                                                   schema[field_name]))
        return b''.join(parts)

    def _decode_binary(self, blob: bytes, schema: Dict[str, type]) -> Dict[str, Any]:
        """Decode a compact binary-encoded blob back to a record dict.

        Raises:
            CodecError: bad magic/version/schema hash, truncated input,
                tag/type mismatch, out-of-range values.
        """
        sorted_fields = sorted(schema.keys())
        offset = 0

        _need(blob, offset, 2, 'binary magic')
        if blob[offset:offset + 2] != self._BINARY_MAGIC:
            raise CodecError(
                f"Invalid binary codec magic: expected "
                f"0x{self._BINARY_MAGIC.hex().upper()}, "
                f"got 0x{blob[offset:offset + 2].hex().upper()}"
            )
        offset += 2

        version = _unpack(_U8, blob, offset, 'binary version')
        offset += 1
        if version != self._BINARY_VERSION:
            raise CodecError(
                f"Unsupported binary codec version: {version} "
                f"(expected {self._BINARY_VERSION})"
            )

        field_count = _unpack(_BE_U16, blob, offset, 'binary field count')
        offset += 2
        stored_hash = _unpack(_BE_U32, blob, offset, 'binary schema hash')
        offset += 4
        expected_hash = self._compute_schema_hash(schema)
        if stored_hash != expected_hash:
            raise CodecError(
                f"Schema hash mismatch: stored 0x{stored_hash:08X} != "
                f"expected 0x{expected_hash:08X}"
            )
        if field_count > len(sorted_fields):
            raise CodecError(
                f"Binary field count {field_count} exceeds schema "
                f"({len(sorted_fields)} fields)")

        record: Dict[str, Any] = {}
        for _ in range(field_count):
            field_index, offset = self._decode_varint(blob, offset)
            if field_index >= len(sorted_fields):
                raise CodecError(
                    f"Field index {field_index} out of range "
                    f"(schema has {len(sorted_fields)} fields)"
                )
            field_name = sorted_fields[field_index]
            record[field_name], offset = self._decode_tagged_value(
                blob, offset, field_name, schema[field_name])

        if offset != len(blob):
            raise CodecError(f"Trailing {len(blob) - offset} byte(s) after binary record")
        return record

    # --- MessagePack encoding/decoding ---

    def _encode_msgpack(self, record: Dict[str, Any]) -> bytes:
        """Encode using MessagePack (if available)."""
        try:
            import msgpack
        except ImportError:
            raise ImportError("msgpack not installed. Use 'json' codec instead.")
        return msgpack.packb(record, use_bin_type=True)

    def _decode_msgpack(self, blob: bytes) -> Dict[str, Any]:
        """Decode from MessagePack (if available), with nesting/size limits."""
        try:
            import msgpack
        except ImportError:
            raise ImportError("msgpack not installed. Use 'json' codec instead.")
        return msgpack.unpackb(blob, raw=False, max_buffer_size=len(blob) + 1)

    # --- Columnar encoding/decoding ---

    _COLUMNAR_MAGIC = bytes([0xC0, 0x1A])
    _COLUMNAR_VERSION = 1

    def _encode_columnar(self, record: Dict[str, Any], schema: Dict[str, type]) -> bytes:
        """Encode a record using the columnar format.

        Wire format:
            Header: [magic: 2B = 0xC0 0x1A] [version: 1B] [field_count: 2B BE]
            Per column (sorted name order):
                [field_name_len: varint] [field_name: UTF-8]
                [encoding: 1B, 0x00 = raw] [type_tag: 1B] [value]
        Type tags and values as in the binary codec.
        """
        sorted_fields = sorted(schema.keys())
        if len(sorted_fields) > 0xFFFF:
            raise CodecError("Too many fields for columnar codec")
        parts: List[bytes] = [
            self._COLUMNAR_MAGIC,
            _U8.pack(self._COLUMNAR_VERSION),
            _BE_U16.pack(len(sorted_fields)),
        ]
        for field_name in sorted_fields:
            name_bytes = field_name.encode('utf-8')
            parts.append(self._encode_varint(len(name_bytes)))
            parts.append(name_bytes)
            parts.append(bytes([0x00]))
            parts.extend(self._encode_tagged_value(field_name, record.get(field_name),
                                                   schema[field_name]))
        return b''.join(parts)

    def _decode_columnar(self, blob: bytes, schema: Dict[str, type]) -> Dict[str, Any]:
        """Decode a columnar-encoded blob back to a record dict.

        Raises:
            CodecError: bad magic/version, truncated input, unknown column,
                unsupported encoding, tag/type mismatch.
        """
        offset = 0
        _need(blob, offset, 2, 'columnar magic')
        if blob[offset:offset + 2] != self._COLUMNAR_MAGIC:
            raise CodecError("Invalid columnar codec magic bytes")
        offset += 2

        version = _unpack(_U8, blob, offset, 'columnar version')
        offset += 1
        if version != self._COLUMNAR_VERSION:
            raise CodecError(f"Unsupported columnar version: {version}")

        field_count = _unpack(_BE_U16, blob, offset, 'columnar field count')
        offset += 2
        if field_count > len(schema):
            raise CodecError(
                f"Columnar field count {field_count} exceeds schema ({len(schema)} fields)")

        record: Dict[str, Any] = {}
        for _ in range(field_count):
            name_len, offset = self._decode_varint(blob, offset)
            _need(blob, offset, name_len, 'column name')
            field_name = blob[offset:offset + name_len].decode('utf-8')
            offset += name_len
            if field_name not in schema:
                raise CodecError(f"Unknown column '{field_name}' in columnar blob")
            if field_name in record:
                raise CodecError(f"Duplicate column '{field_name}' in columnar blob")

            encoding = _unpack(_U8, blob, offset, 'column encoding')
            offset += 1
            if encoding != 0x00:
                raise CodecError(f"Unsupported columnar encoding 0x{encoding:02X}")

            record[field_name], offset = self._decode_tagged_value(
                blob, offset, field_name, schema[field_name])

        if offset != len(blob):
            raise CodecError(f"Trailing {len(blob) - offset} byte(s) after columnar record")
        return record

        return record


# ---------------------------------------------------------------------------
# Pure Python compression implementations (used when native libs unavailable)
# ---------------------------------------------------------------------------

class _PureLZ4:
    """Pure Python LZ4-style fast compression.

    Uses LZ77 with a 4-byte hash table for match finding. The format stores
    sequences of literal runs and match copies.

    Token format per sequence:
        [token: 1B]  high nibble = literal_length, low nibble = match_length - 4
        [extra literal length bytes if >= 15]
        [literal bytes]
        [offset: 2B little-endian]  (omitted for last literal-only sequence)
        [extra match length bytes if >= 19]
    """

    _MAGIC = b'LZ4P'  # Pure-python LZ4 marker
    _MIN_MATCH = 4
    _HASH_BITS = 14
    _HASH_SIZE = 1 << _HASH_BITS

    @classmethod
    def compress(cls, data: bytes) -> bytes:
        """Compress data using LZ4-style algorithm."""
        src = memoryview(data)
        n = len(src)
        if n == 0:
            return cls._MAGIC + struct.pack('<I', 0)

        hash_table = [0] * cls._HASH_SIZE
        output = bytearray(cls._MAGIC)
        output.extend(struct.pack('<I', n))

        anchor = 0
        pos = 0

        while pos < n - cls._MIN_MATCH:
            # Hash 4 bytes at current position
            h = cls._hash4(src, pos)
            ref = hash_table[h]
            hash_table[h] = pos

            # Check for match
            if (ref > 0 and pos - ref < 65536 and
                    src[ref:ref + cls._MIN_MATCH] == src[pos:pos + cls._MIN_MATCH]):
                # Extend match
                match_len = cls._MIN_MATCH
                while (pos + match_len < n and
                       src[ref + match_len] == src[pos + match_len]):
                    match_len += 1

                # Emit literals + match
                literal_len = pos - anchor
                cls._emit_sequence(output, src, anchor, literal_len,
                                   pos - ref, match_len)
                pos += match_len
                anchor = pos
            else:
                pos += 1

        # Emit trailing literals
        literal_len = n - anchor
        if literal_len > 0:
            cls._emit_literals(output, src, anchor, literal_len)

        return bytes(output)

    @classmethod
    def decompress(cls, data: bytes, limit: int = MAX_DECOMPRESSED_BYTES) -> bytes:
        """Decompress LZ4-compressed data producing at most ``limit`` bytes."""
        if data[:4] != cls._MAGIC:
            raise CodecError("Invalid LZ4 pure-python magic")
        _need(data, 4, 4, 'LZ4 size')
        orig_size = struct.unpack('<I', data[4:8])[0]
        if orig_size > limit:
            raise CodecError(f"LZ4 declared size {orig_size} exceeds limit {limit}")
        if orig_size == 0:
            return b''

        src = memoryview(data)
        pos = 8
        output = bytearray()

        while pos < len(src):
            token = src[pos]
            pos += 1

            # Literal length
            literal_len = (token >> 4) & 0x0F
            if literal_len == 15:
                while pos < len(src):
                    extra = src[pos]
                    pos += 1
                    literal_len += extra
                    if extra != 255:
                        break

            # Copy literals
            if len(output) + literal_len > orig_size:
                raise CodecError("LZ4 stream expands past its declared size")
            output.extend(src[pos:pos + literal_len])
            pos += literal_len

            if pos >= len(src):
                break

            # Match offset
            offset = src[pos] | (src[pos + 1] << 8)
            pos += 2

            # Match length
            match_len = (token & 0x0F) + cls._MIN_MATCH
            if (token & 0x0F) == 15:
                while pos < len(src):
                    extra = src[pos]
                    pos += 1
                    match_len += extra
                    if extra != 255:
                        break

            # Copy match (may overlap)
            if offset == 0 or offset > len(output):
                raise CodecError("LZ4 match offset out of range")
            if len(output) + match_len > orig_size:
                raise CodecError("LZ4 stream expands past its declared size")
            match_start = len(output) - offset
            for i in range(match_len):
                output.append(output[match_start + i])

        return bytes(output[:orig_size])

    @classmethod
    def _hash4(cls, data, pos: int) -> int:
        """Hash 4 bytes at position for match finding."""
        v = (data[pos] | (data[pos + 1] << 8) |
             (data[pos + 2] << 16) | (data[pos + 3] << 24))
        return ((v * 2654435761) >> (32 - cls._HASH_BITS)) & (cls._HASH_SIZE - 1)

    @classmethod
    def _emit_sequence(cls, output: bytearray, src, anchor: int,
                       literal_len: int, offset: int, match_len: int) -> None:
        """Emit a literal+match sequence."""
        ml_token = match_len - cls._MIN_MATCH
        token = (min(literal_len, 15) << 4) | min(ml_token, 15)
        output.append(token)

        # Extra literal length
        if literal_len >= 15:
            remaining = literal_len - 15
            while remaining >= 255:
                output.append(255)
                remaining -= 255
            output.append(remaining)

        # Literals
        output.extend(src[anchor:anchor + literal_len])

        # Offset (little-endian 2 bytes)
        output.append(offset & 0xFF)
        output.append((offset >> 8) & 0xFF)

        # Extra match length
        if ml_token >= 15:
            remaining = ml_token - 15
            while remaining >= 255:
                output.append(255)
                remaining -= 255
            output.append(remaining)

    @classmethod
    def _emit_literals(cls, output: bytearray, src, anchor: int,
                       literal_len: int) -> None:
        """Emit a literal-only sequence (no match)."""
        token = min(literal_len, 15) << 4
        output.append(token)

        if literal_len >= 15:
            remaining = literal_len - 15
            while remaining >= 255:
                output.append(255)
                remaining -= 255
            output.append(remaining)

        output.extend(src[anchor:anchor + literal_len])


class _PureSnappy:
    """Pure Python Snappy-style fast compression.

    Uses a simpler format than LZ4: varint-encoded original size,
    then a series of literal and copy commands.

    Commands:
        Literal: [0x00 | (len-1)<<2 for len<=60] [data]
        Copy-1:  [0x01 | ((len-4)<<2) | (offset>>8<<5)] [offset_low]
        Copy-2:  [0x02 | ((len-1)<<2)] [offset: 2B LE]
    """

    _MAGIC = b'SNPY'

    @classmethod
    def compress(cls, data: bytes) -> bytes:
        """Compress data using Snappy-style algorithm."""
        n = len(data)
        output = bytearray(cls._MAGIC)

        # Varint-encode original size
        size = n
        while size >= 0x80:
            output.append((size & 0x7F) | 0x80)
            size >>= 7
        output.append(size & 0x7F)

        if n == 0:
            return bytes(output)

        src = memoryview(data)
        hash_table = {}
        pos = 0
        anchor = 0

        while pos < n - 3:
            # Hash 4 bytes
            key = bytes(src[pos:pos + 4])
            ref = hash_table.get(key, -1)
            hash_table[key] = pos

            if ref >= 0 and pos - ref < 65536:
                # Found match - extend it
                match_len = 4
                while (pos + match_len < n and
                       src[ref + match_len] == src[pos + match_len]):
                    match_len += 1

                # Emit pending literals
                if pos > anchor:
                    cls._emit_literal(output, src, anchor, pos - anchor)

                # Emit copy
                offset = pos - ref
                cls._emit_copy(output, offset, match_len)

                pos += match_len
                anchor = pos
            else:
                pos += 1

        # Trailing literals
        if anchor < n:
            cls._emit_literal(output, src, anchor, n - anchor)

        return bytes(output)

    @classmethod
    def decompress(cls, data: bytes, limit: int = MAX_DECOMPRESSED_BYTES) -> bytes:
        """Decompress Snappy-compressed data producing at most ``limit`` bytes."""
        if data[:4] != cls._MAGIC:
            raise CodecError("Invalid Snappy pure-python magic")

        pos = 4
        # Decode varint original size
        orig_size = 0
        shift = 0
        while True:
            b = data[pos]
            pos += 1
            orig_size |= (b & 0x7F) << shift
            if (b & 0x80) == 0:
                break
            shift += 7

        if orig_size > limit:
            raise CodecError(f"Snappy declared size {orig_size} exceeds limit {limit}")
        output = bytearray()

        while pos < len(data) and len(output) < orig_size:
            tag = data[pos] & 0x03
            pos += 1

            if tag == 0x00:  # Literal
                literal_len = ((data[pos - 1] >> 2) & 0x3F) + 1
                if literal_len == 61:
                    literal_len = data[pos] + 1
                    pos += 1
                elif literal_len == 62:
                    literal_len = (data[pos] | (data[pos + 1] << 8)) + 1
                    pos += 2
                output.extend(data[pos:pos + literal_len])
                pos += literal_len

            elif tag == 0x01:  # Copy with 1-byte offset
                length = ((data[pos - 1] >> 2) & 0x07) + 4
                offset = ((data[pos - 1] >> 5) << 8) | data[pos]
                pos += 1
                if offset == 0 or offset > len(output):
                    raise CodecError("Snappy copy offset out of range")
                start = len(output) - offset
                for i in range(length):
                    output.append(output[start + i])

            elif tag == 0x02:  # Copy with 2-byte offset
                length = ((data[pos - 1] >> 2) & 0x3F) + 1
                offset = data[pos] | (data[pos + 1] << 8)
                pos += 2
                if offset == 0 or offset > len(output):
                    raise CodecError("Snappy copy offset out of range")
                start = len(output) - offset
                for i in range(length):
                    output.append(output[start + i])

        return bytes(output[:orig_size])

    @classmethod
    def _emit_literal(cls, output: bytearray, src, start: int, length: int) -> None:
        """Emit literal bytes."""
        if length <= 60:
            output.append(((length - 1) << 2) | 0x00)
        elif length <= 256:
            output.append((60 << 2) | 0x00)
            output.append(length - 1)
        else:
            output.append((61 << 2) | 0x00)
            output.append((length - 1) & 0xFF)
            output.append(((length - 1) >> 8) & 0xFF)
        output.extend(src[start:start + length])

    @classmethod
    def _emit_copy(cls, output: bytearray, offset: int, length: int) -> None:
        """Emit a copy command."""
        while length > 0:
            if length >= 4 and length <= 11 and offset <= 2047:
                # 1-byte offset copy
                cmd_len = min(length, 11)
                output.append(0x01 | ((cmd_len - 4) << 2) | ((offset >> 8) << 5))
                output.append(offset & 0xFF)
                length -= cmd_len
            else:
                # 2-byte offset copy
                cmd_len = min(length, 64)
                output.append(0x02 | ((cmd_len - 1) << 2))
                output.append(offset & 0xFF)
                output.append((offset >> 8) & 0xFF)
                length -= cmd_len


class _PureZstd:
    """Pure Python Zstandard-style compression.

    Uses zlib internally with a custom framing format that mimics ZSTD's
    block structure. Provides better compression ratios than LZ4/Snappy
    at the cost of speed.

    Frame format:
        [magic: 4B = 'ZSTD']
        [version: 1B]
        [level: 1B]
        [original_size: 4B LE]
        [compressed_data]
    """

    _MAGIC = b'ZSPD'

    @classmethod
    def compress(cls, data: bytes, level: int = -1) -> bytes:
        """Compress data using ZSTD-style algorithm."""
        effective_level = level if level >= 0 else 3
        # Map ZSTD-style levels to zlib levels (higher = more compression)
        zlib_level = min(max(effective_level, 1), 9)

        compressed = zlib.compress(data, zlib_level)

        header = bytearray(cls._MAGIC)
        header.append(1)  # version
        header.append(effective_level & 0xFF)
        header.extend(struct.pack('<I', len(data)))

        return bytes(header) + compressed

    @classmethod
    def decompress(cls, data: bytes, limit: int = MAX_DECOMPRESSED_BYTES) -> bytes:
        """Decompress ZSTD-compressed data producing at most ``limit`` bytes."""
        if data[:4] != cls._MAGIC:
            raise CodecError("Invalid ZSTD pure-python magic")
        _need(data, 4, 6, 'ZSTD header')

        _version = data[4]
        _level = data[5]
        orig_size = struct.unpack('<I', data[6:10])[0]

        if orig_size > limit:
            raise CodecError(f"ZSTD declared size {orig_size} exceeds limit {limit}")
        decompressed = _bounded_zlib(data[10:], orig_size)
        if len(decompressed) != orig_size:
            raise ValueError(
                f"ZSTD decompressed size mismatch: expected {orig_size}, "
                f"got {len(decompressed)}"
            )
        return decompressed
