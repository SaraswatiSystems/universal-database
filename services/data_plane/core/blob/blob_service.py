"""Blob Service - Chunked storage for large binary objects."""

import gzip
import hashlib
import io
import json
import functools
import os
import threading
import time
import zlib
from typing import Any, Callable, BinaryIO, Dict, Iterator, List, Optional, Tuple, Union

from services.data_plane.core.blob.disk_store import BlobDiskStore
from services.data_plane.core.blob.interfaces import BlobServiceInterface

# Valid storage tiers ordered from hottest to coldest
_VALID_TIERS = ('hot', 'warm', 'cold', 'archive')

# Auto-tiering thresholds: (min_access_count, tier)
# Blobs with access_count >= threshold stay in that tier
_AUTO_TIER_THRESHOLDS = [
    (20, 'hot'),
    (5, 'warm'),
    (1, 'cold'),
    (0, 'archive'),
]

# Access-count persistence is debounced: get() only marks counts dirty, and
# tiers.json is rewritten once this many gets have accumulated or this many
# seconds have passed since the last write (checked on the next get), and on
# close()/flush_tiers(). Trade-off: a crash can lose up to this many recent
# access-count increments (affecting auto_tier decisions slightly), but the hot
# read path does not fsync on every get. Explicit tier changes (set_tier,
# auto_tier, delete) are written immediately.
_ACCESS_FLUSH_EVERY = 256
_ACCESS_FLUSH_SECONDS = 5.0

# Content-defined chunking (gear hash). The table is fixed forever: changing
# it would change cut points and stop new data deduping against old chunks.
_GEAR = tuple(int.from_bytes(hashlib.sha256(b'blob-gear-%d' % i).digest()[:4], 'big')
              for i in range(256))
_CHUNKERS = ('fixed', 'cdc')


def _gear_cut(buf: bytes, min_size: int, mask: int, max_size: int) -> int:
    """Return the length of the first CDC chunk in ``buf`` (<= max_size).

    Bytes before ``min_size`` are skipped; the 32-bit gear hash is
    ``h = (h << 1) + GEAR[b]``, and a cut is made after a byte where
    ``h & mask == 0``. Only the last 32 bytes influence ``h``, so cut points
    resynchronise shortly after an insert or delete.
    """
    n = min(len(buf), max_size)
    if n <= min_size:
        return n
    gear = _GEAR
    h = 0
    i = min_size
    for b in buf[min_size:n]:
        h = ((h << 1) + gear[b]) & 0xFFFFFFFF
        i += 1
        if not h & mask:
            return i
    return n

# Default per-blob size cap (AUD9-12). Generous so existing callers keep
# working; pass max_blob_size=None to disable or a smaller int to tighten.
DEFAULT_MAX_BLOB_SIZE = 4 * 1024 ** 3  # 4 GiB


class BlobTooLargeError(ValueError):
    """Raised when a put exceeds the service's max_blob_size."""


MAX_BLOB_ID_LEN = 4096
MAX_BLOB_METADATA_BYTES = 64 * 1024


def _validate_blob_id(blob_id: Any) -> str:
    """AUD25-BLOB-2: non-empty str, <= MAX_BLOB_ID_LEN chars, no NUL."""
    if not isinstance(blob_id, str) or not blob_id:
        raise ValueError("blob_id must be a non-empty string")
    if len(blob_id) > MAX_BLOB_ID_LEN:
        raise ValueError(f"blob_id longer than {MAX_BLOB_ID_LEN} characters")
    if '\x00' in blob_id:
        raise ValueError("blob_id must not contain NUL")
    return blob_id


def _validate_metadata(metadata: Any) -> Dict[str, Any]:
    """Return a JSON round-tripped copy of metadata; ValueError if not JSON.

    Same rule in memory and disk mode (AUD9-12): a dict with string keys and
    JSON-serialisable, finite values.
    """
    if metadata is None:
        return {}
    if not isinstance(metadata, dict):
        raise ValueError("Blob metadata must be a dict")
    try:
        text = json.dumps(metadata, allow_nan=False)
    except (TypeError, ValueError) as e:
        raise ValueError(f"Blob metadata must be JSON-serialisable: {e}") from e
    if len(text.encode('utf-8')) > MAX_BLOB_METADATA_BYTES:
        raise ValueError(f"Blob metadata exceeds {MAX_BLOB_METADATA_BYTES} bytes serialised")
    return json.loads(text)


def _locked(fn: Callable) -> Callable:
    """Run a method under the service-wide re-entrant lock."""
    @functools.wraps(fn)
    def wrapper(self, *args, **kwargs):
        with self._lock:
            return fn(self, *args, **kwargs)
    return wrapper


class ChunkedBlobService(BlobServiceInterface):
    """Blob storage with chunking, range reads, content-addressable storage,
    compression, and tiered storage."""

    def __init__(self, chunk_size: int = 64 * 1024, storage_backend=None,
                 data_dir: Optional[str] = None, sync_mode: str = 'fsync',
                 max_blob_size: Optional[int] = DEFAULT_MAX_BLOB_SIZE,
                 chunker: str = 'fixed', cdc_min: int = 8 * 1024,
                 cdc_avg: int = 16 * 1024, cdc_max: int = 64 * 1024,
                 compression: str = 'none'):
        """Initialize blob service.

        Args:
            chunk_size: Size of each chunk in bytes (default: 64KB)
            storage_backend: Underlying storage service (unused for chunk data)
            data_dir: If given, blobs persist durably under this directory
            sync_mode: 'fsync' (default) or 'none' to skip fsync
            max_blob_size: Max bytes per blob (default 4 GiB); None = no cap.
                A put over the cap raises BlobTooLargeError and stores nothing.
            chunker: 'fixed' (default, chunk_size pieces) or 'cdc'
                (content-defined gear-hash chunking, dedups shifted content).
                Only affects new puts; chunks are sha256-addressed and shared
                across blobs with refcounts either way.
            cdc_min / cdc_avg / cdc_max: CDC chunk bounds; cdc_avg must be a
                power of two with cdc_min < cdc_avg <= cdc_max.
            compression: 'none' (default), 'zlib' or 'gzip' for new chunks.
                Each chunk records its own algorithm, so mixed stores read back.
        """
        if chunker not in _CHUNKERS:
            raise ValueError(f"chunker must be one of {_CHUNKERS}")
        for v in (cdc_min, cdc_avg, cdc_max):
            if not isinstance(v, int) or isinstance(v, bool) or v <= 0:
                raise ValueError("cdc_min/cdc_avg/cdc_max must be positive ints")
        if cdc_avg & (cdc_avg - 1) or not cdc_min < cdc_avg <= cdc_max:
            raise ValueError("need cdc_min < cdc_avg <= cdc_max, cdc_avg a power of two")
        self._chunker = chunker
        self._cdc = (cdc_min, cdc_avg - 1, cdc_max)
        if max_blob_size is not None and (
                not isinstance(max_blob_size, int) or isinstance(max_blob_size, bool)
                or max_blob_size < 0):
            raise ValueError("max_blob_size must be a non-negative int or None")
        self._max_blob_size = max_blob_size
        # Serialises chunk writes, manifest commits and refcount updates so
        # concurrent puts/deletes of the same (or chunk-sharing) ids stay consistent.
        self._lock = threading.RLock()
        self._chunk_size = chunk_size
        self._storage = storage_backend
        self._metadata = {}  # blob_id -> {size, chunks, hash, created_at, metadata}
        self._chunks = {}  # chunk_id -> bytes
        self._content_index = {}  # content_hash -> set(blob_ids)
        self._chunk_refcounts = {}  # chunk_id -> int

        # Compression settings
        self._compression = 'none'  # 'none', 'zlib', 'gzip'
        self.set_compression(compression)

        # Tiered storage: blob_id -> tier ('hot', 'warm', 'cold', 'archive')
        self._tiers: Dict[str, str] = {}
        # Access tracking: blob_id -> access count
        self._access_counts: Dict[str, int] = {}
        self._access_dirty = 0
        self._last_tier_flush = time.monotonic()

        self._stats = {
            'blobs_stored': 0,
            'blobs_deleted': 0,
            'bytes_written': 0,
            'bytes_read': 0,
            'chunks_created': 0,
            'range_reads': 0,
            'dedup_hits': 0,
            'bytes_saved': 0,
        }

        self._disk: Optional[BlobDiskStore] = None
        if data_dir is not None:
            self._disk = BlobDiskStore(data_dir, sync_mode)
            for blob_id, m in self._disk.load().items():
                m['chunk_count'] = len(m['chunks'])
                self._metadata[blob_id] = m
                self._content_index.setdefault(m['hash'], set()).add(blob_id)
                for c in m['chunks']:
                    self._chunk_refcounts[c['chunk_id']] = \
                        self._chunk_refcounts.get(c['chunk_id'], 0) + 1
            self._startup_gc()
            tiers, counts = self._disk.load_tiers()  # RuntimeError if corrupt
            self._tiers = {k: v for k, v in tiers.items()
                           if k in self._metadata and v in _VALID_TIERS}
            self._access_counts = {k: v for k, v in counts.items() if k in self._metadata}

    def _persist_tiers(self) -> None:
        """Write tier assignments and access counts to tiers.json (caller holds lock)."""
        self._access_dirty = 0
        self._last_tier_flush = time.monotonic()
        if self._disk is not None:
            self._disk.write_tiers(dict(self._tiers), dict(self._access_counts))

    @_locked
    def flush_tiers(self) -> None:
        """Persist any pending (debounced) access-count updates."""
        if self._access_dirty:
            self._persist_tiers()

    @_locked
    def set_compression(self, algorithm: str) -> None:
        """Set the compression algorithm for blob chunks.

        When enabled, new chunks stored via put() are compressed before
        storage and decompressed transparently on get(). Existing chunks
        are not retroactively compressed.

        Args:
            algorithm: Compression algorithm. Supported: 'none', 'zlib', 'gzip'.

        Raises:
            ValueError: If algorithm is not supported.
        """
        if algorithm not in ('none', 'zlib', 'gzip'):
            raise ValueError(
                f"Unsupported compression algorithm: '{algorithm}'. "
                "Use 'none', 'zlib', or 'gzip'."
            )
        self._compression = algorithm

    def _compress_chunk(self, data: bytes) -> bytes:
        """Compress a chunk using the current compression algorithm.

        Args:
            data: Raw chunk data.

        Returns:
            Compressed bytes.
        """
        if self._compression == 'zlib':
            return zlib.compress(data)
        elif self._compression == 'gzip':
            return gzip.compress(data, mtime=0)
        return data

    def _decompress_chunk(self, data: bytes, algorithm: str) -> bytes:
        """Decompress a chunk.

        Args:
            data: Compressed chunk data.
            algorithm: The algorithm that was used to compress ('none', 'zlib', 'gzip').

        Returns:
            Decompressed bytes.
        """
        if algorithm == 'zlib':
            return zlib.decompress(data)
        elif algorithm == 'gzip':
            return gzip.decompress(data)
        return data

    def _startup_gc(self) -> int:
        """Delete chunk files no manifest references (left by a crashed put).

        Runs after every manifest loaded successfully (``load`` raises on a
        corrupt manifest, so we never get here with a partial view). Only
        content-addressed names (64 hex chars) are touched; refcounts are
        rebuilt from manifests and are not changed.

        Returns:
            Number of chunk files removed.
        """
        removed = 0
        for chunk_id in self._disk.list_chunks():
            if chunk_id in self._chunk_refcounts:
                continue
            if len(chunk_id) != 64 or any(c not in '0123456789abcdef' for c in chunk_id):
                continue
            try:
                self._disk.delete_chunk(chunk_id)
                removed += 1
            except OSError:
                pass  # left for gc()
        return removed

    def _store_chunk(self, chunk_id: str, stored: bytes) -> bool:
        """Persist a chunk (disk store or in-memory dict); idempotent.

        Returns:
            True if the chunk was newly written by this call.
        """
        if self._disk is not None:
            return self._disk.write_chunk(chunk_id, stored)
        if chunk_id not in self._chunks:
            self._chunks[chunk_id] = stored
            return True
        return False

    def _discard_uncommitted(self, written: List[str]) -> None:
        """Remove chunks a failed put wrote that no committed blob references."""
        for chunk_id in written:
            if self._chunk_refcounts.get(chunk_id, 0) > 0:
                continue
            self._chunks.pop(chunk_id, None)
            if self._disk is not None:
                try:
                    self._disk.delete_chunk(chunk_id)
                except OSError:
                    pass  # left for gc()

    def _release_chunks(self, chunks: List[Dict[str, Any]]) -> None:
        """Decrement refcounts for chunk refs, removing chunks at zero."""
        for chunk_info in chunks:
            chunk_id = chunk_info['chunk_id']
            count = self._chunk_refcounts.get(chunk_id, 1) - 1
            if count > 0:
                self._chunk_refcounts[chunk_id] = count
                continue
            self._chunk_refcounts.pop(chunk_id, None)
            self._chunks.pop(chunk_id, None)
            if self._disk is not None:
                self._disk.delete_chunk(chunk_id)

    def _index_remove(self, blob_id: str, content_hash: str) -> None:
        ids = self._content_index.get(content_hash)
        if ids is not None:
            ids.discard(blob_id)
            if not ids:
                del self._content_index[content_hash]

    @_locked
    def put(self, blob_id: str, data: Union[bytes, bytearray, BinaryIO, str, 'os.PathLike[str]'],
            metadata: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        """Store a blob with streaming chunking and content-addressed dedup.

        Args:
            blob_id: Unique identifier for the blob (re-putting replaces it)
            data: bytes, a str (stored as UTF-8 text, never treated as a path),
                a binary file object, or an os.PathLike path whose file is read
            metadata: Optional metadata dict

        Returns:
            Dict with blob info (size, chunks, hash, deduplicated)

        Raises:
            ValueError: If data is not one of the supported types, or
                metadata is not a JSON-serialisable dict.
            BlobTooLargeError: If the data exceeds max_blob_size.
        """
        _validate_blob_id(blob_id)
        metadata = _validate_metadata(metadata)
        close_after = False
        if isinstance(data, (bytes, bytearray, memoryview)):
            stream: BinaryIO = io.BytesIO(bytes(data))
        elif isinstance(data, str):
            stream = io.BytesIO(data.encode('utf-8'))
        elif isinstance(data, os.PathLike):
            stream = open(data, 'rb')
            close_after = True
        elif hasattr(data, 'read'):
            stream = data  # type: ignore[assignment]
        else:
            raise ValueError("Data must be bytes, str, a binary file object, or an os.PathLike path")

        # Whole-blob hash is built lazily: a single-chunk blob reuses the
        # chunk's own digest instead of hashing the same bytes again.
        whole = None
        first_piece: Optional[bytes] = None
        first_hex: Optional[str] = None
        chunks: List[Dict[str, Any]] = []
        offset = 0
        new_chunks = 0
        written: List[str] = []
        committed = False
        try:
            for piece in self._iter_pieces(stream):
                if (self._max_blob_size is not None
                        and offset + len(piece) > self._max_blob_size):
                    raise BlobTooLargeError(
                        f"Blob {blob_id!r} exceeds max_blob_size {self._max_blob_size}")
                piece_hex = hashlib.sha256(piece).hexdigest()
                if first_piece is None and whole is None:
                    first_piece, first_hex = piece, piece_hex
                else:
                    if whole is None:
                        whole = hashlib.sha256(first_piece)
                        first_piece = None
                    whole.update(piece)
                stored = self._compress_chunk(piece)
                chunk_id = (piece_hex if stored is piece
                            else hashlib.sha256(stored).hexdigest())
                if chunk_id not in self._chunk_refcounts and chunk_id not in self._chunks:
                    new_chunks += 1
                if self._store_chunk(chunk_id, stored):
                    written.append(chunk_id)
                chunks.append({
                    'chunk_id': chunk_id,
                    'offset': offset,
                    'size': len(piece),
                    'stored_size': len(stored),
                    'compression': self._compression,
                    'hash': piece_hex,
                })
                offset += len(piece)

            if whole is not None:
                content_hash = whole.hexdigest()
            elif first_hex is not None:
                content_hash = first_hex
            else:
                content_hash = hashlib.sha256(b'').hexdigest()
            meta = {
                'size': offset,
                'chunks': chunks,
                'hash': content_hash,
                'created_at': time.time(),
                'metadata': metadata,
                'chunk_count': len(chunks),
            }
            # Commit point: manifest after all chunks are durable.
            if self._disk is not None:
                self._disk.write_manifest(
                    blob_id, {k: v for k, v in meta.items() if k != 'chunk_count'})
            committed = True
        finally:
            if close_after:
                stream.close()
            if not committed:
                # A failed stream read or manifest write must not leave orphans.
                self._discard_uncommitted(written)

        # O(1): any holder other than blob_id means the content is shared.
        holders = self._content_index.get(content_hash)
        deduplicated = bool(holders) and (len(holders) > 1 or blob_id not in holders)
        old = self._metadata.get(blob_id)
        for chunk_info in chunks:
            cid = chunk_info['chunk_id']
            self._chunk_refcounts[cid] = self._chunk_refcounts.get(cid, 0) + 1
        self._metadata[blob_id] = meta
        if old is not None:
            self._index_remove(blob_id, old['hash'])
            self._release_chunks(old['chunks'])
        self._content_index.setdefault(content_hash, set()).add(blob_id)

        self._stats['blobs_stored'] += 1
        self._stats['bytes_written'] += offset
        self._stats['chunks_created'] += new_chunks
        if deduplicated:
            self._stats['dedup_hits'] += 1
            self._stats['bytes_saved'] += offset

        return {
            'blob_id': blob_id,
            'size': offset,
            'hash': content_hash,
            'chunks': len(chunks),
            'deduplicated': deduplicated,
        }

    def _read_piece(self, stream: BinaryIO, n: int) -> bytes:
        piece = stream.read(n)
        if piece and not isinstance(piece, (bytes, bytearray)):
            raise ValueError("File object must be opened in binary mode")
        return bytes(piece) if piece else b''

    def _iter_pieces(self, stream: BinaryIO) -> Iterator[bytes]:
        """Split a stream into chunk pieces using the configured chunker."""
        if self._chunker == 'fixed':
            while True:
                piece = self._read_piece(stream, self._chunk_size)
                if not piece:
                    return
                yield piece
        min_size, mask, max_size = self._cdc
        buf = b''
        eof = False
        while True:
            while not eof and len(buf) < max_size:
                more = self._read_piece(stream, max_size)
                if not more:
                    eof = True
                buf += more
            if not buf:
                return
            cut = _gear_cut(buf, min_size, mask, max_size)
            yield buf[:cut]
            buf = buf[cut:]

    def _get_chunk_data(self, chunk_info: Dict[str, Any]) -> bytes:
        """Retrieve and decompress a single chunk.

        Args:
            chunk_info: Chunk metadata dict with chunk_id, compression, etc.

        Returns:
            Decompressed chunk bytes.

        Raises:
            ValueError: If chunk is missing from storage.
        """
        if self._disk is not None:
            stored_data = self._disk.read_chunk(chunk_info['chunk_id'])
        else:
            stored_data = self._chunks.get(chunk_info['chunk_id'])
        if stored_data is None:
            raise ValueError(f"Missing chunk: {chunk_info['chunk_id']}")
        # Chunks are content-addressed: verify on every read so a torn or
        # bit-rotted chunk file is reported instead of returned as data.
        if hashlib.sha256(stored_data).hexdigest() != chunk_info['chunk_id']:
            raise ValueError(f"Corrupt chunk (checksum mismatch): {chunk_info['chunk_id']}")
        compression = chunk_info.get('compression', 'none')
        if compression and compression != 'none':
            return self._decompress_chunk(stored_data, compression)
        return stored_data

    @_locked
    def get(self, blob_id: str, byte_range: Optional[Tuple[int, int]] = None) -> Optional[bytes]:
        """Retrieve a blob or byte range.

        Args:
            blob_id: Blob identifier
            byte_range: Optional (start, end) byte range (inclusive start, exclusive end)

        Returns:
            Blob data or None if not found
        """
        if not isinstance(blob_id, str):
            raise ValueError("blob_id must be a string")
        if blob_id not in self._metadata:
            return None

        self._access_counts[blob_id] = self._access_counts.get(blob_id, 0) + 1
        if self._disk is not None:
            self._access_dirty += 1
            if (self._access_dirty >= _ACCESS_FLUSH_EVERY or
                    time.monotonic() - self._last_tier_flush >= _ACCESS_FLUSH_SECONDS):
                self._persist_tiers()
        meta = self._metadata[blob_id]

        if byte_range is None:
            result = b''.join(self._get_chunk_data(c) for c in meta['chunks'])
            self._stats['bytes_read'] += len(result)
            return result

        start, end = self._check_range(byte_range, meta['size'])
        self._stats['range_reads'] += 1
        if start == end:
            return b''  # empty range, e.g. (0, 0) or (size, size)

        parts = []
        for chunk_info in meta['chunks']:
            chunk_start = chunk_info['offset']
            chunk_end = chunk_start + chunk_info['size']
            if chunk_end <= start:
                continue
            if chunk_start >= end:
                break
            chunk_data = self._get_chunk_data(chunk_info)
            parts.append(chunk_data[max(0, start - chunk_start):min(chunk_info['size'], end - chunk_start)])
        result = b''.join(parts)
        self._stats['bytes_read'] += len(result)
        return result

    @staticmethod
    def _check_range(byte_range: Any, size: int) -> Tuple[int, int]:
        """Validate a (start, end) range of ints; ValueError otherwise."""
        try:
            start, end = byte_range
        except (TypeError, ValueError):
            raise ValueError(f"Invalid byte range: {byte_range!r}") from None
        for v in (start, end):
            if not isinstance(v, int) or isinstance(v, bool):
                raise ValueError(f"Invalid byte range: {byte_range!r}")
        if start < 0 or end > size or start > end:
            raise ValueError(f"Invalid byte range: {byte_range} for blob size {size}")
        return start, end

    def iter_chunks(self, blob_id: str,
                    byte_range: Optional[Tuple[int, int]] = None) -> Iterator[bytes]:
        """Stream a blob (or byte range) one chunk at a time.

        Memory use is bounded by chunk_size instead of the blob size. The
        chunk list is snapshotted at the first next(); each chunk is read
        under the lock and checksum-verified. If the blob is replaced or
        deleted and its chunks reclaimed mid-iteration, ValueError
        ("Missing chunk") is raised rather than mixing versions silently.

        Args:
            blob_id: Blob identifier
            byte_range: Optional (start, end), end exclusive

        Yields:
            Non-empty byte pieces in order.

        Raises:
            KeyError: If the blob does not exist.
            ValueError: On an invalid range or a missing/corrupt chunk.
        """
        if not isinstance(blob_id, str):
            raise ValueError("blob_id must be a string")
        with self._lock:
            meta = self._metadata.get(blob_id)
            if meta is None:
                raise KeyError(f"Blob not found: {blob_id}")
            chunks = list(meta['chunks'])
            size = meta['size']
            if byte_range is None:
                start, end = 0, size
            else:
                start, end = self._check_range(byte_range, size)
                self._stats['range_reads'] += 1
            self._access_counts[blob_id] = self._access_counts.get(blob_id, 0) + 1
        for chunk_info in chunks:
            cs = chunk_info['offset']
            ce = cs + chunk_info['size']
            if ce <= start:
                continue
            if cs >= end:
                break
            with self._lock:
                data = self._get_chunk_data(chunk_info)
                piece = data[max(0, start - cs):min(chunk_info['size'], end - cs)]
                self._stats['bytes_read'] += len(piece)
            if piece:
                yield piece

    @_locked
    def delete(self, blob_id: str) -> bool:
        """Delete a blob: remove its manifest, then release chunk refcounts.

        Args:
            blob_id: Blob identifier

        Returns:
            True if deleted, False if not found
        """
        if not isinstance(blob_id, str):
            raise ValueError("blob_id must be a string")
        if blob_id not in self._metadata:
            return False
        if self._disk is not None:
            self._disk.delete_manifest(blob_id)
        meta = self._metadata.pop(blob_id)
        self._index_remove(blob_id, meta['hash'])
        self._release_chunks(meta['chunks'])
        had_tier = self._tiers.pop(blob_id, None) is not None
        had_count = self._access_counts.pop(blob_id, None) is not None
        if had_tier or had_count:
            self._persist_tiers()
        self._stats['blobs_deleted'] += 1
        return True

    def close(self) -> None:
        """Flush debounced access counts; every other write is already durable.

        Idempotent: calling it again (or on a memory-only service) is a no-op.
        """
        self.flush_tiers()

    def _physical_chunks(self) -> Dict[str, int]:
        """Map each live physical chunk to its stored size."""
        if self._disk is None:
            return {cid: len(b) for cid, b in self._chunks.items()}
        sizes: Dict[str, int] = {}
        for meta in self._metadata.values():
            for c in meta['chunks']:
                sizes[c['chunk_id']] = c.get('stored_size', c['size'])
        return sizes

    @_locked
    def stat(self, blob_id: str) -> Optional[Dict[str, Any]]:
        """Get blob metadata.

        Args:
            blob_id: Blob identifier

        Returns:
            Metadata dict or None if not found
        """
        if not isinstance(blob_id, str):
            raise ValueError("blob_id must be a string")
        if blob_id not in self._metadata:
            return None

        meta = self._metadata[blob_id].copy()
        return {
            'blob_id': blob_id,
            'size': meta['size'],
            'hash': meta['hash'],
            'chunk_count': meta['chunk_count'],
            'created_at': meta['created_at'],
            'metadata': meta['metadata'],
        }

    @_locked
    def list_blobs(self, prefix: Optional[str] = None) -> List[str]:
        """List all blob IDs, optionally filtered by prefix.

        Args:
            prefix: Optional prefix filter

        Returns:
            List of blob IDs
        """
        if prefix is None:
            return list(self._metadata.keys())
        if not isinstance(prefix, str):
            raise ValueError("prefix must be a string or None")

        return [blob_id for blob_id in self._metadata.keys()
                if blob_id.startswith(prefix)]

    @_locked
    def get_stats(self) -> Dict[str, Any]:
        """Get service statistics including dedup metrics.

        Returns:
            Stats dict
        """
        total_blob_bytes = sum(meta['size'] for meta in self._metadata.values())
        physical = self._physical_chunks()
        total_chunk_bytes = sum(physical.values())
        unique_content_count = len(self._content_index)
        total_blob_count = len(self._metadata)
        dedup_ratio = (1.0 - unique_content_count / total_blob_count) if total_blob_count > 0 else 0.0

        return {
            **self._stats,
            'active_blobs': total_blob_count,
            'total_chunks': len(physical),
            'total_blob_bytes': total_blob_bytes,
            'total_chunk_bytes': total_chunk_bytes,
            'avg_blob_size': total_blob_bytes / total_blob_count if total_blob_count > 0 else 0,
            'unique_content': unique_content_count,
            'dedup_ratio': dedup_ratio,
        }

    @_locked
    def deduplicate(self, blob_id: str) -> Dict[str, Any]:
        """Check if blob content already exists elsewhere, return dedup info.

        Args:
            blob_id: Blob identifier to check for duplicates

        Returns:
            Dict with deduplication info including whether duplicates exist,
            the content hash, and list of blob_ids sharing the same content.
        """
        if blob_id not in self._metadata:
            return {
                'blob_id': blob_id,
                'found': False,
                'error': 'Blob not found',
            }

        meta = self._metadata[blob_id]
        content_hash = meta['hash']

        # Look up other blobs with the same content hash
        sharing_blobs = set()
        if content_hash in self._content_index:
            sharing_blobs = self._content_index[content_hash] - {blob_id}

        return {
            'blob_id': blob_id,
            'found': True,
            'content_hash': content_hash,
            'has_duplicates': len(sharing_blobs) > 0,
            'duplicate_count': len(sharing_blobs),
            'duplicate_blob_ids': list(sharing_blobs),
            'size': meta['size'],
        }

    @_locked
    def gc(self, dry_run: bool = True) -> Dict[str, Any]:
        """Garbage collect orphaned chunks.

        Finds all chunks with refcount <= 0 or chunks not referenced by any
        blob metadata, and optionally deletes them.

        Args:
            dry_run: If True, only report what would be cleaned without
                     actually deleting. If False, perform the cleanup.

        Returns:
            Dict with gc stats: orphaned_chunks, bytes_freed, dry_run
        """
        # Build set of all chunk_ids referenced by active blob metadata
        referenced_chunk_ids = set()
        for meta in self._metadata.values():
            for chunk_info in meta['chunks']:
                referenced_chunk_ids.add(chunk_info['chunk_id'])

        if self._disk is not None:
            existing = self._disk.list_chunks()
        else:
            existing = {cid: len(b) for cid, b in self._chunks.items()}
        orphaned_chunks = [cid for cid in existing
                           if cid not in referenced_chunk_ids
                           or self._chunk_refcounts.get(cid, 1) <= 0]
        bytes_freed = sum(existing[cid] for cid in orphaned_chunks)

        if not dry_run:
            for chunk_id in orphaned_chunks:
                self._chunks.pop(chunk_id, None)
                self._chunk_refcounts.pop(chunk_id, None)
                if self._disk is not None:
                    self._disk.delete_chunk(chunk_id)

        return {
            'orphaned_chunks': len(orphaned_chunks),
            'bytes_freed': bytes_freed,
            'dry_run': dry_run,
        }

    @_locked
    def get_dedup_stats(self) -> Dict[str, Any]:
        """Get deduplication statistics.

        Returns:
            Dict with dedup metrics: total_blobs, unique_content,
            bytes_saved, dedup_ratio, dedup_hits, etc.
        """
        total_blobs = len(self._metadata)
        unique_content = len(self._content_index)
        total_logical_bytes = sum(meta['size'] for meta in self._metadata.values())
        total_physical_bytes = sum(self._physical_chunks().values())
        sizes: Dict[str, int] = {}
        chunk_refs = 0
        logical_chunk_bytes = 0
        for meta in self._metadata.values():
            for c in meta['chunks']:
                chunk_refs += 1
                logical_chunk_bytes += c['size']
                sizes.setdefault(c['chunk_id'], c['size'])
        chunk_level = {
            'chunker': self._chunker,
            'compression': self._compression,
            'chunk_refs': chunk_refs,
            'unique_chunks': len(sizes),
            'shared_chunks': sum(1 for cid in sizes
                                 if self._chunk_refcounts.get(cid, 0) > 1),
            'chunk_bytes_saved': logical_chunk_bytes - sum(sizes.values()),
        }
        dedup_ratio = (1.0 - unique_content / total_blobs) if total_blobs > 0 else 0.0

        return {
            'total_blobs': total_blobs,
            'unique_content': unique_content,
            'dedup_hits': self._stats['dedup_hits'],
            'bytes_saved': self._stats['bytes_saved'],
            'dedup_ratio': dedup_ratio,
            'total_logical_bytes': total_logical_bytes,
            'total_physical_bytes': total_physical_bytes,
            'space_amplification': total_logical_bytes / total_physical_bytes if total_physical_bytes > 0 else 1.0,
            **chunk_level,
        }

    @_locked
    def verify_integrity(self, blob_id: str) -> Dict[str, Any]:
        """Verify blob integrity by re-computing hashes.

        Args:
            blob_id: Blob identifier

        Returns:
            Verification result dict
        """
        if blob_id not in self._metadata:
            return {'valid': False, 'error': 'Blob not found'}

        meta = self._metadata[blob_id]

        # Reconstruct full blob
        try:
            data = self.get(blob_id)
        except ValueError as e:  # missing or checksum-mismatched chunk
            return {'valid': False, 'error': 'Chunk integrity errors', 'chunk_errors': [str(e)]}
        if data is None:
            return {'valid': False, 'error': 'Failed to retrieve blob'}

        # Verify content hash
        actual_hash = hashlib.sha256(data).hexdigest()
        expected_hash = meta['hash']

        if actual_hash != expected_hash:
            return {
                'valid': False,
                'error': 'Content hash mismatch',
                'expected': expected_hash,
                'actual': actual_hash,
            }

        # Verify chunk hashes (against decompressed data)
        chunk_errors = []
        for chunk_info in meta['chunks']:
            try:
                chunk_data = self._get_chunk_data(chunk_info)
            except ValueError as e:
                chunk_errors.append(str(e))
                continue

            actual_chunk_hash = (hashlib.md5(chunk_data).hexdigest() if len(chunk_info['hash']) == 32
                                 else hashlib.sha256(chunk_data).hexdigest())
            if actual_chunk_hash != chunk_info['hash']:
                chunk_errors.append(
                    f"Chunk {chunk_info['chunk_id']} hash mismatch: "
                    f"expected {chunk_info['hash']}, got {actual_chunk_hash}"
                )

        if chunk_errors:
            return {
                'valid': False,
                'error': 'Chunk integrity errors',
                'chunk_errors': chunk_errors,
            }

        return {
            'valid': True,
            'blob_id': blob_id,
            'size': meta['size'],
            'hash': expected_hash,
            'chunks_verified': len(meta['chunks']),
        }

    # ------------------------------------------------------------------
    # Tiered Storage
    # ------------------------------------------------------------------

    @_locked
    def set_tier(self, blob_id: str, tier: str) -> bool:
        """Set the storage tier for a blob.

        Args:
            blob_id: Blob identifier.
            tier: Storage tier. Must be one of 'hot', 'warm', 'cold', 'archive'.

        Returns:
            True if tier was set, False if blob not found.

        Raises:
            ValueError: If tier is invalid.
        """
        if tier not in _VALID_TIERS:
            raise ValueError(
                f"Invalid tier '{tier}'. Must be one of: {', '.join(_VALID_TIERS)}"
            )
        if blob_id not in self._metadata:
            return False
        self._tiers[blob_id] = tier
        self._persist_tiers()
        return True

    @_locked
    def get_tier(self, blob_id: str) -> Optional[str]:
        """Get the storage tier for a blob.

        Args:
            blob_id: Blob identifier.

        Returns:
            Current tier string, or None if blob not found.
        """
        if blob_id not in self._metadata:
            return None
        return self._tiers.get(blob_id, 'hot')

    @_locked
    def auto_tier(self, blob_id: str) -> Dict[str, Any]:
        """Automatically assign a storage tier based on access frequency.

        Blobs with higher access counts stay in hotter tiers. The
        thresholds are:
          - >= 20 accesses  -> 'hot'
          - >= 5  accesses  -> 'warm'
          - >= 1  access    -> 'cold'
          - 0     accesses  -> 'archive'

        Args:
            blob_id: Blob identifier.

        Returns:
            Dict with blob_id, old_tier, new_tier, access_count.
        """
        if blob_id not in self._metadata:
            return {
                'blob_id': blob_id,
                'error': 'Blob not found',
            }

        old_tier = self._tiers.get(blob_id, 'hot')
        access_count = self._access_counts.get(blob_id, 0)

        new_tier = 'archive'
        for threshold, tier in _AUTO_TIER_THRESHOLDS:
            if access_count >= threshold:
                new_tier = tier
                break

        self._tiers[blob_id] = new_tier
        self._persist_tiers()

        return {
            'blob_id': blob_id,
            'old_tier': old_tier,
            'new_tier': new_tier,
            'access_count': access_count,
        }

    @_locked
    def get_tier_stats(self) -> Dict[str, Any]:
        """Get statistics about blob storage tiers.

        Returns:
            Dict with per-tier blob counts, total sizes, average access
            counts, and an overall summary.
        """
        tier_counts: Dict[str, int] = {t: 0 for t in _VALID_TIERS}
        tier_sizes: Dict[str, int] = {t: 0 for t in _VALID_TIERS}
        tier_access: Dict[str, int] = {t: 0 for t in _VALID_TIERS}

        for blob_id, meta in self._metadata.items():
            tier = self._tiers.get(blob_id, 'hot')
            tier_counts[tier] += 1
            tier_sizes[tier] += meta['size']
            tier_access[tier] += self._access_counts.get(blob_id, 0)

        per_tier = {}
        for tier in _VALID_TIERS:
            count = tier_counts[tier]
            per_tier[tier] = {
                'blob_count': count,
                'total_size': tier_sizes[tier],
                'total_accesses': tier_access[tier],
                'avg_accesses': tier_access[tier] / count if count > 0 else 0.0,
            }

        return {
            'tiers': per_tier,
            'total_blobs': len(self._metadata),
            'tier_distribution': {t: tier_counts[t] for t in _VALID_TIERS},
        }
