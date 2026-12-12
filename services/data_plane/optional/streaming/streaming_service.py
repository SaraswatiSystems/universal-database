"""Streaming Service - Resumable uploads, rate limiting, multipart uploads, and real-time ingestion."""

import heapq
import logging
from collections import OrderedDict
import json
import math
import os
import re
import time
import hashlib
import uuid
import threading
from typing import Any, Dict, List, Optional, Tuple
from abc import ABC, abstractmethod
from services.data_plane.core.storage.path_safety import (
    safe_join, decode_name, stem_to_name,
)


class StreamingServiceInterface(ABC):
    """Abstract interface for Streaming service."""

    @abstractmethod
    def start_upload(self, session_id: str, total_size: int, metadata: Optional[Dict] = None) -> Dict[str, Any]:
        """Start a resumable upload session."""
        pass

    @abstractmethod
    def upload_chunk(self, session_id: str, chunk_data: bytes, chunk_offset: int,
                     checksum: Optional[str] = None) -> Dict[str, Any]:
        """Upload a chunk of data, optionally verifying a SHA-256 checksum."""
        pass

    @abstractmethod
    def complete_upload(self, session_id: str) -> Dict[str, Any]:
        """Complete an upload session."""
        pass

    @abstractmethod
    def get_upload_status(self, session_id: str) -> Optional[Dict[str, Any]]:
        """Get upload session status."""
        pass

    @abstractmethod
    def contiguous_end(self, session_id: str) -> int:
        """End of the contiguous received prefix from byte 0 (next append offset).

        Raises:
            ValueError: unknown session.
        """
        pass

    @abstractmethod
    def cancel_upload(self, session_id: str) -> bool:
        """Cancel an upload session."""
        pass

    @abstractmethod
    def set_rate_limit(self, bytes_per_second: int) -> None:
        """Set the upload rate limit (throttling).

        Args:
            bytes_per_second: Maximum bytes per second. 0 means unlimited.
        """
        pass

    @abstractmethod
    def create_multipart_upload(self, blob_id: str, num_parts: int) -> Dict[str, Any]:
        """Create a multipart upload session for parallel part uploads.

        Args:
            blob_id: Identifier for the blob being uploaded.
            num_parts: Expected number of parts.

        Returns:
            Upload session info with upload_id.

        Note:
            Multipart uploads are memory-only by design: parts live in
            process memory until ``complete_multipart`` and are lost on
            restart. Use ``start_upload``/``upload_chunk`` (persisted to
            ``data_dir``) when an upload must survive a restart.
        """
        pass

    @abstractmethod
    def upload_part(self, upload_id: str, part_num: int, data: bytes) -> Dict[str, Any]:
        """Upload a single part of a multipart upload.

        Args:
            upload_id: Multipart upload session identifier.
            part_num: Part number (0-indexed).
            data: Part data.

        Returns:
            Part upload result info.
        """
        pass

    @abstractmethod
    def complete_multipart(self, upload_id: str) -> Dict[str, Any]:
        """Complete a multipart upload by assembling all parts.

        Args:
            upload_id: Multipart upload session identifier.

        Returns:
            Completion info with assembled blob details.
        """
        pass

    @abstractmethod
    def create_ingestion_stream(self, stream_name: str) -> Dict[str, Any]:
        """Create a named ingestion stream for real-time data ingestion.

        Args:
            stream_name: Unique name for the stream.

        Returns:
            Stream creation info.
        """
        pass

    @abstractmethod
    def ingest(self, stream_name: str, records: List[Dict[str, Any]]) -> Dict[str, Any]:
        """Ingest records into a named stream.

        Args:
            stream_name: Stream name.
            records: List of record dicts to ingest.

        Returns:
            Ingestion result info.
        """
        pass

    @abstractmethod
    def consume(self, stream_name: str, offset: int = 0, limit: int = 100) -> Dict[str, Any]:
        """Consume records from a named stream starting at an offset.

        Args:
            stream_name: Stream name.
            offset: Starting offset (0-based position in the stream).
            limit: Maximum number of records to return.

        Returns:
            Consumed records and next offset.
        """
        pass



class UploadExpiredError(ValueError):
    """Raised when an in-progress upload session has been idle longer than
    ``session_timeout``; the session and its chunk files are removed."""


class StreamBackpressureError(RuntimeError):
    """Raised when an ingestion stream would exceed its buffered-record cap."""


def _atomic_write(path: str, data: bytes) -> None:
    """Write ``data`` to ``path`` via tmp file + fsync + os.replace."""
    tmp = path + '.tmp'
    with open(tmp, 'wb') as f:
        f.write(data)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)
    _fsync_dir(os.path.dirname(path))


def _fsync_dir(path: str) -> None:
    try:
        fd = os.open(path, os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        pass
    finally:
        os.close(fd)


_SESSION_META_KEYS = ('session_id', 'total_size', 'metadata', 'started_at',
                      'last_activity', 'status', 'completed_at', 'blob_id')


logger = logging.getLogger(__name__)

_SESSION_ID_RE = re.compile(r'[A-Za-z0-9][A-Za-z0-9._:-]{0,127}')

#: Default service caps (AUD5-5/6/8/9). All cap errors are ValueError with
#: fixed text that never echoes caller input.
DEFAULT_MAX_SESSIONS = 10_000
DEFAULT_MAX_TOTAL_SIZE = 16 * 1024 ** 3          # sum of declared in-flight bytes
DEFAULT_MAX_FINISHED_SESSIONS = 100_000
DEFAULT_MAX_MULTIPART_UPLOADS = 1_000
DEFAULT_MAX_MULTIPART_PARTS = 10_000
DEFAULT_MAX_PART_SIZE = 64 * 1024 ** 2
DEFAULT_MULTIPART_TTL = 86400.0
DEFAULT_MAX_RECORD_BYTES = 1024 ** 2
DEFAULT_MAX_BATCH_RECORDS = 10_000
DEFAULT_MAX_BATCH_BYTES = 16 * 1024 ** 2
DEFAULT_MAX_MULTIPART_BYTES = 1024 ** 3          # sum of in-flight part bytes (AUD13-4)
DEFAULT_MAX_STREAMS = 10_000                     # ingestion streams (AUD13-10)
DEFAULT_COMPACT_MIN_RECORDS = 1024               # acked prefix compaction (AUD13-3)
MAX_STREAM_NAME_CHARS = 255

#: First line of a compacted stream file: ``#base <n>\n``. Records are JSON
#: objects, so a line starting with '#' can never be a record.
_BASE_PREFIX = b'#base '


def _is_int(v: Any) -> bool:
    return isinstance(v, int) and not isinstance(v, bool)


def _validate_stream_name(name: Any) -> None:
    if (not isinstance(name, str) or not name
            or len(name) > MAX_STREAM_NAME_CHARS):
        raise ValueError("stream_name must be a non-empty str of at most 255 chars")


def _validate_session_id(session_id: Any) -> None:
    if (not isinstance(session_id, str)
            or _SESSION_ID_RE.fullmatch(session_id) is None):
        raise ValueError(
            "session_id must be 1-128 chars of letters, digits, '.', '_', ':' "
            "or '-' and start with a letter or digit")


def _record_size(rec: Dict[str, Any]) -> int:
    """Serialized size of one record; rejects NaN/inf anywhere inside it."""
    try:
        return len(json.dumps(rec, allow_nan=False, default=repr,
                              separators=(',', ':')).encode('utf-8'))
    except ValueError:
        raise ValueError("records must not contain NaN or infinity") from None
    except (TypeError, RecursionError):
        raise ValueError("records must be JSON-serializable") from None


_HASH_BLOCK = 1024 * 1024


class ChunkVerificationError(ValueError):
    """A persisted upload chunk no longer matches its recorded SHA-256
    (AUD13-12-RAM). The chunk is dropped; the client must re-send it."""


class _DiskChunk:
    """Metadata handle for an upload chunk persisted on disk (AUD13-12-RAM).

    Only the path, length and SHA-256 live in memory; bytes are read on
    demand. ``__getitem__`` with a slice reads just that range (used for
    overlap checks); ``read_verified`` reads the whole chunk and checks it
    against the stored SHA-256 (used at assembly time).
    """

    __slots__ = ('path', 'length', 'sha256')

    def __init__(self, path: str, length: int, sha256: Optional[str]) -> None:
        self.path = path
        self.length = length
        self.sha256 = sha256

    def __len__(self) -> int:
        return self.length

    def __getitem__(self, key: slice) -> bytes:
        if not isinstance(key, slice):
            raise TypeError("_DiskChunk supports slices only")
        start, stop, step = key.indices(self.length)
        if step != 1:
            raise ValueError("step slices are not supported")
        if stop <= start:
            return b''
        try:
            with open(self.path, 'rb') as f:
                f.seek(start)
                data = f.read(stop - start)
        except OSError:
            # Never echo the on-disk path to clients.
            raise ChunkVerificationError("Chunk file on disk is unreadable") from None
        if len(data) != stop - start:
            raise ChunkVerificationError("Chunk file on disk is truncated")
        return data

    def read_verified(self) -> bytes:
        """Read the full chunk; raise ChunkVerificationError on mismatch."""
        try:
            with open(self.path, 'rb') as f:
                data = f.read(self.length + 1)
        except OSError:
            raise ChunkVerificationError("Chunk file on disk is unreadable") from None
        if len(data) != self.length or (
                self.sha256 is not None
                and hashlib.sha256(data).hexdigest() != self.sha256):
            raise ChunkVerificationError(
                "Chunk on disk failed checksum verification")
        return data


def _chunk_bytes(chunk: Any) -> bytes:
    """Full bytes of an in-memory chunk or a verified ``_DiskChunk``."""
    if isinstance(chunk, _DiskChunk):
        return chunk.read_verified()
    return chunk


class ResumableStreamingService(StreamingServiceInterface):
    """Streaming service with resumable uploads and efficient range reads.

    With ``data_dir`` set, upload sessions (metadata + chunks) and ingestion
    streams survive a restart. All shared maps are guarded by one RLock.
    """

    DEFAULT_MAX_BUFFERED_RECORDS = 1_000_000

    def __init__(self, blob_service=None, chunk_size: int = 256 * 1024,
                 data_dir: Optional[str] = None,
                 max_buffered_records: Optional[int] = DEFAULT_MAX_BUFFERED_RECORDS,
                 session_timeout: float = 86400.0,
                 max_sessions: int = DEFAULT_MAX_SESSIONS,
                 max_total_size: int = DEFAULT_MAX_TOTAL_SIZE,
                 max_finished_sessions: int = DEFAULT_MAX_FINISHED_SESSIONS,
                 max_multipart_uploads: int = DEFAULT_MAX_MULTIPART_UPLOADS,
                 max_multipart_parts: int = DEFAULT_MAX_MULTIPART_PARTS,
                 max_part_size: int = DEFAULT_MAX_PART_SIZE,
                 multipart_ttl: float = DEFAULT_MULTIPART_TTL,
                 max_record_bytes: int = DEFAULT_MAX_RECORD_BYTES,
                 max_batch_records: int = DEFAULT_MAX_BATCH_RECORDS,
                 max_batch_bytes: int = DEFAULT_MAX_BATCH_BYTES,
                 max_multipart_bytes: int = DEFAULT_MAX_MULTIPART_BYTES,
                 max_streams: int = DEFAULT_MAX_STREAMS,
                 compact_min_records: int = DEFAULT_COMPACT_MIN_RECORDS):
        """Initialize streaming service.

        Args:
            blob_service: Blob service for final storage
            chunk_size: Recommended chunk size for uploads (default: 256KB)
            data_dir: Optional directory for persisting sessions, chunks and
                stream data. When ``None``, all data is kept in memory only.
            max_buffered_records: Per-stream cap on buffered ingestion
                records (backpressure). ``None`` or 0 disables the cap.
            session_timeout: Seconds an in-progress upload may sit idle
                before it expires (``UploadExpiredError``). Expired and old
                finished sessions are swept lazily on ``start_upload``.
            max_sessions: Cap on in-flight (unfinished) upload sessions.
            max_total_size: Cap on one upload's ``total_size`` and on the sum
                of declared sizes of in-flight (unfinished) uploads.
            max_finished_sessions: Cap on completed/cancelled sessions kept
                (until ``cleanup_old_sessions``); beyond it the oldest
                finished session is dropped.
            max_multipart_uploads: Cap on live multipart uploads.
            max_multipart_parts: Cap on ``num_parts``.
            max_part_size: Cap on one multipart part's bytes.
            multipart_ttl: Seconds a multipart upload may live before it
                expires (``UploadExpiredError``) and is swept.
            max_record_bytes / max_batch_records / max_batch_bytes: Caps on
                one ingested record and one ``ingest`` batch.
            max_multipart_bytes: Cap on the sum of part bytes held by
                in-progress multipart uploads (AUD13-4).
            max_streams: Cap on the number of ingestion streams (AUD13-10).
            compact_min_records: Acked records are dropped from memory and
                from the stream file (atomic rewrite) once at least this many
                are acked and they are at least half the retained records.
                Offsets stay stable via a base offset (AUD13-3).
        """
        self._max_sessions = int(max_sessions)
        self._max_total_size = int(max_total_size)
        self._max_finished_sessions = int(max_finished_sessions)
        self._finished: "OrderedDict[str, None]" = OrderedDict()
        self._max_multipart_uploads = int(max_multipart_uploads)
        self._max_multipart_parts = int(max_multipart_parts)
        self._max_part_size = int(max_part_size)
        self._multipart_ttl = float(multipart_ttl)
        self._max_record_bytes = int(max_record_bytes)
        self._max_batch_records = int(max_batch_records)
        self._max_batch_bytes = int(max_batch_bytes)
        self._max_multipart_bytes = int(max_multipart_bytes)
        self._multipart_bytes = 0
        self._max_streams = int(max_streams)
        self._compact_min_records = max(1, int(compact_min_records))
        # Expiry heap of (deadline, seq, session_id): start_upload pops only
        # due entries instead of scanning every session (AUD5-5).
        self._expiry_heap: List[Tuple[float, int, str]] = []
        self._expiry_seq = 0
        self._scan_keys: List[str] = []
        # Declared total_size of in-flight sessions (for max_total_size).
        self._reserved: Dict[str, int] = {}
        self._reserved_total = 0
        self._session_timeout = float(session_timeout)
        self._blob = blob_service
        self._chunk_size = chunk_size
        self._data_dir = data_dir
        self._max_buffered_records = max_buffered_records or 0
        self._lock = threading.RLock()
        self._sessions: Dict[str, Dict[str, Any]] = {}
        self._stats = {
            'sessions_started': 0,
            'sessions_completed': 0,
            'sessions_cancelled': 0,
            'chunks_uploaded': 0,
            'bytes_streamed': 0,
            'resumptions': 0,
        }

        # Rate limiting state
        self._rate_limit = 0  # bytes per second, 0 = unlimited
        self._rate_lock = threading.Lock()
        # Token bucket (AUD13-2): tokens may go negative (debt); each caller
        # reserves its bytes under the lock and sleeps OUTSIDE it.
        self._rate_tokens = 0.0
        self._rate_last = time.monotonic()

        self._multipart_uploads: Dict[str, Dict[str, Any]] = {}
        self._ingestion_streams: Dict[str, Dict[str, Any]] = {}
        self._orphan_sums_removed = 0  # orphan .sum files deleted at load
        # AUD13-3 round 2: stream files refused at load (corrupt header).
        self._quarantined_streams: List[Dict[str, Any]] = []
        # stream name -> on-disk file stem it was loaded from (AUD8-6 r3)
        self._stream_stems: Dict[str, str] = {}

        if self._data_dir:
            self._chunks_dir = os.path.join(self._data_dir, 'stream_chunks')
            self._streams_dir = os.path.join(self._data_dir, 'streams')
            self._sessions_dir = os.path.join(self._data_dir, 'sessions')
            for d in (self._chunks_dir, self._streams_dir, self._sessions_dir):
                os.makedirs(d, exist_ok=True)
            self._load_streams_from_disk()
            self._load_sessions_from_disk()

    def set_max_buffered_records(self, max_records: Optional[int]) -> None:
        """Set the per-stream buffered-record cap (``None``/0 = unlimited)."""
        with self._lock:
            self._max_buffered_records = max_records or 0

    # ------------------------------------------------------------------
    # Resumable uploads
    # ------------------------------------------------------------------

    #: Max JSON-encoded size of upload session metadata (AUD5-6-F1).
    MAX_METADATA_BYTES = 64 * 1024

    def start_upload(self, session_id: str, total_size: int,
                     metadata: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        """Start a resumable upload session (persisted when data_dir is set).

        Raises:
            ValueError: bad ``session_id``/``total_size``/``metadata``,
                duplicate session, or a session/size cap is reached.
        """
        _validate_session_id(session_id)
        if (isinstance(total_size, bool) or not isinstance(total_size, int)
                or total_size < 1):
            raise ValueError("total_size must be an int >= 1")
        if total_size > self._max_total_size:
            raise ValueError("total_size exceeds the upload size limit")
        if metadata is not None and not isinstance(metadata, dict):
            raise ValueError("metadata must be a dict or None")
        if metadata:
            # AUD5-6-F1: metadata is persisted as JSON; keys must be str and the
            # encoded size is capped so a session can't carry megabytes of state.
            if not all(isinstance(k, str) for k in metadata):
                raise ValueError("metadata keys must be strings")
            try:
                enc = json.dumps(metadata, allow_nan=False)
            except (TypeError, ValueError):
                raise ValueError("metadata must be JSON-serialisable") from None
            if len(enc) > self.MAX_METADATA_BYTES:
                raise ValueError("metadata exceeds the size limit")
        with self._lock:
            self._sweep_expired()
            if session_id in self._sessions:
                raise ValueError("Session already exists")
            if self._in_flight() >= self._max_sessions:
                raise ValueError("Too many upload sessions")
            if self._reserved_total + total_size > self._max_total_size:
                raise ValueError("Total in-flight upload size limit reached")
            now = time.time()
            session = {
                'session_id': session_id,
                'total_size': total_size,
                'metadata': metadata or {},
                'chunks': {},  # offset -> chunk_data
                'bytes_received': 0,
                'started_at': now,
                'last_activity': now,
                'status': 'in_progress',
            }
            self._persist_session(session)
            self._sessions[session_id] = session
            self._reserve(session_id, total_size)
            self._push_expiry(session_id, session)
            self._stats['sessions_started'] += 1
            return {
                'session_id': session_id,
                'total_size': total_size,
                'chunk_size': self._chunk_size,
                'status': 'started',
            }

    @staticmethod
    def _bytes_received(chunks: Dict[int, bytes]) -> int:
        received = 0
        last_end = 0
        for offset in sorted(chunks):
            end = offset + len(chunks[offset])
            received += max(0, end - max(offset, last_end))
            last_end = max(last_end, end)
        return received

    @staticmethod
    def _check_overlap(chunks: Dict[int, bytes], offset: int, data: bytes) -> bool:
        """Raise ValueError if ``data`` at ``offset`` differs from any
        already-received bytes in an overlapping byte range.

        Returns True if ``data`` overlaps any received chunk."""
        end = offset + len(data)
        overlapped = False
        for off, existing in chunks.items():
            lo = max(off, offset)
            hi = min(off + len(existing), end)
            if lo >= hi:
                continue
            overlapped = True
            if existing[lo - off:hi - off] != data[lo - offset:hi - offset]:
                raise ValueError(
                    "Conflicting re-send: bytes differ from a chunk already received")
        return overlapped

    def upload_chunk(self, session_id: str, chunk_data: bytes, chunk_offset: int,
                     checksum: Optional[str] = None) -> Dict[str, Any]:
        """Upload a chunk of data.

        Args:
            session_id: Session identifier
            chunk_data: Chunk binary data
            chunk_offset: Byte offset where this chunk starts
            checksum: Optional SHA-256 hex digest of ``chunk_data``.

        Returns:
            Upload progress info

        Raises:
            ValueError: unknown/closed session, bad offset, checksum mismatch,
                or a re-send of an offset with different bytes. Re-sending
                identical bytes is an idempotent no-op.
        """
        # AUD13-1: validate types before any state change.
        if not isinstance(chunk_data, (bytes, bytearray, memoryview)):
            raise ValueError("chunk_data must be bytes, bytearray or memoryview")
        if not _is_int(chunk_offset):
            raise ValueError("chunk_offset must be an int")
        if checksum is not None and not isinstance(checksum, str):
            raise ValueError("checksum must be a str or None")
        chunk_data = bytes(chunk_data)
        if checksum is not None:
            actual = hashlib.sha256(chunk_data).hexdigest()
            if actual.lower() != str(checksum).lower():
                raise ValueError(
                    "Chunk checksum mismatch")
        chunk_size = len(chunk_data)
        with self._lock:
            session = self._sessions.get(session_id)
            if session is None:
                raise ValueError("Session not found")
            self._check_expired(session_id, session)
            if session['status'] != 'in_progress':
                raise ValueError("Session is not in progress")
            if chunk_offset < 0 or chunk_offset >= session['total_size']:
                raise ValueError("Invalid chunk offset")
            if chunk_offset + chunk_size > session['total_size']:
                raise ValueError("Chunk exceeds total size")
            self._check_overlap(session['chunks'], chunk_offset, chunk_data)
            existing = session['chunks'].get(chunk_offset)
            # Identical bytes at the same offset (or a sub-range fully covered
            # by identical received bytes) is an idempotent re-send.
            is_resumption = existing is not None and len(existing) >= chunk_size

        self._enforce_rate_limit(chunk_size)

        with self._lock:
            if self._sessions.get(session_id) is not session:
                raise UploadExpiredError(
                    "Upload session expired or was removed")
            if session['status'] != 'in_progress':
                raise ValueError("Session is not in progress")
            overlapped = self._check_overlap(
                session['chunks'], chunk_offset, chunk_data)
            if is_resumption:
                self._stats['resumptions'] += 1
            else:
                handle = self._persist_chunk(
                    session_id, chunk_offset, chunk_data)
                # AUD13-12-RAM: with a data_dir only metadata stays resident.
                session['chunks'][chunk_offset] = (
                    handle if handle is not None else chunk_data)
                self._stats['chunks_uploaded'] += 1
                self._stats['bytes_streamed'] += chunk_size
                # O(1) for the common disjoint chunk; only an overlapping
                # re-send pays the full coverage recompute.
                if overlapped:
                    session['bytes_received'] = self._bytes_received(
                        session['chunks'])
                else:
                    session['bytes_received'] += chunk_size
            session['last_activity'] = time.time()
            bytes_received = session['bytes_received']
            total = session['total_size']
            return {
                'session_id': session_id,
                'chunk_offset': chunk_offset,
                'chunk_size': chunk_size,
                'bytes_received': bytes_received,
                'total_size': total,
                'progress': (bytes_received / total) * 100 if total > 0 else 0,
                'complete': bytes_received >= total,
                'duplicate': is_resumption,
            }

    def complete_upload(self, session_id: str) -> Dict[str, Any]:
        """Complete an upload session and assemble the final file."""
        with self._lock:
            session = self._sessions.get(session_id)
            if session is None:
                raise ValueError("Session not found")
            self._check_expired(session_id, session)
            if session['status'] != 'in_progress':
                raise ValueError("Session is not in progress")
            if session['bytes_received'] < session['total_size']:
                raise ValueError(
                    "Incomplete upload")

            parts: List[bytes] = []
            assembled_len = 0
            for offset in sorted(session['chunks']):
                if offset > assembled_len:
                    raise ValueError("Missing bytes in upload")
                try:
                    chunk = _chunk_bytes(session['chunks'][offset])
                except ChunkVerificationError:
                    # Drop the damaged chunk so the client can re-send it.
                    self._drop_chunk(session_id, session, offset)
                    raise ChunkVerificationError(
                        f"Chunk at offset {offset} failed verification on "
                        "disk and was dropped; re-send it") from None
                tail = chunk[assembled_len - offset:]
                parts.append(tail)
                assembled_len += len(tail)
            assembled_data = b''.join(parts)
            if len(assembled_data) != session['total_size']:
                raise ValueError(
                    "Assembled size mismatch")

            blob_id = f"stream:{session_id}"
            if self._blob:
                blob_info = self._blob.put(blob_id, assembled_data,
                                           metadata=session['metadata'])
            else:
                blob_info = {'size': len(assembled_data)}

            session['status'] = 'completed'
            session['completed_at'] = time.time()
            session['blob_id'] = blob_id
            self._persist_session(session)
            self._delete_chunk_files(session_id)
            session['chunks'].clear()
            self._release(session_id)
            self._note_finished(session_id)
            self._stats['sessions_completed'] += 1

            return {
                'session_id': session_id,
                'blob_id': blob_id,
                'size': len(assembled_data),
                'hash': hashlib.sha256(assembled_data).hexdigest(),
                'duration': session['completed_at'] - session['started_at'],
                **(blob_info or {}),
            }

    def contiguous_end(self, session_id: str) -> int:
        """End of the contiguous received prefix starting at byte 0 (AUD5-7).

        This is the next append offset: unlike ``bytes_received`` it does not
        count bytes received past a gap. Raises ValueError if unknown.
        """
        with self._lock:
            session = self._sessions.get(session_id)
            if session is None:
                raise ValueError("Session not found")
            end = 0
            for off in sorted(session['chunks']):
                if off > end:
                    break
                end = max(end, off + len(session['chunks'][off]))
            return end

    def get_upload_status(self, session_id: str) -> Optional[Dict[str, Any]]:
        """Get upload session status, or None if not found."""
        with self._lock:
            session = self._sessions.get(session_id)
            if session is None:
                return None
            total = session['total_size']
            return {
                'session_id': session_id,
                'status': session['status'],
                'total_size': total,
                'bytes_received': session['bytes_received'],
                'progress': (session['bytes_received'] / total) * 100 if total > 0 else 0,
                'chunks_count': len(session['chunks']),
                'received_offsets': sorted(session['chunks']),
                'started_at': session['started_at'],
                'last_activity': session['last_activity'],
            }

    def cancel_upload(self, session_id: str) -> bool:
        """Cancel an upload session and delete its chunk files."""
        with self._lock:
            session = self._sessions.get(session_id)
            if session is None:
                return False
            if session['status'] == 'completed':
                raise ValueError("Cannot cancel a completed session")
            if session['status'] == 'cancelled':
                return False
            session['status'] = 'cancelled'
            session['last_activity'] = time.time()
            self._persist_session(session)
            self._delete_chunk_files(session_id)
            session['chunks'].clear()
            session['bytes_received'] = 0
            self._release(session_id)
            self._note_finished(session_id)
            self._stats['sessions_cancelled'] += 1
            return True

    def list_sessions(self, status_filter: Optional[str] = None) -> List[Dict[str, Any]]:
        """List upload sessions, optionally filtered by status."""
        with self._lock:
            out = []
            for s in self._sessions.values():
                if status_filter is None or s['status'] == status_filter:
                    out.append({
                        'session_id': s['session_id'],
                        'status': s['status'],
                        'total_size': s['total_size'],
                        'bytes_received': s['bytes_received'],
                        'progress': (s['bytes_received'] / s['total_size']) * 100
                        if s['total_size'] > 0 else 0,
                    })
            return out

    def get_stats(self) -> Dict[str, Any]:
        """Get service statistics."""
        with self._lock:
            active = sum(1 for s in self._sessions.values() if s['status'] == 'in_progress')
            return {**self._stats, 'active_sessions': active,
                    'total_sessions': len(self._sessions),
                    'orphan_sums_removed': self._orphan_sums_removed,
                    'quarantined_streams': [dict(q) for q in
                                            self._quarantined_streams]}

    def quarantined_streams(self) -> List[Dict[str, Any]]:
        """Streams or cursors quarantined at load, why, and where they moved."""
        with self._lock:
            return [dict(q) for q in self._quarantined_streams]

    def cleanup_old_sessions(self, max_age_seconds: int = 86400) -> int:
        """Remove completed/cancelled sessions older than ``max_age_seconds``
        and in-progress sessions idle longer than ``session_timeout``
        (including their chunk files on disk).

        Raises:
            ValueError: ``max_age_seconds`` is not a finite number >= 0.
        """
        if (isinstance(max_age_seconds, bool)
                or not isinstance(max_age_seconds, (int, float))
                or not math.isfinite(max_age_seconds) or max_age_seconds < 0):
            raise ValueError("max_age_seconds must be a finite number >= 0")
        with self._lock:
            now = time.time()
            to_delete = [sid for sid, s in self._sessions.items()
                         if (s['status'] in ('completed', 'cancelled')
                             and now - self._activity(s) > max_age_seconds)
                         or self._is_expired(s, now)]
            for sid in to_delete:
                self._remove_session(sid)
            return len(to_delete)

    def _is_expired(self, session: Dict[str, Any], now: Optional[float] = None) -> bool:
        if (session.get('status') not in ('in_progress', 'expired')
                or self._session_timeout <= 0):
            return False
        now = time.time() if now is None else now
        return now - self._durable_activity(session) > self._session_timeout

    def _durable_activity(self, session: Dict[str, Any]) -> float:
        """Latest of in-memory last_activity and the newest chunk mtime."""
        now = time.time()
        last = min(self._activity(session), now)
        if self._data_dir:
            sdir = safe_join(self._chunks_dir, str(session['session_id']))
            try:
                for name in os.listdir(sdir):
                    try:
                        mt = os.path.getmtime(os.path.join(sdir, name))
                        # Future mtimes (clock skew) are ignored, not capped:
                        # min(mt, now) would look fresh forever.
                        if mt <= now:
                            last = max(last, mt)
                    except OSError:
                        pass
            except OSError:
                pass
        return last

    def _remove_session(self, session_id: str) -> None:
        """Drop a session from memory and delete its metadata and chunks."""
        self._sessions.pop(session_id, None)
        self._finished.pop(session_id, None)
        self._release(session_id)
        self._delete_chunk_files(session_id)
        if self._data_dir:
            try:
                os.remove(safe_join(self._sessions_dir, str(session_id), '.json'))
            except FileNotFoundError:
                pass

    def _check_expired(self, session_id: str, session: Dict[str, Any]) -> None:
        """Mark the session expired and raise UploadExpiredError.

        Non-destructive: chunks stay on disk; only the cleanup sweep
        (``_sweep_expired`` / ``cleanup_old_sessions``) deletes them, after
        re-checking expiry against durable activity."""
        if session['status'] == 'expired' or self._is_expired(session):
            if session['status'] != 'expired':
                session['status'] = 'expired'
                self._persist_session(session)
            raise UploadExpiredError(
                "Upload session expired after inactivity")

    def _reserve(self, session_id: str, size: int) -> None:
        self._release(session_id)
        self._reserved[session_id] = size
        self._reserved_total += size

    def _release(self, session_id: str) -> None:
        self._reserved_total -= self._reserved.pop(session_id, 0)

    @staticmethod
    def _activity(session: Dict[str, Any]) -> float:
        """In-memory last activity (tolerates legacy/missing fields)."""
        la = session.get('last_activity')
        if isinstance(la, (int, float)) and not isinstance(la, bool) and math.isfinite(la):
            return float(la)
        st = session.get('started_at')
        if isinstance(st, (int, float)) and not isinstance(st, bool) and math.isfinite(st):
            return float(st)
        return 0.0

    def _idle_expired(self, session: Dict[str, Any], now: float) -> bool:
        """Expiry from in-memory activity only (no directory listing)."""
        return (session.get('status') in ('in_progress', 'expired')
                and self._session_timeout > 0
                and now - min(self._activity(session), now) > self._session_timeout)

    def _push_expiry(self, session_id: str, session: Dict[str, Any]) -> None:
        """Track in-flight sessions in the expiry heap (finished: never)."""
        if (session.get('status') in ('in_progress', 'expired')
                and self._session_timeout > 0):
            self._expiry_seq += 1
            heapq.heappush(self._expiry_heap,
                           (self._activity(session) + self._session_timeout,
                            self._expiry_seq, session_id))

    def _note_finished(self, session_id: str) -> None:
        """Record a finished session; bound their count (oldest dropped)."""
        self._finished.pop(session_id, None)
        self._finished[session_id] = None
        while len(self._finished) > self._max_finished_sessions:
            old, _ = self._finished.popitem(last=False)
            self._remove_session(old)

    def _in_flight(self) -> int:
        return len(self._sessions) - len(self._finished)

    def _sweep_expired(self) -> None:
        """Lazy cleanup of idle in-flight sessions (called on start).

        Pops only due heap entries, plus a round-robin check of a few
        sessions, so the cost does not grow with the number of sessions.
        Uses in-memory ``last_activity`` only (upload_chunk keeps it
        current; reload seeds it from chunk mtimes). Finished sessions are
        kept until ``cleanup_old_sessions`` (count bounded by
        ``max_finished_sessions``)."""
        now = time.time()
        heap = self._expiry_heap
        while heap and heap[0][0] <= now:
            _, _, sid = heapq.heappop(heap)
            s = self._sessions.get(sid)
            if s is None or s.get('status') not in ('in_progress', 'expired'):
                continue
            if self._idle_expired(s, now):
                self._remove_session(sid)
            else:
                self._expiry_seq += 1
                heapq.heappush(heap, (max(self._activity(s) + self._session_timeout,
                                          now + 1e-3), self._expiry_seq, sid))
        for _ in range(8):
            if not self._scan_keys:
                self._scan_keys = list(self._sessions)
                if not self._scan_keys:
                    break
            sid = self._scan_keys.pop()
            s = self._sessions.get(sid)
            if s is not None and self._idle_expired(s, now):
                self._remove_session(sid)
        if len(heap) > 4 * max(len(self._sessions), 1024):
            self._expiry_heap = []
            for sid, s in self._sessions.items():
                self._push_expiry(sid, s)

    # ------------------------------------------------------------------
    # Rate limiting
    # ------------------------------------------------------------------

    def set_rate_limit(self, bytes_per_second: int) -> None:
        """Set the upload rate limit (throttling).

        When a positive limit is set, upload_chunk and upload_part calls
        will sleep as needed to keep the aggregate throughput at or below
        the specified rate.

        Args:
            bytes_per_second: Maximum bytes per second. 0 means unlimited.

        Raises:
            ValueError: ``bytes_per_second`` is not an int >= 0.
        """
        if (isinstance(bytes_per_second, bool)
                or not isinstance(bytes_per_second, int) or bytes_per_second < 0):
            raise ValueError("bytes_per_second must be an int >= 0")
        with self._rate_lock:
            self._rate_limit = max(0, bytes_per_second)
            self._rate_tokens = float(self._rate_limit)
            self._rate_last = time.monotonic()

    def get_rate_limit(self) -> int:
        """Get the current upload rate limit.

        Returns:
            Current rate limit in bytes per second. 0 means unlimited.
        """
        return self._rate_limit

    def _reserve_rate(self, chunk_size: int) -> float:
        """Reserve ``chunk_size`` bytes from the token bucket; return the
        seconds the caller must wait. Called under ``_rate_lock``."""
        rate = self._rate_limit
        if rate <= 0:
            return 0.0
        now = time.monotonic()
        # Bucket capacity is one second of traffic (burst).
        self._rate_tokens = min(float(rate),
                                self._rate_tokens + (now - self._rate_last) * rate)
        self._rate_last = now
        self._rate_tokens -= chunk_size
        return -self._rate_tokens / rate if self._rate_tokens < 0 else 0.0

    def _enforce_rate_limit(self, chunk_size: int) -> None:
        """Aggregate token-bucket throttle (AUD13-2).

        Every caller (any thread, any session) takes its bytes from one
        bucket, so total throughput stays at the limit; the bucket debt is
        reserved under ``_rate_lock`` and the sleep happens after releasing
        it, so concurrent uploaders are not serialised on the lock
        (AUD13-13)."""
        with self._rate_lock:
            wait = self._reserve_rate(chunk_size)
        if wait > 0:
            time.sleep(wait)

    # ------------------------------------------------------------------
    # Multipart uploads
    # ------------------------------------------------------------------

    def create_multipart_upload(self, blob_id: str, num_parts: int) -> Dict[str, Any]:
        """Create a multipart upload session for parallel part uploads.

        Args:
            blob_id: Identifier for the blob being uploaded.
            num_parts: Expected number of parts.

        Returns:
            Upload session info with upload_id.

        Raises:
            ValueError: ``num_parts`` is not an int >= 1.
        """
        if isinstance(num_parts, bool) or not isinstance(num_parts, int) or num_parts < 1:
            raise ValueError("num_parts must be an int >= 1")
        if num_parts > self._max_multipart_parts:
            raise ValueError("num_parts exceeds the part limit")
        if (not isinstance(blob_id, str)
                or _SESSION_ID_RE.fullmatch(blob_id) is None):
            raise ValueError(
                "blob_id must be 1-128 chars of letters, digits, '.', '_', ':' "
                "or '-' and start with a letter or digit")
        upload_id = str(uuid.uuid4())
        with self._lock:
            self._sweep_multipart()
            live = sum(1 for m in self._multipart_uploads.values()
                       if m['status'] == 'in_progress')
            if live >= self._max_multipart_uploads:
                raise ValueError("Too many multipart uploads")
            self._multipart_uploads[upload_id] = {
                'upload_id': upload_id,
                'blob_id': blob_id,
                'num_parts': num_parts,
                'parts': {},
                'bytes': 0,
                'status': 'in_progress',
                'created_at': time.time(),
            }
        return {'upload_id': upload_id, 'blob_id': blob_id, 'num_parts': num_parts}

    def upload_part(self, upload_id: str, part_num: int, data: bytes) -> Dict[str, Any]:
        """Upload a single part of a multipart upload.

        Args:
            upload_id: Multipart upload session identifier.
            part_num: Part number (0-indexed).
            data: Part data.

        Returns:
            Part upload result info.

        Raises:
            ValueError: unknown/finished upload, or ``part_num`` not an int in
                ``0..num_parts-1``. Re-uploading a part replaces it.
        """
        if not isinstance(data, (bytes, bytearray, memoryview)):
            raise ValueError("data must be bytes")
        if len(data) > self._max_part_size:
            raise ValueError("part exceeds the part size limit")
        data = bytes(data)
        with self._lock:
            session = self._multipart_uploads.get(upload_id)
            if session is None:
                raise ValueError("Multipart upload not found")
            self._check_multipart_expired(session)
            n = session['num_parts']
            if (isinstance(part_num, bool) or not isinstance(part_num, int)
                    or not 0 <= part_num < n):
                raise ValueError(
                    "part_num must be an int in 0..num_parts-1 (0-indexed)")
            if session['status'] != 'in_progress':
                raise ValueError(
                    "Multipart upload is not in progress")

        # Enforce rate limiting on part uploads too (outside the lock)
        self._enforce_rate_limit(len(data))

        part_hash = hashlib.sha256(data).hexdigest()
        with self._lock:
            if (self._multipart_uploads.get(upload_id) is not session
                    or session['status'] != 'in_progress'):
                raise ValueError(
                    "Multipart upload is not in progress")
            old = session['parts'].get(part_num)
            delta = len(data) - (old['size'] if old else 0)
            if self._multipart_bytes + delta > self._max_multipart_bytes:
                raise ValueError("Total in-flight multipart bytes limit reached")
            self._multipart_bytes += delta
            session['bytes'] = session.get('bytes', 0) + delta
            session['parts'][part_num] = {
                'data': data,
                'size': len(data),
                'hash': part_hash,
            }

        return {
            'upload_id': upload_id,
            'part_num': part_num,
            'size': len(data),
            'hash': part_hash,
        }

    def complete_multipart(self, upload_id: str) -> Dict[str, Any]:
        """Complete a multipart upload by assembling all parts.

        Args:
            upload_id: Multipart upload session identifier.

        Returns:
            Completion info with assembled blob details.
        """
        with self._lock:
            session = self._multipart_uploads.get(upload_id)
            if session is None:
                raise ValueError("Multipart upload not found")
            self._check_multipart_expired(session)
            if session['status'] != 'in_progress':
                raise ValueError(
                    "Multipart upload is not in progress")
            pieces = []
            for i in range(session['num_parts']):
                if i not in session['parts']:
                    raise ValueError(
                        "Missing part in multipart upload")
                pieces.append(session['parts'][i]['data'])
            assembled = b''.join(pieces)
            blob_id = session['blob_id']
            if self._blob:
                self._blob.put(blob_id, assembled)
            session['status'] = 'completed'
            session['completed_at'] = time.time()
            # AUD13-4: drop the finished upload (and its byte reservation).
            self._drop_multipart(upload_id)
        content_hash = hashlib.sha256(assembled).hexdigest()

        return {
            'upload_id': upload_id,
            'blob_id': blob_id,
            'size': len(assembled),
            'hash': content_hash,
            'parts': session['num_parts'],
        }


    def _release_multipart_bytes(self, m: Dict[str, Any]) -> None:
        self._multipart_bytes -= m.get('bytes', 0)
        m['bytes'] = 0
        m['parts'].clear()

    def _drop_multipart(self, upload_id: str) -> None:
        m = self._multipart_uploads.pop(upload_id, None)
        if m is not None:
            self._release_multipart_bytes(m)

    def _multipart_expired(self, m: Dict[str, Any], now: float) -> bool:
        if self._multipart_ttl <= 0:
            return False
        return now - m['created_at'] > self._multipart_ttl

    def _check_multipart_expired(self, m: Dict[str, Any]) -> None:
        if m['status'] == 'expired' or (
                m['status'] == 'in_progress'
                and self._multipart_expired(m, time.time())):
            m['status'] = 'expired'
            self._release_multipart_bytes(m)
            raise UploadExpiredError("Multipart upload expired")

    def _sweep_multipart(self) -> None:
        """Drop expired in-progress uploads and finished ones past the TTL."""
        if self._multipart_ttl <= 0:
            return
        now = time.time()
        for uid in [u for u, m in self._multipart_uploads.items()
                    if self._multipart_expired(m, now)]:
            self._drop_multipart(uid)

    def cleanup_multipart(self) -> int:
        """Remove expired multipart uploads; returns how many were dropped."""
        with self._lock:
            before = len(self._multipart_uploads)
            self._sweep_multipart()
            return before - len(self._multipart_uploads)

    # ------------------------------------------------------------------
    # Ingestion streams
    # ------------------------------------------------------------------

    def create_ingestion_stream(self, stream_name: str) -> Dict[str, Any]:
        """Create a named ingestion stream (persisted immediately).

        Raises:
            ValueError: bad name, duplicate, a data file for the name
                already on disk (never truncated), or ``max_streams``
                reached.
        """
        _validate_stream_name(stream_name)
        with self._lock:
            if stream_name in self._ingestion_streams:
                raise ValueError("Stream already exists")
            if len(self._ingestion_streams) >= self._max_streams:
                raise ValueError("Too many ingestion streams")
            if self._data_dir:
                path = self._stream_path(stream_name, '.ndjson')
                # AUD13-3 round 2: never truncate data already on disk.
                if os.path.lexists(path):
                    raise ValueError(
                        "Stream data file already exists on disk; refusing "
                        "to overwrite it")
                _atomic_write(path, b'')
            self._ingestion_streams[stream_name] = {
                'name': stream_name,
                'records': [],
                'base': 0,
                'created_at': time.time(),
                'total_ingested': 0,
                'consumed': 0,
                'file_size': 0,
                'poisoned': False,
            }
            return {'stream_name': stream_name, 'status': 'created'}

    @staticmethod
    def _buffered(stream: Dict[str, Any]) -> int:
        """Records ingested but not yet consumed/acked."""
        return (stream.get('base', 0) + len(stream['records'])
                - stream.get('consumed', 0))

    @staticmethod
    def _end(stream: Dict[str, Any]) -> int:
        """Absolute offset one past the last retained record."""
        return stream.get('base', 0) + len(stream['records'])

    def ingest(self, stream_name: str, records: List[Dict[str, Any]]) -> Dict[str, Any]:
        """Ingest records into a named stream.

        Raises:
            ValueError: unknown stream.
            StreamBackpressureError: the stream would exceed
                ``max_buffered_records``; nothing is ingested.
            ValueError: ``records`` is not a list/tuple of dicts.
        """
        if not isinstance(records, (list, tuple)):
            raise ValueError(
                "records must be a list or tuple of dicts")
        for i, rec in enumerate(records):
            if not isinstance(rec, dict):
                raise ValueError(
                    "records must be a list or tuple of dicts")
        if len(records) > self._max_batch_records:
            raise ValueError("records batch exceeds the record count limit")
        batch_bytes = 0
        for rec in records:
            n = _record_size(rec)
            if n > self._max_record_bytes:
                raise ValueError("record exceeds the record size limit")
            batch_bytes += n
            if batch_bytes > self._max_batch_bytes:
                raise ValueError("records batch exceeds the batch size limit")
        records = list(records)
        with self._lock:
            stream = self._ingestion_streams.get(stream_name)
            if stream is None:
                raise ValueError("Stream not found")
            cap = self._max_buffered_records
            buffered = self._buffered(stream)
            if cap and buffered + len(records) > cap:
                raise StreamBackpressureError(
                    "Stream backpressure: max_buffered_records exceeded")
            self._append_stream(stream_name, stream, records)
            stream['records'].extend(records)
            stream['total_ingested'] += len(records)
            return {
                'stream_name': stream_name,
                'records_ingested': len(records),
                'total_records': self._end(stream),
                'buffered_records': self._buffered(stream),
            }

    def consume(self, stream_name: str, offset: int = 0,
                limit: Optional[int] = 100) -> Dict[str, Any]:
        """Consume records from a named stream starting at an offset.

        ``offset`` moves the read cursor only. Returned records count as
        consumed (freeing backpressure capacity) only when the read starts
        at or before the consumed position; records skipped by reading
        from a later offset are NOT consumed. Every returned record raises
        the delivered position, up to which ``ack`` may move the consumed
        position explicitly. Records stay readable at their offsets.

        Raises:
            ValueError: unknown stream, ``offset`` not an int >= 0, or
                ``limit`` not None and not an int >= 1 (None reads all).
        """
        if isinstance(offset, bool) or not isinstance(offset, int) or offset < 0:
            raise ValueError("offset must be an int >= 0")
        if limit is not None and (isinstance(limit, bool)
                                  or not isinstance(limit, int) or limit < 1):
            raise ValueError("limit must be an int >= 1 or None")
        with self._lock:
            stream = self._ingestion_streams.get(stream_name)
            if stream is None:
                raise ValueError("Stream not found")
            base = stream.get('base', 0)
            if offset < base:
                raise ValueError(
                    "offset is before the retained stream start (acked "
                    "records were compacted)")
            idx = offset - base
            records = (stream['records'][idx:] if limit is None
                       else stream['records'][idx:idx + limit])
            next_offset = offset + len(records)
            if records:
                stream['delivered'] = max(stream.get('delivered', 0), next_offset)
            if offset <= stream.get('consumed', 0):
                self._advance_cursor(stream_name, stream, next_offset)
            return {
                'stream_name': stream_name,
                'records': records,
                'count': len(records),
                'offset': offset,
                'next_offset': next_offset,
                'has_more': next_offset < self._end(stream),
            }

    def ack(self, stream_name: str, offset: int) -> Dict[str, Any]:
        """Mark every record before ``offset`` as consumed, freeing capacity.

        Raises:
            ValueError: if ``offset`` is negative or beyond the delivered
                position (highest offset returned by ``consume``); nothing
                changes. An ``offset`` at or before the consumed position is
                a no-op; or ``offset`` is not an int (AUD13-10).
        """
        if not _is_int(offset):
            raise ValueError("offset must be an int")
        with self._lock:
            stream = self._ingestion_streams.get(stream_name)
            if stream is None:
                raise ValueError("Stream not found")
            delivered = max(stream.get('delivered', 0), stream.get('consumed', 0))
            if offset < 0 or offset > delivered:
                raise ValueError(
                    "Invalid ack offset: beyond delivered position")
            self._advance_cursor(stream_name, stream, offset)
            return {'stream_name': stream_name, 'consumed': stream['consumed'],
                    'buffered_records': self._buffered(stream)}

    def _advance_cursor(self, stream_name: str, stream: Dict[str, Any],
                        offset: int) -> None:
        if offset <= stream.get('consumed', 0):
            return
        if self._data_dir:
            path = self._stream_path(stream_name, '.cursor')
            _atomic_write(path, json.dumps({'consumed': offset}).encode('utf-8'))
        stream['consumed'] = offset
        self._maybe_compact(stream_name, stream)

    def _maybe_compact(self, stream_name: str, stream: Dict[str, Any]) -> None:
        """Drop the acked prefix from memory and the stream file (AUD13-3).

        Amortised: runs only when at least ``compact_min_records`` records
        are acked and they are at least half the retained records. The file
        is rewritten atomically (tmp + fsync + replace) with a ``#base``
        header, so offsets stay stable across reopen. On a write failure
        nothing changes (memory keeps the records)."""
        base = stream.get('base', 0)
        acked = stream.get('consumed', 0) - base
        if (acked < self._compact_min_records
                or acked * 2 < len(stream['records'])):
            return
        new_base = base + acked
        tail = stream['records'][acked:]
        if self._data_dir:
            path = self._stream_path(stream_name, '.ndjson')
            payload = (_BASE_PREFIX + str(new_base).encode('ascii') + b'\n'
                       + ''.join(json.dumps(r) + '\n' for r in tail).encode('utf-8'))
            try:
                _atomic_write(path, payload)
            except OSError:
                logger.warning("stream compaction failed; keeping records")
                return
            stream['file_size'] = len(payload)
            stream['poisoned'] = False
        stream['records'] = tail
        stream['base'] = new_base

    # ------------------------------------------------------------------
    # Disk persistence helpers
    # ------------------------------------------------------------------

    def _persist_session(self, session: Dict[str, Any]) -> None:
        """Atomically write session metadata (no chunk bytes)."""
        if not self._data_dir:
            return
        meta = {k: session[k] for k in _SESSION_META_KEYS if k in session}
        path = safe_join(self._sessions_dir, str(session['session_id']), '.json')
        _atomic_write(path, json.dumps(meta).encode('utf-8'))

    def _drop_chunk(self, session_id: str, session: Dict[str, Any],
                    offset: int) -> None:
        """Forget one chunk (memory and disk) and recompute coverage."""
        session['chunks'].pop(offset, None)
        if self._data_dir:
            base = os.path.join(
                safe_join(self._chunks_dir, str(session_id)), f'{int(offset)}')
            for ext in ('.bin', '.sum'):
                try:
                    os.remove(base + ext)
                except OSError:
                    pass
        session['bytes_received'] = self._bytes_received(session['chunks'])

    def resident_chunk_bytes(self) -> int:
        """Bytes of upload chunk data held in memory (AUD13-12-RAM).

        With a ``data_dir`` this is 0: chunks are kept as on-disk handles.
        """
        with self._lock:
            return sum(len(c) for s in self._sessions.values()
                       for c in s.get('chunks', {}).values()
                       if not isinstance(c, _DiskChunk))

    def _persist_chunk(self, session_id: str, chunk_offset: int,
                       chunk_data: bytes) -> Optional[_DiskChunk]:
        """Atomically write a chunk to ``stream_chunks/<session>/<offset>.bin``.

        Returns a ``_DiskChunk`` handle, or None without a ``data_dir``."""
        if not self._data_dir:
            return None
        session_dir = safe_join(self._chunks_dir, str(session_id))
        os.makedirs(session_dir, exist_ok=True)
        base = os.path.join(session_dir, f'{int(chunk_offset)}')
        # Sidecar written AFTER the data: a chunk without a valid sidecar
        # (crash in between, truncation, bit rot) is dropped on reload.
        _atomic_write(base + '.bin', chunk_data)
        digest = hashlib.sha256(chunk_data).hexdigest()
        _atomic_write(base + '.sum', json.dumps({
            'length': len(chunk_data),
            'sha256': digest}).encode('utf-8'))
        return _DiskChunk(base + '.bin', len(chunk_data), digest)

    @staticmethod
    def _hash_file(path: str) -> Tuple[int, str]:
        """Length and SHA-256 of a file, read in bounded blocks."""
        h = hashlib.sha256()
        n = 0
        with open(path, 'rb') as f:
            while True:
                block = f.read(_HASH_BLOCK)
                if not block:
                    break
                n += len(block)
                h.update(block)
        return n, h.hexdigest()

    @classmethod
    def _load_verified_chunk(cls, base: str) -> Optional[_DiskChunk]:
        """Return a ``_DiskChunk`` handle for ``base``.bin if it matches the
        stored length and SHA-256, else delete both files and return None.

        AUD13-12-RAM: the bytes are hashed in bounded blocks and not kept
        in memory; only the length and digest are."""
        try:
            with open(base + '.sum', 'r', encoding='utf-8') as f:
                meta = json.load(f)
            length, digest = cls._hash_file(base + '.bin')
            if length == int(meta['length']) and digest == meta['sha256']:
                return _DiskChunk(base + '.bin', length, digest)
        except FileNotFoundError:
            # .bin without .sum: kept, valid but unverified. (Missing .bin
            # is handled by the orphan sweep in _load_sessions_from_disk.)
            if os.path.exists(base + '.bin') and not os.path.exists(base + '.sum'):
                try:
                    return _DiskChunk(base + '.bin',
                                      os.path.getsize(base + '.bin'), None)
                except OSError:
                    pass
        except (OSError, ValueError, KeyError, TypeError):
            pass
        for ext in ('.bin', '.sum'):
            try:
                os.remove(base + ext)
            except OSError:
                pass
        return None

    def _delete_chunk_files(self, session_id: str) -> None:
        if not self._data_dir:
            return
        session_dir = safe_join(self._chunks_dir, str(session_id))
        if not os.path.isdir(session_dir):
            return
        for fname in os.listdir(session_dir):
            try:
                os.remove(os.path.join(session_dir, fname))
            except FileNotFoundError:
                pass
        try:
            os.rmdir(session_dir)
        except OSError:
            pass

    def _append_stream(self, stream_name: str, stream: Dict[str, Any],
                       records: List[Dict[str, Any]]) -> None:
        """Append records to the stream's ndjson file (append-only, fsynced).

        Writes at the last good offset (``stream['file_size']``). If the
        write fails, the file is truncated back to that offset; if even that
        fails the stream is poisoned and refuses appends until a later
        repair succeeds, so no record ever lands after torn bytes.
        """
        if not self._data_dir or not records:
            return
        payload = ''.join(json.dumps(r) + '\n' for r in records).encode('utf-8')
        path = self._stream_path(stream_name, '.ndjson')
        good = stream['file_size']
        if stream.get('poisoned'):
            self._repair_stream_file(path, stream, good)
        try:
            with open(path, 'r+b') as f:
                f.seek(good)
                f.write(payload)
                f.truncate()
                f.flush()
                os.fsync(f.fileno())
        except OSError:
            try:
                self._repair_stream_file(path, stream, good)
            except OSError:
                pass
            raise
        stream['file_size'] = good + len(payload)

    @staticmethod
    def _repair_stream_file(path: str, stream: Dict[str, Any], good: int) -> None:
        """Truncate ``path`` to ``good`` bytes; poison the stream on failure."""
        stream['poisoned'] = True
        try:
            with open(path, 'r+b') as f:
                f.truncate(good)
                f.flush()
                os.fsync(f.fileno())
        except OSError as e:
            raise OSError(
                "Stream file could not be repaired; stream is poisoned") from e
        stream['poisoned'] = False

    _QUARANTINE_KEEP = 10

    def _prune_quarantine(self, base_path: str) -> None:
        """Keep at most ``_QUARANTINE_KEEP`` ``<base_path>.corrupt-*`` files.

        AUD13-3 round 3: quarantined copies are bounded per stream file
        (``.ndjson`` and ``.cursor`` separately). The oldest copies (the
        stamp sorts by time) are deleted beyond the cap; every deletion is
        logged at WARNING.
        """
        d = os.path.dirname(base_path)
        prefix = os.path.basename(base_path) + '.corrupt-'
        try:
            olds = sorted(n for n in os.listdir(d) if n.startswith(prefix))
        except OSError:
            return
        for n in olds[:max(0, len(olds) - self._QUARANTINE_KEEP)]:
            try:
                os.remove(os.path.join(d, n))
                logger.warning("Deleted old quarantined stream file %s "
                               "(keeping the newest %d)", n,
                               self._QUARANTINE_KEEP)
            except OSError:
                pass

    @staticmethod
    def _quarantine_stamp() -> str:
        return time.strftime('%Y%m%dT%H%M%S', time.gmtime()) + \
            '-%020d' % time.time_ns()

    def _stream_path(self, stream_name: str, suffix: str) -> str:
        """``<stem><suffix>`` for a stream: the stem it was loaded from (a
        legacy ``~`` spelling keeps its file, AUD8-6 r3), else the current
        encoding."""
        stem = self._stream_stems.get(stream_name)
        if stem is not None:
            return os.path.join(self._streams_dir, stem + suffix)
        return safe_join(self._streams_dir, stream_name, suffix)

    def _quarantine_stream(self, stream_name: str, path: str,
                           reason: str = 'corrupt #base header') -> None:
        """Rename a corrupt stream file aside; its bytes are never changed.

        The file becomes ``<name>.ndjson.corrupt-<ts>`` (not reloaded); its
        ``.cursor`` moves alongside. The event is logged at ERROR and recorded
        in ``quarantined_streams`` / ``get_stats()``. At most
        ``_QUARANTINE_KEEP`` (10) quarantined copies are kept per stream; older
        ones are deleted with a WARNING log.
        """
        stamp = self._quarantine_stamp()
        dest = path + '.corrupt-' + stamp
        entry: Dict[str, Any] = {'stream_name': stream_name, 'path': path,
                                 'quarantined_to': None,
                                 'reason': reason}
        try:
            os.replace(path, dest)
            entry['quarantined_to'] = dest
            cur = path[:-len('.ndjson')] + '.cursor'
            if os.path.exists(cur):
                os.replace(cur, cur + '.corrupt-' + stamp)
            _fsync_dir(self._streams_dir)
            self._prune_quarantine(path)
            self._prune_quarantine(cur)
        except OSError as e:
            entry['error'] = str(e)
        self._quarantined_streams.append(entry)
        logger.error("Ingestion stream %r NOT loaded: %s; "
                     "file quarantined to %s", stream_name, reason,
                     entry['quarantined_to'] or path)

    def _quarantine_cursor(self, stream_name: str, cur: str,
                           reason: str) -> None:
        """Move a corrupt cursor file aside and report it (stream still loads)."""
        dest = cur + '.corrupt-' + self._quarantine_stamp()
        entry: Dict[str, Any] = {'stream_name': stream_name, 'path': cur,
                                 'quarantined_to': None, 'reason': reason,
                                 'kind': 'cursor'}
        try:
            os.replace(cur, dest)
            entry['quarantined_to'] = dest
            _fsync_dir(self._streams_dir)
            self._prune_quarantine(cur)
        except OSError as e:
            entry['error'] = str(e)
        self._quarantined_streams.append(entry)
        logger.error("Ingestion stream %r: %s; cursor quarantined to %s; "
                     "consumption restarts at the base (at-least-once)",
                     stream_name, reason, entry['quarantined_to'] or cur)

    def _cut_torn_tail(self, path: str, good_len: int) -> None:
        """Cut ``path`` to ``good_len`` bytes, atomically and durably.

        ``ftruncate`` is a single metadata operation (the file is either the
        old or the new length after a crash, and only the torn bytes past
        ``good_len`` are dropped); it is done in place so the file keeps its
        inode (append-only contract), then the file and directory are fsynced.
        """
        with open(path, 'r+b') as f:
            f.truncate(good_len)
            f.flush()
            os.fsync(f.fileno())
        _fsync_dir(self._streams_dir)

    def _load_streams_from_disk(self) -> None:
        """Reload persisted ingestion streams on startup.

        AUD13-3 round 3 rules:

        * Only an unterminated final line (no trailing newline) is a torn
          tail; it is cut atomically in place (ftruncate + fsync + dir fsync).
        * Any other parse failure (a bad line in the middle, a garbage first
          line, a terminated but malformed ``#base`` line) quarantines the
          whole stream via ``_quarantine_stream``; the bytes are not touched.
        * A file that is only an unterminated ``#base`` line is quarantined,
          not cut: cutting would drop the base offset and silently renumber
          the stream (the safe choice).
        * A corrupt ``.cursor`` file is quarantined and reported; the stream
          loads with ``consumed`` at the base, so un-acked delivery restarts
          there (at-least-once). A missing cursor is not corrupt.
        """
        for fname in sorted(os.listdir(self._streams_dir)):
            if not fname.endswith('.ndjson'):
                continue
            stem = fname[:-len('.ndjson')]
            stream_name = stem_to_name(stem)
            if stream_name in self._stream_stems:
                logger.warning("Stream file %r duplicates stream %r; not "
                               "loaded, left on disk", fname, stream_name)
                continue
            path = os.path.join(self._streams_dir, fname)
            records: List[Dict[str, Any]] = []
            good_len = 0
            base = 0
            with open(path, 'rb') as f:
                raw = f.read()
            # Split on b'\n' only: splitlines() also breaks on a stray b'\r'
            # (or \x0b, \x1c...), which would make mid-file bytes look like a
            # torn final line and get them cut (AUD13-3 r3 verifier).
            lines = raw.split(b'\n')
            lines = [ln + b'\n' for ln in lines[:-1]] + ([lines[-1]] if lines[-1] else [])
            bad: Optional[str] = None
            pos = 0
            for i, line in enumerate(lines):
                terminated = line.endswith(b'\n')
                if i == 0 and line.startswith(_BASE_PREFIX):
                    if not terminated:
                        bad = 'torn #base header with no records'
                        break
                    try:
                        base = int(line[len(_BASE_PREFIX):].strip())
                    except ValueError:
                        base = -1
                    if base < 0:
                        bad = 'corrupt #base header'
                        break
                    pos += len(line)
                    good_len = pos
                    continue
                if not terminated:
                    break  # torn final line: cut below
                pos += len(line)
                text = line.strip()
                if text:
                    try:
                        rec = json.loads(text)
                    except ValueError:
                        rec = None
                    if not isinstance(rec, dict):
                        bad = 'corrupt record at line %d' % (i + 1)
                        break
                    records.append(rec)
                good_len = pos
            if bad is not None:
                # Never guess offsets and never let a later
                # create_ingestion_stream truncate the data.
                self._quarantine_stream(stream_name, path, bad)
                continue
            if good_len != len(raw):
                self._cut_torn_tail(path, good_len)
            consumed = base
            cur = path[:-len('.ndjson')] + '.cursor'
            if os.path.exists(cur):
                try:
                    with open(cur, 'r', encoding='utf-8') as f:
                        consumed = int(json.load(f)['consumed'])
                except (OSError, ValueError, KeyError, TypeError) as e:
                    self._quarantine_cursor(stream_name, cur,
                                            'corrupt cursor (%s)'
                                            % type(e).__name__)
                    consumed = base
            consumed = max(base, min(consumed, base + len(records)))
            stream = {
                'name': stream_name,
                'records': records,
                'base': base,
                'created_at': os.path.getctime(path),
                'total_ingested': base + len(records),
                'consumed': consumed,
                'file_size': good_len,
                'poisoned': False,
            }
            self._ingestion_streams[stream_name] = stream
            self._stream_stems[stream_name] = stem
            # AUD13-3: an acked prefix past the threshold is compacted now,
            # so only the un-acked tail stays loaded.
            self._maybe_compact(stream_name, stream)

    def _load_sessions_from_disk(self) -> None:
        """Reload upload sessions and their on-disk chunks on startup."""
        for fname in os.listdir(self._sessions_dir):
            if not fname.endswith('.json'):
                continue
            path = os.path.join(self._sessions_dir, fname)
            try:
                with open(path, 'r', encoding='utf-8') as f:
                    meta = json.load(f)
            except (OSError, ValueError):
                continue
            if not isinstance(meta, dict):
                logger.warning("Skipping session file that is not a JSON object")
                continue
            file_id = decode_name(fname[:-len('.json')])
            session_id = meta.get('session_id', file_id)
            if session_id != file_id:
                # _remove_session deletes by session_id, so a mismatched
                # file could never be removed and would reload forever.
                logger.warning("Skipping session file whose id does not match its name")
                continue
            meta['session_id'] = session_id
            session = dict(meta)
            session['chunks'] = {}
            # Legacy files may lack timestamps: default from the file mtime.
            try:
                fmt = os.path.getmtime(path)
            except OSError:
                fmt = time.time()
            for key in ('started_at', 'last_activity'):
                v = session.get(key)
                if (isinstance(v, bool) or not isinstance(v, (int, float))
                        or not math.isfinite(v)):
                    session[key] = min(fmt, time.time())
            if session.get('status') == 'in_progress':
                session_dir = safe_join(self._chunks_dir, str(session_id))
                if os.path.isdir(session_dir):
                    names = set(os.listdir(session_dir))
                    for cname in names:
                        # Torn atomic write (crash before os.replace).
                        if cname.endswith('.tmp'):
                            try:
                                os.remove(os.path.join(session_dir, cname))
                            except OSError:
                                pass
                            continue
                        # Orphan checksum (no .bin) guards nothing: delete it.
                        if cname.endswith('.sum') and cname[:-4] + '.bin' not in names:
                            try:
                                os.remove(os.path.join(session_dir, cname))
                                self._orphan_sums_removed += 1
                            except OSError:
                                pass
                    for cname in names:
                        if not cname.endswith('.bin'):
                            continue
                        try:
                            off = int(cname[:-4])
                        except ValueError:
                            continue
                        data = self._load_verified_chunk(
                            os.path.join(session_dir, cname[:-4]))
                        if data is not None:
                            session['chunks'][off] = data
                            # Activity is durable via chunk mtimes, so a
                            # reopen does not make a live upload look idle.
                            try:
                                mt = os.path.getmtime(
                                    os.path.join(session_dir, cname))
                                if (session.get('last_activity', 0) < mt
                                        <= time.time()):
                                    session['last_activity'] = mt
                            except OSError:
                                pass
            session['bytes_received'] = self._bytes_received(session['chunks'])
            self._sessions[session_id] = session
            if (session.get('status') in ('in_progress', 'expired')
                    and isinstance(session.get('total_size'), int)):
                self._reserve(session_id, session['total_size'])
            if session.get('status') in ('completed', 'cancelled'):
                self._finished[session_id] = None
            self._push_expiry(session_id, session)
