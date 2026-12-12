"""Media API Service - High-level upload/download endpoints for media files."""

import base64
import copy
import json
import logging
import os
import re
import threading
import time
import uuid
from typing import Any, Dict, List, Optional
from abc import ABC, abstractmethod

from services.data_plane.core.storage.path_safety import encode_name

logger = logging.getLogger(__name__)


class MediaServiceInterface(ABC):
    """Abstract interface for Media API service."""

    @abstractmethod
    def upload(self, file_id: str, data: bytes, content_type: str,
               metadata: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        """Upload a media file."""
        pass

    @abstractmethod
    def download(self, file_id: str) -> Optional[Dict[str, Any]]:
        """Download a media file."""
        pass

    @abstractmethod
    def delete_file(self, file_id: str) -> bool:
        """Delete a media file."""
        pass

    @abstractmethod
    def get_metadata(self, file_id: str) -> Optional[Dict[str, Any]]:
        """Get file metadata."""
        pass

    @abstractmethod
    def list_files(self, content_type_filter: Optional[str] = None) -> List[Dict[str, Any]]:
        """List all media files."""
        pass


class MediaError(ValueError):
    """Raised for invalid media requests (bad id, content type, size or range)."""


class MediaReadOnlyError(MediaError):
    """Raised when a mutating call is made on a read-only MediaAPIService."""


_META_FILE = 'media_meta.json'
_BLOB_PREFIX = 'media:'
DEFAULT_MAX_SIZE = 1024 * 1024 * 1024  # 1 GiB


def _json_default(obj: Any) -> Any:
    """Encode bytes (e.g. thumbnail data) for JSON persistence."""
    if isinstance(obj, (bytes, bytearray)):
        return {'__bytes__': base64.b64encode(bytes(obj)).decode('ascii')}
    if isinstance(obj, (set, tuple)):
        return list(obj)
    raise TypeError(f"Cannot persist media metadata value of type {type(obj).__name__}")


class _BadBytes:
    """Marker for an undecodable ``{'__bytes__': ...}`` object found on load."""

    def __init__(self, raw: Any) -> None:
        self.raw = raw


def _json_hook(obj: Dict[str, Any]) -> Any:
    if set(obj) == {'__bytes__'}:
        try:
            return base64.b64decode(obj['__bytes__'], validate=True)
        except (TypeError, ValueError):
            return _BadBytes(obj['__bytes__'])  # quarantined by _load
    return obj


# AUD25-MEDIA-1/2: user metadata limits.
MAX_METADATA_BYTES = 64 * 1024
MAX_METADATA_DEPTH = 32
_RESERVED_KEY = '__bytes__'
# AUD25-MEDIA-5: type/subtype with optional ``; name=value`` params; no
# CR/LF, tabs or other junk.
_TOKEN = r"[A-Za-z0-9][A-Za-z0-9!#$&^_.+-]{0,126}"
_MIME_RE = re.compile(
    _TOKEN + "/" + _TOKEN
    + r'(?:; ?[A-Za-z0-9!#$&^_.+-]+=(?:[A-Za-z0-9!#$&^_.+-]+|"[^"\\\x00-\x1f\x7f]*"))*')
MAX_CONTENT_TYPE_LEN = 255


def _check_metadata_shape(value: Any, depth: int) -> None:
    if depth > MAX_METADATA_DEPTH:
        raise MediaError(f"metadata nested deeper than {MAX_METADATA_DEPTH}")
    if isinstance(value, dict):
        for k, v in value.items():
            if not isinstance(k, str):
                raise MediaError("metadata keys must be strings")
            if k == _RESERVED_KEY:
                raise MediaError(f"metadata key {_RESERVED_KEY!r} is reserved")
            _check_metadata_shape(v, depth + 1)
    elif isinstance(value, (list, tuple)):  # tuples become lists
        for v in value:
            _check_metadata_shape(v, depth + 1)
    elif value is None or isinstance(value, (str, int, float, bool)):
        return
    else:
        raise MediaError(f"metadata value of type {type(value).__name__} is not JSON")


def validate_media_metadata(metadata: Any) -> Dict[str, Any]:
    """Return a JSON round-tripped copy of user metadata or raise MediaError.

    A dict of JSON values (str keys, finite numbers), no reserved
    ``__bytes__`` key at any depth, depth <= 32, <= 64 KiB serialised.
    """
    if metadata is None:
        return {}
    if not isinstance(metadata, dict):
        raise MediaError("metadata must be a dict")
    _check_metadata_shape(metadata, 1)
    try:
        text = json.dumps(metadata, allow_nan=False)
    except (TypeError, ValueError) as e:
        raise MediaError(f"metadata must be JSON-serialisable: {e}") from e
    if len(text.encode('utf-8')) > MAX_METADATA_BYTES:
        raise MediaError(f"metadata exceeds {MAX_METADATA_BYTES} bytes serialised")
    return json.loads(text)


def validate_content_type(content_type: Any) -> str:
    """AUD25-MEDIA-5: strict MIME check; MediaError otherwise."""
    if (not isinstance(content_type, str) or not content_type
            or len(content_type) > MAX_CONTENT_TYPE_LEN
            or _MIME_RE.fullmatch(content_type) is None):
        raise MediaError("content_type must be a valid MIME type (type/subtype)")
    return content_type


def _entry_problem(fid: Any, meta: Any) -> Optional[str]:
    """Why a loaded media_meta.json entry is unusable, or None."""
    if not isinstance(fid, str) or not isinstance(meta, dict):
        return "entry is not an object keyed by file_id"
    if not isinstance(meta.get('blob_id'), str):
        return "missing blob_id"
    if not isinstance(meta.get('content_type'), str):
        return "missing content_type"
    if not isinstance(meta.get('size'), int) or isinstance(meta.get('size'), bool):
        return "bad size"
    found: List[str] = []

    def walk(v: Any, d: int) -> None:
        if found:
            return
        if d > MAX_METADATA_DEPTH + 4:
            found.append("nested too deep")
        elif isinstance(v, _BadBytes):
            found.append("undecodable __bytes__ value")
        elif isinstance(v, dict):
            for x in v.values():
                walk(x, d + 1)
        elif isinstance(v, list):
            for x in v:
                walk(x, d + 1)
    walk(meta, 0)
    if found:
        return found[0]
    if not isinstance(meta.get('metadata', {}), dict):
        return "metadata is not an object"
    return None


class MediaAPIService(MediaServiceInterface):
    """Media API service with upload/download endpoints.

    Metadata is persisted atomically to ``<data_dir>/media_meta.json`` when a
    ``data_dir`` is given and reloaded on open. Each upload stores its bytes
    under a fresh blob id (``media:<uuid>``) so re-uploading an existing
    ``file_id`` replaces it atomically: the new blob is written, metadata is
    swapped and persisted, then the old blob is deleted.
    """

    def __init__(self, blob_service=None, catalog_service=None,
                 data_dir: Optional[str] = None,
                 max_size: int = DEFAULT_MAX_SIZE,
                 sync: bool = True,
                 read_only: bool = False):
        """Initialize media API service.

        Args:
            blob_service: Blob service for storing file data
            catalog_service: Catalog service for storing metadata
            data_dir: Directory for persisted metadata (None = in-memory only)
            max_size: Maximum accepted upload size in bytes
            sync: fsync the metadata file on every write
            read_only: open without writing anything (read-only engine or
                follower): bad entries are quarantined in memory only and
                the open-time reconcile reports instead of deleting/persisting
        """
        self._read_only = bool(read_only)
        self._blob = blob_service
        self._catalog = catalog_service
        self._data_dir = data_dir
        self._max_size = max_size
        self._sync = sync
        self._lock = threading.RLock()
        # Intent journal: blob ids this service is writing or deleting. On open
        # only these are GC'd (deleted when no metadata references them); the
        # shared blob store is never scanned by prefix.
        self._intents: Dict[str, str] = {}  # blob_id -> 'put' | 'delete'
        self._files: Dict[str, Dict[str, Any]] = {}  # file_id -> metadata
        self._stats = {
            'uploads': 0,
            'downloads': 0,
            'deletions': 0,
            'overwrites': 0,
            'bytes_uploaded': 0,
            'bytes_downloaded': 0,
        }
        self.last_reconcile: Dict[str, List[str]] = {
            'orphan_blobs_removed': [], 'missing_blobs': []}
        self._catalog_registered = False
        # AUD25-MEDIA-1: entries of media_meta.json that failed validation on
        # load. They are kept (under 'quarantine' in the file) for an operator,
        # never served; their blobs are not referenced.
        self.load_errors: List[Dict[str, Any]] = []
        self._quarantine: Dict[str, Any] = {}
        if data_dir:
            if not self._read_only:
                os.makedirs(data_dir, exist_ok=True)
            self._load()
            # AUD25-MEDIA-1 round 2: bad entries are already quarantined in
            # memory (skipped, recorded in load_errors). Persisting that is
            # best effort: a read-only dir or engine must still open.
            if self.load_errors and not self._read_only:
                with self._lock:
                    self._persist_best_effort('quarantine')
            self._reconcile_on_open(remove_orphans=not self._read_only)

    # ── persistence ───────────────────────────────

    def _meta_path(self) -> str:
        return os.path.join(self._data_dir, _META_FILE)

    def _load(self) -> None:
        path = self._meta_path()
        if not os.path.exists(path):
            return
        try:
            with open(path, 'r', encoding='utf-8') as f:
                doc = json.load(f, object_hook=_json_hook)
        except (ValueError, UnicodeDecodeError) as e:
            raise MediaError(f"Corrupt media metadata file {path}: {e}") from e
        if not isinstance(doc, dict):
            raise MediaError(f"Corrupt media metadata file {path}: expected a JSON object")
        files = doc.get('files', {})
        if not isinstance(files, dict):
            raise MediaError(f"Corrupt media metadata file {path}: 'files' is not an object")
        quarantine = doc.get('quarantine', {})
        self._quarantine = dict(quarantine) if isinstance(quarantine, dict) else {}
        self._files = {}
        for fid, meta in files.items():
            problem = _entry_problem(fid, meta)
            if problem is None:
                self._files[fid] = meta
                continue
            # AUD25-MEDIA-1: one bad entry must not brick the data dir.
            logger.error("media_api: quarantined entry %r in %s: %s", fid, path, problem)
            self.load_errors.append({'file_id': fid, 'error': problem})
            self._quarantine[str(fid)] = json.loads(json.dumps(
                meta, default=lambda o: {'__raw__': repr(getattr(o, 'raw', o))[:256]}))
        intents = doc.get('intents', {})
        self._intents = ({str(k): str(v) for k, v in intents.items()}
                         if isinstance(intents, dict) else {})

    def _persist(self, files: Optional[Dict[str, Dict[str, Any]]] = None) -> None:
        """Atomically write metadata (tmp + fsync + replace). Caller holds lock.

        ``files`` (default: the in-memory map) lets a caller write a new state
        before swapping it into memory, so a failed write leaves memory as it was.
        """
        if not self._data_dir:
            return
        path = self._meta_path()
        tmp = path + '.tmp'
        doc: Dict[str, Any] = {'version': 1,
                               'files': self._files if files is None else files,
                               'intents': self._intents}
        if self._quarantine:
            doc['quarantine'] = self._quarantine
        payload = json.dumps(doc,
                             default=_json_default)
        with open(tmp, 'w', encoding='utf-8') as f:
            f.write(payload)
            f.flush()
            if self._sync:
                os.fsync(f.fileno())
        os.replace(tmp, path)
        if self._sync and hasattr(os, 'O_DIRECTORY'):
            fd = os.open(self._data_dir, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)

    def _persist_best_effort(self, what: str) -> bool:
        """_persist() on open; an OSError is logged, never raised. Caller holds lock."""
        try:
            self._persist()
            return True
        except OSError as e:
            logger.warning("media_api: could not persist %s in %s (%s); "
                           "kept in memory only", what, self._data_dir, e)
            try:
                os.unlink(self._meta_path() + '.tmp')
            except OSError:
                pass
            return False

    def _reconcile_on_open(self, remove_orphans: bool = True) -> Dict[str, List[str]]:
        """Match metadata against stored blobs.

        Only blobs in the intent journal (ones this service started writing
        or deleting) are considered: those with no metadata are deleted (or
        only reported when ``remove_orphans`` is False), then the intents are
        cleared. Other blobs, whatever their key, are never touched. Metadata
        whose blob is gone is dropped and reported under ``missing_blobs``.
        """
        report: Dict[str, List[str]] = {'orphan_blobs_removed': [], 'missing_blobs': []}
        if not self._blob:
            return report
        with self._lock:
            referenced = {m.get('blob_id') for m in self._files.values()}
            existing = set(self._blob.list_blobs())
            dirty = False
            # AUD25-MEDIA-1 round 3: every open-time write is best effort. An
            # orphan delete that fails (read-only dir) is logged and its
            # intent kept for the next writable open; open never fails.
            for bid in sorted(self._intents):
                if bid not in referenced and bid in existing:
                    if remove_orphans:
                        try:
                            self._blob.delete(bid)
                        except OSError as e:
                            logger.warning("media_api: could not delete orphan "
                                           "blob %r on open (%s); intent kept", bid, e)
                            continue
                    report['orphan_blobs_removed'].append(bid)
                    if remove_orphans:
                        del self._intents[bid]
                        dirty = True
                elif remove_orphans:
                    del self._intents[bid]
                    dirty = True
            if dirty:
                try:
                    existing = set(self._blob.list_blobs())
                except OSError as e:
                    logger.warning("media_api: could not relist blobs on open (%s)", e)
            for fid, meta in list(self._files.items()):
                if meta.get('blob_id') not in existing:
                    report['missing_blobs'].append(fid)
                    del self._files[fid]
                    dirty = True
            if dirty and not self._read_only:
                self._persist_best_effort('reconcile')
            self.last_reconcile = report
        return report

    # ── validation ────────────────────────────────

    def _check_writable(self) -> None:
        """Raise MediaReadOnlyError when this service was opened read-only."""
        if self._read_only:
            raise MediaReadOnlyError("media service is read-only; "
                                     "writes are refused")

    @staticmethod
    def _validate_id(file_id: Any) -> None:
        if not isinstance(file_id, str) or not file_id.strip():
            raise MediaError("file_id must be a non-empty string")
        if ('/' in file_id or '\\' in file_id or '\x00' in file_id
                or file_id in ('.', '..') or os.path.isabs(file_id)):
            raise MediaError(f"Invalid file_id {file_id!r}: path separators, NUL and '.'/'..' are not allowed")
        encode_name(file_id)  # shared path-safety rules

    def _register_catalog(self) -> None:
        if not self._catalog or self._catalog_registered:
            return
        try:
            try:
                existing = self._catalog.get_schema('media_files')
            except Exception:  # catalogs raise for unknown tables
                existing = None
            if existing is None:
                self._catalog.register_table('media_files', {
                    'file_id': str,
                    'content_type': str,
                    'size': int,
                    'uploaded_at': float,
                })
            self._catalog_registered = True
        except Exception as e:  # catalog is advisory; never fail the upload
            logger.warning("media_api: catalog registration of 'media_files' failed: %s", e)

    # ── API ───────────────────────────────────────

    def upload(self, file_id: str, data: bytes, content_type: str,
               metadata: Optional[Dict[str, Any]] = None,
               owner: Optional[str] = None) -> Dict[str, Any]:
        """Upload a media file, atomically replacing any existing file_id.

        ``owner`` (the uploading principal's user name, or None for trusted
        embedded use) is persisted as the file's top-level ``owner`` field.

        Raises:
            MediaError: invalid id, missing content_type, or size over max_size
            ValueError: data is not bytes
        """
        self._check_writable()
        self._validate_id(file_id)
        if not self._blob:
            raise MediaError("MediaAPIService has no blob service configured; "
                             "uploads cannot be stored")
        if not isinstance(data, (bytes, bytearray)):
            raise ValueError("Data must be bytes")
        data = bytes(data)
        validate_content_type(content_type)
        if len(data) > self._max_size:
            raise MediaError(f"File size {len(data)} exceeds max_size {self._max_size}")
        metadata = validate_media_metadata(metadata)

        now = time.time()
        blob_id = _BLOB_PREFIX + uuid.uuid4().hex
        if self._blob:
            with self._lock:  # 1. journal the put before writing the blob
                self._intents[blob_id] = 'put'
                try:
                    self._persist()
                except Exception:
                    self._intents.pop(blob_id, None)
                    raise
            try:  # 2. write the blob
                blob_info = self._blob.put(blob_id, data, metadata={
                    'content_type': content_type, 'uploaded_at': now, 'file_id': file_id,
                })
            except Exception:
                with self._lock:
                    try:
                        self._blob.delete(blob_id)
                        self._intents.pop(blob_id, None)
                        self._persist()
                    except Exception:
                        pass  # intent stays; reconcile cleans it on open
                raise
        else:
            blob_info = {'size': len(data)}

        file_metadata = {
            **{k: v for k, v in blob_info.items() if not isinstance(v, (bytes, bytearray))},
            'file_id': file_id,
            'blob_id': blob_id,
            'content_type': content_type,
            'size': len(data),
            'uploaded_at': now,
            'metadata': metadata,
            'owner': owner,
        }

        with self._lock:
            old = self._files.get(file_id)
            old_bid = old.get('blob_id') if old else None
            self._files[file_id] = file_metadata
            # 3. metadata now references the new blob (its put intent is
            # cleared); the old blob is journaled for delete in the same write.
            saved_intents = dict(self._intents)
            self._intents.pop(blob_id, None)
            if self._blob and old_bid:
                self._intents[old_bid] = 'delete'
            try:
                self._persist()
            except Exception:
                if old is None:
                    del self._files[file_id]
                else:
                    self._files[file_id] = old
                self._intents = saved_intents
                if self._blob:
                    try:
                        self._blob.delete(blob_id)
                        self._intents.pop(blob_id, None)
                        self._persist()
                    except Exception:
                        pass  # put intent stays; reconcile cleans it on open
                raise
            if old is not None:
                self._stats['overwrites'] += 1
                if self._blob and old_bid:
                    self._blob.delete(old_bid)  # 4. finish delete, clear intent
                    self._intents.pop(old_bid, None)
                    self._persist()
            self._stats['uploads'] += 1
            self._stats['bytes_uploaded'] += len(data)

        self._register_catalog()
        return {
            'file_id': file_id,
            'size': len(data),
            'content_type': content_type,
            'uploaded_at': now,
            'replaced': old is not None,
        }

    def download(self, file_id: str) -> Optional[Dict[str, Any]]:
        """Download a media file.

        Returns:
            Dict with 'data' and 'metadata' or None if not found
        """
        with self._lock:
            meta = self._files.get(file_id)
            if meta is None or not self._blob:
                return None
            data = self._blob.get(meta['blob_id'])
            if data is None:
                return None
            self._stats['downloads'] += 1
            self._stats['bytes_downloaded'] += len(data)
            return {'data': data, 'metadata': copy.deepcopy(meta)}

    def download_range(self, file_id: str, start: int, end: int) -> Optional[Dict[str, Any]]:
        """Download bytes [start, end) of a media file.

        Raises:
            MediaError: if the range is not 0 <= start <= end <= size
        """
        with self._lock:
            meta = self._files.get(file_id)
            if meta is None or not self._blob:
                return None
            if (not isinstance(start, int) or not isinstance(end, int)
                    or isinstance(start, bool) or isinstance(end, bool)
                    or start < 0 or end < start or end > meta['size']):
                raise MediaError(
                    f"Invalid range ({start!r}, {end!r}) for '{file_id}' of size {meta['size']}")
            data = self._blob.get(meta['blob_id'], byte_range=(start, end))
            if data is None:
                return None
            self._stats['downloads'] += 1
            self._stats['bytes_downloaded'] += len(data)
            return {'data': data, 'metadata': copy.deepcopy(meta), 'range': (start, end)}

    def delete_file(self, file_id: str) -> bool:
        """Delete a media file. Returns False if not found."""
        self._check_writable()
        with self._lock:
            meta = self._files.pop(file_id, None)
            if meta is None:
                return False
            bid = meta.get('blob_id') if self._blob else None
            if bid:
                self._intents[bid] = 'delete'
            try:
                self._persist()
            except Exception:
                self._files[file_id] = meta
                self._intents.pop(bid, None)
                raise
            if bid:
                self._blob.delete(bid)
                self._intents.pop(bid, None)
                self._persist()
            self._stats['deletions'] += 1
            return True

    def get_metadata(self, file_id: str) -> Optional[Dict[str, Any]]:
        """Get a copy of file metadata, or None if not found."""
        with self._lock:
            meta = self._files.get(file_id)
            return copy.deepcopy(meta) if meta is not None else None

    def list_files(self, content_type_filter: Optional[str] = None) -> List[Dict[str, Any]]:
        """List media files, optionally filtered by MIME type ('image/*' wildcard ok)."""
        with self._lock:
            files = copy.deepcopy(list(self._files.values()))
        if content_type_filter is not None and not isinstance(content_type_filter, str):
            raise ValueError("content_type_filter must be a string or None")
        if content_type_filter:
            if content_type_filter.endswith('/*'):
                prefix = content_type_filter[:-1]
                files = [f for f in files if f['content_type'].startswith(prefix)]
            else:
                files = [f for f in files if f['content_type'] == content_type_filter]
        return files

    def get_stats(self) -> Dict[str, Any]:
        """Get service statistics."""
        with self._lock:
            total_size = sum(f['size'] for f in self._files.values())
            content_types: Dict[str, int] = {}
            for file_meta in self._files.values():
                ct = file_meta['content_type']
                content_types[ct] = content_types.get(ct, 0) + 1
            n = len(self._files)
            return {
                **self._stats,
                'total_files': n,
                'total_size': total_size,
                'content_types': content_types,
                'avg_file_size': total_size / n if n else 0,
            }

    def update_metadata(self, file_id: str, metadata: Dict[str, Any]) -> bool:
        """Merge metadata into a file's metadata. Returns False if not found."""
        self._check_writable()
        with self._lock:
            if file_id not in self._files:
                return False
            if not isinstance(metadata, dict):
                raise MediaError("metadata must be a dict")
            # AUD25-MEDIA-2: validate only the keys in this update. Legacy
            # values already stored (e.g. bytes from earlier sessions, kept
            # as {"__bytes__": ...} on disk) stay as they are.
            changes = validate_media_metadata(metadata)
            old = self._files[file_id]['metadata']
            merged = {**old, **changes}
            size = len(json.dumps(merged, default=_json_default).encode('utf-8'))
            if size > MAX_METADATA_BYTES:
                raise MediaError(
                    f"metadata exceeds {MAX_METADATA_BYTES} bytes serialised")
            # AUD25-MEDIA-3: persist the new state first, then swap it into
            # memory; on a persist failure memory is unchanged.
            new_entry = {**self._files[file_id], 'metadata': merged}
            new_files = {**self._files, file_id: new_entry}
            self._persist(new_files)
            self._files[file_id] = new_entry
            return True
