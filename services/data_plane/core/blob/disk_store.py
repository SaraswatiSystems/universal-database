"""Durable on-disk layout for ChunkedBlobService.

Layout under ``root``::

    chunks/<2-char prefix>/<chunk_id>      content-addressed chunk bytes
    manifests/<quoted blob_id>.json   (or %sha256-<hex>.json for long ids)

Long-id manifests used ``~sha256-<hex>.json`` before AUD25-BLOB-1; a literal
id ``~sha256-<hex>`` quotes to that same name. ``quote()`` only ever emits
``%`` followed by two uppercase hex digits, so ``%sha256-`` can never be a
quoted literal id. Legacy ``~sha256-`` files holding a long id are renamed
to the new form by ``load()``.
                                              {size, hash, chunks, metadata, created_at}
    tiers.json                                {tiers: {id: tier}, access_counts: {id: n}}

The manifest is the commit point: every chunk it references is fsynced
before the manifest is atomically replaced, so a crash leaves either the
old manifest (plus possibly orphan chunks, reclaimed by gc) or the new one.
"""

import hashlib
import json
import os
import re
import threading
import uuid
import urllib.parse
from typing import Any, Callable, Dict, List, Optional, Tuple


# Quoted manifest names longer than this use a sha256-based file name.
_MAX_QUOTED_NAME = 200
# AUD25-BLOB-1: prefix that urllib.parse.quote can never produce.
_HASHED_PREFIX = '%sha256-'
_LEGACY_HASHED_PREFIX = '~sha256-'

# Chunk ids are sha256 hex digests of the stored bytes (AUD9-11). Anything
# else in a manifest is tampering and must never become a filesystem path.
_CHUNK_ID_RE = re.compile(r'[0-9a-f]{64}')


def is_valid_chunk_id(chunk_id: Any) -> bool:
    """True if chunk_id is a 64-char lowercase hex string."""
    return isinstance(chunk_id, str) and _CHUNK_ID_RE.fullmatch(chunk_id) is not None


class BlobDiskStore:
    """Content-addressed chunk files plus per-blob JSON manifests."""

    def __init__(self, root: str, sync_mode: str = 'fsync') -> None:
        """Create (if needed) the store directories.

        Args:
            root: Directory holding chunks/ and manifests/.
            sync_mode: 'none' skips fsync; anything else fsyncs.
        """
        self._root = root
        self._sync = sync_mode != 'none'
        self._chunks_dir = os.path.join(root, 'chunks')
        self._manifests_dir = os.path.join(root, 'manifests')
        os.makedirs(self._chunks_dir, exist_ok=True)
        os.makedirs(self._manifests_dir, exist_ok=True)
        # Test hook: called after all chunks are durable, before the manifest commits.
        self.before_manifest_commit: Optional[Callable[[str], None]] = None

    # -- helpers -----------------------------------------------------------

    def _fsync_dir(self, path: str) -> None:
        if not self._sync:
            return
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

    def _atomic_write(self, path: str, data: bytes) -> None:
        """Write data to path via tmp + fsync + os.replace + dir fsync."""
        tmp = f"{path}.{os.getpid()}.{threading.get_ident()}.{uuid.uuid4().hex}.tmp"
        with open(tmp, 'wb') as f:
            f.write(data)
            f.flush()
            if self._sync:
                os.fsync(f.fileno())
        os.replace(tmp, path)
        self._fsync_dir(os.path.dirname(path))

    def _chunk_path(self, chunk_id: str) -> str:
        if not is_valid_chunk_id(chunk_id):
            raise ValueError(f"Invalid blob chunk id: {chunk_id!r}")
        return os.path.join(self._chunks_dir, chunk_id[:2], chunk_id)

    def _manifest_path(self, blob_id: str) -> str:
        name = urllib.parse.quote(blob_id, safe='')
        if len(name.encode('utf-8')) > _MAX_QUOTED_NAME:
            # Too long for the filesystem: hash it; the real id lives in the JSON.
            name = _HASHED_PREFIX + hashlib.sha256(blob_id.encode('utf-8')).hexdigest()
        return os.path.join(self._manifests_dir, name + '.json')

    # -- chunks ------------------------------------------------------------

    def write_chunk(self, chunk_id: str, data: bytes) -> bool:
        """Durably store a chunk; returns False if it already existed.

        Chunks are content-addressed, so an existing file is reused only if
        its bytes match ``data``. A corrupt (torn / bit-rotted) file is
        repaired in place with an atomic rewrite; that still returns False
        because the chunk may be shared (refcounted) by other blobs and must
        not be treated as owned by this write (e.g. for failure cleanup).
        """
        path = self._chunk_path(chunk_id)
        if os.path.exists(path):
            try:
                with open(path, 'rb') as f:
                    if f.read() == data:
                        return False
            except FileNotFoundError:
                pass  # deleted concurrently: fall through and rewrite
            os.makedirs(os.path.dirname(path), exist_ok=True)
            self._atomic_write(path, data)
            return False
        os.makedirs(os.path.dirname(path), exist_ok=True)
        self._atomic_write(path, data)
        return True

    def read_chunk(self, chunk_id: str) -> Optional[bytes]:
        """Return the stored chunk bytes, or None if missing."""
        try:
            with open(self._chunk_path(chunk_id), 'rb') as f:
                return f.read()
        except FileNotFoundError:
            return None

    def delete_chunk(self, chunk_id: str) -> int:
        """Unlink a chunk file; returns bytes freed (0 if absent)."""
        path = self._chunk_path(chunk_id)
        try:
            size = os.path.getsize(path)
            os.unlink(path)
            return size
        except FileNotFoundError:
            return 0

    def list_chunks(self) -> Dict[str, int]:
        """Map every chunk file on disk to its size."""
        out: Dict[str, int] = {}
        for prefix in os.listdir(self._chunks_dir):
            d = os.path.join(self._chunks_dir, prefix)
            if not os.path.isdir(d):
                continue
            for name in os.listdir(d):
                if name.endswith('.tmp') or not is_valid_chunk_id(name):
                    continue  # never hand a foreign file name to delete_chunk
                out[name] = os.path.getsize(os.path.join(d, name))
        return out

    # -- manifests ---------------------------------------------------------

    def write_manifest(self, blob_id: str, manifest: Dict[str, Any]) -> None:
        """Commit a blob manifest (the durability commit point)."""
        if self.before_manifest_commit is not None:
            self.before_manifest_commit(blob_id)
        data = json.dumps({'blob_id': blob_id, **manifest}).encode('utf-8')
        self._atomic_write(self._manifest_path(blob_id), data)

    def delete_manifest(self, blob_id: str) -> None:
        """Remove a blob manifest and fsync the directory."""
        try:
            os.unlink(self._manifest_path(blob_id))
        except FileNotFoundError:
            return
        self._fsync_dir(self._manifests_dir)

    # -- tiers -------------------------------------------------------------

    def write_tiers(self, tiers: Dict[str, str], access_counts: Dict[str, int]) -> None:
        """Atomically replace tiers.json (tmp + fsync + os.replace + dir fsync)."""
        data = json.dumps({'version': 1, 'tiers': tiers,
                           'access_counts': access_counts}).encode('utf-8')
        self._atomic_write(os.path.join(self._root, 'tiers.json'), data)

    def load_tiers(self) -> Tuple[Dict[str, str], Dict[str, int]]:
        """Load tiers.json; a missing file is empty, a corrupt one raises RuntimeError."""
        path = os.path.join(self._root, 'tiers.json')
        if not os.path.exists(path):
            return {}, {}
        try:
            with open(path, 'rb') as f:
                doc = json.loads(f.read().decode('utf-8'))
            tiers = doc['tiers']
            counts = doc['access_counts']
            if not isinstance(tiers, dict) or not isinstance(counts, dict):
                raise TypeError("tiers/access_counts must be objects")
            return ({str(k): str(v) for k, v in tiers.items()},
                    {str(k): int(v) for k, v in counts.items()})
        except (ValueError, KeyError, TypeError, UnicodeDecodeError) as e:
            raise RuntimeError(f"Corrupt blob tier metadata at {path}: {e}") from e

    def load(self) -> Dict[str, Dict[str, Any]]:
        """Read all manifests and remove stray *.tmp files."""
        manifests: Dict[str, Dict[str, Any]] = {}
        dirs: List[str] = [self._root, self._manifests_dir] + [
            os.path.join(self._chunks_dir, p) for p in os.listdir(self._chunks_dir)]
        for d in dirs:
            if not os.path.isdir(d):
                continue
            for name in os.listdir(d):
                if name.endswith('.tmp'):
                    try:
                        os.unlink(os.path.join(d, name))
                    except OSError:
                        pass
        for name in os.listdir(self._manifests_dir):
            if not name.endswith('.json'):
                continue
            path = os.path.join(self._manifests_dir, name)
            try:
                with open(path, 'rb') as f:
                    m = json.loads(f.read().decode('utf-8'))
                _validate_manifest(m)
            except (ValueError, KeyError, TypeError, UnicodeDecodeError) as e:
                # AUD9-13: name the file, like load_tiers does.
                raise RuntimeError(f"Corrupt blob manifest at {path}: {e}") from e
            blob_id = m.pop('blob_id', urllib.parse.unquote(name[:-5]))
            if not isinstance(blob_id, str):
                raise RuntimeError(f"Corrupt blob manifest at {path}: blob_id is not a string")
            if path != self._manifest_path(blob_id):
                if (name.startswith(_LEGACY_HASHED_PREFIX)
                        and len(urllib.parse.quote(blob_id, safe='').encode('utf-8'))
                        > _MAX_QUOTED_NAME):
                    # Legacy long-id name: migrate so a literal '~sha256-...'
                    # id can never overwrite or delete it again.
                    new_path = self._manifest_path(blob_id)
                    if not os.path.exists(new_path):
                        os.replace(path, new_path)
                        self._fsync_dir(self._manifests_dir)
                    else:
                        continue  # new-form file wins; legacy copy is stale
                else:
                    continue  # stray file not named for its blob_id: ignore
            manifests[blob_id] = m
        return manifests


def _validate_manifest(m: Any) -> None:
    """Check a loaded manifest's shape; raise ValueError/TypeError if wrong.

    Every chunk_id must be a sha256 hex digest (AUD9-11), so a tampered
    manifest can never make the service read or unlink outside chunks/.
    """
    if not isinstance(m, dict):
        raise TypeError("manifest must be a JSON object")
    if 'blob_id' in m and not isinstance(m['blob_id'], str):
        raise TypeError("blob_id must be a string")
    for key, typ in (('size', int), ('hash', str), ('chunks', list)):
        if not isinstance(m.get(key), typ) or isinstance(m.get(key), bool):
            raise TypeError(f"manifest field {key!r} missing or wrong type")
    if not isinstance(m.get('metadata', {}), dict):
        raise TypeError("manifest field 'metadata' must be an object")
    for c in m['chunks']:
        if not isinstance(c, dict):
            raise TypeError("manifest chunk entry must be an object")
        if not is_valid_chunk_id(c.get('chunk_id')):
            raise ValueError(f"invalid chunk_id {c.get('chunk_id')!r}")
        for key in ('offset', 'size'):
            v = c.get(key)
            if not isinstance(v, int) or isinstance(v, bool) or v < 0:
                raise TypeError(f"chunk field {key!r} missing or wrong type")
