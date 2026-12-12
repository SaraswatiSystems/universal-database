"""
Backup and Restore - Phase 21

Implements database backup creation, verification, and restore operations.
"""

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Callable
from datetime import datetime
import re
import threading
import uuid
import json
import hashlib
import hmac
import secrets
import stat
import base64
import logging
import warnings
from decimal import Decimal

from services.data_plane.core.storage.file_backed import (
    _encode_tagged, _decode_tagged, _TAG_KEYS,
)
import os
from pathlib import Path

from services.data_plane.core.storage.size_caps import encoded_size

from .interface import (
    IBackupManager, BackupInfo, BackupType, BackupStatus
)


# BKP2-SCHEMA: 'schema' (column options + constraint defs) applies first,
# right after the rows, so a constraint violation aborts before the commit.
_EXTRA_APPLY_ORDER = ('schema', 'acl', 'security', 'procedures', 'feeds', 'views',
                      'row_ttl', 'hwm', 'annotations')


_EXTRA_NAME_RE = re.compile(r'[a-z][a-z0-9_]{0,63}')

# AUD14-3: backup ids become part of file names; only this charset is accepted.
_BACKUP_ID_RE = re.compile(r'[A-Za-z0-9_-]{1,64}')


# BKP2-6: table names in an imported backup follow the engine's create_table
# rules (``[A-Za-z_][A-Za-z0-9_]*``). Names starting with '__' are reserved;
# only the engine's own internal prefixes (FTS/vector/UI tables, which real
# backups carry) are accepted.
_TABLE_NAME_RE = re.compile(r'[A-Za-z_][A-Za-z0-9_]{0,254}')
_INTERNAL_TABLE_PREFIXES = ('__fts_', '__vec_', '__ui_')
_MAX_IMPORT_TABLES = 100_000
# BKP2-6: get_backup_chain walks at most this many links.
MAX_BACKUP_CHAIN_DEPTH = 1024


def _valid_backup_table_name(name: Any) -> bool:
    """True if ``name`` is an acceptable table name inside a backup."""
    if not isinstance(name, str) or _TABLE_NAME_RE.fullmatch(name) is None:
        return False
    if name.startswith('__') and not name.startswith(_INTERNAL_TABLE_PREFIXES):
        return False
    return True


def _valid_backup_id(bid: Any) -> bool:
    """True if ``bid`` is a safe backup id (no separators, dots or NUL)."""
    return isinstance(bid, str) and _BACKUP_ID_RE.fullmatch(bid) is not None


# AUD14-4: backups are authenticated with HMAC-SHA256 under a key kept
# OUTSIDE backup_dir. Stored as "hmac-sha256:<hex>". A bare hex sha256 is a
# legacy (pre-AUD14-4) unkeyed checksum: refused unless the manager was built
# with allow_legacy_checksum=True.
_HMAC_PREFIX = 'hmac-sha256:'
_KEY_FILE_NAME = 'backup_hmac.key'
_KEY_BYTES = 32
LEGACY_CHECKSUM_MSG = (
    "Backup has a legacy unkeyed sha256 checksum and is refused (AUD14-4); "
    "build BackupManager with allow_legacy_checksum=True to accept it")


def _canonical(body: Dict[str, Any]) -> bytes:
    """Canonical JSON bytes the checksum is computed over."""
    return json.dumps(body, sort_keys=True, default=_json_default).encode()


def _hmac_checksum(key: bytes, body: Dict[str, Any]) -> str:
    """HMAC-SHA256 checksum string for ``body`` (no 'checksum' field)."""
    return _HMAC_PREFIX + hmac.new(key, _canonical(body), hashlib.sha256).hexdigest()


def _check_checksum(content: Any, key: Any, allow_legacy: bool) -> None:
    """Raise ValueError unless ``content``'s checksum authenticates it.

    ``key`` is one key or a list of keys (BKP2-3: current, then the key being
    rotated away from);
    an HMAC matching any of them is accepted. ``content`` is not mutated.
    """
    keys = [key] if isinstance(key, (bytes, bytearray)) else [k for k in key if k]
    if not isinstance(content, dict):
        raise ValueError("Backup content is not an object")
    body = dict(content)
    stored = body.pop('checksum', None)
    if not stored or not isinstance(stored, str):
        raise ValueError("Backup checksum missing or mismatched - file may be corrupted")
    if stored.startswith(_HMAC_PREFIX):
        if any(hmac.compare_digest(stored, _hmac_checksum(k, body)) for k in keys):
            return
        raise ValueError("Backup checksum missing or mismatched - file may be "
                         "corrupted or forged")
    if not allow_legacy:
        raise ValueError(LEGACY_CHECKSUM_MSG)
    calc = hashlib.sha256(_canonical(body)).hexdigest()
    if not hmac.compare_digest(stored, calc):
        raise ValueError("Backup checksum missing or mismatched - file may be corrupted")


_DEFAULT_MAX_BACKUP_BYTES = 1 << 30


class BackupTooLargeError(ValueError):
    """BKP2-4: a backup (estimated encoded size) or backup file exceeds
    ``max_backup_bytes``. Raised before the in-memory copies are built or the
    file is read; nothing is written. The message names sizes only."""

    def __init__(self, size: int, cap: int, what: str = "backup") -> None:
        self.size = int(size)
        self.cap = int(cap)
        if what == "backup":
            msg = (f"backup too large: estimated encoded size of at least "
                   f"{self.size} bytes exceeds max_backup_bytes={self.cap}")
        else:
            msg = f"{what} too large: {self.size} bytes exceeds max_backup_bytes={self.cap}"
        super().__init__(msg)


class BackupKeyMissingError(ValueError):
    """BKP2-3: the backup HMAC key file is missing while HMAC-signed backups
    exist. Raised lazily by backup operations that need the key (create,
    verify, restore, export, import); the engine still opens. Build the
    manager with ``regenerate_key=True`` to create a new key instead."""


_KEY_PREV_SUFFIX = '.prev'
_KEY_NEXT_SUFFIX = '.next'


def _open_key_dir(key_path: str, backup_dir_real: str) -> Any:
    """Open the key file's directory (created 0700). Returns ``(dfd, name)``.

    Raises:
        ValueError: the key directory is inside ``backup_dir``.
    """
    key_path = os.path.abspath(key_path)
    kdir = os.path.realpath(os.path.dirname(key_path))
    if os.path.commonpath([kdir, backup_dir_real]) == backup_dir_real:
        raise ValueError("Backup HMAC key must be stored outside backup_dir")
    os.makedirs(kdir, mode=0o700, exist_ok=True)
    return os.open(kdir, os.O_RDONLY | _O_DIRECTORY), os.path.basename(key_path)


_KEY_JOURNAL_SUFFIX = '.rotj'


def _read_private_at(dfd: int, name: str, limit: int) -> Optional[bytes]:
    """Read a private file relative to ``dfd``; None if missing. Same checks
    as the key: regular, no symlink, owned by this user, mode 0600."""
    try:
        fd = os.open(name, os.O_RDONLY | _O_NOFOLLOW, dir_fd=dfd)
    except FileNotFoundError:
        return None
    except OSError as e:
        raise ValueError("Backup key file is a symlink or unreadable") from e
    with os.fdopen(fd, 'rb') as f:
        st = os.fstat(f.fileno())
        if not stat.S_ISREG(st.st_mode):
            raise ValueError("Backup key file is not a regular file")
        if hasattr(os, 'geteuid') and st.st_uid != os.geteuid():
            raise ValueError("Backup key file is owned by another user")
        if st.st_mode & 0o077:
            raise ValueError("Backup key file permissions are too open (must be 0600)")
        return f.read(limit)


def _create_private_at(dfd: int, name: str, data: bytes) -> bool:
    """Create ``name`` (0600, O_EXCL|O_NOFOLLOW, fsync, dir fsync); False if it exists."""
    try:
        fd = os.open(name, os.O_WRONLY | os.O_CREAT | os.O_EXCL | _O_NOFOLLOW,
                     0o600, dir_fd=dfd)
    except FileExistsError:
        return False
    try:
        os.write(fd, data)
        os.fsync(fd)
    finally:
        os.close(fd)
    os.fsync(dfd)
    return True


def _journal_fp(mac_key: bytes, label: bytes, key: bytes) -> str:
    return hmac.new(mac_key, label + hashlib.sha256(key).digest(),
                    hashlib.sha256).hexdigest()


def _journal_mac(mac_key: bytes, body: Dict[str, Any]) -> str:
    return hmac.new(mac_key, b'rotate-journal' + json.dumps(body, sort_keys=True).encode(),
                    hashlib.sha256).hexdigest()


def _make_journal(cur: bytes, new: bytes) -> bytes:
    """BKP2-3 rotation journal: fingerprints of the new and old key and a
    MAC over the whole body, all under the current (old) key."""
    body = {'v': 2, 'nonce': secrets.token_hex(16),
            'next_fp': _journal_fp(cur, b'rotate-next', new),
            'prev_fp': _journal_fp(cur, b'rotate-prev', cur),
            'ts': datetime.now().isoformat()}
    body['mac'] = _journal_mac(cur, body)
    return json.dumps(body, sort_keys=True).encode()


def _parse_journal(raw: Optional[bytes]) -> Optional[Dict[str, Any]]:
    if raw is None:
        return None
    try:
        j = json.loads(raw.decode('utf-8'))
    except (UnicodeDecodeError, ValueError):
        return None
    if not isinstance(j, dict) or not all(isinstance(j.get(k), str)
                                          for k in ('next_fp', 'prev_fp', 'mac')):
        return None
    return j


def _journal_ok(j: Dict[str, Any], old: bytes, new: bytes) -> bool:
    """True when ``j``'s MAC verifies under ``old`` and it binds ``new``.

    ``prev_fp`` binds the key that was current on disk when the journal was
    written; callers pass the key file playing that role in the phase."""
    if not isinstance(j.get('nonce'), str) or j.get('v') != 2:
        return False
    body = {k: v for k, v in j.items() if k != 'mac'}
    return (hmac.compare_digest(j['mac'], _journal_mac(old, body))
            and hmac.compare_digest(j['prev_fp'], _journal_fp(old, b'rotate-prev', old))
            and hmac.compare_digest(j['next_fp'], _journal_fp(old, b'rotate-next', new)))


def _read_key_at(dfd: int, name: str) -> Optional[bytes]:
    """Read a key file relative to ``dfd``; None if it does not exist.

    The file must be a regular file (no symlink), owned by this user,
    mode 0600 (no group/other bits), holding >= 16 hex-encoded bytes.
    """
    try:
        fd = os.open(name, os.O_RDONLY | _O_NOFOLLOW, dir_fd=dfd)
    except FileNotFoundError:
        return None
    except OSError as e:
        raise ValueError("Backup HMAC key file is a symlink or unreadable") from e
    with os.fdopen(fd, 'rb') as f:
        st = os.fstat(f.fileno())
        if not stat.S_ISREG(st.st_mode):
            raise ValueError("Backup HMAC key is not a regular file")
        if hasattr(os, 'geteuid') and st.st_uid != os.geteuid():
            raise ValueError("Backup HMAC key is owned by another user")
        if st.st_mode & 0o077:
            raise ValueError("Backup HMAC key file permissions are too open "
                             "(must be 0600)")
        raw = f.read(4 * _KEY_BYTES).strip()
    try:
        key = bytes.fromhex(raw.decode('ascii'))
    except (UnicodeDecodeError, ValueError):
        key = b''
    if len(key) < 16:
        raise ValueError("Backup HMAC key file is malformed")
    return key


def _create_key_at(dfd: int, name: str, key: bytes) -> bool:
    """Create key file ``name`` (0600, O_EXCL tmp + fsync + link, dir fsync).

    Never replaces an existing name. Returns False if ``name`` exists.
    """
    tmp = f".{name}.{uuid.uuid4().hex}.tmp"
    tfd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL | _O_NOFOLLOW,
                  0o600, dir_fd=dfd)
    won = False
    try:
        try:
            os.write(tfd, key.hex().encode() + b'\n')
            os.fsync(tfd)
        finally:
            os.close(tfd)
        try:
            os.link(tmp, name, src_dir_fd=dfd, dst_dir_fd=dfd,
                    follow_symlinks=False)
            won = True
        except FileExistsError:
            pass
    finally:
        try:
            os.unlink(tmp, dir_fd=dfd)
        except OSError:
            pass
    os.fsync(dfd)
    return won


def _load_or_create_key(key_path: str, backup_dir_real: str,
                        create: bool = True) -> Any:
    """Load the backup HMAC key, creating it atomically if absent (AUD14-4).

    Returns ``(key, created)``; ``created`` is True when this call wrote a
    new key file. With ``create=False`` a missing key gives ``(None, False)`` (AUD14-4-F1: the caller warns if signed backups exist).

    The key file must live outside ``backup_dir``, be a regular file owned
    by this user with no group/other permission bits; it is created mode
    0600 via tmp + fsync + link (no replace) + dir fsync.

    Raises:
        ValueError: key inside backup_dir, symlink, wrong owner/mode, or
            malformed content.
    """
    dfd, name = _open_key_dir(key_path, backup_dir_real)
    try:
        for _ in range(3):
            key = _read_key_at(dfd, name)
            if key is not None:
                return key, False
            if not create:
                return None, False
            key = secrets.token_bytes(_KEY_BYTES)
            if _create_key_at(dfd, name, key):
                return key, True
            # lost a create race: read the winner's key
        raise ValueError("Backup HMAC key could not be created")
    finally:
        os.close(dfd)


# AUD14-5-F1: test hook called after confinement and before the dir-fd
# walk, so a test can swap a parent directory for a symlink in that window.
_PRE_OPEN_HOOK: Optional[Callable[[str], None]] = None

_O_NOFOLLOW = getattr(os, 'O_NOFOLLOW', 0)
_O_DIRECTORY = getattr(os, 'O_DIRECTORY', 0)


def _open_parent(root: Any, path: str) -> Any:
    """Walk from ``root`` to the parent of ``path`` through directory fds.

    Every component is opened with ``dir_fd=`` and O_NOFOLLOW|O_DIRECTORY,
    so a component swapped for a symlink after the confinement check is
    refused instead of followed (AUD14-5-F1).

    ``root`` is a path string or a ``(root_path, pinned_fd)`` pair
    (AUD14-5-F2): with a pinned fd the walk starts from that fd, so a
    later swap of ``root`` itself for a symlink is never followed.

    Returns:
        ``(parent_fd, final_name)``; the caller closes ``parent_fd``.

    Raises:
        ValueError: ``path`` is outside ``root`` or a component is a
            symlink / not a directory.
    """
    root_fd = None
    if isinstance(root, tuple):
        root, root_fd = root
        root_abs = root_real = os.path.abspath(root)
    else:
        root_real = os.path.realpath(root)
        root_abs = os.path.abspath(root)
    base = root_abs if os.path.commonpath([root_abs, os.path.abspath(path)]) == root_abs \
        else root_real
    rel = os.path.relpath(path, base)
    parts = [] if rel == '.' else rel.split(os.sep)
    if not parts or parts[0] == '..' or any(p in ('', '.', '..') for p in parts):
        raise ValueError("Backup path escapes backup_dir")
    if _PRE_OPEN_HOOK is not None:
        _PRE_OPEN_HOOK(path)
    dflags = os.O_RDONLY | _O_DIRECTORY | _O_NOFOLLOW
    if root_fd is not None:
        fd = os.dup(root_fd)
    else:
        fd = os.open(root_real, os.O_RDONLY | _O_DIRECTORY)
    try:
        for comp in parts[:-1]:
            try:
                nfd = os.open(comp, dflags, dir_fd=fd)
            except (NotADirectoryError, OSError) as e:
                raise ValueError(
                    f"Backup path component '{comp}' is not a plain directory") from e
            os.close(fd)
            fd = nfd
    except BaseException:
        os.close(fd)
        raise
    return fd, parts[-1]


def _read_confined(root: Any, path: str, max_bytes: Optional[int] = None) -> str:
    """Read ``path`` (already confined) through a directory-fd walk.

    Raises:
        FileNotFoundError: the file does not exist.
        ValueError: a component or the file itself is a symlink.
        BackupTooLargeError: ``max_bytes`` is set and the file is larger
            (checked with fstat before reading, BKP2-4).
    """
    pfd, name = _open_parent(root, path)
    try:
        try:
            fd = os.open(name, os.O_RDONLY | _O_NOFOLLOW, dir_fd=pfd)
        except FileNotFoundError:
            raise
        except OSError as e:
            raise ValueError(f"Backup file '{name}' is a symlink or unreadable") from e
    finally:
        os.close(pfd)
    with os.fdopen(fd, 'rb') as f:
        if max_bytes is not None:
            size = os.fstat(f.fileno()).st_size
            if size > max_bytes:
                raise BackupTooLargeError(size, max_bytes, what="backup file")
        # Read in 1 MiB chunks: f.read(max_bytes + 1) preallocates the whole
        # cap (1 GiB by default) whatever the file size (BKP2-4b). The
        # running total still bounds a file that grows after fstat.
        chunks = []
        total = 0
        while True:
            b = f.read(1 << 20)
            if not b:
                break
            total += len(b)
            if max_bytes is not None and total > max_bytes:
                raise BackupTooLargeError(total, max_bytes, what="backup file")
            chunks.append(b)
        return b"".join(chunks).decode('utf-8')


def _write_excl(path: str, text: str, root: Any = None) -> None:
    """Atomically create ``path``; never overwrite an existing file.

    AUD14-5: no-replace semantics. AUD14-4: the content goes to a mode-0600
    temp file (O_EXCL|O_NOFOLLOW) in the same directory, is fsynced, then
    hard-linked to the final name (link() fails if the name exists, even as
    a dangling symlink), the temp name is removed and the directory fsynced.
    A crash leaves either no file or the complete file (plus at worst a
    stray ``.*.tmp`` that reload ignores).

    With ``root``, the parent directories are walked through directory fds
    (AUD14-5-F1) and every operation is relative to the parent fd.

    Raises:
        ValueError: if ``path`` already exists (including a dangling symlink)
            or a parent component is a symlink.
    """
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | _O_NOFOLLOW
    if root is None:
        pfd = os.open(os.path.dirname(os.path.abspath(path)) or '.',
                      os.O_RDONLY | _O_DIRECTORY)
        name = os.path.basename(path)
    else:
        pfd, name = _open_parent(root, path)
    try:
        try:
            os.stat(name, dir_fd=pfd, follow_symlinks=False)
            raise ValueError(f"Backup file already exists: {os.path.basename(path)}")
        except FileNotFoundError:
            pass
        tmp = f".{name}.{uuid.uuid4().hex}.tmp"
        fd = os.open(tmp, flags, 0o600, dir_fd=pfd)
        try:
            with os.fdopen(fd, 'w') as f:
                f.write(text)
                f.flush()
                os.fsync(f.fileno())
            try:
                os.link(tmp, name, src_dir_fd=pfd, dst_dir_fd=pfd,
                        follow_symlinks=False)
            except FileExistsError:
                raise ValueError(
                    f"Backup file already exists: {os.path.basename(path)}")
        finally:
            try:
                os.unlink(tmp, dir_fd=pfd)
            except OSError:
                pass
        os.fsync(pfd)
    finally:
        os.close(pfd)


def _unwrap_extra(name: str, raw: Any, supported: int) -> Any:
    """Split a stored extra into its payload, checking the payload version.

    Create writes ``{'v': <int>, 'data': <payload>}``. Anything else is a
    pre-versioning payload (backups made before 2026-11-11 versioning) and is
    treated as v1.

    Raises:
        ValueError: malformed or unsupported (future) version.
    """
    if isinstance(raw, dict) and set(raw) == {'v', 'data'}:
        v = raw['v']
        if isinstance(v, bool) or not isinstance(v, int) or v < 1:
            raise ValueError(f"Extra '{name}' has a malformed version: {v!r}")
        if v > supported:
            raise ValueError(
                f"Extra '{name}' payload version {v} is newer than the "
                f"supported version {supported}; refusing to restore")
        return v, raw['data']
    return 1, raw


_SCHEMA_TYPES = {
    "<class 'int'>": int, "<class 'str'>": str, "<class 'float'>": float,
    "<class 'bool'>": bool, "<class 'bytes'>": bytes, "<class 'dict'>": dict,
    "<class 'list'>": list, "<class 'datetime.datetime'>": datetime,
    "<class 'datetime.date'>": __import__('datetime').date,
    "<class 'decimal.Decimal'>": Decimal,
}


def _schema_type(table: str, col: str, name: Any) -> type:
    """Backup schema type string -> type (whitelist; never evaluated)."""
    typ = _SCHEMA_TYPES.get(name) if isinstance(name, str) else None
    if typ is None:
        raise ValueError(f"Backup schema of '{table}.{col}' has unsupported type {name!r}")
    return typ


class _NoTxnHandle:
    """Restore handle when no transaction scope is installed."""
    txn_id = None

    def write_intent(self, payload: Dict[str, Any]) -> None:
        pass

    def commit(self) -> None:
        pass

    def clear_intent(self) -> None:
        pass


class _NoTxnScope:
    def __init__(self, tables: List[str]) -> None:
        self.tables = tables

    def __enter__(self) -> _NoTxnHandle:
        return _NoTxnHandle()

    def __exit__(self, *exc: Any) -> bool:
        return False


def _no_txn_scope(tables: List[str]) -> _NoTxnScope:
    return _NoTxnScope(tables)


def _extra_order_key(name: str) -> Any:
    """Fixed apply order for known extras, then the rest alphabetically."""
    if name in _EXTRA_APPLY_ORDER:
        return (0, _EXTRA_APPLY_ORDER.index(name), '')
    return (1, 0, name)


def _json_default(value: Any) -> Any:
    """Deterministic JSON encoding for values json cannot serialize natively.

    datetime/date -> ISO 8601 string, bytes -> base64 string, anything else
    -> str(). The same function is used for the checksum and the file, so the
    checksum recomputed from the reloaded file matches.
    """
    if isinstance(value, datetime):
        return value.isoformat()
    if hasattr(value, 'isoformat'):
        return value.isoformat()
    if isinstance(value, (bytes, bytearray, memoryview)):
        return base64.b64encode(bytes(value)).decode('ascii')
    return str(value)


# Backup file format 2 stores row values with file_backed's tagged encoding
# ({'__dt__'|'__date__'|'__bytes__'|'__esc__'}) plus {'__decimal__': str}, so
# datetime/date/bytes/Decimal round-trip exactly. Format-1 (untagged) backups
# restore as before (plain JSON values).
_BACKUP_FORMAT = 2


def _backup_default(value: Any) -> Any:
    """json default for format-2 backups: file_backed tags plus Decimal."""
    if isinstance(value, Decimal):
        return {'__decimal__': str(value)}
    return _encode_tagged(value)


def _backup_hook(obj: Dict[str, Any]) -> Any:
    """object_hook inverse of _backup_default / _escape_tagged."""
    if len(obj) == 1 and isinstance(obj.get('__decimal__'), str):
        return Decimal(obj['__decimal__'])
    return _decode_tagged(obj)


def _escape_backup(value: Any) -> Any:
    """file_backed._escape_tagged semantics, also escaping user dicts using the '__decimal__' key."""
    if isinstance(value, dict):
        d = {k: _escape_backup(v) for k, v in value.items()}
        if '__decimal__' in d or not _TAG_KEYS.isdisjoint(d.keys()):
            return {'__esc__': [[k, v] for k, v in d.items()]}
        return d
    if isinstance(value, (list, tuple)):
        return [_escape_backup(v) for v in value]
    return value


def _encode_data(data: Any) -> Any:
    """Typed row data -> plain JSON structure (tagged, escaped)."""
    return json.loads(json.dumps(_escape_backup(data), default=_backup_default))


def _decode_data(data: Any) -> Any:
    """Inverse of _encode_data."""
    return json.loads(json.dumps(data), object_hook=_backup_hook)


# ---- BKP2-4b: streamed backup format v3 (JSON Lines) ----------------------
#
# Line 1 is a header {"bkp":3,"backup_id","backup_type","created_at",
# "base_backup_id"?,"dropped_tables"?,"tables"?}. Then typed records:
# {"k":"schemas","v"}, {"k":"table_meta","v"}, {"k":"extra","n","v","data"},
# and per table {"k":"table","t"}, {"k":"rows","t","r":[...]} (<= 512 rows or
# ~1 MiB each) and {"k":"tdigest","t","sha256"} (sha256 of the table's rows
# lines). The last line is the trailer {"k":"end","records":N,"bytes":B,
# "checksum":"hmac-sha256-v3:<hex>"}: HMAC-SHA256 over b"dbbackup-v3\n", the
# exact bytes of every line before it (N lines, B bytes) and b"end:N:B".
# Every line is compact sort_keys ASCII JSON ending in '\n'.
_V3_MAGIC = b"dbbackup-v3\n"
_V3_PREFIX = 'hmac-sha256-v3:'
_V3_HEAD_LIMIT = 64 * 1024
_V3_MAX_LINE = 64 * 1024 * 1024 + 64 * 1024
_V3_ROWS_PER_LINE = 512
_V3_CHUNK_BYTES = 1 << 20
_V3_META_CAP = 64 * 1024 * 1024
_V3_ROWS_HEAD = b'{"k":"rows",'
_V3_KINDS = frozenset({'schemas', 'table_meta', 'extra', 'table', 'rows', 'tdigest', 'end'})

# BKP2-4b test hook: called with the link path at the start of restore pass 2
# (inside the restore txn), so a test can rewrite the file between passes.
_PASS2_HOOK: Optional[Callable[[str], None]] = None

# BKP2-4b: format written by managers built without ``backup_format``.
DEFAULT_BACKUP_FORMAT = 3


def _v3_dumps(obj: Any, default: Callable[[Any], Any] = _json_default) -> bytes:
    """One canonical v3 line (with the trailing newline)."""
    return (json.dumps(obj, sort_keys=True, separators=(',', ':'), ensure_ascii=True,
                       default=default) + '\n').encode('ascii')


def _v3_row_lines(table: str, rows: Any) -> Any:
    """Yield the v3 ``rows`` lines (bytes, newline included) of ``rows``.

    Deterministic: the same rows always give the same lines, so the per-table
    digest (sha256 over these lines) detects changes across formats.
    """
    tj = json.dumps(table, ensure_ascii=True)
    buf: List[str] = []
    size = 0
    for row in rows:
        s = json.dumps(_escape_backup(row), sort_keys=True, separators=(',', ':'),
                       ensure_ascii=True, default=_backup_default)
        if buf and (len(buf) >= _V3_ROWS_PER_LINE or size + len(s) + 1 > _V3_CHUNK_BYTES):
            yield ('{"k":"rows","r":[' + ','.join(buf) + '],"t":' + tj + '}\n').encode('ascii')
            buf, size = [], 0
        buf.append(s)
        size += len(s) + 1
    if buf:
        yield ('{"k":"rows","r":[' + ','.join(buf) + '],"t":' + tj + '}\n').encode('ascii')


def _rows_digest(table: str, rows: Any) -> str:
    """sha256 hex of ``rows``' v3 lines (the ``tdigest`` of a table)."""
    h = hashlib.sha256()
    for line in _v3_row_lines(table, rows):
        h.update(line)
    return h.hexdigest()


def _open_confined_bin(root: Any, path: str) -> Any:
    """Open ``path`` (already confined) for binary reading via the dir-fd walk."""
    pfd, name = _open_parent(root, path)
    try:
        try:
            fd = os.open(name, os.O_RDONLY | _O_NOFOLLOW, dir_fd=pfd)
        except FileNotFoundError:
            raise
        except OSError as e:
            raise ValueError(f"Backup file '{name}' is a symlink or unreadable") from e
    finally:
        os.close(pfd)
    return os.fdopen(fd, 'rb', buffering=1 << 16)


def _parse_v3_header(line: bytes) -> Optional[Dict[str, Any]]:
    """The header dict if ``line`` is a v3 header line, else None (legacy)."""
    try:
        d = json.loads(line)
    except (ValueError, UnicodeDecodeError):
        return None
    if isinstance(d, dict) and type(d.get('bkp')) is int and d.get('bkp') == 3:
        return d
    return None


def _check_v3_header(hdr: Dict[str, Any], expect_id: Optional[str]) -> None:
    """Validate a v3 header; raise ValueError on anything malformed."""
    if not _valid_backup_id(hdr.get('backup_id')):
        raise ValueError("Backup header has an invalid backup_id")
    if expect_id is not None and hdr['backup_id'] != expect_id:
        raise ValueError(f"Backup file does not belong to backup '{expect_id}'")
    if hdr.get('backup_type') not in BackupType.__members__:
        raise ValueError("Backup header has an invalid backup_type")
    try:
        datetime.fromisoformat(hdr.get('created_at'))
    except (TypeError, ValueError):
        raise ValueError("Backup header has an invalid created_at")
    base = hdr.get('base_backup_id')
    if base is not None and not _valid_backup_id(base):
        raise ValueError("Backup header has an invalid base_backup_id")
    for key in ('dropped_tables', 'tables'):
        v = hdr.get(key)
        if v is not None and (not isinstance(v, list)
                              or not all(isinstance(t, str) for t in v)):
            raise ValueError(f"Backup header '{key}' is malformed")


class _StreamReader:
    """BKP2-4b: one-pass reader of a v3 backup file.

    One confined fd (dir-fd walk, O_NOFOLLOW), an fstat size check against
    ``max_bytes`` plus a running byte count. :meth:`records` yields
    ``(kind, rec, raw)`` for every record after the header and validates the
    structure as it goes; reaching the trailer checks counts and the HMAC
    under any of ``keys`` (``matched`` = index of the key that verified) and
    that nothing follows. Anything else raises ValueError. With
    ``decode_rows`` rows are decoded (typed values) and per-table column
    sets are collected in ``tables``.
    """

    def __init__(self, root: Any, path: str, keys: List[bytes],
                 max_bytes: Optional[int] = None, expect_id: Optional[str] = None,
                 decode_rows: bool = True) -> None:
        self._f = _open_confined_bin(root, path)
        try:
            st = os.fstat(self._f.fileno())
            if not stat.S_ISREG(st.st_mode):
                raise ValueError("Backup file is not a regular file")
            self.size = st.st_size
            if max_bytes is not None and st.st_size > max_bytes:
                raise BackupTooLargeError(st.st_size, max_bytes, what="backup file")
            self._max = max_bytes
            self._total = 0
            self._macs = [hmac.new(k, _V3_MAGIC, hashlib.sha256) for k in keys if k]
            if not self._macs:
                raise ValueError("No backup key to verify with")
            self._n = 0
            self._b = 0
            self._decode = decode_rows
            self.header_raw = self._readline(_V3_HEAD_LIMIT)
            hdr = _parse_v3_header(self.header_raw) if self.header_raw else None
            if hdr is None:
                raise ValueError("Backup file has no v3 header")
            _check_v3_header(hdr, expect_id)
            self.header = hdr
            self._feed(self.header_raw)
            self.matched: Optional[int] = None
            self.trailer_raw: Optional[bytes] = None
            self.checksum: Optional[str] = None
            self.tables: Dict[str, Dict[str, Any]] = {}
            self.meta_bytes = 0
        except BaseException:
            self._f.close()
            raise

    def close(self) -> None:
        self._f.close()

    def __enter__(self) -> '_StreamReader':
        return self

    def __exit__(self, *exc: Any) -> bool:
        self.close()
        return False

    def _readline(self, limit: int) -> bytes:
        line = self._f.readline(limit + 1)
        if not line:
            return b''
        if len(line) > limit:
            raise ValueError("Backup line exceeds the size limit")
        if not line.endswith(b'\n'):
            raise ValueError("Backup file is truncated")
        self._total += len(line)
        if self._max is not None and self._total > self._max:
            raise BackupTooLargeError(self._total, self._max, what="backup file")
        return line

    def _feed(self, raw: bytes) -> None:
        for m in self._macs:
            m.update(raw)
        self._n += 1
        self._b += len(raw)

    def records(self) -> Any:
        seen_kinds: set = set()
        extras: set = set()
        open_t: Optional[str] = None
        hasher = None
        info: Dict[str, Any] = {}
        while True:
            raw = self._readline(_V3_MAX_LINE)
            if not raw:
                raise ValueError("Backup file has no trailer (truncated)")
            is_rows = raw.startswith(_V3_ROWS_HEAD)
            try:
                if is_rows and self._decode:
                    rec = json.loads(raw, object_hook=_backup_hook)
                else:
                    rec = json.loads(raw)
            except (ValueError, UnicodeDecodeError):
                raise ValueError("Backup record is not valid JSON")
            if not isinstance(rec, dict) or rec.get('k') not in _V3_KINDS:
                raise ValueError("Backup record is malformed")
            kind = rec['k']
            if kind == 'end':
                if open_t is not None:
                    raise ValueError(f"Backup table '{open_t}' is not closed")
                n, b, cs = rec.get('records'), rec.get('bytes'), rec.get('checksum')
                if type(n) is not int or type(b) is not int or n != self._n \
                        or b != self._b or not isinstance(cs, str) \
                        or not cs.startswith(_V3_PREFIX):
                    raise ValueError("Backup trailer does not match the file")
                tail = b"end:%d:%d" % (n, b)
                for i, m in enumerate(self._macs):
                    m.update(tail)
                    if hmac.compare_digest(cs, _V3_PREFIX + m.hexdigest()):
                        self.matched = i
                        break
                if self.matched is None:
                    raise ValueError("Backup checksum missing or mismatched - file may be "
                                     "corrupted or forged")
                if self._f.read(1):
                    raise ValueError("Backup file has data after the trailer")
                self.trailer_raw = raw
                self.checksum = cs
                return
            if kind == 'rows' and not is_rows:
                raise ValueError("Backup rows record is not canonical")
            self._feed(raw)
            if kind in ('schemas', 'table_meta'):
                if kind in seen_kinds or self.tables or not isinstance(rec.get('v'), dict):
                    raise ValueError(f"Backup '{kind}' record is malformed")
                seen_kinds.add(kind)
                self.meta_bytes += len(raw)
            elif kind == 'extra':
                name = rec.get('n')
                if not isinstance(name, str) or name in extras or self.tables \
                        or set(rec) != {'k', 'n', 'v', 'data'}:
                    raise ValueError("Backup 'extra' record is malformed")
                extras.add(name)
                self.meta_bytes += len(raw)
            elif kind == 'table':
                t = rec.get('t')
                if open_t is not None:
                    raise ValueError(f"Backup table '{open_t}' is not closed")
                if not isinstance(t, str) or not t:
                    raise ValueError("Backup table record is malformed")
                if t in self.tables:
                    raise ValueError(f"Backup declares table '{t}' twice")
                open_t = t
                hasher = hashlib.sha256()
                info = {'rows': 0, 'cols': set(), 'digest': None}
                self.tables[t] = info
            elif kind == 'rows':
                if open_t is None or rec.get('t') != open_t:
                    raise ValueError("Backup rows for an undeclared table")
                rows = rec.get('r')
                if not isinstance(rows, list):
                    raise ValueError(f"Backup rows of '{open_t}' are malformed")
                hasher.update(raw)
                info['rows'] += len(rows)
                if self._decode:
                    for row in rows:
                        if not isinstance(row, dict):
                            raise ValueError(f"Backup row of '{open_t}' is malformed")
                        info['cols'].update(row)
            else:  # tdigest
                if open_t is None or rec.get('t') != open_t \
                        or not isinstance(rec.get('sha256'), str) \
                        or not hmac.compare_digest(rec['sha256'], hasher.hexdigest()):
                    raise ValueError("Backup table digest does not match its rows")
                info['digest'] = rec['sha256']
                open_t = None
            if self.meta_bytes > _V3_META_CAP:
                raise ValueError("Backup metadata section exceeds 64 MiB")
            yield kind, rec, raw


class _StreamWriter:
    """BKP2-4b: write a backup file line by line.

    The content goes to a mode-0600 O_EXCL|O_NOFOLLOW temp next to ``path``
    (dir-fd walk, twin of :func:`_write_excl`); the byte count is checked
    against ``cap`` on every line (exceeding it raises BackupTooLargeError
    and the temp is removed); every line feeds the v3 HMAC (when ``key``).
    :meth:`finish` writes the trailer, fsyncs, hard-links the temp to
    ``path`` (no replace), removes the temp and fsyncs the directory.
    Leaving the ``with`` block without ``finish`` removes the temp.
    """

    def __init__(self, root: Any, path: str, key: Optional[bytes],
                 cap: Optional[int]) -> None:
        self._path = path
        self._pfd, self._name = _open_parent(root, path)
        try:
            try:
                os.stat(self._name, dir_fd=self._pfd, follow_symlinks=False)
                raise ValueError(f"Backup file already exists: {os.path.basename(path)}")
            except FileNotFoundError:
                pass
            self._tmp = f".{self._name}.{uuid.uuid4().hex}.tmp"
            fd = os.open(self._tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL | _O_NOFOLLOW,
                         0o600, dir_fd=self._pfd)
        except BaseException:
            os.close(self._pfd)
            raise
        self._f = os.fdopen(fd, 'wb', buffering=1 << 20)
        self._mac = hmac.new(key, _V3_MAGIC, hashlib.sha256) if key else None
        self._cap = cap
        self._written = 0
        self.n = 0
        self.b = 0
        self.meta_bytes = 0
        self._done = False

    def __enter__(self) -> '_StreamWriter':
        return self

    def __exit__(self, *exc: Any) -> bool:
        if not self._done:
            self.abort()
        return False

    def _put(self, raw: bytes) -> None:
        if len(raw) > _V3_MAX_LINE:
            raise ValueError("Backup record exceeds the v3 line limit (64 MiB)")
        self._written += len(raw)
        if self._cap is not None and self._written > self._cap:
            raise BackupTooLargeError(self._written, self._cap, what="backup file")
        self._f.write(raw)

    def write_raw(self, raw: bytes, mac: bool = True) -> None:
        """Write one complete line; it counts as a pre-trailer record."""
        self._put(raw)
        if mac and self._mac is not None:
            self._mac.update(raw)
        self.n += 1
        self.b += len(raw)

    def record(self, obj: Any, meta: bool = False) -> None:
        raw = _v3_dumps(obj)
        if meta:
            self.meta_bytes += len(raw)
            if self.meta_bytes > _V3_META_CAP:
                raise ValueError("Backup metadata section exceeds 64 MiB")
        self.write_raw(raw)

    def finish(self, trailer: bool = True) -> Optional[str]:
        checksum = None
        if trailer:
            m = self._mac.copy()
            m.update(b"end:%d:%d" % (self.n, self.b))
            checksum = _V3_PREFIX + m.hexdigest()
            self._put(_v3_dumps({'k': 'end', 'records': self.n, 'bytes': self.b,
                                 'checksum': checksum}))
        self._f.flush()
        os.fsync(self._f.fileno())
        self._f.close()
        try:
            try:
                os.link(self._tmp, self._name, src_dir_fd=self._pfd,
                        dst_dir_fd=self._pfd, follow_symlinks=False)
            except FileExistsError:
                raise ValueError(
                    f"Backup file already exists: {os.path.basename(self._path)}")
        finally:
            try:
                os.unlink(self._tmp, dir_fd=self._pfd)
            except OSError:
                pass
        os.fsync(self._pfd)
        os.close(self._pfd)
        self._done = True
        return checksum

    def abort(self) -> None:
        self._done = True
        try:
            self._f.close()
        except OSError:
            pass
        try:
            os.unlink(self._tmp, dir_fd=self._pfd)
        except OSError:
            pass
        os.close(self._pfd)


# BKP-ENGINE-TYPE: values accepted from a backup's table_meta section.
_RESTORE_ENGINES = frozenset({'row', 'column', 'lsm', 'btree'})
_RESTORE_MODELS = frozenset({'row', 'document', 'kv'})


_PENDING_DROPS_FILE = '.pending_drops.intent'
_DEFAULT_MAX_RESTORE_BYTES = 1 << 30


class BackupRestoreRefused(ValueError):
    """A restore was refused before any write (AUD14-6). Nothing changed.

    Distinct from a post-commit problem: after the commit point a restore
    never raises this; a failed tombstone drop is kept as a durable pending
    intent (``stats()['pending_drops']``, :meth:`BackupManager.complete_pending_drops`).
    """


class PendingDropsError(RuntimeError):
    """``complete_pending_drops`` could not drop every pending table; the
    durable intent is kept for a later retry."""


class BackupManager(IBackupManager):
    """
    Backup management service.

    Handles full and incremental backups, verification, and restore.
    """

    def __init__(
        self,
        data_provider: Callable[[], Dict[str, List[Dict[str, Any]]]],
        data_restorer: Callable[[str, List[Dict[str, Any]]], bool],
        schema_provider: Callable[[], Dict[str, Dict[str, type]]],
        backup_dir: str = './backups',
        txn_scope: Optional[Callable[[List[str]], Any]] = None,
        hmac_key: Optional[bytes] = None,
        key_path: Optional[str] = None,
        allow_legacy_checksum: bool = False,
        max_restore_bytes: Optional[int] = _DEFAULT_MAX_RESTORE_BYTES,
        regenerate_key: bool = False,
        audit_hook: Optional[Callable[[str, Dict[str, Any]], None]] = None,
        max_backup_bytes: Optional[int] = _DEFAULT_MAX_BACKUP_BYTES,
        backup_format: Optional[int] = None,
    ):
        """
        Initialize backup manager.

        Args:
            data_provider: Function that returns all table data
            data_restorer: Function to restore data to a table
            schema_provider: Function that returns table schemas
            backup_dir: Directory to store backups
            txn_scope: ``txn_scope(tables)`` context manager yielding a
                restore handle (see :meth:`set_txn_scope`). None = no
                transaction: rows written by a failed restore stay written.
            hmac_key: AUD14-4 key (>= 16 bytes) for the backup HMAC. None =
                load/create ``key_path``.
            key_path: key file, must be outside ``backup_dir``. Default:
                ``<parent of backup_dir>/.<backup_dir name>.backup_hmac.key``
                (``<data_dir>/._backups.backup_hmac.key`` for the engine's
                default ``<data_dir>/_backups``). Created 0600 atomically.
                Losing it makes existing backups unverifiable.
            allow_legacy_checksum: accept pre-AUD14-4 backups whose checksum
                is a bare unkeyed sha256. Default False: they are refused
                (fail closed) by verify/restore/export/import.
            max_restore_bytes: cap on the total bytes of every backup file
                read to build one restore / incremental base (the folded
                chain). Exceeding it raises :class:`BackupRestoreRefused`
                before any write. None = no cap.
            regenerate_key: BKP2-3. When the key file is missing but
                HMAC-signed backups exist, the default is NOT to create a
                key: backup operations that need it raise
                :class:`BackupKeyMissingError` (construction still
                succeeds). True restores the old behaviour: a new key is
                created, a warning logged, ``key_regenerated`` set and
                ``audit_hook('backup_key_regenerated', {...})`` called.
            audit_hook: optional ``hook(event, details)``; details never
                hold key bytes or paths.
            max_backup_bytes: BKP2-4 cap (default 1 GiB) on the estimated
                compact-JSON encoded size of the table data in one backup,
                checked table by table before the encoded copies are built,
                and on the size of any single backup file read (restore,
                verify, import, export). Exceeding it raises
                :class:`BackupTooLargeError`; nothing is written. None = no cap.
                Format-3 writes check the actual bytes written instead (the
                temp file is removed when the cap is crossed).
            backup_format: BKP2-4b. 3 writes the streamed JSON Lines format;
                2 restores the old single-document writer. None = the module
                default ``DEFAULT_BACKUP_FORMAT`` (3). Both formats (and v1)
                are always readable.
        """
        if backup_format is None:
            backup_format = DEFAULT_BACKUP_FORMAT
        if backup_format not in (2, 3) or isinstance(backup_format, bool):
            raise ValueError("backup_format must be 2 or 3")
        self._backup_format = backup_format
        self._row_source: Optional[Any] = None
        if max_backup_bytes is not None and (
                isinstance(max_backup_bytes, bool)
                or not isinstance(max_backup_bytes, int) or max_backup_bytes <= 0):
            raise ValueError("max_backup_bytes must be a positive int or None")
        self._max_backup_bytes = max_backup_bytes
        if max_restore_bytes is not None and (
                not isinstance(max_restore_bytes, int) or max_restore_bytes <= 0):
            raise ValueError("max_restore_bytes must be a positive int or None")
        self._max_restore_bytes = max_restore_bytes
        # AUD14-6 round 2: serialises restores (to_drop computed under it).
        self._restore_lock = threading.RLock()
        self._txn_outcome_resolver: Optional[Callable[[Any], str]] = None
        self._last_restore: Optional[Dict[str, Any]] = None
        self._data_provider = data_provider
        self._data_restorer = data_restorer
        self._schema_provider = schema_provider
        backup_dir = os.path.abspath(backup_dir)
        self._backup_dir = backup_dir
        self._backups: Dict[str, BackupInfo] = {}
        # AUD14-5-F1: backup_id -> every file path claiming it on reload.
        self._duplicates: Dict[str, List[str]] = {}
        self._lock = threading.RLock()
        # name -> {'provider', 'validator', 'applier', 'scope'}
        self._extras: Dict[str, Dict[str, Any]] = {}
        self._txn_scope = txn_scope
        # Serialises extras snapshot/apply/commit/persist across restores.
        self._extras_lock = threading.RLock()

        # Ensure backup directory exists
        os.makedirs(backup_dir, mode=0o700, exist_ok=True)
        # AUD14-5-F2: pin backup_dir once. Every confined walk starts from
        # this fd, so swapping backup_dir for a symlink later has no effect.
        self._backup_dir_abs = backup_dir
        self._backup_dir = os.path.realpath(backup_dir)
        self._root_fd: Optional[int] = os.open(
            self._backup_dir, os.O_RDONLY | _O_DIRECTORY | _O_NOFOLLOW)
        try:
            # AUD14-4: backup dir is private (0700).
            os.fchmod(self._root_fd, 0o700)
            self._allow_legacy = bool(allow_legacy_checksum)
            self._key_path: Optional[str] = None
            # BKP2-3: older key still accepted by _check during a rotation
            # (the current key file while .next takes over); None key = missing (lazy raise).
            self._old_keys: List[bytes] = []
            self._hmac_key: Optional[bytes] = None
            self._key_regenerated = False
            self._audit_hook = audit_hook
            self._unverifiable: List[str] = []
            self._untrusted: List[str] = []
            if hmac_key is not None:
                if not isinstance(hmac_key, (bytes, bytearray)) or len(hmac_key) < 16:
                    raise ValueError("hmac_key must be at least 16 bytes")
                self._hmac_key = bytes(hmac_key)
            else:
                if key_path is None:
                    key_path = os.path.join(
                        os.path.dirname(self._backup_dir),
                        f".{os.path.basename(self._backup_dir)}.{_KEY_FILE_NAME}")
                self._key_path = os.path.abspath(key_path)
                self._hmac_key, _ = _load_or_create_key(
                    key_path, self._backup_dir, create=False)
        except BaseException:
            self.close()
            raise
        self._load_existing()
        if self._key_path is not None:
            try:
                self._init_key(bool(regenerate_key))
            except Exception as exc:  # noqa: BLE001 - BKP2-3: never block startup
                logging.getLogger(__name__).warning(
                    "backup key startup check failed: %s", type(exc).__name__)

    def _key_names(self) -> Any:
        """``(dfd, name, prev_name, next_name)`` of the key files (caller closes dfd)."""
        dfd, name = _open_key_dir(self._key_path, self._backup_dir)
        return dfd, name, name + _KEY_PREV_SUFFIX, name + _KEY_NEXT_SUFFIX

    def _signed_count(self) -> int:
        return sum(1 for b in self._backups.values()
                   if isinstance(b.checksum, str)
                   and b.checksum.startswith((_HMAC_PREFIX, _V3_PREFIX)))

    def _init_key(self, regenerate: bool) -> None:
        """BKP2-3 startup: drop stray re-sign temps, finish a rotation only
        when a journal MAC-bound to a held key proves it (planted
        ``.next``/``.prev`` files are ignored and reported), else handle a
        missing key (create when no signed backup exists or ``regenerate``;
        otherwise leave it missing so key-needing operations raise)."""
        self._clean_rot_temps()
        res = self._resolve_rotation()
        if res['phase'] is not None:
            self._finish_rotation(False, res)
            return
        if self._hmac_key is not None:
            return
        signed = self._signed_count()
        if signed and not regenerate:
            logging.getLogger(__name__).warning(
                "backup HMAC key file is missing but %d signed backup(s) exist; "
                "backup operations needing the key will fail until it is "
                "restored (or the manager is built with regenerate_key=True)",
                signed)
            return
        self._hmac_key, created = _load_or_create_key(
            self._key_path, self._backup_dir)
        # AUD14-4-F1: a fresh key next to existing signed backups means the
        # old key file was lost; those backups can no longer be verified.
        self._key_regenerated = bool(created) and signed > 0
        if self._key_regenerated:
            logging.getLogger(__name__).warning(
                "backup HMAC key file was missing and a new key was created, "
                "but %d signed backup(s) already exist; they will fail "
                "verification with the new key", signed)
            if self._audit_hook is not None:
                try:
                    self._audit_hook('backup_key_regenerated',
                                     {'signed_backups': signed})
                except Exception as exc:  # noqa: BLE001 - audit must not block
                    logging.getLogger(__name__).warning(
                        "backup key audit failed: %s", type(exc).__name__)

    def _clean_rot_temps(self) -> None:
        """Remove ``.<name>.<hex>.rot`` re-sign temps left by a crash."""
        try:
            names = os.listdir(self._root[1])
        except OSError:
            return
        for nm in names:
            if nm.startswith('.') and nm.endswith('.rot'):
                try:
                    os.unlink(nm, dir_fd=self._root[1])
                except OSError:
                    pass

    def _resolve_rotation(self) -> Dict[str, Any]:
        """Decide from the key files which rotation (if any) is proven.

        Returns ``{'phase', 'target', 'old', 'untrusted'}``. ``phase`` is
        'resign' (key + ``.next`` + a journal MAC'd under the current key
        binding ``.next``) or None. ``.prev`` is always untrusted.
        """
        dfd, name, prev_name, next_name = self._key_names()
        try:
            cur = _read_key_at(dfd, name)
            try:
                os.stat(prev_name, dir_fd=dfd, follow_symlinks=False)
                prev = b'present'  # never read or used (always untrusted)
            except FileNotFoundError:
                prev = None
            nxt = _read_key_at(dfd, next_name)
            jraw = _read_private_at(dfd, name + _KEY_JOURNAL_SUFFIX, 4096)
        finally:
            os.close(dfd)
        j = _parse_journal(jraw)
        out: Dict[str, Any] = {'phase': None, 'target': cur, 'old': [],
                               'untrusted': []}
        # BKP2-3 round 4: the only recoverable state is key + .next + a
        # journal MAC'd under the CURRENT key binding .next. A retired key
        # (.prev) is never relied on, and .next is never adopted without the
        # current key: a missing key stays missing (BackupKeyMissingError).
        if cur is not None and nxt is not None and j is not None \
                and _journal_ok(j, cur, nxt):
            out.update(phase='resign', target=nxt, old=[cur])
            if prev is not None:
                out['untrusted'] = ['prev']
        else:
            if cur is not None and nxt is None and jraw is not None:
                # Spent journal (crash after the replace) or one written
                # just before .next: delete it.
                dfd, name, _p, _n = self._key_names()
                try:
                    try:
                        os.unlink(name + _KEY_JOURNAL_SUFFIX, dir_fd=dfd)
                        os.fsync(dfd)
                    except FileNotFoundError:
                        pass
                finally:
                    os.close(dfd)
                jraw = None
            out['untrusted'] = [lbl for lbl, v in (('next', nxt), ('prev', prev),
                                                   ('journal', jraw)) if v is not None]
        if out['untrusted']:
            logging.getLogger(__name__).warning(
                "ignoring untrusted backup key file(s): %s (no valid "
                "rotation journal binds them to the current key)",
                ', '.join(out['untrusted']))
        self._untrusted = list(out['untrusted'])
        return out

    def _require_key(self) -> bytes:
        if self._hmac_key is None:
            raise BackupKeyMissingError(
                "Backup HMAC key file is missing while signed backups exist; "
                "restore the key file or rebuild with regenerate_key=True")
        return self._hmac_key

    def _classify(self, bid: str, info: BackupInfo, target: bytes,
                  keys: List[bytes], include_legacy: bool) -> Any:
        """``('ok'|'resign'|'bad', content)`` for one backup under ``target``."""
        if bid in self._duplicates or info.status != BackupStatus.COMPLETED:
            return 'bad', None
        try:
            hdr = self._sniff_v3(info.path)
        except Exception:  # noqa: BLE001 - unreadable = unverifiable
            return 'bad', None
        if hdr is not None:
            # BKP2-4b: stream it; target first, then the journal-bound old keys.
            order = [target] + [k for k in keys if k != target]
            try:
                with _StreamReader(self._root, self._confine(info.path), order,
                                   self._max_backup_bytes, expect_id=bid,
                                   decode_rows=False) as r:
                    for _rec in r.records():
                        pass
                    matched = r.matched
            except Exception:  # noqa: BLE001
                return 'bad', None
            return ('ok' if matched == 0 else 'resign'), {'__v3__': True}
        try:
            content = json.loads(self._read_backup_file(info.path))
        except Exception:  # noqa: BLE001 - unreadable = unverifiable
            return 'bad', None
        if not isinstance(content, dict) or content.get('backup_id') != bid:
            return 'bad', None
        body = dict(content)
        stored = body.pop('checksum', None)
        if not isinstance(stored, str):
            return 'bad', None
        if hmac.compare_digest(stored, _hmac_checksum(target, body)):
            return 'ok', content
        if stored.startswith(_HMAC_PREFIX):
            if any(hmac.compare_digest(stored, _hmac_checksum(k, body)) for k in keys):
                return 'resign', content
            return 'bad', None
        legacy_ok = hmac.compare_digest(stored, hashlib.sha256(_canonical(body)).hexdigest())
        if legacy_ok and include_legacy:
            return 'resign', content
        return ('legacy' if legacy_ok else 'bad'), None

    def _resign(self, info: BackupInfo, content: Dict[str, Any], target: bytes) -> None:
        """Rewrite one backup signed with ``target``: tmp via _write_excl,
        rename over the original, dir fsync. A crash leaves the old or the
        new complete file (plus at worst a stray non-.json temp).

        BKP2-4b: a v3 file is copied line by line to the ``.rot`` temp under
        ``target``; the old MAC (under ``target`` or the journal-bound old
        keys, never a retired key) is checked before the rename."""
        if content.get('__v3__'):
            path = self._confine(info.path)
            tmp = os.path.join(os.path.dirname(path),
                               f".{os.path.basename(path)}.{uuid.uuid4().hex}.rot")
            with _StreamReader(self._root, path, [target] + self._old_keys,
                               self._max_backup_bytes, expect_id=info.backup_id,
                               decode_rows=False) as r, \
                    _StreamWriter(self._root, tmp, target, None) as w:
                w.write_raw(r.header_raw)
                for _k, _rec, raw in r.records():
                    w.write_raw(raw)
                checksum = w.finish()
            self._rename_rot(tmp, path)
            info.checksum = checksum
            info.size_bytes = getattr(self._stat_confined(path), 'st_size', 0)
            return
        body = dict(content)
        body.pop('checksum', None)
        checksum = _hmac_checksum(target, body)
        body['checksum'] = checksum
        text = json.dumps(body, indent=2, default=_json_default)
        path = self._confine(info.path)
        tmp = os.path.join(os.path.dirname(path),
                           f".{os.path.basename(path)}.{uuid.uuid4().hex}.rot")
        _write_excl(tmp, text, self._root)
        self._rename_rot(tmp, path)
        info.checksum = checksum
        info.size_bytes = getattr(self._stat_confined(path), 'st_size', 0)

    def _rename_rot(self, tmp: str, path: str) -> None:
        """Rename the re-sign temp ``tmp`` over ``path`` (dir fsync)."""
        pfd, tname = _open_parent(self._root, tmp)
        try:
            try:
                os.rename(tname, os.path.basename(path), src_dir_fd=pfd, dst_dir_fd=pfd)
            except BaseException:
                try:
                    os.unlink(tname, dir_fd=pfd)
                except OSError:
                    pass
                raise
            os.fsync(pfd)
        finally:
            os.close(pfd)

    def _finish_rotation(self, include_legacy: bool,
                         res: Dict[str, Any]) -> Dict[str, Any]:
        """BKP2-3: given a journal-proven rotation ``res``, re-sign every
        verifiable backup with the target key, then atomically replace the
        key with ``.next`` (dir fsync) and remove the journal.
        Idempotent: startup calls it to finish an interrupted rotation."""
        with self._lock:
            target, old, phase = res['target'], list(res['old']), res['phase']
            # Readers accept target and the journal-bound old key throughout.
            self._hmac_key, self._old_keys = target, old
            keys = [target] + old
            resigned, unverifiable = [], []
            for bid in sorted(self._backups):
                info = self._backups[bid]
                verdict, content = self._classify(bid, info, target, keys,
                                                  include_legacy)
                if verdict == 'resign':
                    self._resign(info, content, target)
                    resigned.append(bid)
                elif verdict == 'bad':
                    unverifiable.append(bid)
            dfd, name, prev_name, next_name = self._key_names()
            try:
                if phase == 'resign':
                    # One atomic switch; no .prev is ever created.
                    os.replace(next_name, name, src_dir_fd=dfd, dst_dir_fd=dfd)
                    os.fsync(dfd)
                try:
                    os.unlink(name + _KEY_JOURNAL_SUFFIX, dir_fd=dfd)
                    os.fsync(dfd)
                except FileNotFoundError:
                    pass
            finally:
                os.close(dfd)
            self._old_keys = []
            self._untrusted = []
            self._key_regenerated = False
            self._unverifiable = unverifiable
            return {'rotated': phase == 'resign', 'resigned': resigned,
                    'unverifiable': unverifiable}

    def rotate_key(self, include_legacy: bool = False,
                   confirm: bool = False) -> Dict[str, Any]:
        """BKP2-3: rotate the backup HMAC key and re-sign every backup that
        verifies under the current key.

        Steps: write the rotation journal (0600, O_EXCL, fsynced; MAC under
        the current key binding sha256 of the new key); write
        ``<key>.next``; re-sign each verifiable backup (tmp + rename + dir
        fsync); one atomic ``os.replace(.next, key)`` + dir fsync; remove
        the journal. No ``.prev`` is created. A crash at any point leaves every backup
        verifiable and the next start finishes the rotation, but only when
        the journal proves it (stray key files are never adopted).

        Args:
            include_legacy: also re-sign legacy (bare sha256) backups whose
                checksum checks out. Needs ``confirm=True``.
            confirm: required with ``include_legacy``.

        Returns:
            ``{'rotated', 'resigned': [ids], 'unverifiable': [ids]}``;
            unverifiable backups are reported, not re-signed.

        Raises:
            ValueError: include_legacy without confirm, or the manager was
                built with an explicit ``hmac_key`` (no key file).
            BackupKeyMissingError: the current key is missing.
        """
        if include_legacy and not confirm:
            raise ValueError("include_legacy=True needs confirm=True")
        if self._key_path is None:
            raise ValueError("Key rotation needs a key file (manager built with hmac_key)")
        self._ensure_open()
        # Lock order (everywhere): _restore_lock -> _lock -> _extras_lock.
        # A rotation waits for a running restore (whose pass 2 re-MACs
        # under the key list) and blocks new ones until it finishes.
        with self._restore_lock:
            with self._lock:
                cur = self._require_key()
                new = secrets.token_bytes(_KEY_BYTES)
                dfd, name, prev_name, next_name = self._key_names()
                jname = name + _KEY_JOURNAL_SUFFIX
                try:
                    # Untrusted leftovers (never adopted) are cleared first.
                    for nm in (next_name, prev_name, jname):
                        try:
                            os.unlink(nm, dir_fd=dfd)
                        except FileNotFoundError:
                            pass
                    os.fsync(dfd)
                    if not _create_private_at(dfd, jname, _make_journal(cur, new)):
                        raise ValueError("A key rotation is already in progress")
                    if not _create_key_at(dfd, next_name, new):
                        raise ValueError("A key rotation is already in progress")
                finally:
                    os.close(dfd)
                res = self._resolve_rotation()
                if res['phase'] != 'resign':
                    raise ValueError("Key rotation journal could not be verified")
                return self._finish_rotation(bool(include_legacy), res)

    def key_status(self) -> Dict[str, Any]:
        """BKP2-3 key state without key bytes or paths: ``key_present``,
        ``key_regenerated``, ``prev_exists``, ``next_exists``,
        ``untrusted_key_files`` (labels of ignored stray files) and the ids
        of backups that verify under no trusted key (legacy excluded)."""
        self._ensure_open()
        with self._lock:
            prev_exists = next_exists = False
            if self._key_path is not None:
                dfd, _n, prev_name, next_name = self._key_names()
                try:
                    for nm in (prev_name, next_name):
                        try:
                            os.stat(nm, dir_fd=dfd, follow_symlinks=False)
                            if nm == prev_name:
                                prev_exists = True
                            else:
                                next_exists = True
                        except FileNotFoundError:
                            pass
                finally:
                    os.close(dfd)
            unverifiable: List[str] = []
            if self._hmac_key is not None:
                keys = [self._hmac_key] + self._old_keys
                for bid in sorted(self._backups):
                    verdict, _c = self._classify(bid, self._backups[bid],
                                                 self._hmac_key, keys, False)
                    if verdict == 'bad':
                        unverifiable.append(bid)
            else:
                unverifiable = sorted(
                    bid for bid, b in self._backups.items()
                    if isinstance(b.checksum, str)
                    and b.checksum.startswith((_HMAC_PREFIX, _V3_PREFIX)))
            return {'key_present': self._hmac_key is not None,
                    'key_regenerated': self._key_regenerated,
                    'prev_exists': prev_exists, 'next_exists': next_exists,
                    'untrusted_key_files': list(self._untrusted),
                    'unverifiable': unverifiable}

    def stats(self) -> Dict[str, Any]:
        """Manager status: backup counts, duplicates and key state.

        ``key_regenerated`` is True when this manager created a new HMAC key
        file although signed backups already existed (AUD14-4-F1).
        """
        self._ensure_open()
        with self._lock:
            return {
                'backup_dir': self._backup_dir,
                'backup_count': len(self._backups),
                'duplicate_ids': sorted(self._duplicates),
                'key_path': self._key_path,
                'key_regenerated': self._key_regenerated,
                # AUD14-6: tombstone drops committed but not yet applied.
                'pending_drops': self.pending_drops(),
                # AUD14-6 round 3: prepared intents whose txn outcome is unknown.
                'unresolved_drops': self.unresolved_drops(),
                'last_restore': dict(self._last_restore) if self._last_restore else None,
                'max_restore_bytes': self._max_restore_bytes,
            }

    def _sign(self, body: Dict[str, Any]) -> str:
        """HMAC checksum for ``body`` (its 'checksum' field is ignored)."""
        body = dict(body)
        body.pop('checksum', None)
        return _hmac_checksum(self._require_key(), body)

    def _check(self, content: Any) -> None:
        """Raise ValueError unless ``content`` is authenticated (AUD14-4)."""
        _check_checksum(content, [self._require_key()] + self._old_keys,
                        self._allow_legacy)

    @property
    def _root(self) -> Any:
        """``(backup_dir, pinned_fd)`` for the confined helpers."""
        if self._root_fd is None:
            raise ValueError("BackupManager is closed")
        return (self._backup_dir, self._root_fd)

    def close(self) -> None:
        """Release the pinned ``backup_dir`` fd (idempotent)."""
        fd, self._root_fd = getattr(self, '_root_fd', None), None
        if fd is not None:
            try:
                os.close(fd)
            except OSError:
                pass

    def __del__(self) -> None:
        self.close()

    def _ensure_open(self) -> None:
        """Raise ValueError after :meth:`close` (read paths too; AUD14-5-F2-F1)."""
        if getattr(self, '_root_fd', None) is None:
            raise ValueError("BackupManager is closed")

    def _stat_confined(self, path: str) -> Optional[os.stat_result]:
        """lstat ``path`` through the pinned fd; None if missing/unsafe."""
        try:
            pfd, name = _open_parent(self._root, path)
        except (ValueError, OSError):
            return None
        try:
            return os.stat(name, dir_fd=pfd, follow_symlinks=False)
        except OSError:
            return None
        finally:
            os.close(pfd)

    def _load_existing(self) -> None:
        """Register backups written by earlier sessions (``backup_dir/*.json``).

        ``path`` is always the file actually scanned, never a manifest field,
        so delete_backup's confinement holds. Unreadable or non-backup JSON is
        skipped. Two files claiming one id are recorded in ``duplicates()``
        (AUD14-5-F1) and that id fails closed in verify/restore/export/delete
        until the operator removes one file and calls :meth:`reload_backups`.
        """
        with self._lock:
            try:
                names = sorted(os.listdir(self._root[1]))
            except OSError:
                return
            for name in names:
                if not name.endswith('.json') or os.sep in name:
                    continue
                path = os.path.join(self._backup_dir, name)
                try:
                    # AUD14-5-F2: pinned-fd walk, final file O_NOFOLLOW
                    # (symlinked manifests are refused, never followed).
                    hdr = self._sniff_v3(path)
                    if hdr is not None:
                        # BKP2-4b: header (plus the trailer's checksum) only.
                        _check_v3_header(hdr, None)
                        meta = {'backup_id': hdr['backup_id'],
                                'backup_type': hdr['backup_type'],
                                'created_at': hdr['created_at'],
                                'tables': hdr.get('tables'),
                                'base_backup_id': hdr.get('base_backup_id'),
                                'checksum': self._tail_checksum(path)}
                    else:
                        meta = json.loads(_read_confined(self._root, path))
                    bid = meta['backup_id']
                    btype = BackupType[meta['backup_type']]
                    started = datetime.fromisoformat(meta['created_at'])
                except Exception:  # noqa: BLE001 - not a backup manifest
                    continue
                if not _valid_backup_id(bid):
                    continue  # AUD14-3: unsafe id never registered
                prev = self._backups.get(bid)
                if prev is not None:
                    if os.path.abspath(prev.path) == path:
                        continue  # already registered (reload_backups)
                    # Duplicate id: report it, never silently pick a file.
                    paths = self._duplicates.setdefault(bid, [prev.path])
                    if path not in paths:
                        paths.append(path)
                    # The listed entry keeps pointing at the file named after
                    # the id (as create_backup names it); the id still fails
                    # closed until the duplicate is resolved.
                    if bid in os.path.basename(prev.path) or bid not in name:
                        continue
                self._backups[bid] = BackupInfo(
                    backup_id=bid, backup_type=btype,
                    status=BackupStatus.COMPLETED, started_at=started,
                    completed_at=started,
                    size_bytes=getattr(self._stat_confined(path), 'st_size', 0),
                    path=path, tables=list(meta.get('tables') or []),
                    checksum=meta.get('checksum'),
                    base_backup_id=meta.get('base_backup_id'))

    def duplicates(self) -> Dict[str, List[str]]:
        """Backup ids claimed by more than one file on reload (AUD14-5-F1).

        Returns:
            ``{backup_id: [path, ...]}`` (copies). Verify, restore, export and
            delete of these ids fail closed until resolved.
        """
        self._ensure_open()
        with self._lock:
            return {k: list(v) for k, v in self._duplicates.items()}

    def reload_backups(self) -> Dict[str, List[str]]:
        """Rescan ``backup_dir`` (e.g. after the operator removed a duplicate
        file). Backups registered in this session but whose file is gone are
        dropped.

        Returns:
            The new :meth:`duplicates` listing.
        """
        self._ensure_open()
        with self._lock:
            self._backups = {k: v for k, v in self._backups.items()
                             if self._stat_confined(v.path) is not None}
            self._duplicates = {}
            self._load_existing()
            return self.duplicates()

    def _refuse_duplicate(self, backup_id: str) -> None:
        """Raise if ``backup_id`` is ambiguous (AUD14-5-F1)."""
        with self._lock:
            if backup_id in self._duplicates:
                raise ValueError(
                    f"Backup id '{backup_id}' is claimed by "
                    f"{len(self._duplicates[backup_id])} files; resolve the "
                    "duplicate and call reload_backups()")

    def _check_backup_size(self, all_data: Dict[str, Any]) -> None:
        """Raise BackupTooLargeError once the summed per-table estimate
        exceeds ``max_backup_bytes`` (stops at the first table over)."""
        cap = self._max_backup_bytes
        if cap is None:
            return
        total = 0
        for rows in all_data.values():
            if isinstance(rows, list):
                # Per row, so one huge table also stops early.
                for row in rows:
                    total += encoded_size(row) + 1
                    if total > cap:
                        raise BackupTooLargeError(total, cap)
            else:
                total += encoded_size(rows)
                if total > cap:
                    raise BackupTooLargeError(total, cap)

    def _keys(self) -> List[bytes]:
        """Keys a backup may verify under: current, then rotation-old."""
        return [self._require_key()] + self._old_keys

    def _sniff_v3(self, path: str) -> Optional[Dict[str, Any]]:
        """BKP2-4b dispatch: the v3 header if the file's first line (read
        with a 64 KiB limit) is one, else None (v1/v2 path)."""
        with _open_confined_bin(self._root, self._confine(path)) as f:
            line = f.readline(_V3_HEAD_LIMIT + 1)
        if len(line) > _V3_HEAD_LIMIT or not line.endswith(b'\n'):
            return None
        return _parse_v3_header(line)

    def _tail_checksum(self, path: str) -> Optional[str]:
        """Checksum string of a v3 trailer, read from the last 64 KiB only."""
        try:
            with _open_confined_bin(self._root, self._confine(path)) as f:
                size = os.fstat(f.fileno()).st_size
                f.seek(max(0, size - _V3_HEAD_LIMIT))
                tail = f.read(_V3_HEAD_LIMIT)
            rec = json.loads(tail.rstrip(b'\n').rsplit(b'\n', 1)[-1])
        except Exception:  # noqa: BLE001 - unparsable trailer: unknown
            return None
        cs = rec.get('checksum') if isinstance(rec, dict) else None
        return cs if isinstance(cs, str) and cs.startswith(_V3_PREFIX) else None

    def set_row_source(self, list_fn: Optional[Callable[[], List[str]]],
                       iter_fn: Optional[Callable[[str], Any]] = None) -> None:
        """BKP2-4b: install a per-table row source used by create and
        incremental backups instead of the whole-database ``data_provider``.

        ``list_fn()`` returns the table names; ``iter_fn(table)`` returns an
        iterable of that table's row dicts (may be a generator; it can be
        called more than once per backup). ``None`` uninstalls it.
        """
        if list_fn is None:
            self._row_source = None
            return
        if not callable(list_fn) or not callable(iter_fn):
            raise ValueError("set_row_source needs callable list_fn and iter_fn")
        self._row_source = (list_fn, iter_fn)

    def _source(self, tables: Optional[List[str]]) -> Any:
        """``(names, fetch, all_data)`` for a backup; ``all_data`` is the
        legacy provider's dict (None with a row source)."""
        src = getattr(self, '_row_source', None)
        if src is not None:
            names = list(src[0]())
            fetch = src[1]
            all_data = None
        else:
            all_data = self._data_provider()
            if tables:
                all_data = {t: d for t, d in all_data.items() if t in tables}
            names = list(all_data)
            fetch = all_data.__getitem__
        if tables:
            names = [t for t in names if t in tables]
        return names, fetch, all_data

    def _read_backup_file(self, path: str) -> str:
        """Confine ``path`` and read it through a directory-fd walk."""
        return _read_confined(self._root, self._confine(path),
                              getattr(self, '_max_backup_bytes', None))

    def _confine(self, path: str) -> str:
        """Resolve ``path`` and require it to stay inside ``backup_dir``.

        Relative paths are taken relative to ``backup_dir``. ``..`` segments
        and symlinks are resolved first, so neither can escape.

        Raises:
            ValueError: if the resolved path is outside ``backup_dir``.
        """
        # AUD14-5-F2: lexical against the pinned root (never re-resolved, so
        # a swapped backup_dir is not followed); the fd walk then refuses
        # any symlinked component with O_NOFOLLOW.
        root = self._backup_dir
        resolved = os.path.normpath(os.path.join(root, os.fspath(path)))
        alias = self._backup_dir_abs
        if alias != root and os.path.commonpath([alias, resolved]) == alias:
            resolved = os.path.join(root, os.path.relpath(resolved, alias))
        if os.path.commonpath([root, resolved]) != root or resolved == root:
            raise ValueError(f"Backup path '{path}' escapes backup_dir '{root}'")
        return resolved

    def _refuse_link(self, path: str) -> None:
        """Refuse a destination that is a symlink (AUD14-5): O_EXCL must apply
        to the named file, not to whatever a link resolves to."""
        cand = path if os.path.isabs(path) else os.path.join(self._backup_dir, path)
        if os.path.islink(cand):
            raise ValueError(f"Backup path '{path}' is a symlink")

    def register_extra(
        self,
        name: str,
        provider: Callable[..., Any],
        validator: Callable[..., Any],
        applier: Callable[..., None],
        scope: str = 'table',
        version: int = 1,
        persister: Optional[Callable[..., None]] = None
    ) -> None:
        """Register a named sidecar ("extra") carried inside backups.

        Args:
            name: Unique extra name (e.g. 'row_ttl', 'acl').
            provider: ``provider(tables, ctx) -> JSON-able`` called on create;
                ``tables`` is the backup's table filter (None = all).
            validator: ``validator(payload, tables, full, ctx) -> prepared``;
                must have no side effects and raise ValueError on bad input.
            applier: ``applier(prepared, ctx) -> None`` called after the
                table rows are restored.
            scope: 'table' (filtered by target tables) or 'global' (only
                created/applied on a full backup/restore).
            persister: optional ``persister(prepared, ctx) -> None`` that
                writes the extra's sidecar file; called only AFTER the
                restore transaction committed (and again on reopen recovery
                from the restore-intent file), so it must be idempotent.
            version: payload format version written by create as
                ``{'v': version, 'data': payload}``. Restore refuses a payload
                whose version is newer than this; a payload without ``v``
                (older backups) is v1. The version is passed to the validator
                as ``ctx['extra_version']``.

        Contract (restore atomicity): the validator does ALL checking and any
        merging with current state (e.g. hwm = max(existing, backup)) and
        returns a fully prepared, JSON-encodable value; the applier only
        assigns that value IN MEMORY (no file I/O; that is the persister's
        job) and must not raise on prepared input. Re-applying a prepared
        value must be idempotent. Restore is all-or-nothing: table rows are
        written inside one engine transaction (``txn_scope``); if an applier
        raises anyway, every extra that already ran is reverted in memory by
        applying ``validator(provider snapshot)`` taken under the extras lock
        before any apply, and the transaction rolls back the rows.

        Raises:
            ValueError: invalid name/scope/version or callables.
        """
        if not isinstance(name, str) or not _EXTRA_NAME_RE.fullmatch(name):
            raise ValueError(
                f"extra name {name!r} must match ^[a-z][a-z0-9_]{{0,63}}$")
        if isinstance(version, bool) or not isinstance(version, int) or version < 1:
            raise ValueError("extra version must be an int >= 1")
        if scope not in ('table', 'global'):
            raise ValueError("scope must be 'table' or 'global'")
        for fn in (provider, validator, applier):
            if not callable(fn):
                raise ValueError("provider, validator and applier must be callable")
        with self._lock:
            self._extras[name] = {
                'provider': provider, 'validator': validator,
                'applier': applier, 'scope': scope, 'version': version,
                'persister': persister,
            }

    def set_table_meta_provider(
            self, provider: Optional[Callable[[List[str]], Dict[str, Dict[str, str]]]]) -> None:
        """Install ``provider(tables) -> {table: {'engine': str, 'model_type': str}}``
        (BKP-ENGINE-TYPE). Recorded per table in the checksummed ``table_meta``
        manifest section and used when a restore re-creates a missing table."""
        self._table_meta_provider = provider

    def set_txn_scope(self, txn_scope: Optional[Callable[[List[str]], Any]]) -> None:
        """Install the restore transaction scope.

        ``txn_scope(tables)`` is a context manager that begins one transaction
        holding exclusive locks on every table in ``tables`` (taken in sorted
        order before anything is read) and yields a handle with:
        ``txn_id``; ``write_intent(payload)`` (durably record the prepared
        extras); ``commit()`` (the durable commit point); ``clear_intent()``.
        Leaving the block with an exception before ``commit()`` clears the
        intent and rolls the transaction back.
        """
        self._txn_scope = txn_scope

    def replay_restore_intent(self, payload: Dict[str, Any]) -> List[str]:
        """Re-apply (in memory, then persist) the prepared extras of a
        committed restore whose sidecar write a crash cut off.

        Returns:
            Names of extras in ``payload`` that are not registered (not applied).
        """
        prepared = _decode_data(payload.get('extras') or {})
        ctx = dict(payload.get('ctx') or {})
        with self._lock:
            registered = dict(self._extras)
        missing = sorted(n for n in prepared if n not in registered)
        with self._extras_lock:
            for name in sorted(prepared, key=_extra_order_key):
                spec = registered.get(name)
                if spec is None:
                    continue
                spec['applier'](prepared[name], ctx)
                if spec.get('persister') is not None:
                    spec['persister'](prepared[name], ctx)
        return missing

    def _collect_extras(self, tables: Optional[List[str]],
                        ctx: Dict[str, Any]) -> Dict[str, Any]:
        """Call every registered provider; global extras only when unfiltered."""
        with self._lock:
            extras = dict(self._extras)
        out: Dict[str, Any] = {}
        for name in sorted(extras):
            spec = extras[name]
            if spec['scope'] == 'global' and tables:
                continue
            out[name] = {'v': spec['version'],
                         'data': spec['provider'](list(tables) if tables else None, ctx)}
        return out

    def create_backup(
        self,
        backup_type: BackupType = BackupType.FULL,
        tables: Optional[List[str]] = None,
        path: Optional[str] = None,
        include_credentials: bool = False
    ) -> BackupInfo:
        """
        Create a database backup.

        Args:
            backup_type: Type of backup (FULL, INCREMENTAL, etc.)
            tables: Specific tables to backup (None = all)
            path: Custom backup path
            include_credentials: passed to extra providers in ``ctx``

        Returns:
            BackupInfo with backup details
        """
        backup_id = str(uuid.uuid4())[:8]
        timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')

        if path is None:
            path = os.path.join(
                self._backup_dir,
                f"backup_{backup_type.name.lower()}_{timestamp}_{backup_id}.json"
            )
        self._refuse_link(path)
        path = self._confine(path)
        if os.path.lexists(path):
            # AUD14-5: never overwrite another backup (or any file).
            raise ValueError(f"Backup file already exists: {os.path.basename(path)}")

        backup_info = BackupInfo(
            backup_id=backup_id,
            backup_type=backup_type,
            status=BackupStatus.IN_PROGRESS,
            started_at=datetime.now(),
            path=path,
            tables=tables or []
        )

        with self._lock:
            self._backups[backup_id] = backup_info

        try:
            if self._backup_format == 3:
                names, fetch, all_data = self._source(tables)
                if all_data is not None:
                    self._check_backup_size(all_data)  # BKP2-4: fail early
                schemas = self._schema_provider()
                if tables:
                    schemas = {t: s for t, s in schemas.items() if t in tables}
                header = {'bkp': 3, 'backup_id': backup_id,
                          'backup_type': backup_type.name,
                          'created_at': datetime.now().isoformat()}
                checksum = self._write_v3(
                    path, header, names, fetch, schemas,
                    self._collect_extras(
                        tables, {'include_credentials': bool(include_credentials)}))
                with self._lock:
                    backup_info.status = BackupStatus.COMPLETED
                    backup_info.completed_at = datetime.now()
                    backup_info.size_bytes = getattr(self._stat_confined(path),
                                                     "st_size", 0)
                    backup_info.tables = list(names)
                    backup_info.checksum = checksum
                return backup_info
            # Get data to backup (format 2)
            names, fetch, all_data = self._source(tables)
            if all_data is None:
                all_data = {t: [dict(r) for r in fetch(t)] for t in names}
            schemas = self._schema_provider()

            # Filter tables if specified
            if tables:
                all_data = {t: d for t, d in all_data.items() if t in tables}
                schemas = {t: s for t, s in schemas.items() if t in tables}

            # BKP2-4: fail closed before the encoded copies are built.
            self._check_backup_size(all_data)

            # Prepare backup content
            backup_content = {
                'backup_id': backup_id,
                'backup_type': backup_type.name,
                'created_at': datetime.now().isoformat(),
                'tables': list(all_data.keys()),
                'schemas': {
                    t: {k: str(v) for k, v in s.items()}
                    for t, s in schemas.items()
                },
                'format': _BACKUP_FORMAT,
                'data': _encode_data(all_data),
                'extras': self._collect_extras(
                    tables, {'include_credentials': bool(include_credentials)}),
            }
            # BKP-ENGINE-TYPE: engine/model per table, inside the checksummed content.
            meta_fn = getattr(self, '_table_meta_provider', None)
            if meta_fn is not None:
                tmeta = meta_fn(list(schemas))
                backup_content['table_meta'] = {
                    t: {'engine': str(m['engine']), 'model_type': str(m['model_type'])}
                    for t, m in tmeta.items() if t in schemas}

            # Keyed checksum (covers extras: tamper-evident, AUD14-4)
            checksum = self._sign(backup_content)
            backup_content['checksum'] = checksum

            # Write to file
            _write_excl(path, json.dumps(backup_content, indent=2, default=_json_default), self._root)

            # Update backup info
            with self._lock:
                backup_info.status = BackupStatus.COMPLETED
                backup_info.completed_at = datetime.now()
                backup_info.size_bytes = getattr(self._stat_confined(path), "st_size", 0)
                backup_info.tables = list(all_data.keys())
                backup_info.checksum = checksum

        except Exception as e:
            with self._lock:
                backup_info.status = BackupStatus.FAILED
                backup_info.error_message = str(e)
            raise

        return backup_info

    def _write_v3(self, path: str, header: Dict[str, Any], names: List[str],
                  fetch: Callable[[str], Any], schemas: Dict[str, Dict[str, type]],
                  extras: Dict[str, Any]) -> str:
        """BKP2-4b: stream one v3 backup file to ``path``; returns its checksum.

        Rows are pulled table by table from ``fetch(table)`` and written in
        chunks, so memory stays O(one chunk) whatever the backup size.
        """
        key = self._require_key()
        hdr = dict(header, tables=list(names))
        if len(_v3_dumps(hdr)) > _V3_HEAD_LIMIT:
            hdr.pop('tables')  # reload then lists no tables for it
            if len(_v3_dumps(hdr)) > _V3_HEAD_LIMIT:
                raise ValueError("Backup header exceeds 64 KiB")
        with _StreamWriter(self._root, path, key, self._max_backup_bytes) as w:
            w.record(hdr)
            w.record({'k': 'schemas',
                      'v': {t: {k: str(v) for k, v in s.items()}
                            for t, s in schemas.items()}}, meta=True)
            meta_fn = getattr(self, '_table_meta_provider', None)
            if meta_fn is not None:
                tmeta = meta_fn(list(schemas))
                w.record({'k': 'table_meta',
                          'v': {t: {'engine': str(m['engine']),
                                    'model_type': str(m['model_type'])}
                                for t, m in tmeta.items() if t in schemas}}, meta=True)
            for name in sorted(extras):
                w.record({'k': 'extra', 'n': name, 'v': extras[name]['v'],
                          'data': extras[name]['data']}, meta=True)
            for t in names:
                w.record({'k': 'table', 't': t})
                h = hashlib.sha256()
                for line in _v3_row_lines(t, fetch(t)):
                    h.update(line)
                    w.write_raw(line)
                w.record({'k': 'tdigest', 't': t, 'sha256': h.hexdigest()})
            return w.finish()

    def restore_backup(
        self,
        backup_id: str,
        target_tables: Optional[List[str]] = None,
        include_credentials: bool = False,
        force: bool = False
    ) -> bool:
        """
        Restore from a backup.

        BKP2-SCHEMA: a table the restore creates gets the backup's column
        options (``schema`` extra) and, after its rows, the backup's
        constraints (validated; a violation rolls the restore back). An
        existing table keeps its live options and constraints; a restore whose
        backup differs is refused unless ``force=True``. A backup without the
        ``schema`` extra restores as before with a ``schema_missing`` warning.

        Every extra in the backup is validated before any write; an unknown
        extra refuses the restore. Global extras apply only on a full restore.

        Args:
            backup_id: Backup to restore from
            target_tables: Specific tables to restore (None = all)
            include_credentials: passed to extra validators/appliers in ``ctx``
            force: passed as ``ctx['force']`` (accept a schema mismatch on an
                existing table; the live schema is kept)

        Returns:
            True if restore successful
        """
        with self._restore_lock:
            return self._restore_locked(backup_id, target_tables, include_credentials,
                                        force)

    def _restore_locked(self, backup_id: str, target_tables: Optional[List[str]],
                        include_credentials: bool, force: bool = False) -> bool:
        """Body of :meth:`restore_backup`, called under ``_restore_lock``."""
        self._ensure_open()
        self._restore_tls().persist_failed = []
        # AUD14-6 round 2: an earlier committed restore's drops come first,
        # otherwise completing them later could drop tables restored now.
        if self._load_pending_drops():
            try:
                self.complete_pending_drops()  # committed (and resolvable) only
            except Exception as e:  # noqa: BLE001
                raise BackupRestoreRefused(
                    f"pending tombstone drops {self.pending_drops()} could not be "
                    f"completed ({e}); restore refused") from e
        # AUD14-6 round 3: prepared (unresolved) intents never block forever,
        # but a restore that would tombstone or recreate one of their tables
        # is refused (checked below, before any write).
        unresolved = set(self.unresolved_drops())
        # Read every link confined (dir-fd walk, AUD14-5-F1), HMAC-verified
        # (AUD14-4) and id-bound (AUD14-5); incrementals fold their chain.
        # BKP2-4b: pass 1 streams every link (rows are not kept for v3).
        fold = self._fold_chain(backup_id)
        backup_content = fold
        data = [t for t in fold['winner']
                if not target_tables or t in target_tables]

        # Extras: fail closed on unknown names; validate all before any write.
        extras = backup_content.get('extras') or {}
        if not isinstance(extras, dict):
            raise ValueError("Backup 'extras' section is malformed")
        with self._lock:
            registered = dict(self._extras)
        unknown = sorted(n for n in extras if n not in registered)
        if unknown:
            raise ValueError(f"Backup contains unregistered extras: {unknown}")
        full = not target_tables
        ctx = {'include_credentials': bool(include_credentials), 'force': bool(force)}
        if 'schema' in registered and 'schema' not in extras:
            msg = (f"schema_missing: backup {backup_id} has no 'schema' extra; "
                   "re-created tables get bare column types and no constraints")
            warnings.warn(msg, RuntimeWarning, stacklevel=3)
            logging.getLogger(__name__).warning(msg)
        filt = list(target_tables) if target_tables else None
        prepared: Dict[str, Any] = {}
        for name in extras:
            spec = registered[name]
            if spec['scope'] == 'global' and not full:
                continue
            v, payload = _unwrap_extra(name, extras[name], spec['version'])
            vctx = dict(ctx, extra_version=v)
            prepared[name] = spec['validator'](payload, filt, full, vctx)

        # AUD14-6: tombstoned tables that exist now are dropped after commit.
        # Pre-check here (refuse early); recomputed inside the txn (TOCTOU).
        tomb = [t for t in backup_content['dropped']
                if not target_tables or t in target_tables]
        dropper = getattr(self, '_table_dropper', None)

        def _compute_drops() -> List[str]:
            if not tomb:
                return []
            current = set(self._schema_provider())
            out = sorted(t for t in tomb if t in current)
            if out and dropper is None:
                raise BackupRestoreRefused(
                    f"Backup chain drops tables {out} but no table dropper is "
                    "installed (set_table_dropper); restore refused")
            return out

        _compute_drops()
        clash = sorted(unresolved & (set(data) | set(tomb)))
        if clash:
            raise BackupRestoreRefused(
                f"tables {clash} have unresolved tombstone-drop intents (txn outcome "
                "unknown); resolve them (complete_pending_drops with a txn outcome "
                "resolver, or discard_unresolved_drops) before restoring them")

        # Every target table must exist now (DDL inside a txn is refused);
        # columns are checked against the current schema. No writes yet.
        # (A manager without a txn scope keeps the legacy free-form restorer.)
        schemas = self._schema_provider() if self._txn_scope is not None else {
            t: None for t in data}
        missing_tables = sorted(t for t in data if t not in schemas)
        # Missing tables are created from the backup's schemas BEFORE the restore
        # txn (DDL inside a txn is refused); the scope drops them on rollback.
        create: Dict[str, Dict[str, type]] = {}
        create_meta: Dict[str, Dict[str, str]] = {}
        bschemas = backup_content.get('schemas') or {}
        bmeta = backup_content.get('table_meta')  # absent in old backups: row/row
        if bmeta is not None and not isinstance(bmeta, dict):
            raise ValueError("Backup 'table_meta' section is malformed")
        for t in missing_tables:
            sch = bschemas.get(t)
            if not isinstance(sch, dict) or not sch:
                raise ValueError(f"Restore target table '{t}' does not exist and the "
                                 f"backup has no schema for it")
            # BKP2-SCHEMA: full column specs from the validated 'schema' extra.
            sopts = (((prepared.get('schema') or {}).get('tables') or {})
                     .get(t) or {}).get('options') or {}
            create[t] = {c: ({'type': _schema_type(t, c, v), **sopts[c]}
                             if isinstance(sopts.get(c), dict) and sopts[c]
                             else _schema_type(t, c, v))
                         for c, v in sch.items()}
            schemas[t] = create[t]
            m = (bmeta or {}).get(t)
            if m is not None:
                if (not isinstance(m, dict) or m.get('engine') not in _RESTORE_ENGINES
                        or m.get('model_type') not in _RESTORE_MODELS):
                    raise ValueError(f"Backup table_meta of '{t}' is malformed")
                create_meta[t] = {'engine': m['engine'], 'model_type': m['model_type']}
        for table_name in data:
            cols = set(schemas[table_name] or {})
            link = fold['links'][fold['winner'][table_name]]
            if link['fmt'] == 3:
                extra_cols = link['info'][table_name]['cols'] - cols
                if cols and extra_cols:
                    raise ValueError(
                        f"Backup rows of '{table_name}' have unknown columns "
                        f"{sorted(extra_cols)}")
                continue
            rows = link['content']['data'][table_name]
            if not isinstance(rows, list):
                raise ValueError(f"Backup rows of '{table_name}' are malformed")
            for row in rows:
                if not isinstance(row, dict):
                    raise ValueError(f"Backup row of '{table_name}' is malformed")
                extra_cols = set(row) - cols
                if cols and extra_cols:
                    raise ValueError(
                        f"Backup rows of '{table_name}' have unknown columns "
                        f"{sorted(extra_cols)}")

        order = sorted(prepared, key=_extra_order_key)
        scope_fn = self._txn_scope or _no_txn_scope
        if create_meta:
            scope_cm = scope_fn(sorted(data), create, meta=create_meta)
        elif create:
            scope_cm = scope_fn(sorted(data), create)
        else:
            scope_cm = scope_fn(sorted(data))
        to_drop: List[str] = []
        prev_pending = self._load_pending_drops()
        with scope_cm as h:
            to_drop = _compute_drops()  # TOCTOU: under the restore txn/lock
            # BKP2-4b pass 2: re-stream (and re-MAC) v3 rows inside the txn.
            self._restore_rows(fold, data, h)
            with self._extras_lock:
                extra_snap: Dict[str, Any] = {}
                for name in order:
                    spec = registered[name]
                    snap = spec['provider'](filt, ctx)
                    extra_snap[name] = spec['validator'](
                        snap, filt, full, dict(ctx, extra_version=spec['version']))
                applied: List[str] = []
                # Appliers see the restore txn (BKP2-SCHEMA validates the rows
                # it wrote); the intent keeps the plain ctx (replay: no txn).
                actx = dict(ctx, txn_id=h.txn_id)
                try:
                    for name in order:
                        applied.append(name)
                        registered[name]['applier'](prepared[name], actx)
                    h.write_intent({'extras': _encode_data(prepared), 'ctx': ctx})
                    if to_drop:
                        # Durable drop intent BEFORE the commit point.
                        self._write_pending_drops(
                            prev_pending, to_drop, backup_id,
                            getattr(h, 'journal_key', None) or getattr(h, 'txn_id', None))
                    h.commit()  # durable commit point
                except BaseException:
                    line = (getattr(h, 'outcome', None) or {}).get('line')
                    if line is None and getattr(h, 'committed', False):
                        line = 'durable'  # handle without an outcome dict
                    if line == 'durable':
                        # Raised past the durable commit line (e.g. replication):
                        # the restore IS committed; persist, then re-raise.
                        self._persist_extras(order, registered, prepared, ctx, h, backup_id)
                        if self._mark_drops_committed_safe(to_drop, backup_id):
                            self._apply_drops(to_drop, backup_id)
                        raise
                    if line == 'unknown':
                        # Commit line possibly durable: undo nothing, reopen
                        # decides; the drop intent (with txn_id) is kept.
                        raise
                    stamp = getattr(h, 'stamp_aborted', None)
                    if stamp is not None:
                        stamp()  # durable 'aborted' BEFORE reverting anything
                    for name in reversed(applied):
                        try:
                            registered[name]['applier'](extra_snap[name], ctx)
                        except Exception:  # noqa: BLE001 - best effort, keep going
                            pass
                    if to_drop:
                        try:  # not committed: withdraw this restore's drop intent
                            self._store_pending_drops(prev_pending)
                        except Exception:  # noqa: BLE001
                            logging.getLogger(__name__).error(
                                "restore %s rolled back; could not withdraw its "
                                "drop intent %s", backup_id, to_drop)
                    raise
                self._persist_extras(order, registered, prepared, ctx, h, backup_id)

        # Past the commit point: never raise (AUD14-6 round 2). Round 3: the
        # intent goes prepared -> committed first; only committed entries drop.
        if to_drop and not self._mark_drops_committed_safe(to_drop, backup_id):
            return True
        self._apply_drops(to_drop, backup_id)
        return True

    # ---- AUD14-6 round 2: durable tombstone-drop intent -------------------

    def pending_drops(self) -> List[str]:
        """Tables whose tombstone drop belongs to a COMMITTED restore but was
        not applied yet (``state: 'committed'`` in
        ``backup_dir/.pending_drops.intent``)."""
        return sorted(t for t, e in self._load_pending_drops().items()
                      if e.get('state') == 'committed')

    def unresolved_drops(self) -> List[str]:
        """AUD14-6 round 3: tables with a ``prepared`` drop intent whose restore
        txn outcome is unknown (crash between the intent and the commit
        marking). They are never dropped automatically; a restore that would
        tombstone or recreate one of them is refused. Resolve with a txn
        outcome resolver (:meth:`set_txn_outcome_resolver`) or
        :meth:`discard_unresolved_drops`."""
        return sorted(t for t, e in self._load_pending_drops().items()
                      if e.get('state') != 'committed')

    def set_txn_outcome_resolver(
            self, resolver: Optional[Callable[[Any], str]]) -> None:
        """Install ``resolver(txn_id) -> 'durable' | 'aborted' | 'unknown'``
        (e.g. from the engine's undo journal on reopen). Prepared drop entries
        whose txn resolves 'durable' become committed; 'aborted' ones are
        discarded; anything else stays prepared."""
        self._txn_outcome_resolver = resolver

    def discard_unresolved_drops(self) -> List[str]:
        """Admin: forget every prepared (unresolved) drop intent without
        dropping anything. Returns the discarded tables."""
        self._ensure_open()
        with self._restore_lock:
            pend = self._load_pending_drops()
            gone = sorted(t for t, e in pend.items() if e.get('state') != 'committed')
            if gone:
                self._store_pending_drops(
                    {t: e for t, e in pend.items() if t not in gone})
            return gone

    def _resolve_prepared(self, pend: Dict[str, Any]) -> Dict[str, Any]:
        """Apply the txn outcome resolver (if any) to prepared entries;
        persists the result when anything changed."""
        resolver = getattr(self, '_txn_outcome_resolver', None)
        if resolver is None:
            return pend
        out: Dict[str, Any] = {}
        changed = False
        for t, e in pend.items():
            if e.get('state') == 'committed' or e.get('txn_id') is None:
                out[t] = e
                continue
            try:
                res = resolver(e['txn_id'])
            except Exception:  # noqa: BLE001 - unknown stays prepared
                res = 'unknown'
            if res == 'durable':
                out[t] = dict(e, state='committed')
                changed = True
            elif res == 'aborted':
                changed = True
            else:
                out[t] = e
        if changed:
            self._store_pending_drops(out)
        return out

    def _mark_drops_committed_safe(self, to_drop: List[str], backup_id: str) -> bool:
        """After ``h.commit()``: durably flip this restore's entries to
        committed. Never raises; on failure the entries stay prepared (never
        dropped; worst case a tombstoned table stays live)."""
        if not to_drop:
            return True
        try:
            self._mark_drops_committed(to_drop, backup_id)
            return True
        except Exception as e:  # noqa: BLE001 - past the commit point
            logging.getLogger(__name__).error(
                "restore %s committed; marking its drop intent %s committed "
                "failed (%r); entries stay prepared and are not dropped",
                backup_id, to_drop, e)
            self._last_restore = {'backup_id': backup_id,
                                  'status': 'committed_drops_unresolved',
                                  'pending_drops': [],
                                  'unresolved_drops': sorted(to_drop)}
            return False

    def _mark_drops_committed(self, to_drop: List[str], backup_id: str) -> None:
        pend = self._load_pending_drops()
        for t in to_drop:
            e = pend.get(t)
            if isinstance(e, dict) and e.get('backup_id') == backup_id:
                pend[t] = dict(e, state='committed')
        self._store_pending_drops(pend)

    def _load_pending_drops(self) -> Dict[str, Any]:
        path = os.path.join(self._backup_dir, _PENDING_DROPS_FILE)
        try:
            raw = _read_confined(self._root, path)
        except FileNotFoundError:
            return {}
        except OSError as e:
            if getattr(e, 'errno', None) == 2:
                return {}
            raise
        body = json.loads(raw)
        pend = body.get('pending') if isinstance(body, dict) else None
        if (not isinstance(pend, dict) or not all(isinstance(k, str) for k in pend)
                or not all(isinstance(v, dict) for v in pend.values())):
            raise ValueError("pending drop intent file is malformed")
        # Entries without a state (round-2 files) count as prepared: safe side.
        return pend

    def _store_pending_drops(self, pending: Any) -> None:
        """Atomically (tmp + fsync + rename + dir fsync) replace or remove
        the intent file, through the pinned backup_dir fd."""
        if isinstance(pending, list):
            pending = {t: {'state': 'prepared'} for t in pending}
        root_fd = self._root[1]
        if not pending:
            try:
                os.unlink(_PENDING_DROPS_FILE, dir_fd=root_fd)
            except FileNotFoundError:
                return
            os.fsync(root_fd)
            return
        tmp = f"{_PENDING_DROPS_FILE}.{secrets.token_hex(6)}.tmp"
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL | _O_NOFOLLOW,
                     0o600, dir_fd=root_fd)
        try:
            with os.fdopen(fd, 'w') as f:
                json.dump({'pending': pending}, f, sort_keys=True)
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp, _PENDING_DROPS_FILE, src_dir_fd=root_fd, dst_dir_fd=root_fd)
        except BaseException:
            try:
                os.unlink(tmp, dir_fd=root_fd)
            except OSError:
                pass
            raise
        os.fsync(root_fd)

    def _write_pending_drops(self, prev: List[str], to_drop: List[str],
                             backup_id: str, txn_id: Any) -> None:
        pend = self._load_pending_drops()
        for t in to_drop:
            pend[t] = {'state': 'prepared', 'backup_id': backup_id,
                       'txn_id': txn_id if isinstance(txn_id, (int, str)) else None}
        self._store_pending_drops(pend)

    def _apply_drops(self, to_drop: List[str], backup_id: str) -> None:
        """After the commit point: drop, then clear the intent. A failure
        keeps the intent, is logged and shown in stats(); never raises."""
        status = 'committed'
        if to_drop:
            try:
                self.complete_pending_drops()
            except Exception as e:  # noqa: BLE001 - past the commit point
                status = 'committed_drops_pending'
                logging.getLogger(__name__).error(
                    "restore %s committed; dropping tombstoned tables %s failed "
                    "(%r); the drop intent is kept (complete_pending_drops)",
                    backup_id, to_drop, e)
        self._last_restore = {'backup_id': backup_id, 'status': status,
                              'pending_drops': self.pending_drops() if to_drop else []}

    def complete_pending_drops(self) -> List[str]:
        """Apply the durable tombstone-drop intent left by committed restores.

        Only ``committed`` entries are acted on (AUD14-6 round 3). Prepared
        entries are first offered to the txn outcome resolver; unresolved ones
        are kept untouched (``unresolved_drops()``). Committed tables that no
        longer exist are simply cleared.

        Returns:
            Tables actually dropped.

        Raises:
            PendingDropsError: the dropper failed or none is installed; the
                intent is kept for a later retry.
        """
        self._ensure_open()
        with self._restore_lock:
            pend = self._resolve_prepared(self._load_pending_drops())
            committed = [t for t, e in pend.items() if e.get('state') == 'committed']
            if not committed:
                return []
            current = set(self._schema_provider())
            live = sorted(t for t in committed if t in current)
            if live:
                dropper = getattr(self, '_table_dropper', None)
                if dropper is None:
                    raise PendingDropsError(
                        f"pending drops {live} need a table dropper (set_table_dropper)")
                try:
                    res = dropper(list(live))
                except Exception as e:  # noqa: BLE001
                    raise PendingDropsError(
                        f"dropping pending tables {live} failed: {e}") from e
                if isinstance(res, list):  # AUD14-6-ENG: dropper reports real drops
                    live = sorted(t for t in res if t in live)
            # Re-load: the dropper may have invalidated entries (user DDL hook).
            pend = self._load_pending_drops()
            self._store_pending_drops(
                {t: e for t, e in pend.items() if e.get('state') != 'committed'
                 or t not in committed})
            return live

    def forget_pending_drop(self, table: str) -> bool:
        """AUD14-6-ENG: user DDL dropped or re-created ``table``; any pending
        or prepared drop intent for it no longer names the table it was
        written for, so it is discarded (never applied to the new table).

        Returns:
            True if an intent was removed.
        """
        self._ensure_open()
        with self._restore_lock:
            pend = self._load_pending_drops()
            if table not in pend:
                return False
            pend.pop(table)
            self._store_pending_drops(pend)
            return True

    def _restore_tls(self) -> threading.local:
        """Per-thread report of the last restore run by this thread."""
        return self.__dict__.setdefault('_restore_tls_obj', threading.local())

    def last_restore_persist_failures(self) -> List[Dict[str, str]]:
        """BKP2-E2E-F1: extras whose sidecar persist failed in the last
        restore run by the calling thread (``[]`` when all persisted).

        Each entry is ``{'extra': name, 'error': type name}``. The restore
        itself committed; the intent is kept and re-applied on reopen or
        before the next restore.
        """
        return [dict(e) for e in getattr(self._restore_tls(), 'persist_failed', [])]

    def _persist_extras(self, order: List[str], registered: Dict[str, Any],
                        prepared: Dict[str, Any], ctx: Dict[str, Any],
                        h: Any, backup_id: str) -> None:
        """After the commit point: persist sidecars, then clear the intent. A
        failure keeps the intent (re-applied on reopen / before the next
        restore), is logged, and is reported by
        :meth:`last_restore_persist_failures` (the restore still succeeds)."""
        idx = 0
        try:
            for idx, name in enumerate(order):
                persister = registered[name].get('persister')
                if persister is not None:
                    persister(prepared[name], ctx)
            idx = len(order)
            h.clear_intent()
        except Exception as e:  # noqa: BLE001 - past the commit point
            pending = order[idx:] if idx < len(order) else ['<intent>']
            tls = self._restore_tls()
            tls.persist_failed = list(getattr(tls, 'persist_failed', [])) + [
                {'extra': n, 'error': type(e).__name__ if i == 0 else 'not_persisted'}
                for i, n in enumerate(pending)]
            failed = getattr(h, 'persist_failed', None)
            if failed is not None:
                try:
                    failed()  # stamped committed, intent kept for replay
                except Exception:  # noqa: BLE001
                    pass
            logging.getLogger(__name__).error(
                "restore %s committed; sidecar persist failed (%r), "
                "the restore intent is re-applied later", backup_id, e)

    def get_backup(self, backup_id: str) -> Optional[BackupInfo]:
        """Get backup metadata."""
        self._ensure_open()
        with self._lock:
            return self._backups.get(backup_id)

    def list_backups(
        self,
        backup_type: Optional[BackupType] = None,
        status: Optional[BackupStatus] = None
    ) -> List[BackupInfo]:
        """
        List backups.

        Args:
            backup_type: Filter by type
            status: Filter by status

        Returns:
            List of matching backups
        """
        self._ensure_open()
        with self._lock:
            results = []

            for backup in self._backups.values():
                if backup_type and backup.backup_type != backup_type:
                    continue
                if status and backup.status != status:
                    continue
                results.append(backup)

            # Sort by created time, newest first
            results.sort(key=lambda b: b.started_at, reverse=True)
            return results

    def delete_backup(self, backup_id: str) -> bool:
        """
        Delete a backup.

        Args:
            backup_id: Backup to delete

        Returns:
            True if deleted
        """
        with self._lock:
            backup_info = self._backups.get(backup_id)
            if not backup_info:
                return False
            if backup_id in self._duplicates:
                raise ValueError(
                    f"Backup id '{backup_id}' is duplicated; remove the extra "
                    "file and call reload_backups()")

            # Delete file -- only inside the backup directory (a tampered
            # catalog entry must not turn this into an arbitrary-file delete).
            try:
                real = self._confine(backup_info.path)
            except ValueError:
                raise ValueError(
                    f"Backup path {backup_info.path!r} is outside the backup directory")
            try:
                pfd, name = _open_parent(self._root, real)
            except OSError:
                pfd = None
            if pfd is not None:
                try:
                    os.unlink(name, dir_fd=pfd)
                except OSError:
                    pass
                finally:
                    os.close(pfd)

            del self._backups[backup_id]
            return True

    def verify_backup(self, backup_id: str) -> bool:
        """
        Verify backup integrity.

        Args:
            backup_id: Backup to verify

        Returns:
            True if backup is valid
        
        BKP2-4b-F1: runs under ``_restore_lock`` (order ``_restore_lock``
        -> ``_lock``), so a concurrent ``rotate_key`` either finishes
        before the key list is read or waits until this call is done.
        """
        with self._restore_lock:
            return self._verify_locked(backup_id)

    def _verify_locked(self, backup_id: str) -> bool:
        """Body of :meth:`verify_backup`, called under ``_restore_lock``."""
        with self._lock:
            backup_info = self._backups.get(backup_id)
            if not backup_info:
                return False

            if backup_info.status != BackupStatus.COMPLETED:
                return False

            if backup_id in self._duplicates:
                return False

        try:
            if self._sniff_v3(backup_info.path) is not None:
                # BKP2-4b: one streaming pass, O(one line) memory.
                with _StreamReader(self._root, self._confine(backup_info.path),
                                   self._keys(), self._max_backup_bytes,
                                   expect_id=backup_id, decode_rows=False) as r:
                    for _rec in r.records():
                        pass
                return True
            # Read and verify (dir-fd walk, AUD14-5-F1)
            backup_content = json.loads(self._read_backup_file(backup_info.path))

            self._check(backup_content)
            return backup_content.get('backup_id') == backup_id

        except BackupKeyMissingError:
            raise
        except Exception:
            return False

    def set_table_dropper(self, dropper: Optional[Callable[[List[str]], None]]) -> None:
        """Install ``dropper(tables)`` used when restoring an incremental chain
        whose tombstones name tables that exist now (AUD14-6). It is called
        after the restore transaction committed (DDL inside a txn is
        refused). Without a dropper such a restore is refused before any
        write."""
        self._table_dropper = dropper

    def _load_verified(self, backup_id: str,
                       budget: Optional[List[int]] = None) -> Dict[str, Any]:
        """Read one backup through the confined dir-fd walk and authenticate
        it: completed, not duplicated, HMAC valid, file bound to ``backup_id``.
        Returns the content without 'checksum', with 'data' decoded."""
        with self._lock:
            info = self._backups.get(backup_id)
            if not info:
                raise ValueError(f"Backup '{backup_id}' not found")
            if info.status != BackupStatus.COMPLETED:
                raise ValueError(f"Backup '{backup_id}' is not completed")
        self._refuse_duplicate(backup_id)
        try:
            raw = self._read_backup_file(info.path)
        except FileNotFoundError:
            raise ValueError(f"Backup file not found: {info.path}")
        if budget is not None:
            budget[0] += len(raw)
            cap = self._max_restore_bytes
            if cap is not None and budget[0] > cap:
                raise BackupRestoreRefused(
                    f"Backup chain of '{backup_id}' exceeds max_restore_bytes "
                    f"({cap}); refused before any write")
        content = json.loads(raw)
        del raw
        self._check(content)  # AUD14-4: missing/legacy/forged -> refused
        content.pop('checksum', None)
        if content.get('backup_id') != backup_id:
            # AUD14-5: the file must be the one this id was created for.
            raise ValueError(f"Backup file does not belong to backup '{backup_id}'")
        data = content.get('data', {})
        if content.get('format', 1) >= 2:
            data = _decode_data(data)
        if not isinstance(data, dict):
            raise ValueError(f"Backup '{backup_id}' data section is malformed")
        content['data'] = data
        return content

    def _scan_link(self, backup_id: str, budget: List[int]) -> Dict[str, Any]:
        """Restore pass 1 for one chain link (BKP2-4b).

        A v3 file is streamed once: MAC verified, header bound to
        ``backup_id``, schemas/table_meta/extras/tombstones kept (64 MiB cap),
        and per table its digest, row count and column set; rows are not
        kept. A v1/v2 file goes through :meth:`_load_verified` unchanged
        (its rows stay in memory, as before).
        """
        with self._lock:
            info = self._backups.get(backup_id)
            if not info:
                raise ValueError(f"Backup '{backup_id}' not found")
            if info.status != BackupStatus.COMPLETED:
                raise ValueError(f"Backup '{backup_id}' is not completed")
        self._refuse_duplicate(backup_id)
        try:
            hdr = self._sniff_v3(info.path)
        except FileNotFoundError:
            raise ValueError(f"Backup file not found: {info.path}")
        if hdr is None:
            content = self._load_verified(backup_id, budget)
            for key in ('schemas', 'table_meta', 'extras'):
                sec = content.get(key)
                if sec is not None and not isinstance(sec, dict):
                    raise ValueError(f"Backup '{key}' section is malformed")
            return {'fmt': 2, 'id': backup_id, 'content': content,
                    'tables': list(content['data']),
                    'type': content.get('backup_type'),
                    'base': content.get('base_backup_id'),
                    'schemas': content.get('schemas') or {},
                    'table_meta': content.get('table_meta'),
                    'extras': content.get('extras') or {},
                    'dropped': content.get('dropped_tables') or [],
                    'digests': {}}
        path = self._confine(info.path)
        schemas: Dict[str, Any] = {}
        tmeta = None
        extras: Dict[str, Any] = {}
        with _StreamReader(self._root, path, self._keys(), self._max_backup_bytes,
                           expect_id=backup_id) as r:
            budget[0] += r.size
            cap = self._max_restore_bytes
            if cap is not None and budget[0] > cap:
                raise BackupRestoreRefused(
                    f"Backup chain of '{backup_id}' exceeds max_restore_bytes "
                    f"({cap}); refused before any write")
            for kind, rec, _raw in r.records():
                if kind == 'schemas':
                    schemas = rec['v']
                elif kind == 'table_meta':
                    tmeta = rec['v']
                elif kind == 'extra':
                    extras[rec['n']] = {'v': rec['v'], 'data': rec['data']}
            tables = r.tables
            hdr = r.header
            checksum = r.checksum
        return {'fmt': 3, 'id': backup_id, 'path': path, 'tables': list(tables),
                'info': tables, 'type': hdr['backup_type'],
                'base': hdr.get('base_backup_id'), 'schemas': schemas,
                'table_meta': tmeta, 'extras': extras,
                'dropped': hdr.get('dropped_tables') or [], 'checksum': checksum,
                'digests': {t: i['digest'] for t, i in tables.items()}}

    def _fold_chain(self, backup_id: str) -> Dict[str, Any]:
        """Pass 1 of a restore / incremental base (AUD14-6, BKP2-4b).

        Streams every chain link (oldest last read, folded oldest first):
        changed tables replace earlier rows (the link holding a table's
        rows is its ``winner``), schemas and table_meta are merged,
        tombstoned tables are removed, extras are merged (later wins).

        Returns:
            ``{'links', 'winner': {table: link index}, 'schemas',
            'table_meta', 'extras', 'dropped'}``.
        """
        chain: List[Dict[str, Any]] = []
        seen = set()
        cur: Optional[str] = backup_id
        budget = [0]  # AUD14-6 round 2: total bytes read for the fold
        while cur is not None:
            if cur in seen or len(chain) > 10000:
                raise ValueError(f"Backup chain of '{backup_id}' has a cycle")
            seen.add(cur)
            link = self._scan_link(cur, budget)
            chain.append(link)
            if link['type'] == 'INCREMENTAL':
                base = link['base']
                if not _valid_backup_id(base):
                    raise ValueError(f"Incremental backup '{cur}' has no valid base")
                cur = base
            else:
                cur = None
        chain.reverse()
        winner: Dict[str, int] = {}
        schemas: Dict[str, Any] = {}
        tmeta: Dict[str, Any] = {}
        extras: Dict[str, Any] = {}
        dropped: set = set()
        any_meta = False
        for idx, link in enumerate(chain):
            tomb = link['dropped']
            if not isinstance(tomb, list) or not all(isinstance(t, str) for t in tomb):
                raise ValueError("Backup 'dropped_tables' section is malformed")
            for t in tomb:
                winner.pop(t, None)
                schemas.pop(t, None)
                tmeta.pop(t, None)
                dropped.add(t)
            for t in link['tables']:
                winner[t] = idx
                dropped.discard(t)
            schemas.update(link['schemas'])
            if link['table_meta'] is not None:
                any_meta = True
                tmeta.update(link['table_meta'])
            extras.update(link['extras'])
        return {'links': chain, 'winner': winner, 'schemas': schemas,
                'table_meta': tmeta if any_meta else None,
                'extras': extras, 'dropped': sorted(dropped)}

    @staticmethod
    def _link_digest(link: Dict[str, Any], table: str) -> str:
        """The rows digest of ``table`` in ``link`` (computed for v1/v2)."""
        dig = link['digests'].get(table)
        if dig is None:
            dig = _rows_digest(table, link['content']['data'][table])
            link['digests'][table] = dig
        return dig

    def _restore_rows(self, fold: Dict[str, Any], tables: List[str], h: Any) -> None:
        """Restore pass 2 (inside the restore txn, BKP2-4b).

        v1/v2 links hand over the rows verified in pass 1. v3 links are
        re-streamed: rows of each wanted table are collected; the table
        digest must equal pass 1's and the HMAC is recomputed at the
        trailer, so a file rewritten between the passes raises.

        With a txn scope installed each table goes to the restorer when it
        closes (memory O(largest table)) and a later failure rolls the txn
        back. Without one (``_no_txn_scope``) nothing could be undone, so
        every link is read to its verified trailer first and the restorer
        is called only afterwards (memory O(all wanted tables)).
        """
        defer = self._txn_scope is None
        pending: List[Any] = []

        def _apply(t: str, rows: List[Any]) -> None:
            if defer:
                pending.append((t, rows))
            else:
                self._call_restorer(t, rows, h)

        by_link: Dict[int, List[str]] = {}
        for t in tables:
            by_link.setdefault(fold['winner'][t], []).append(t)
        for idx in sorted(by_link):
            link = fold['links'][idx]
            want = by_link[idx]
            if link['fmt'] == 2:
                for t in want:
                    _apply(t, link['content']['data'][t])
                continue
            if _PASS2_HOOK is not None:
                _PASS2_HOOK(link['path'])
            wanted = set(want)
            done = set()
            with _StreamReader(self._root, link['path'], self._keys(),
                               self._max_backup_bytes, expect_id=link['id']) as r:
                rows: Optional[List[Any]] = None
                for kind, rec, _raw in r.records():
                    if kind == 'table':
                        rows = [] if rec['t'] in wanted else None
                    elif kind == 'rows' and rows is not None:
                        rows.extend(rec['r'])
                    elif kind == 'tdigest' and rows is not None:
                        t = rec['t']
                        if not hmac.compare_digest(rec['sha256'], link['digests'][t]):
                            raise ValueError(
                                f"Backup '{link['id']}' changed during the restore")
                        _apply(t, rows)
                        done.add(t)
                        rows = None
            if done != wanted:
                raise ValueError(f"Backup '{link['id']}' changed during the restore")
        for t, rows in pending:
            self._call_restorer(t, rows, h)

    def _call_restorer(self, table_name: str, rows: List[Any], h: Any) -> None:
        if h.txn_id is None:
            success = self._data_restorer(table_name, rows)
        else:
            success = self._data_restorer(table_name, rows, h.txn_id)
        if not success:
            raise ValueError(f"Failed to restore table '{table_name}'")

    def create_incremental_backup(
        self,
        base_backup_id: str,
        tables: Optional[List[str]] = None
    ) -> BackupInfo:
        """
        Create an incremental backup based on a previous backup.

        The base chain is read through the confined walk and HMAC-verified
        (a tampered or foreign base is refused). The incremental records the
        changed tables' rows, schemas and table_meta of every covered table,
        and tombstones (``dropped_tables``) for tables in the base state that
        no longer exist, so restoring the chain reproduces drops (AUD14-6).

        Args:
            base_backup_id: Base backup (full or incremental) to diff against
            tables: Specific tables to backup (None = all)

        Returns:
            BackupInfo for incremental backup
        """
        self._ensure_open()
        # BKP2-4b: the base chain is streamed (pass 1 only); change detection
        # compares per-table row digests, so no base rows are materialised
        # for v3 links (a v1/v2 link's digest is computed from its rows).
        fold = self._fold_chain(base_backup_id)
        base_schemas = fold['schemas']

        names, fetch, all_data = self._source(tables)
        schemas = self._schema_provider()
        if tables:
            schemas = {t: s for t, s in schemas.items() if t in tables}
        enc_schemas = {t: {k: str(v) for k, v in s.items()} for t, s in schemas.items()}

        diff = []
        for table_name in names:
            idx = fold['winner'].get(table_name)
            if (idx is None
                    or enc_schemas.get(table_name) != base_schemas.get(table_name)
                    or _rows_digest(table_name, fetch(table_name))
                    != self._link_digest(fold['links'][idx], table_name)):
                diff.append(table_name)
        current = set(names)
        dropped = sorted(t for t in fold['winner']
                         if t not in current and (not tables or t in tables))
        del fold

        backup_id = str(uuid.uuid4())[:8]
        timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
        path = self._confine(os.path.join(
            self._backup_dir, f"backup_incremental_{timestamp}_{backup_id}.json"))

        backup_info = BackupInfo(
            backup_id=backup_id,
            backup_type=BackupType.INCREMENTAL,
            status=BackupStatus.IN_PROGRESS,
            started_at=datetime.now(),
            path=path,
            tables=list(diff),
            base_backup_id=base_backup_id
        )

        with self._lock:
            self._backups[backup_id] = backup_info

        try:
            extras = self._collect_extras(tables, {'include_credentials': False})
            if self._backup_format == 3:
                header = {'bkp': 3, 'backup_id': backup_id, 'backup_type': 'INCREMENTAL',
                          'base_backup_id': base_backup_id,
                          'created_at': datetime.now().isoformat(),
                          'dropped_tables': dropped}
                checksum = self._write_v3(path, header, diff, fetch, schemas, extras)
            else:
                diff_data = {t: (all_data[t] if all_data is not None
                                 else [dict(r) for r in fetch(t)]) for t in diff}
                backup_content = {
                    'backup_id': backup_id,
                    'backup_type': 'INCREMENTAL',
                    'base_backup_id': base_backup_id,
                    'created_at': datetime.now().isoformat(),
                    'tables': list(diff_data.keys()),
                    'schemas': enc_schemas,
                    'dropped_tables': dropped,
                    'format': _BACKUP_FORMAT,
                    'data': _encode_data(diff_data),
                    # Sidecar state is small: carry a current snapshot.
                    'extras': extras,
                }
                meta_fn = getattr(self, '_table_meta_provider', None)
                if meta_fn is not None:
                    tmeta = meta_fn(list(schemas))
                    backup_content['table_meta'] = {
                        t: {'engine': str(m['engine']), 'model_type': str(m['model_type'])}
                        for t, m in tmeta.items() if t in schemas}

                checksum = self._sign(backup_content)
                backup_content['checksum'] = checksum

                _write_excl(path, json.dumps(backup_content, indent=2,
                                             default=_json_default), self._root)

            with self._lock:
                backup_info.status = BackupStatus.COMPLETED
                backup_info.completed_at = datetime.now()
                backup_info.size_bytes = getattr(self._stat_confined(path), "st_size", 0)
                backup_info.checksum = checksum

        except Exception as e:
            with self._lock:
                backup_info.status = BackupStatus.FAILED
                backup_info.error_message = str(e)
            raise

        return backup_info

    def get_backup_chain(self, backup_id: str) -> List[BackupInfo]:
        """
        Get chain of backups from base to specified incremental.

        Args:
            backup_id: End of backup chain

        Returns:
            List of backups from base to specified (in order)
        """
        self._ensure_open()
        with self._lock:
            return self._backup_chain_locked(backup_id)

    def _backup_chain_locked(self, backup_id: str) -> List[BackupInfo]:
        """Body of :meth:`get_backup_chain`; caller holds ``self._lock``.

        Raises:
            ValueError: a base in the chain is missing, the chain has a
                cycle, or it is deeper than ``MAX_BACKUP_CHAIN_DEPTH``.
        """
        chain: List[BackupInfo] = []
        seen = set()
        current_id = backup_id
        while current_id:
            if current_id in seen:
                raise ValueError(
                    f"Backup chain of '{backup_id}' has a cycle at '{current_id}'")
            if len(chain) >= MAX_BACKUP_CHAIN_DEPTH:
                raise ValueError(
                    f"Backup chain of '{backup_id}' is deeper than "
                    f"{MAX_BACKUP_CHAIN_DEPTH}")
            seen.add(current_id)
            backup = self._backups.get(current_id)
            if backup is None:
                if not chain:
                    return []  # unknown start id: empty chain, as before
                raise ValueError(
                    f"Backup chain of '{backup_id}' is broken: base "
                    f"'{current_id}' does not exist")
            chain.append(backup)
            current_id = backup.base_backup_id
        chain.reverse()
        return chain

    def restore_incremental(self, backup_id: str) -> bool:
        """
        Restore from an incremental backup chain.

        Equivalent to :meth:`restore_backup`, which folds the whole verified
        chain (full base plus incrementals, including drops) and restores
        the resulting state in one transaction.

        Args:
            backup_id: Incremental backup to restore

        Returns:
            True if restore successful
        """
        return self.restore_backup(backup_id)

    def cleanup_old_backups(
        self,
        keep_count: int = 5,
        keep_days: Optional[int] = None
    ) -> int:
        """
        Clean up old backups.

        Args:
            keep_count: Number of recent backups to keep
            keep_days: Keep backups newer than this many days

        Returns:
            Number of backups deleted
        """
        from datetime import timedelta

        with self._lock:
            backups = sorted(
                self._backups.values(),
                key=lambda b: b.started_at,
                reverse=True
            )

            to_delete = []
            cutoff_date = datetime.now() - timedelta(days=keep_days) if keep_days else None

            for i, backup in enumerate(backups):
                # Keep required count of recent backups
                if i < keep_count:
                    continue

                # Keep backups within date range
                if cutoff_date and backup.started_at > cutoff_date:
                    continue

                # Skip incomplete backups
                if backup.status == BackupStatus.IN_PROGRESS:
                    continue

                to_delete.append(backup.backup_id)

        # Delete outside lock
        deleted = 0
        for backup_id in to_delete:
            if self.delete_backup(backup_id):
                deleted += 1

        return deleted

    def export_backup(self, backup_id: str, export_path: str) -> bool:
        """
        Export a backup to another file inside ``backup_dir`` (AUD14-3).

        The source must pass checksum verification and the destination must
        not exist (created with O_EXCL).

        Args:
            backup_id: Backup to export
            export_path: Destination path, confined to ``backup_dir``

        Returns:
            True if exported, False if the backup id is unknown

        Raises:
            ValueError: path escapes ``backup_dir``, destination exists, or
                the source fails verification.
        
        BKP2-4b-F1: runs under ``_restore_lock`` (order ``_restore_lock``
        -> ``_lock``), so a concurrent ``rotate_key`` either finishes
        before the key list is read or waits until this call is done.
        """
        with self._restore_lock:
            return self._export_locked(backup_id, export_path)

    def _export_locked(self, backup_id: str, export_path: str) -> bool:
        """Body of :meth:`export_backup`, called under ``_restore_lock``."""
        with self._lock:
            backup_info = self._backups.get(backup_id)
            if not backup_info:
                return False
        self._refuse_link(export_path)
        self._refuse_duplicate(backup_id)
        dest = self._confine(export_path)
        if self._sniff_v3(backup_info.path) is not None:
            # BKP2-4b: verify while copying; the copy is linked only after
            # the trailer MAC checked out.
            keys = self._keys()
            try:
                with _StreamReader(self._root, self._confine(backup_info.path), keys,
                                   self._max_backup_bytes, expect_id=backup_id,
                                   decode_rows=False) as r, \
                        _StreamWriter(self._root, dest, None, None) as w:
                    w.write_raw(r.header_raw)
                    for _k, _rec, raw in r.records():
                        w.write_raw(raw)
                    w.write_raw(r.trailer_raw)
                    w.finish(trailer=False)
            except BackupTooLargeError:
                raise
            except ValueError as e:
                if 'already exists' in str(e):
                    raise
                raise ValueError(
                    f"Backup '{backup_id}' failed verification; not exported: {e}")
            return True
        raw = self._read_backup_file(backup_info.path)
        try:
            content = json.loads(raw)
        except ValueError:
            raise ValueError(f"Backup '{backup_id}' is not valid JSON")
        try:
            self._check(content)
        except ValueError as e:
            raise ValueError(f"Backup '{backup_id}' failed verification; not exported: {e}")
        if content.get('backup_id') != backup_id:
            raise ValueError(f"Backup '{backup_id}' failed verification; not exported")
        _write_excl(dest, raw, self._root)
        return True

    def import_backup(self, import_path: str) -> Optional[BackupInfo]:
        """
        Import a backup file from inside ``backup_dir`` (AUD14-3).

        The file is checksum-verified, its ``backup_id`` must be a safe id
        (``[A-Za-z0-9_-]{1,64}``) not already registered, and it is copied to
        ``imported_<id>.json`` with O_EXCL.

        Args:
            import_path: Path to backup file, confined to ``backup_dir``

        Returns:
            BackupInfo of the imported backup

        Raises:
            ValueError: path escapes ``backup_dir``, bad JSON/type, checksum
                missing or mismatched, unsafe or colliding id, or the
                destination file exists.
        
        BKP2-4b-F1: runs under ``_restore_lock`` (order ``_restore_lock``
        -> ``_lock``), so a concurrent ``rotate_key`` either finishes
        before the key list is read or waits until this call is done.
        """
        with self._restore_lock:
            return self._import_locked(import_path)

    def _import_locked(self, import_path: str) -> Optional[BackupInfo]:
        """Body of :meth:`import_backup`, called under ``_restore_lock``."""
        if self._sniff_v3(import_path) is not None:
            return self._import_v3(import_path)
        raw = self._read_backup_file(import_path)
        try:
            content = json.loads(raw)
        except ValueError:
            raise ValueError("Import file is not valid JSON")
        if not isinstance(content, dict):
            raise ValueError("Import file is not a backup")
        self._check(content)
        backup_id = content.get('backup_id')
        if not _valid_backup_id(backup_id):
            raise ValueError("Import has an invalid backup_id")
        try:
            backup_type = BackupType[content.get('backup_type', 'FULL')]
            started = datetime.fromisoformat(content['created_at'])
        except (KeyError, TypeError, ValueError):
            raise ValueError("Import has an invalid backup_type or created_at")
        tables = content.get('tables') or []
        if not isinstance(tables, list) or len(tables) > _MAX_IMPORT_TABLES:
            raise ValueError("Import has invalid tables")
        if not all(_valid_backup_table_name(t) for t in tables):
            raise ValueError("Import has an invalid or reserved table name")
        if len(set(tables)) != len(tables):
            raise ValueError("Import has duplicate table names")
        base_backup_id = content.get('base_backup_id')
        if base_backup_id is not None and not _valid_backup_id(base_backup_id):
            raise ValueError("Import has an invalid base_backup_id")
        if base_backup_id == backup_id:
            raise ValueError("Import's base_backup_id refers to itself")
        dest_path = os.path.join(self._backup_dir, f"imported_{backup_id}.json")
        with self._lock:
            if backup_id in self._backups:
                raise ValueError(f"Backup id '{backup_id}' already exists")
            if base_backup_id is not None:
                if base_backup_id not in self._backups:
                    raise ValueError(
                        f"Import's base backup '{base_backup_id}' does not exist")
                # Raises on a broken/cyclic/too-deep chain; the new id must
                # not already appear in it (it would close a cycle).
                base_chain = self._backup_chain_locked(base_backup_id)
                if len(base_chain) >= MAX_BACKUP_CHAIN_DEPTH:
                    raise ValueError("Import would make the backup chain too deep")
                if any(b.backup_id == backup_id or b.base_backup_id == backup_id
                       for b in base_chain):
                    raise ValueError("Import's base_backup_id would create a cycle")
            _write_excl(dest_path, raw, self._root)
            backup_info = BackupInfo(
                backup_id=backup_id,
                backup_type=backup_type,
                status=BackupStatus.COMPLETED,
                started_at=started,
                completed_at=datetime.now(),
                path=dest_path,
                tables=list(tables),
                checksum=content.get('checksum'),
                size_bytes=getattr(self._stat_confined(dest_path), "st_size", 0),
                base_backup_id=base_backup_id,
            )
            self._backups[backup_id] = backup_info
        return backup_info

    def _check_import_chain(self, backup_id: str, base_backup_id: Optional[str]) -> None:
        """BKP2-6 id/base checks; caller holds ``self._lock``."""
        if backup_id in self._backups:
            raise ValueError(f"Backup id '{backup_id}' already exists")
        if base_backup_id is not None:
            if base_backup_id not in self._backups:
                raise ValueError(
                    f"Import's base backup '{base_backup_id}' does not exist")
            base_chain = self._backup_chain_locked(base_backup_id)
            if len(base_chain) >= MAX_BACKUP_CHAIN_DEPTH:
                raise ValueError("Import would make the backup chain too deep")
            if any(b.backup_id == backup_id or b.base_backup_id == backup_id
                   for b in base_chain):
                raise ValueError("Import's base_backup_id would create a cycle")

    def _import_v3(self, import_path: str) -> BackupInfo:
        """BKP2-4b import of a v3 file: header checks, then a verifying
        streamed copy to ``imported_<id>.json`` (linked only after the MAC
        and every table name checked out)."""
        src = self._confine(import_path)
        keys = self._keys()
        with _StreamReader(self._root, src, keys, self._max_backup_bytes,
                           decode_rows=False) as r:
            hdr = r.header
            backup_id = hdr['backup_id']
            base_backup_id = hdr.get('base_backup_id')
            if base_backup_id == backup_id:
                raise ValueError("Import's base_backup_id refers to itself")
            dest_path = os.path.join(self._backup_dir, f"imported_{backup_id}.json")
            with self._lock:
                self._check_import_chain(backup_id, base_backup_id)
                tables: List[str] = []
                with _StreamWriter(self._root, dest_path, None, None) as w:
                    w.write_raw(r.header_raw)
                    for kind, rec, raw in r.records():
                        if kind == 'table':
                            if not _valid_backup_table_name(rec['t']):
                                raise ValueError(
                                    "Import has an invalid or reserved table name")
                            tables.append(rec['t'])
                            if len(tables) > _MAX_IMPORT_TABLES:
                                raise ValueError("Import has invalid tables")
                        w.write_raw(raw)
                    w.write_raw(r.trailer_raw)
                    w.finish(trailer=False)
                backup_info = BackupInfo(
                    backup_id=backup_id,
                    backup_type=BackupType[hdr['backup_type']],
                    status=BackupStatus.COMPLETED,
                    started_at=datetime.fromisoformat(hdr['created_at']),
                    completed_at=datetime.now(),
                    path=dest_path,
                    tables=tables,
                    checksum=r.checksum,
                    size_bytes=getattr(self._stat_confined(dest_path), "st_size", 0),
                    base_backup_id=base_backup_id,
                )
                self._backups[backup_id] = backup_info
        return backup_info
