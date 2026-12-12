"""AUD7-6-ENG: opt-in on-disk state for ``AuthService``.

Layout inside ``data_dir``:

* ``auth_state.key`` - 64 random bytes (hex): 32-byte encryption key and
  32-byte MAC key. Mode 0600, created with tmp + fsync + link + dir fsync,
  never replaced (same pattern as the AUD14-4 backup HMAC key).
* ``auth_state.json`` - ``{"v": 1, "body": {...}, "mac": hex}``. The MAC is
  HMAC-SHA256 over the canonical JSON body. Secrets in the body (MFA seeds,
  the JWT secret) are encrypted with an HMAC-SHA256 counter-mode keystream
  and a random 16-byte nonce per value; the file MAC authenticates them.
  Password entries hold only the salted PBKDF2 hash.

Loading fails closed: a missing key with an existing state file, a bad MAC,
bad JSON, a wrong version or a wrong-mode/symlinked file raises
``AuthStateCorruptError``; the service never silently starts empty.
"""

import hashlib
import hmac
import json
import os
import secrets
import stat
import uuid
from typing import Any, Dict, Tuple

from services.data_plane.core.storage.engines.column_store.durable_io import (
    fsync_dir_strict,
)

STATE_FILE = "auth_state.json"
KEY_FILE = "auth_state.key"
_KEY_BYTES = 64
_VERSION = 1
_O_NOFOLLOW = getattr(os, "O_NOFOLLOW", 0)
_O_DIRECTORY = getattr(os, "O_DIRECTORY", 0)


class AuthStateCorruptError(ValueError):
    """The persisted auth state or its key is missing, corrupt or tampered."""


class AuthDurabilityUncertainError(OSError):
    """AUD7-6-ENG r3: the new auth state was renamed into place (visible on
    disk) but the directory fsync failed, so it may not survive a crash.
    Memory keeps the new state, which matches what is on disk."""


def _canonical(obj: Any) -> bytes:
    return json.dumps(obj, sort_keys=True, separators=(",", ":")).encode("utf-8")


def _check_private(fd: int, what: str) -> None:
    st = os.fstat(fd)
    if not stat.S_ISREG(st.st_mode):
        raise AuthStateCorruptError(f"{what} is not a regular file")
    if st.st_mode & 0o077:
        raise AuthStateCorruptError(f"{what} must not be group/other accessible")
    if hasattr(os, "getuid") and st.st_uid != os.getuid():
        raise AuthStateCorruptError(f"{what} is not owned by this user")


def _read_private(dfd: int, name: str) -> bytes:
    try:
        fd = os.open(name, os.O_RDONLY | _O_NOFOLLOW, dir_fd=dfd)
    except OSError as e:
        if isinstance(e, FileNotFoundError):
            raise
        raise AuthStateCorruptError(f"cannot open {name}: {e.strerror}") from None
    try:
        _check_private(fd, name)
        chunks = []
        while True:
            b = os.read(fd, 1 << 20)
            if not b:
                break
            chunks.append(b)
        return b"".join(chunks)
    finally:
        os.close(fd)


class AuthStateStore:
    """Atomic, authenticated, partly encrypted auth state in one directory."""

    def __init__(self, data_dir: str) -> None:
        """Open (creating if needed) ``data_dir`` and its key file.

        Raises:
            AuthStateCorruptError: the key file is malformed or unsafe, or a
                state file exists without its key.
        """
        self._dir = os.path.abspath(data_dir)
        os.makedirs(self._dir, mode=0o700, exist_ok=True)
        dfd = os.open(self._dir, os.O_RDONLY | _O_DIRECTORY)
        try:
            self._enc_key, self._mac_key = self._load_or_create_key(dfd)
        finally:
            os.close(dfd)

    @property
    def directory(self) -> str:
        return self._dir

    def _load_or_create_key(self, dfd: int) -> Tuple[bytes, bytes]:
        for _ in range(3):
            try:
                raw = _read_private(dfd, KEY_FILE)
            except FileNotFoundError:
                try:
                    os.stat(STATE_FILE, dir_fd=dfd, follow_symlinks=False)
                    raise AuthStateCorruptError(
                        "auth state exists but its key file is missing")
                except FileNotFoundError:
                    pass
                key = secrets.token_bytes(_KEY_BYTES)
                tmp = f".{KEY_FILE}.{uuid.uuid4().hex}.tmp"
                tfd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL | _O_NOFOLLOW,
                              0o600, dir_fd=dfd)
                try:
                    try:
                        os.write(tfd, key.hex().encode() + b"\n")
                        os.fsync(tfd)
                    finally:
                        os.close(tfd)
                    try:
                        os.link(tmp, KEY_FILE, src_dir_fd=dfd, dst_dir_fd=dfd,
                                follow_symlinks=False)
                    except FileExistsError:
                        continue  # lost a create race: read the winner's key
                finally:
                    try:
                        os.unlink(tmp, dir_fd=dfd)
                    except OSError:
                        pass
                os.fsync(dfd)
                return key[:32], key[32:]
            try:
                key = bytes.fromhex(raw.decode("ascii").strip())
            except (UnicodeDecodeError, ValueError):
                raise AuthStateCorruptError("auth key file is malformed") from None
            if len(key) != _KEY_BYTES:
                raise AuthStateCorruptError("auth key file has the wrong length")
            return key[:32], key[32:]
        raise AuthStateCorruptError("could not create the auth key file")

    # -- secret values -------------------------------------------------
    def _stream(self, nonce: bytes, n: int) -> bytes:
        out = bytearray()
        ctr = 0
        while len(out) < n:
            out += hmac.new(self._enc_key, nonce + ctr.to_bytes(8, "big"),
                            hashlib.sha256).digest()
            ctr += 1
        return bytes(out[:n])

    def seal(self, plaintext: str) -> str:
        """Encrypt a secret string; the file MAC authenticates the result."""
        data = plaintext.encode("utf-8")
        nonce = secrets.token_bytes(16)
        ct = bytes(a ^ b for a, b in zip(data, self._stream(nonce, len(data))))
        return nonce.hex() + ":" + ct.hex()

    def unseal(self, sealed: Any) -> str:
        """Decrypt a value from :meth:`seal` (AuthStateCorruptError if malformed)."""
        try:
            n_hex, c_hex = sealed.split(":", 1)
            nonce, ct = bytes.fromhex(n_hex), bytes.fromhex(c_hex)
            if len(nonce) != 16:
                raise ValueError
            return bytes(a ^ b for a, b in zip(ct, self._stream(nonce, len(ct)))
                         ).decode("utf-8")
        except (AttributeError, ValueError, UnicodeDecodeError):
            raise AuthStateCorruptError("sealed auth value is malformed") from None

    # -- file I/O ------------------------------------------------------
    def _mac(self, body: Dict[str, Any]) -> str:
        return hmac.new(self._mac_key, _canonical(body), hashlib.sha256).hexdigest()

    def load(self) -> Any:
        """Return the verified body, or None when no state file exists yet."""
        dfd = os.open(self._dir, os.O_RDONLY | _O_DIRECTORY)
        try:
            try:
                raw = _read_private(dfd, STATE_FILE)
            except FileNotFoundError:
                return None
        finally:
            os.close(dfd)
        try:
            doc = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, ValueError):
            raise AuthStateCorruptError("auth state file is not valid JSON") from None
        if (not isinstance(doc, dict) or doc.get("v") != _VERSION
                or not isinstance(doc.get("body"), dict)
                or not isinstance(doc.get("mac"), str)):
            raise AuthStateCorruptError("auth state file has an unknown layout")
        if not hmac.compare_digest(doc["mac"], self._mac(doc["body"])):
            raise AuthStateCorruptError("auth state MAC mismatch (tampered or wrong key)")
        return doc["body"]

    def save(self, body: Dict[str, Any]) -> None:
        """Write the state atomically: :meth:`publish` then :meth:`make_durable`.

        Raises:
            OSError: publish failed before the rename (disk unchanged).
            AuthDurabilityUncertainError: renamed into place, dir fsync failed.
        """
        self.publish(body)
        self.make_durable()

    def make_durable(self) -> None:
        """Fsync the directory so the published rename survives a crash."""
        try:
            fsync_dir_strict(self._dir)
        except OSError as e:
            raise AuthDurabilityUncertainError(
                e.errno, "auth state published but durability is uncertain "
                "(directory fsync failed)") from e

    def publish(self, body: Dict[str, Any]) -> None:
        """Write tmp 0600, fsync, rename into place. No dir fsync.

        If this raises, the old state file is untouched.
        """
        data = _canonical({"v": _VERSION, "body": body, "mac": self._mac(body)})
        dfd = os.open(self._dir, os.O_RDONLY | _O_DIRECTORY)
        try:
            tmp = f".{STATE_FILE}.{uuid.uuid4().hex}.tmp"
            fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL | _O_NOFOLLOW,
                         0o600, dir_fd=dfd)
            try:
                try:
                    view = memoryview(data)
                    while view:
                        view = view[os.write(fd, view):]
                    os.fsync(fd)
                finally:
                    os.close(fd)
                os.replace(tmp, STATE_FILE, src_dir_fd=dfd, dst_dir_fd=dfd)
            except BaseException:
                try:
                    os.unlink(tmp, dir_fd=dfd)
                except OSError:
                    pass
                raise
        finally:
            os.close(dfd)
