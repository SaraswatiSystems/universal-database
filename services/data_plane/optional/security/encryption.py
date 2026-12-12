# Data Encryption Service
# Phase 9.4: Encryption at rest (library only; NOT wired into storage)
#
# Construction: "HSCTR-HMAC-SHA256" -- an HMAC-SHA256 counter-mode keystream
# with HMAC-SHA256 encrypt-then-MAC, built from the Python standard library
# only.  This is NOT AES and NOT a standard, reviewed cipher.  It exists
# because the project has zero external dependencies.  For real deployments
# use a vetted library (e.g. `cryptography`'s AES-GCM / ChaCha20-Poly1305).
#
# Message format (version 1):
#   magic "DBE" | fmt=0x01 | key_version (u16 BE) | key_id_len (u8) | key_id
#   | nonce (16 random bytes) | ciphertext | tag (32 bytes)
# tag = HMAC-SHA256(mac_key, header || nonce || ciphertext), checked in
# constant time before anything is decrypted.
# Per-message enc_key / mac_key are derived HKDF-style (HMAC-SHA256
# extract+expand, salt = nonce) from the named key's material, which is
# itself derived from the master key, key_id and key version.

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple
from datetime import datetime
from enum import Enum
import hashlib
import hmac as hmac_mod
import secrets
import base64
import struct
import os
import warnings

MAGIC = b"DBE"
FORMAT_VERSION = 1
NONCE_SIZE = 16
TAG_SIZE = 32
KEY_SIZE = 32
MAX_KEY_VERSION = 0xFFFF  # header stores the version as u16 (AUD27-7)
KEY_ENV_VAR = "DB_ENCRYPTION_KEY"
KEY_FILE_NAME = "encryption.key"
KEY_CHECK_FILE_NAME = "encryption.keycheck"


class EncryptionError(ValueError):
    """Raised on missing/wrong keys, malformed or tampered ciphertext."""


class EncryptionAlgorithm(Enum):
    """Supported encryption constructions.

    Only one exists: an HMAC-SHA256 CTR keystream with HMAC-SHA256
    encrypt-then-MAC.  It is not a standard cipher and has not been reviewed.
    """
    HMAC_SHA256_CTR_ETM = "HSCTR-HMAC-SHA256"


class KeyStatus(Enum):
    """Encryption key status."""
    ACTIVE = "active"
    ROTATING = "rotating"
    RETIRED = "retired"
    DESTROYED = "destroyed"


@dataclass
class EncryptionKey:
    """Encryption key metadata."""
    key_id: str
    algorithm: EncryptionAlgorithm
    created_at: datetime
    status: KeyStatus = KeyStatus.ACTIVE
    version: int = 1
    expires_at: Optional[datetime] = None
    metadata: Dict[str, Any] = field(default_factory=dict)

    # Internal key material (in production, use HSM/KMS)
    _key_material: bytes = field(default_factory=bytes, repr=False)


class EncryptionService:
    """Data encryption service (stdlib-only, NOT AES, NOT reviewed).

    Authenticated encryption using an HMAC-SHA256 counter-mode keystream and
    HMAC-SHA256 encrypt-then-MAC with separate derived keys and a random
    16-byte nonce per message.  Any modification of a ciphertext, or a wrong
    key, raises ``EncryptionError``.

    This service is NOT wired into any storage engine; callers must encrypt
    and decrypt values themselves.

    Master key resolution (first match wins):
        1. ``master_key`` constructor argument (32 bytes)
        2. ``DB_ENCRYPTION_KEY`` env var (64 hex chars or base64 of 32 bytes)
        3. ``<data_dir>/encryption.key`` (created once, mode 0600, fsynced)
        4. no ``data_dir``: an ephemeral random key with a warning; anything
           encrypted with it is unrecoverable once the instance is gone.

    When ``data_dir`` is given, a key-check file records an HMAC fingerprint
    of the master key.  If that file exists, a missing key file or a
    different key raises instead of silently generating a new key.

    Named keys are derived deterministically from the master key, key_id and
    key version, so re-creating the same key_id after a restart with the
    same master key decrypts old data.

    Example:
        enc = EncryptionService(data_dir="/var/db")
        enc.create_key("my-key")
        ct = enc.encrypt(b"sensitive data", "my-key")
        assert enc.decrypt(ct) == b"sensitive data"
    """

    def __init__(
        self,
        master_key: Optional[bytes] = None,
        data_dir: Optional[str] = None,
    ) -> None:
        """Initialize encryption service.

        Args:
            master_key: 32-byte master key.  Overrides env var and key file.
            data_dir: Directory for the key file and key-check file.

        Raises:
            EncryptionError: If the key is malformed, the key file is missing
                while a key-check exists, or the key does not match it.
        """
        self._data_dir = data_dir
        self._master_key = self._resolve_master_key(master_key, data_dir)
        self._keys: Dict[str, EncryptionKey] = {}
        # Superseded versions per key id (AUD27-7): kept apart from
        # ``_keys`` so a user key id such as ``k_v1`` never collides with a
        # rotation alias, and destroy_key can wipe every version.
        self._old_versions: Dict[str, Dict[int, EncryptionKey]] = {}
        self._column_keys: Dict[Tuple[str, str], str] = {}
        self._default_key_id: Optional[str] = None

    # ------------------------------------------------------------------
    # Master key management
    # ------------------------------------------------------------------

    @staticmethod
    def _parse_key_text(text: str, source: str) -> bytes:
        text = text.strip()
        try:
            if len(text) == 2 * KEY_SIZE:
                key = bytes.fromhex(text)
            else:
                key = base64.b64decode(text, validate=True)
        except Exception as e:
            raise EncryptionError(f"Malformed encryption key in {source}: {e}")
        if len(key) != KEY_SIZE:
            raise EncryptionError(
                f"Encryption key in {source} must be {KEY_SIZE} bytes, got {len(key)}")
        return key

    @staticmethod
    def _fingerprint(master_key: bytes) -> str:
        return hmac_mod.new(master_key, b"dbenc-keycheck-v1",
                            hashlib.sha256).hexdigest()

    @staticmethod
    def _write_new_file(path: str, data: bytes) -> None:
        """Create ``path`` exclusively with mode 0600 and fsync it + its dir."""
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        try:
            os.write(fd, data)
            os.fsync(fd)
        finally:
            os.close(fd)
        try:
            dfd = os.open(os.path.dirname(path) or ".", os.O_RDONLY)
            try:
                os.fsync(dfd)
            finally:
                os.close(dfd)
        except OSError:
            pass

    def _resolve_master_key(
        self, master_key: Optional[bytes], data_dir: Optional[str]
    ) -> bytes:
        if master_key is not None:
            if not isinstance(master_key, (bytes, bytearray)) or len(master_key) != KEY_SIZE:
                raise EncryptionError(f"master_key must be {KEY_SIZE} bytes")
            key = bytes(master_key)
        elif os.environ.get(KEY_ENV_VAR):
            key = self._parse_key_text(os.environ[KEY_ENV_VAR], KEY_ENV_VAR)
        elif data_dir is not None:
            key = self._load_or_create_key_file(data_dir)
        else:
            warnings.warn(
                "EncryptionService: no master key, DB_ENCRYPTION_KEY or data_dir; "
                "using an ephemeral key. Data encrypted with it is lost when "
                "this instance is discarded.", RuntimeWarning, stacklevel=3)
            return secrets.token_bytes(KEY_SIZE)

        if data_dir is not None:
            self._check_or_record_fingerprint(key, data_dir)
        return key

    def _load_or_create_key_file(self, data_dir: str) -> bytes:
        os.makedirs(data_dir, exist_ok=True)
        key_path = os.path.join(data_dir, KEY_FILE_NAME)
        check_path = os.path.join(data_dir, KEY_CHECK_FILE_NAME)
        if os.path.exists(key_path):
            with open(key_path, "r", encoding="ascii") as f:
                return self._parse_key_text(f.read(), key_path)
        if os.path.exists(check_path):
            raise EncryptionError(
                f"Encryption key file {key_path} is missing but {check_path} "
                f"exists: encrypted data may exist. Restore the key or set "
                f"{KEY_ENV_VAR}; refusing to generate a new key.")
        key = secrets.token_bytes(KEY_SIZE)
        self._write_new_file(key_path, key.hex().encode("ascii") + b"\n")
        return key

    def _check_or_record_fingerprint(self, key: bytes, data_dir: str) -> None:
        os.makedirs(data_dir, exist_ok=True)
        check_path = os.path.join(data_dir, KEY_CHECK_FILE_NAME)
        fp = self._fingerprint(key)
        if os.path.exists(check_path):
            with open(check_path, "r", encoding="ascii") as f:
                stored = f.read().strip()
            if not hmac_mod.compare_digest(stored, fp):
                raise EncryptionError(
                    f"Encryption key does not match {check_path}: wrong key")
        else:
            self._write_new_file(check_path, fp.encode("ascii") + b"\n")

    def _derive_key_material(self, key_id: str, version: int) -> bytes:
        info = b"dbenc-named-key|" + key_id.encode("utf-8") + b"|" + str(version).encode()
        return hmac_mod.new(self._master_key, info, hashlib.sha256).digest()

    # ------------------------------------------------------------------
    # Named keys
    # ------------------------------------------------------------------

    def create_key(
        self,
        key_id: str,
        algorithm: EncryptionAlgorithm = EncryptionAlgorithm.HMAC_SHA256_CTR_ETM,
        expires_at: Optional[datetime] = None
    ) -> EncryptionKey:
        """Register a named key (material derived from the master key).

        Args:
            key_id: Unique key identifier (at most 255 UTF-8 bytes)
            algorithm: Encryption construction (only one exists)
            expires_at: Optional expiration time

        Returns:
            Created encryption key

        Raises:
            ValueError: If key_id already exists or is too long
        """
        if key_id in self._keys:
            raise ValueError(f"Key {key_id} already exists")
        if not key_id or len(key_id.encode("utf-8")) > 255:
            raise ValueError("key_id must be 1-255 UTF-8 bytes")

        key = EncryptionKey(
            key_id=key_id,
            algorithm=algorithm,
            created_at=datetime.utcnow(),
            status=KeyStatus.ACTIVE,
            expires_at=expires_at,
            _key_material=self._derive_key_material(key_id, 1),
        )
        self._keys[key_id] = key
        if self._default_key_id is None:
            self._default_key_id = key_id
        return key

    def get_key(self, key_id: str) -> Optional[EncryptionKey]:
        """Get key metadata (not key material).

        Args:
            key_id: Key identifier

        Returns:
            Key metadata or None
        """
        key = self._keys.get(key_id)
        if key:
            return EncryptionKey(
                key_id=key.key_id,
                algorithm=key.algorithm,
                created_at=key.created_at,
                status=key.status,
                version=key.version,
                expires_at=key.expires_at,
                metadata=key.metadata.copy(),
            )
        return None

    def rotate_key(self, key_id: str) -> EncryptionKey:
        """Rotate a key: new encryptions use version+1, old versions still decrypt.

        Note: the current version number is held in memory only; after a
        restart, ``create_key`` starts again at version 1 (old ciphertexts
        still decrypt because each carries its version in the header).

        Args:
            key_id: Key to rotate

        Returns:
            New key version

        Raises:
            ValueError: If key doesn't exist
        """
        if key_id not in self._keys:
            raise ValueError(f"Key {key_id} not found")

        old_key = self._keys[key_id]
        if old_key.status != KeyStatus.ACTIVE:
            # AUD27-7: rotating must not re-activate a RETIRED/DESTROYED key.
            raise EncryptionError(
                f"Key {key_id} is {old_key.status.value}; only an active key "
                f"can be rotated")
        new_version = old_key.version + 1
        if new_version > MAX_KEY_VERSION:
            # The header stores the version as u16 (AUD27-7).
            raise EncryptionError(
                f"Key {key_id} reached the maximum version {MAX_KEY_VERSION}")
        old_key.status = KeyStatus.ROTATING
        new_key = EncryptionKey(
            key_id=key_id,
            algorithm=old_key.algorithm,
            created_at=datetime.utcnow(),
            status=KeyStatus.ACTIVE,
            version=new_version,
            expires_at=old_key.expires_at,
            metadata=old_key.metadata.copy(),
            _key_material=self._derive_key_material(key_id, new_version),
        )
        self._old_versions.setdefault(key_id, {})[old_key.version] = old_key
        self._keys[key_id] = new_key
        return new_key

    def retire_key(self, key_id: str) -> bool:
        """Retire a key (no new encryptions; decryption still allowed).

        Args:
            key_id: Key to retire

        Returns:
            True if key was retired
        """
        if key_id not in self._keys:
            return False
        self._keys[key_id].status = KeyStatus.RETIRED
        return True

    def destroy_key(self, key_id: str) -> bool:
        """Mark a key destroyed in this instance; it can no longer be used.

        Because named keys are derived from the master key, this is not
        cryptographic erasure: the same master key can re-derive it.

        Args:
            key_id: Key to destroy

        Returns:
            True if key was destroyed
        """
        if key_id not in self._keys:
            return False
        key = self._keys[key_id]
        key.status = KeyStatus.DESTROYED
        key._key_material = bytes(KEY_SIZE)
        # AUD27-7: every superseded version goes too, so old ciphertext no
        # longer decrypts (and is not re-derived: the current key is
        # DESTROYED, see _lookup_decrypt_key).
        for old in self._old_versions.get(key_id, {}).values():
            old.status = KeyStatus.DESTROYED
            old._key_material = bytes(KEY_SIZE)
        return True

    # ------------------------------------------------------------------
    # Encrypt / decrypt
    # ------------------------------------------------------------------

    def encrypt(
        self,
        plaintext: bytes,
        key_id: Optional[str] = None
    ) -> bytes:
        """Encrypt data.

        Args:
            plaintext: Data to encrypt
            key_id: Key to use (default if not specified)

        Returns:
            header || nonce || ciphertext || tag (see module docstring)

        Raises:
            ValueError: If key not found, not active or expired
        """
        if not isinstance(plaintext, (bytes, bytearray)):
            raise TypeError("plaintext must be bytes")
        key_id = key_id or self._default_key_id
        if not key_id:
            raise EncryptionError("No encryption key specified")
        key = self._keys.get(key_id)
        if not key:
            raise EncryptionError(f"Key {key_id} not found")
        if key.status != KeyStatus.ACTIVE:
            raise EncryptionError(f"Key {key_id} is not active")
        if key.expires_at and datetime.utcnow() > key.expires_at:
            raise EncryptionError(f"Key {key_id} has expired")

        key_id_bytes = key_id.encode("utf-8")
        header = (MAGIC + struct.pack(">BHB", FORMAT_VERSION, key.version,
                                      len(key_id_bytes)) + key_id_bytes)
        nonce = secrets.token_bytes(NONCE_SIZE)
        enc_key, mac_key = self._derive_subkeys(key._key_material, nonce)
        ciphertext = self._keystream_xor(bytes(plaintext), enc_key, nonce)
        tag = self._compute_tag(header + nonce + ciphertext, mac_key)
        return header + nonce + ciphertext + tag

    def _lookup_decrypt_key(self, key_id: str, version: int) -> EncryptionKey:
        key = self._keys.get(key_id)
        if key is not None and key.status == KeyStatus.DESTROYED:
            raise EncryptionError(f"Key {key_id} has been destroyed")
        if key is not None and key.version != version:
            key = self._old_versions.get(key_id, {}).get(version)
            if key is None and key_id in self._keys and \
                    self._keys[key_id].status != KeyStatus.DESTROYED:
                # Older version from before a restart: re-derive it.
                base = self._keys[key_id]
                key = EncryptionKey(key_id=key_id, algorithm=base.algorithm,
                                    created_at=base.created_at,
                                    status=KeyStatus.RETIRED, version=version,
                                    _key_material=self._derive_key_material(key_id, version))
        if key is None:
            raise EncryptionError(f"Key {key_id} (v{version}) not found")
        if key.status == KeyStatus.DESTROYED:
            raise EncryptionError(f"Key {key_id} has been destroyed")
        return key

    def decrypt(
        self,
        ciphertext: bytes,
        key_id: Optional[str] = None
    ) -> bytes:
        """Verify and decrypt data.

        Args:
            ciphertext: Output of ``encrypt``
            key_id: Expected key id; must match the embedded one if given

        Returns:
            Decrypted data

        Raises:
            EncryptionError: Malformed input, unknown key, wrong key or
                tampering (MAC mismatch, checked in constant time)
        """
        data = bytes(ciphertext)
        fixed = len(MAGIC) + 4
        if len(data) < fixed + NONCE_SIZE + TAG_SIZE or data[:len(MAGIC)] != MAGIC:
            raise EncryptionError("Decryption failed: malformed ciphertext")
        fmt, version, id_len = struct.unpack(">BHB", data[len(MAGIC):fixed])
        if fmt != FORMAT_VERSION:
            raise EncryptionError(f"Decryption failed: unsupported format {fmt}")
        hdr_end = fixed + id_len
        if len(data) < hdr_end + NONCE_SIZE + TAG_SIZE:
            raise EncryptionError("Decryption failed: malformed ciphertext")
        try:
            embedded_key_id = data[fixed:hdr_end].decode("utf-8")
        except UnicodeDecodeError:
            raise EncryptionError("Decryption failed: malformed key id")
        if key_id is not None and key_id != embedded_key_id:
            raise EncryptionError(
                f"Decryption failed: ciphertext is for key {embedded_key_id!r}, not {key_id!r}")

        key = self._lookup_decrypt_key(embedded_key_id, version)
        nonce = data[hdr_end:hdr_end + NONCE_SIZE]
        body = data[hdr_end + NONCE_SIZE:-TAG_SIZE]
        tag = data[-TAG_SIZE:]
        enc_key, mac_key = self._derive_subkeys(key._key_material, nonce)
        expected = self._compute_tag(data[:-TAG_SIZE], mac_key)
        if not hmac_mod.compare_digest(tag, expected):
            raise EncryptionError(
                "Decryption failed: authentication failed (tampered data or wrong key)")
        return self._keystream_xor(body, enc_key, nonce)

    def _derive_subkeys(self, key_material: bytes, nonce: bytes) -> Tuple[bytes, bytes]:
        """HKDF-style extract (salt=nonce) + expand into (enc_key, mac_key)."""
        prk = hmac_mod.new(nonce, key_material, hashlib.sha256).digest()
        enc_key = hmac_mod.new(prk, b"dbenc-enc\x01", hashlib.sha256).digest()
        mac_key = hmac_mod.new(prk, b"dbenc-mac\x01", hashlib.sha256).digest()
        return enc_key, mac_key

    def _keystream_xor(self, data: bytes, key: bytes, nonce: bytes) -> bytes:
        """XOR data with HMAC-SHA256(key, nonce || counter) blocks (CTR style).

        Encryption and decryption are the same operation.
        """
        if not data:
            return b""
        blocks = []
        for counter in range((len(data) + 31) // 32):
            blocks.append(hmac_mod.new(key, nonce + struct.pack(">Q", counter),
                                       hashlib.sha256).digest())
        stream = b"".join(blocks)[:len(data)]
        n = len(data)
        return (int.from_bytes(data, "big") ^ int.from_bytes(stream, "big")).to_bytes(n, "big")

    def _compute_tag(self, authenticated: bytes, mac_key: bytes) -> bytes:
        """HMAC-SHA256 tag over header || nonce || ciphertext."""
        return hmac_mod.new(mac_key, authenticated, hashlib.sha256).digest()

    def encrypt_value(
        self,
        value: Any,
        key_id: Optional[str] = None
    ) -> str:
        """Encrypt a column value.

        Args:
            value: Value to encrypt
            key_id: Key to use

        Returns:
            Base64-encoded encrypted value
        """
        if value is None:
            return None

        plaintext = str(value).encode('utf-8')
        ciphertext = self.encrypt(plaintext, key_id)
        return base64.b64encode(ciphertext).decode('ascii')

    def decrypt_value(
        self,
        encrypted: str,
        key_id: Optional[str] = None
    ) -> str:
        """Decrypt a column value.

        Args:
            encrypted: Base64-encoded encrypted value
            key_id: Key to use

        Returns:
            Decrypted value as string
        """
        if encrypted is None:
            return None

        ciphertext = base64.b64decode(encrypted.encode('ascii'))
        plaintext = self.decrypt(ciphertext, key_id)
        return plaintext.decode('utf-8')

    def configure_column_encryption(
        self,
        table: str,
        column: str,
        key_id: str
    ) -> None:
        """Configure encryption for a column.

        Args:
            table: Table name
            column: Column name
            key_id: Encryption key to use
        """
        if key_id not in self._keys:
            raise ValueError(f"Key {key_id} not found")

        self._column_keys[(table, column)] = key_id

    def get_column_key(
        self,
        table: str,
        column: str
    ) -> Optional[str]:
        """Get encryption key for a column.

        Args:
            table: Table name
            column: Column name

        Returns:
            Key ID or None
        """
        return self._column_keys.get((table, column))

    def encrypt_row(
        self,
        table: str,
        row: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Encrypt configured columns in a row.

        Args:
            table: Table name
            row: Row data

        Returns:
            Row with encrypted columns
        """
        result = row.copy()

        for column, value in row.items():
            key_id = self._column_keys.get((table, column))
            if key_id and value is not None:
                result[column] = self.encrypt_value(value, key_id)

        return result

    def decrypt_row(
        self,
        table: str,
        row: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Decrypt configured columns in a row.

        Args:
            table: Table name
            row: Row data

        Returns:
            Row with decrypted columns
        """
        result = row.copy()

        for column, value in row.items():
            key_id = self._column_keys.get((table, column))
            if key_id and value is not None:
                # Raises EncryptionError on tamper / wrong key.
                result[column] = self.decrypt_value(value, key_id)

        return result

    def set_default_key(self, key_id: str) -> None:
        """Set the default encryption key.

        Args:
            key_id: Key to use as default
        """
        if key_id not in self._keys:
            raise ValueError(f"Key {key_id} not found")
        self._default_key_id = key_id

    def list_keys(self) -> List[EncryptionKey]:
        """List all encryption keys (metadata only).

        Returns:
            List of key metadata
        """
        return [self.get_key(k) for k in self._keys.keys()]

    def get_stats(self) -> Dict[str, Any]:
        """Get encryption service statistics.

        Returns:
            Statistics dict
        """
        key_statuses = {}
        for key in self._keys.values():
            status = key.status.value
            key_statuses[status] = key_statuses.get(status, 0) + 1

        return {
            "total_keys": len(self._keys),
            "key_statuses": key_statuses,
            "encrypted_columns": len(self._column_keys),
            "default_key": self._default_key_id,
        }


def hash_password(password: str, salt: Optional[bytes] = None) -> Tuple[bytes, bytes]:
    """Hash a password using PBKDF2.

    Args:
        password: Password to hash
        salt: Optional salt (generated if not provided)

    Returns:
        Tuple of (hash, salt)
    """
    if salt is None:
        salt = secrets.token_bytes(16)

    hash_bytes = hashlib.pbkdf2_hmac(
        'sha256',
        password.encode('utf-8'),
        salt,
        iterations=600000,
        dklen=32
    )

    return hash_bytes, salt


def verify_password(password: str, hash_bytes: bytes, salt: bytes) -> bool:
    """Verify a password against stored hash.

    Args:
        password: Password to verify
        hash_bytes: Stored hash
        salt: Salt used for hashing

    Returns:
        True if password matches
    """
    computed_hash, _ = hash_password(password, salt)
    return hmac_mod.compare_digest(computed_hash, hash_bytes)
