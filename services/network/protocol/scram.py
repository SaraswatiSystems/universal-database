"""
SCRAM-SHA-256 primitives (RFC 5802 / RFC 7677), stdlib only.

The password never crosses the wire: the client proves knowledge of it with
``ClientKey XOR HMAC(StoredKey, AuthMessage)`` and the server proves it holds
the verifier with ``HMAC(ServerKey, AuthMessage)``.
"""

from dataclasses import dataclass
from typing import Optional
import base64
import hashlib
import hmac
import secrets

DEFAULT_ITERATIONS = 4096
MIN_ITERATIONS = 4096
CHANNEL_BINDING = "c=biws"  # base64("n,,"): no channel binding


@dataclass(frozen=True)
class ScramVerifier:
    """Server-side stored credential (never contains the password)."""
    salt: bytes
    iterations: int
    stored_key: bytes
    server_key: bytes


def _hmac(key: bytes, msg: bytes) -> bytes:
    return hmac.new(key, msg, hashlib.sha256).digest()


def _xor(a: bytes, b: bytes) -> bytes:
    return bytes(x ^ y for x, y in zip(a, b))


def b64e(data: bytes) -> str:
    """Base64-encode bytes to str."""
    return base64.b64encode(data).decode("ascii")


def b64d(data: str) -> bytes:
    """Strictly base64-decode str to bytes (raises ValueError)."""
    return base64.b64decode(data.encode("ascii"), validate=True)


def salted_password(password: str, salt: bytes, iterations: int) -> bytes:
    """SaltedPassword = PBKDF2-HMAC-SHA256(password, salt, i)."""
    return hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt, iterations)


def derive_verifier(password: str, salt: Optional[bytes] = None,
                    iterations: int = DEFAULT_ITERATIONS) -> ScramVerifier:
    """Derive the stored verifier for a password.

    Raises:
        ValueError: If iterations is below MIN_ITERATIONS.
    """
    if iterations < MIN_ITERATIONS:
        raise ValueError(f"iterations must be >= {MIN_ITERATIONS}")
    salt = salt if salt is not None else secrets.token_bytes(16)
    sp = salted_password(password, salt, iterations)
    client_key = _hmac(sp, b"Client Key")
    return ScramVerifier(salt, iterations, hashlib.sha256(client_key).digest(),
                         _hmac(sp, b"Server Key"))


def client_first_bare(user: str, cnonce: str) -> str:
    """client-first-message-bare (user names escaped per RFC 5802)."""
    return f"n={user.replace('=', '=3D').replace(',', '=2C')},r={cnonce}"


def server_first(nonce: str, salt: bytes, iterations: int) -> str:
    """server-first-message."""
    return f"r={nonce},s={b64e(salt)},i={iterations}"


def client_final_without_proof(nonce: str) -> str:
    """client-final-message-without-proof."""
    return f"{CHANNEL_BINDING},r={nonce}"


def auth_message(user: str, cnonce: str, nonce: str, salt: bytes, iterations: int) -> str:
    """AuthMessage = client-first-bare , server-first , client-final-without-proof."""
    return ",".join((client_first_bare(user, cnonce), server_first(nonce, salt, iterations),
                     client_final_without_proof(nonce)))


def client_proof(password: str, salt: bytes, iterations: int, auth_msg: str) -> bytes:
    """Client side: ClientProof = ClientKey XOR HMAC(StoredKey, AuthMessage)."""
    sp = salted_password(password, salt, iterations)
    client_key = _hmac(sp, b"Client Key")
    stored_key = hashlib.sha256(client_key).digest()
    return _xor(client_key, _hmac(stored_key, auth_msg.encode("utf-8")))


def client_server_signature(password: str, salt: bytes, iterations: int, auth_msg: str) -> bytes:
    """Client side: expected ServerSignature computed from the password."""
    sp = salted_password(password, salt, iterations)
    return _hmac(_hmac(sp, b"Server Key"), auth_msg.encode("utf-8"))


def verify_proof(verifier: ScramVerifier, auth_msg: str, proof: bytes) -> bool:
    """Server side: recover ClientKey from the proof and check H(ClientKey) == StoredKey."""
    if len(proof) != hashlib.sha256().digest_size:
        return False
    sig = _hmac(verifier.stored_key, auth_msg.encode("utf-8"))
    client_key = _xor(proof, sig)
    return hmac.compare_digest(hashlib.sha256(client_key).digest(), verifier.stored_key)


def server_signature(verifier: ScramVerifier, auth_msg: str) -> bytes:
    """Server side: ServerSignature = HMAC(ServerKey, AuthMessage)."""
    return _hmac(verifier.server_key, auth_msg.encode("utf-8"))


def signatures_equal(a: bytes, b: bytes) -> bool:
    """Constant-time comparison."""
    return hmac.compare_digest(a, b)
