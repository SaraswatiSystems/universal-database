"""
Credential stores for SCRAM-SHA-256 authentication.

Stores hold ScramVerifiers only, never passwords.
"""

from abc import ABC, abstractmethod
from typing import Dict, Optional
import threading

from ..protocol.scram import ScramVerifier, derive_verifier, DEFAULT_ITERATIONS


class ICredentialStore(ABC):
    """Source of SCRAM verifiers."""

    @abstractmethod
    def get_scram_verifier(self, user: str) -> Optional[ScramVerifier]:
        """Return the verifier for ``user``, or None if the user is unknown."""


class InMemoryCredentialStore(ICredentialStore):
    """Thread-safe in-memory verifier store."""

    def __init__(self, iterations: int = DEFAULT_ITERATIONS) -> None:
        self._iterations = iterations
        self._users: Dict[str, ScramVerifier] = {}
        self._lock = threading.Lock()

    @property
    def iterations(self) -> int:
        """Iteration count used for new users (and fake salts)."""
        return self._iterations

    def add_user(self, user: str, password: str) -> None:
        """Add or replace a user; only the derived verifier is kept."""
        verifier = derive_verifier(password, iterations=self._iterations)
        with self._lock:
            self._users[user] = verifier

    def remove_user(self, user: str) -> bool:
        """Remove a user. Returns True if it existed."""
        with self._lock:
            return self._users.pop(user, None) is not None

    def get_scram_verifier(self, user: str) -> Optional[ScramVerifier]:
        """Return the verifier for ``user``, or None."""
        with self._lock:
            return self._users.get(user)
