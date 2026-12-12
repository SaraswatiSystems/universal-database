"""Session identity for the security gate.

The current caller is held in a ContextVar so concurrent threads and
asyncio tasks each see their own principal. ``None`` means *trusted*:
an embedded caller that bound no principal bypasses RLS and masking.
"""

from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import Any, Dict, FrozenSet, Iterable, Iterator, Mapping, Optional


@dataclass(frozen=True)
class Principal:
    """An authenticated caller. Roles and attributes are snapshotted at
    construction, so later role changes never alter a bound principal."""

    user: str
    roles: FrozenSet[str] = field(default_factory=frozenset)
    attributes: Mapping[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if not isinstance(self.user, str) or not self.user:
            raise ValueError("Principal.user must be a non-empty string")
        object.__setattr__(self, "roles", frozenset(self.roles))
        object.__setattr__(self, "attributes",
                           MappingProxyType(dict(self.attributes)))

    def has_role(self, role: str) -> bool:
        """Return True if the principal holds ``role``."""
        return role in self.roles


_CURRENT: ContextVar[Optional[Principal]] = ContextVar(
    "db_current_principal", default=None)


def current_principal() -> Optional[Principal]:
    """Return the principal bound in this context, or None (trusted)."""
    return _CURRENT.get()


@contextmanager
def bind_principal(principal: Optional[Principal]) -> Iterator[Optional[Principal]]:
    """Bind ``principal`` for the duration of the ``with`` block.

    Binding None explicitly restores trusted mode inside the block.
    """
    if principal is not None and not isinstance(principal, Principal):
        raise TypeError("bind_principal expects a Principal or None")
    token = _CURRENT.set(principal)
    try:
        yield principal
    finally:
        _CURRENT.reset(token)


def as_user(user: str, roles: Iterable[str] = (),
            attributes: Optional[Dict[str, Any]] = None):
    """Shorthand: ``with as_user("alice", ["analyst"]):`` binds a new Principal."""
    return bind_principal(Principal(user, frozenset(roles), dict(attributes or {})))


__all__ = ["Principal", "current_principal", "bind_principal", "as_user"]
