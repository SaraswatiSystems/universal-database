"""UI2-SCH: run a background job as the asset owner's session identity.

``resolve_owner`` builds the owner's ``Principal`` from the live account
(fail closed: no user store, missing, disabled, agent or any lookup error
refuses). ``run_as`` binds it for one block and refuses nesting, so a job can
never inherit or stack another identity.
"""

import contextlib
from typing import Any, Iterator

from services.data_plane.optional.security.context import (
    Principal, bind_principal, current_principal)

REASONS = ('missing', 'disabled', 'agent', 'no_user_store', 'unknown')


class RunAsRefused(PermissionError):
    """The owner cannot be run as; ``reason`` is one of ``REASONS``."""

    def __init__(self, reason: str, owner: Any = None) -> None:
        super().__init__(f"run_as refused: {reason}")
        self.reason = reason
        self.owner = owner


def _is_agent_user(db: Any, owner: str) -> bool:
    for rec in db.agent_list():
        if isinstance(rec, dict) and rec.get('user') == owner:
            return True
    return False


def resolve_owner(db: Any, owner: str) -> Principal:
    """Return the Principal for ``owner`` from the live user store.

    Roles are the account's roles plus ``superuser`` for a superuser (as
    ``DatabaseEngine.service_account_principal``); attributes come from
    ``db.security_principal_for``. Runs trusted (``bind_principal(None)``).

    Raises:
        RunAsRefused: reason 'no_user_store', 'missing', 'disabled', 'agent'
            or 'unknown' (any other error; fail closed).
    """
    if not isinstance(owner, str) or not owner:
        raise RunAsRefused('missing', owner)
    try:
        with bind_principal(None):
            um = getattr(db._registry, 'user_manager', None)
            if not um:
                raise RunAsRefused('no_user_store', owner)
            u = um.get_user(owner)
            if u is None:
                raise RunAsRefused('missing', owner)
            if not u.is_active:
                raise RunAsRefused('disabled', owner)
            attrs = getattr(u, 'attributes', None) or {}
            if attrs.get('type') == 'agent' or _is_agent_user(db, owner):
                raise RunAsRefused('agent', owner)
            roles = set(u.roles)
            if u.is_superuser:
                roles.add('superuser')
            try:
                sp = db.security_principal_for(owner)
            except PermissionError as exc:
                if 'disabled' in str(exc):
                    raise RunAsRefused('disabled', owner) from None
                raise
            sattrs = dict(getattr(sp, 'attributes', None) or {})
            return Principal(owner, frozenset(roles), sattrs)
    except RunAsRefused:
        raise
    except Exception:  # noqa: BLE001 - fail closed, never leak the cause
        raise RunAsRefused('unknown', owner) from None


@contextlib.contextmanager
def run_as(db: Any, owner: str) -> Iterator[Principal]:
    """Bind ``owner``'s principal for the block (no nesting).

    Raises:
        RuntimeError: a principal is already bound in this context.
        RunAsRefused: see ``resolve_owner``.
    """
    if current_principal() is not None:
        raise RuntimeError("run_as: a principal is already bound (nesting refused)")
    p = resolve_owner(db, owner)
    with bind_principal(p):
        yield p
