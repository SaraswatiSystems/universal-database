"""
User and Role Management - Phase 21

Implements user authentication, role management, and privilege handling.
"""

import dataclasses
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Set
from datetime import datetime
import threading
import hashlib
import hmac
import logging
import os
import secrets
import time

from .interface import (
    IUserManager, IRoleManager, User, Role, Privilege
)
from ..security.context import current_principal


logger = logging.getLogger(__name__)

PBKDF2_ITERATIONS = 600_000
_PBKDF2_PREFIX = "pbkdf2_sha256"
_MAX_TRACKED_KEYS = 10_000
MAX_LOCKOUT_SECONDS = 3600.0


SYSTEM_GRANTOR = "system"

# AUD14-11: role hierarchy / size caps (fail closed with RoleLimitError).
MAX_ROLES = 10_000
MAX_ROLE_PRIVILEGES = 4096          # (object, privilege) pairs per role
MAX_ROLE_INHERITANCE_DEPTH = 32     # parent edges from a role to its root
MAX_ROLE_MEMBERS = 10_000           # direct members (users or roles) per role


class RoleLimitError(ValueError):
    """A role operation would exceed a cap, create an inheritance cycle,
    or a stored hierarchy cannot be resolved within the caps (AUD14-11).
    Never resolved by granting more: reads raise / deny."""

"""Reserved bootstrap actor/grantor that is always allowed to grant.

It is not a user account and cannot log in; it exists so that internal setup
code can seed roles and privileges before any superuser acts. Do not expose it
to untrusted callers (never forward a client-supplied actor verbatim).
The username is reserved (AUD14-7): no account may be created or loaded
under it, case-insensitively, so a real user can never act as it.
"""

PRIVILEGED_ROLES = frozenset({'admin', 'superuser'})
"""Roles that confer administrative power; granting them needs an authorised
actor (AUD14-7)."""


def is_reserved_username(username: Any) -> bool:
    """True if ``username`` is the reserved SYSTEM_GRANTOR name (any case)."""
    return (isinstance(username, str)
            and username.strip().casefold() == SYSTEM_GRANTOR)


def _principal_is_admin(user_manager: Optional['UserManager'] = None
                        ) -> Optional[bool]:
    """None if no principal is bound (trusted embedded caller), otherwise
    whether the bound principal is an admin *right now*.

    AUD14-7 round 2: a Principal's roles are a snapshot taken at login, so
    they are not trusted here. The principal is resolved against the live
    account in ``user_manager``: a missing, inactive or no-longer-admin
    account is refused, and with no user manager to check against the answer
    is False (fail closed).
    """
    p = current_principal()
    if p is None:
        return None
    if user_manager is None:
        return False
    with user_manager._lock:
        return user_manager._is_active_admin(p.user)


def authorize_admin_actor(user_manager: Optional['UserManager'],
                          actor: Optional[str], what: str,
                          allow_trusted_default: bool = True) -> None:
    """Shared AUD14-7 actor check for user/role/ACL mutators.

    Rules (same as ``UserManager._authorize_role_change``):
      * ``actor == SYSTEM_GRANTOR`` -> allowed (internal bootstrap).
      * an explicit actor must be an active user who is a superuser or holds
        the ``admin`` role; with no user manager to check against it is
        refused (fail closed).
      * ``actor is None`` (backward-compatible default for in-process
        callers such as the engine facade, which admin-gates these methods
        itself): if a security principal is bound it must hold an
        admin/superuser role; if none is bound the caller is the trusted
        embedded caller and is allowed only when ``allow_trusted_default``.

    Raises:
        PermissionError: if the actor is not authorised.
    """
    if actor is None:
        bound_admin = _principal_is_admin(user_manager)
        if bound_admin is True:
            return
        if bound_admin is None and allow_trusted_default:
            return
        raise PermissionError(
            f"{what} requires an authorised actor (superuser or admin role)")
    if not isinstance(actor, str):
        raise PermissionError(f"{what}: actor must be a username string")
    if actor == SYSTEM_GRANTOR:
        return
    if user_manager is None:
        raise PermissionError(
            f"{what}: cannot verify actor '{actor}' (no user manager bound)")
    user_manager._authorize_role_change(actor)


class PasswordChangeRequired(PermissionError):
    """Raised by authenticate() when the password is correct but must be changed."""


def _hash_password(password: str, salt: Optional[str] = None) -> tuple:
    """Hash password with PBKDF2-SHA256 (600k iterations, 16-byte salt).

    Returns:
        ("pbkdf2_sha256$<iters>$<salt_hex>$<hash_hex>", salt_hex)
    """
    if salt is None:
        salt = secrets.token_hex(16)
    digest = hashlib.pbkdf2_hmac(
        'sha256', password.encode('utf-8'), bytes.fromhex(salt), PBKDF2_ITERATIONS
    ).hex()
    return f"{_PBKDF2_PREFIX}${PBKDF2_ITERATIONS}${salt}${digest}", salt


def _needs_rehash(password_hash: str) -> bool:
    """True for legacy single-round SHA-256 hashes or lower work factors."""
    return not password_hash.startswith(f"{_PBKDF2_PREFIX}${PBKDF2_ITERATIONS}$")


def _verify_password(password: str, password_hash: str) -> bool:
    """Verify password against hash in constant time.

    Accepts the current PBKDF2 format and the legacy ``salt$sha256(salt+pw)``
    format (so existing hashes can be migrated on next successful login).
    """
    parts = password_hash.split('$')
    try:
        if len(parts) == 4 and parts[0] == _PBKDF2_PREFIX:
            computed = hashlib.pbkdf2_hmac(
                'sha256', password.encode('utf-8'),
                bytes.fromhex(parts[2]), int(parts[1])
            ).hex()
            return hmac.compare_digest(computed, parts[3])
        if len(parts) == 2:
            salt, stored_hash = parts
            computed = hashlib.sha256((salt + password).encode()).hexdigest()
            return hmac.compare_digest(computed, stored_hash)
    except (ValueError, TypeError):
        return False
    return False


# AUD14-8: fixed-salt dummy hash verified for unknown, inactive and locked
# accounts so every authenticate() call costs exactly one PBKDF2 run at the
# current work factor (no user-enumeration timing oracle). Built lazily once.
_DUMMY_SALT_HEX = "00" * 16
_dummy_hash: Optional[str] = None
_dummy_lock = threading.Lock()


def _dummy_password_hash() -> str:
    """Return the cached dummy PBKDF2 hash (fixed salt, current iterations)."""
    global _dummy_hash
    with _dummy_lock:
        if (_dummy_hash is None
                or _dummy_hash.split('$')[1] != str(PBKDF2_ITERATIONS)):
            _dummy_hash, _ = _hash_password("aud14-8-dummy", _DUMMY_SALT_HEX)
        return _dummy_hash


class VersionCounter:
    """Thread-safe, monotonically increasing mutation counter.

    Used by the ACL services (AccessControl, RoleManager, UserManager) so a
    security gate can cache ACL decisions keyed on the combined version.
    """

    def __init__(self) -> None:
        self._value = 0
        self._lock = threading.Lock()

    def bump(self) -> int:
        """Increment and return the new value."""
        with self._lock:
            self._value += 1
            return self._value

    @property
    def value(self) -> int:
        """Current value (reads never bump)."""
        return self._value


class UserManager(IUserManager):
    """
    User management service.

    Handles user creation, authentication, and attribute management.
    """

    def __init__(
        self,
        admin_password: Optional[str] = None,
        max_failed_attempts: int = 5,
        lockout_seconds: float = 60.0
    ):
        """
        Args:
            admin_password: Bootstrap superuser password. Falls back to the
                DB_ADMIN_PASSWORD env var; if neither is set a random password
                is generated, logged once as a warning, retrievable once via
                take_bootstrap_password(), and must be changed on first login.
            max_failed_attempts: Failed logins before an account is locked.
            lockout_seconds: How long a locked account stays locked.
        """
        self._users: Dict[str, User] = {}
        self._lock = threading.RLock()
        self._version = VersionCounter()
        self.max_failed_attempts = max_failed_attempts
        # AUD14-8: a lockout must be a bounded throttle, never permanent.
        if (isinstance(lockout_seconds, bool)
                or not isinstance(lockout_seconds, (int, float))
                or not (0 <= lockout_seconds <= MAX_LOCKOUT_SECONDS)):
            raise ValueError(
                f"lockout_seconds must be in [0, {MAX_LOCKOUT_SECONDS}]")
        self.lockout_seconds = float(lockout_seconds)
        self._failed_attempts: Dict[str, int] = {}
        self._locked_until: Dict[str, float] = {}
        # AUD14-8-ENG: per-username aggregate of *sourced* failures. Keyed
        # by existing usernames only (bounded by the user count) and never
        # evicted, so flooding per-source keys cannot reset an account.
        # Reaching the aggregate cap locks the account for every sourced
        # login (bounded by lockout_seconds); source=None in-process logins
        # are not affected, so a remote flood cannot lock out local admin.
        self.aggregate_max_failed_attempts = max(1, max_failed_attempts) * 10
        self._agg_failures: Dict[str, int] = {}
        self._agg_locked_until: Dict[str, float] = {}
        self._bootstrap_password: Optional[str] = None

        self._create_default_admin(admin_password)

    def _create_default_admin(self, admin_password: Optional[str] = None) -> None:
        """Create the bootstrap superuser (never with a hard-coded password)."""
        if 'admin' in self._users:
            return
        password = admin_password or os.environ.get('DB_ADMIN_PASSWORD')
        must_change = False
        if not password:
            password = secrets.token_urlsafe(18)
            must_change = True
            self._bootstrap_password = password
            logger.warning(
                "No admin password configured (pass admin_password or set "
                "DB_ADMIN_PASSWORD). Generated one-time bootstrap password for "
                "'admin': %s -- it must be changed on first login.", password
            )
        password_hash, _ = _hash_password(password)
        self._users['admin'] = User(
            username='admin',
            password_hash=password_hash,
            is_superuser=True,
            roles={'admin'},
            must_change_password=must_change
        )

    def take_bootstrap_password(self) -> Optional[str]:
        """Return the generated bootstrap admin password once, then forget it."""
        with self._lock:
            pw, self._bootstrap_password = self._bootstrap_password, None
            return pw

    @staticmethod
    def _attempt_key(username: Any, source: Optional[str]) -> Any:
        """Failure-counter key: the username alone, or (username, source)."""
        return username if source is None else (username, source)

    def _key_locked(self, key: Any) -> bool:
        """True if ``key`` is locked; expires stale locks. Lock held."""
        until = self._locked_until.get(key)
        if until is None:
            return False
        if time.monotonic() >= until:
            del self._locked_until[key]
            self._failed_attempts.pop(key, None)
            return False
        return True

    def _agg_locked(self, username: Any) -> bool:
        """True if ``username``'s aggregate (all sources) lock is live. Lock held."""
        until = self._agg_locked_until.get(username)
        if until is None:
            return False
        if time.monotonic() >= until:
            del self._agg_locked_until[username]
            self._agg_failures.pop(username, None)
            return False
        return True

    def is_locked(self, username: str, source: Optional[str] = None) -> bool:
        """True if the account (for ``source``, if given) is locked out."""
        with self._lock:
            return (self._key_locked(self._attempt_key(username, source))
                    or (source is not None and self._agg_locked(username)))

    def _key_user(self, key: Any) -> Any:
        """Username part of a counter key (``name`` or ``(name, source)``)."""
        return key[0] if isinstance(key, tuple) else key

    def _evict_tracked(self, m: Dict[Any, Any]) -> None:
        """Evict one entry at the cap without resetting real accounts.

        Keys for usernames that do not exist are evicted first (oldest
        first), so flooding with made-up names can never reset the failure
        counter or lockout of an existing account (AUD14-8 r2). Only when
        every tracked key belongs to a real account is the oldest dropped.
        """
        for k in m:
            if self._key_user(k) not in self._users:
                del m[k]
                return
        m.pop(next(iter(m)))

    def _record_failure(self, key: Any) -> None:
        """Count a failure for ``key``; lock it for a bounded time at the cap.

        The lockout expiry is set once (attempts while locked are refused
        before reaching here), so it can never be extended indefinitely.
        The counter maps are capped so unknown-key floods cannot grow memory.
        """
        if (key not in self._failed_attempts
                and len(self._failed_attempts) >= _MAX_TRACKED_KEYS):
            self._evict_tracked(self._failed_attempts)
        user = self._key_user(key)
        if isinstance(key, tuple) and isinstance(user, str) and user in self._users:
            agg = self._agg_failures.get(user, 0) + 1
            self._agg_failures[user] = agg
            if agg >= self.aggregate_max_failed_attempts:
                self._agg_failures[user] = 0
                if user not in self._agg_locked_until:
                    self._agg_locked_until[user] = (time.monotonic()
                                                    + self.lockout_seconds)
                    logger.warning("Sourced logins for %r locked for %.0fs "
                                   "after %d failures across sources",
                                   user, self.lockout_seconds, agg)
        count = self._failed_attempts.get(key, 0) + 1
        self._failed_attempts[key] = count
        if count >= self.max_failed_attempts:
            self._failed_attempts[key] = 0
            if (key not in self._locked_until
                    and len(self._locked_until) >= _MAX_TRACKED_KEYS):
                now = time.monotonic()
                for k in [k for k, u in self._locked_until.items() if u <= now]:
                    del self._locked_until[k]
                if len(self._locked_until) >= _MAX_TRACKED_KEYS:
                    self._evict_tracked(self._locked_until)
            self._locked_until[key] = time.monotonic() + self.lockout_seconds
            logger.warning("Login for %r locked for %.0fs after %d failures",
                           key, self.lockout_seconds, count)

    def create_user(
        self,
        username: str,
        password: str,
        is_superuser: Any = False,
        **attributes
    ) -> User:
        """
        Create a new user.

        Args:
            username: Unique username
            password: Plain text password (will be hashed)
            is_superuser: Whether user has superuser privileges
            **attributes: Additional user attributes. Two keys are special:
                ``roles`` (initial roles) and ``actor`` (who creates the
                user). Granting ``is_superuser=True`` or any role in
                PRIVILEGED_ROLES requires an authorised actor (SYSTEM_GRANTOR,
                an active superuser/admin user, or a bound admin principal).

        Returns:
            Created User object

        Raises:
            ValueError: If username already exists, is invalid or reserved
            PermissionError: If a privileged account is requested without an
                authorised actor
        """
        if not username or not password:
            raise ValueError("Username and password are required")

        if len(username) < 3:
            raise ValueError("Username must be at least 3 characters")

        if len(password) < 6:
            raise ValueError("Password must be at least 6 characters")

        if is_reserved_username(username):
            raise ValueError(f"Username '{username}' is reserved")

        actor = attributes.pop('actor', None)
        roles: Set[str] = set(attributes.pop('roles', None) or [])
        if not isinstance(is_superuser, bool):
            # Defensive: callers (e.g. the engine facade) have passed a role
            # list positionally here. Never let a list become a superuser flag.
            if isinstance(is_superuser, (list, tuple, set, frozenset)):
                roles.update(is_superuser)
            is_superuser = False

        with self._lock:
            if is_superuser or (roles & PRIVILEGED_ROLES):
                # AUD14-7: privileged accounts need an explicit, authorised
                # actor (or a bound admin principal); the trusted no-principal
                # default is NOT enough here. Bootstrap uses
                # _create_default_admin or actor=SYSTEM_GRANTOR.
                authorize_admin_actor(self, actor,
                                      "create_user with privileged role",
                                      allow_trusted_default=False)
            elif actor is not None:
                authorize_admin_actor(self, actor, "create_user")
            if username in self._users:
                raise ValueError(f"User '{username}' already exists")

            password_hash, _ = _hash_password(password)

            user = User(
                username=username,
                password_hash=password_hash,
                is_superuser=is_superuser,
                roles=roles,
                attributes=attributes
            )

            self._users[username] = user
            self._version.bump()
            return self._user_copy(user)

    def drop_user(self, username: str, actor: Optional[str] = None) -> bool:
        """
        Drop a user.

        Args:
            username: User to drop
            actor: Who drops the user; same rules as ``alter_user``
                (``authorize_admin_actor``).

        Returns:
            True if dropped, False if not found

        Raises:
            ValueError: If trying to drop the admin user or the last active
                admin
            PermissionError: actor not authorised
        """
        with self._lock:
            authorize_admin_actor(self, actor, "drop_user")
            if username == 'admin':
                raise ValueError("Cannot drop admin user")

            if username in self._users:
                self._guard_last_admin(username, still_admin=False)
                del self._users[username]
                self._version.bump()
                return True
            return False

    def _is_active_admin(self, username: Any) -> bool:
        """True if ``username`` is a live, active superuser/admin-role user."""
        u = self._users.get(username) if isinstance(username, str) else None
        return bool(u is not None and u.is_active
                    and (u.is_superuser or 'admin' in u.roles))

    def _guard_last_admin(self, username: str, still_admin: bool) -> None:
        """AUD14-7: refuse a change that would leave no active admin.

        Must be called with ``self._lock`` held, in the same critical section
        as the mutation, so concurrent removals cannot both pass.
        """
        if still_admin or not self._is_active_admin(username):
            return
        if len(self._active_admins()) <= 1:
            raise ValueError(
                f"Cannot remove admin rights from '{username}': it is the "
                f"last active admin")

    def _active_admins(self) -> Set[str]:
        """Active users with superuser status or the admin role."""
        return {n for n, u in self._users.items()
                if u.is_active and (u.is_superuser or 'admin' in u.roles)}

    def alter_user(self, username: str, *, actor: Optional[str] = None,
                   **changes) -> User:
        """
        Modify user attributes.

        Args:
            username: User to modify
            actor: Who makes the change (AUD14-7). Checked like
                ``add_role``: SYSTEM_GRANTOR, or an active superuser /
                admin-role user. ``None`` is accepted only for in-process
                callers: a bound principal must hold an admin role, and with
                no principal bound the caller is the trusted embedded caller
                (the engine facade relies on this and admin-gates
                ``user_alter`` itself).
            **changes: Attributes to change (is_active, is_superuser,
                attributes, roles). ``is_active``/``is_superuser`` must be
                real bools.

        Returns:
            Modified User object

        Raises:
            ValueError: unknown user, non-bool flags, bad attributes, or a
                change that would leave no active admin
            PermissionError: actor not authorised
        """
        unknown = set(changes) - {'is_active', 'is_superuser', 'attributes',
                                  'roles'}
        if unknown:
            raise ValueError(f"alter_user: unsupported field(s) {sorted(unknown)}")
        for flag in ('is_active', 'is_superuser'):
            if flag in changes and not isinstance(changes[flag], bool):
                raise ValueError(f"alter_user: {flag} must be a bool, got "
                                 f"{type(changes[flag]).__name__}")
        if 'attributes' in changes and not isinstance(changes['attributes'], dict):
            raise ValueError("alter_user: attributes must be a dict")
        new_roles: Optional[Set[str]] = None
        if 'roles' in changes:
            r = changes['roles']
            if isinstance(r, str) or not isinstance(r, (list, tuple, set, frozenset)):
                raise ValueError("alter_user: roles must be a list/set of names")
            if not all(isinstance(x, str) for x in r):
                raise ValueError("alter_user: role names must be strings")
            new_roles = set(r)

        with self._lock:
            authorize_admin_actor(self, actor, "alter_user")
            if username not in self._users:
                raise ValueError(f"User '{username}' not found")

            user = self._users[username]
            if (username == 'admin' and 'is_superuser' in changes
                    and not changes['is_superuser']):
                raise ValueError("Cannot remove superuser from admin")

            new_active = changes.get('is_active', user.is_active)
            new_super = changes.get('is_superuser', user.is_superuser)
            roles_after = new_roles if new_roles is not None else user.roles
            still_admin = new_active and (new_super or 'admin' in roles_after)
            self._guard_last_admin(username, bool(still_admin))

            if 'is_active' in changes:
                user.is_active = changes['is_active']
            if 'is_superuser' in changes:
                user.is_superuser = changes['is_superuser']
            if 'attributes' in changes:
                user.attributes.update(changes['attributes'])
            if new_roles is not None:
                user.roles = new_roles

            if changes.keys() & {'is_active', 'is_superuser', 'roles'}:
                self._version.bump()
            return self._user_copy(user)

    @staticmethod
    def _user_copy(u: Optional[User]) -> Optional[User]:
        """Detached copy (AUD14-10-ENG): mutating it never changes the account."""
        if u is None:
            return None
        import copy
        return dataclasses.replace(u, roles=set(u.roles),
                                   attributes=copy.deepcopy(u.attributes))

    def get_user(self, username: str) -> Optional[User]:
        """Get a copy of a user (use alter_user/add_role to change it)."""
        with self._lock:
            return self._user_copy(self._users.get(username))

    def list_users(self) -> List[User]:
        """List copies of all users."""
        with self._lock:
            return [self._user_copy(u) for u in self._users.values()]

    def authenticate(self, username: str, password: str,
                     source: Optional[str] = None) -> bool:
        """
        Authenticate user credentials.

        Every call runs exactly one PBKDF2 verification at the current work
        factor, whether the user exists, is inactive, locked or not, and all
        digest comparisons are constant time (AUD14-8: no timing oracle).

        Failures are counted per ``(username, source)``. A lockout lasts at
        most ``lockout_seconds`` and is not extended by attempts made while
        locked, so it is a throttle, never a permanent denial of service.
        Passing the client address as ``source`` confines a lockout to that
        client, so a remote attacker cannot lock other clients (including
        the admin) out of an account.

        Args:
            username: Username to authenticate
            password: Plain text password
            source: Optional client identifier (e.g. remote IP) used to key
                the failure counter. ``None`` shares one counter per user.

        Returns:
            True if credentials are valid. False for bad credentials, unknown
            or inactive users, or a (username, source) currently locked out.

        Raises:
            PasswordChangeRequired: Credentials are valid but the account has
                must_change_password set; call change_password() first.
        """
        if not isinstance(password, str):
            password = ""
        key = self._attempt_key(username, source)
        with self._lock:
            user = self._users.get(username) if isinstance(username, str) else None
            usable = user is not None and user.is_active
            locked = self._key_locked(key) or (
                source is not None and self._agg_locked(username))
            stored = user.password_hash if usable else _dummy_password_hash()
            ok = _verify_password(password, stored)
            if not usable:
                return False
            if locked:
                return False
            if not ok:
                self._record_failure(key)
                return False

            self._failed_attempts.pop(key, None)
            self._agg_failures.pop(username, None)
            if _needs_rehash(user.password_hash):
                user.password_hash, _ = _hash_password(password)

            if user.must_change_password:
                raise PasswordChangeRequired(
                    f"User '{username}' must change password before logging in"
                )

            user.last_login = datetime.now()
            return True

    def change_password(
        self,
        username: str,
        new_password: str,
        old_password: Optional[str] = None
    ) -> bool:
        """
        Change user password and clear must_change_password.

        Args:
            username: User whose password to change
            new_password: New plain text password
            old_password: Current password. Required when the account has
                must_change_password set (the forced first-login change).

        Returns:
            True if changed successfully, False if user unknown or
            old_password is wrong.
        """
        if len(new_password) < 6:
            raise ValueError("Password must be at least 6 characters")

        with self._lock:
            if username not in self._users:
                return False

            user = self._users[username]
            if user.must_change_password or old_password is not None:
                if old_password is None or not _verify_password(
                        old_password, user.password_hash):
                    return False
                if hmac.compare_digest(old_password.encode('utf-8'),
                                       new_password.encode('utf-8')):
                    raise ValueError("New password must differ from the old one")
            user.password_hash, _ = _hash_password(new_password)
            user.must_change_password = False
            # A password change clears every failure counter for the user,
            # both the shared one and the per-source ones (AUD14-8).
            for d in (self._failed_attempts, self._locked_until):
                for k in [k for k in d if k == username or (
                        isinstance(k, tuple) and k[0] == username)]:
                    del d[k]
            self._agg_failures.pop(username, None)
            self._agg_locked_until.pop(username, None)
            return True

    def _authorize_role_change(self, actor: str) -> None:
        """Raise PermissionError unless actor may change role membership."""
        if actor == SYSTEM_GRANTOR:
            return
        user = self._users.get(actor) if actor else None
        if user is None or not user.is_active:
            raise PermissionError(f"Actor '{actor}' is not an active user")
        if not (user.is_superuser or 'admin' in user.roles):
            raise PermissionError(
                f"Actor '{actor}' must be a superuser or hold the admin role "
                f"to change role membership")

    def add_role(self, username: str, role_name: str, actor: str) -> bool:
        """Add role to user.

        Args:
            username: User receiving the role
            role_name: Role to add
            actor: Superuser or admin-role member making the change, or
                SYSTEM_GRANTOR for bootstrap

        Raises:
            PermissionError: If actor is not authorized
        """
        with self._lock:
            self._authorize_role_change(actor)
            if username not in self._users:
                return False
            self._users[username].roles.add(role_name)
            self._version.bump()
            return True

    def remove_role(self, username: str, role_name: str, actor: str) -> bool:
        """Remove role from user (same actor rules as add_role)."""
        with self._lock:
            self._authorize_role_change(actor)
            if username not in self._users:
                return False
            u = self._users[username]
            if role_name == 'admin':
                self._guard_last_admin(
                    username, still_admin=bool(u.is_active and u.is_superuser))
            u.roles.discard(role_name)
            self._version.bump()
            return True

    def acl_version(self) -> int:
        """Version counter; bumps on every mutation affecting ACL decisions."""
        return self._version.value

    def bump_version(self) -> int:
        """Bump the version after an out-of-band mutation of a User object."""
        return self._version.bump()

    def replace_users(self, users: Dict[str, User]) -> None:
        """Replace all users (e.g. when loading persisted metadata)."""
        reserved = [n for n in users if is_reserved_username(n)]
        for n in reserved:
            logger.warning("Ignoring persisted user %r: name is reserved", n)
        with self._lock:
            self._users.clear()
            self._users.update({n: u for n, u in users.items()
                                if not is_reserved_username(n)})
            if not self._active_admins():
                # Loading persisted state is not refused (that would lock the
                # operator out of their own data), but it is reported.
                logger.warning("replace_users: loaded user set has no active "
                               "admin")
            self._version.bump()


class RoleManager(IRoleManager):
    """
    Role management service.

    Handles role creation, privilege assignment, and role hierarchy.
    """

    def __init__(self, user_manager: Optional[UserManager] = None):
        """
        Args:
            user_manager: Used to authorise explicit ``actor`` arguments
                (AUD14-7). AccessControl binds it when not given; without one
                every explicit non-SYSTEM actor is refused (fail closed).
        """
        self._user_manager: Optional[UserManager] = user_manager
        self._roles: Dict[str, Role] = {}
        self._lock = threading.RLock()
        self._version = VersionCounter()

        # Create default roles
        self._create_default_roles()

    def _create_default_roles(self) -> None:
        """Create default system roles."""
        # Admin role - all privileges
        self._roles['admin'] = Role(
            name='admin',
            is_system=True,
            privileges={'*': {Privilege.ALL}}
        )

        # Read-only role
        self._roles['readonly'] = Role(
            name='readonly',
            is_system=True,
            privileges={'*': {Privilege.SELECT}}
        )

        # Read-write role
        self._roles['readwrite'] = Role(
            name='readwrite',
            is_system=True,
            privileges={'*': {Privilege.SELECT, Privilege.INSERT,
                             Privilege.UPDATE, Privilege.DELETE}}
        )

        # DDL role (schema management)
        self._roles['ddl'] = Role(
            name='ddl',
            is_system=True,
            privileges={'*': {Privilege.CREATE, Privilege.DROP,
                             Privilege.ALTER, Privilege.INDEX}}
        )

    def bind_user_manager(self, user_manager: UserManager) -> None:
        """Attach the user manager used to authorise actors (if unset)."""
        if self._user_manager is None:
            self._user_manager = user_manager

    def _authorize(self, actor: Optional[str], what: str) -> None:
        """AUD14-7: actor rule shared with UserManager.add_role.

        ``actor=None`` is the documented in-process default (engine facade
        ``role_create``/``role_drop``/``role_grant``/``role_revoke``/
        ``privilege_add`` call without an actor and admin-gate themselves):
        allowed with no principal bound, admin-role principal otherwise.
        """
        authorize_admin_actor(self._user_manager, actor, what)

    def create_role(self, name: str, actor: Optional[str] = None,
                    **attributes) -> Role:
        """
        Create a new role.

        Args:
            name: Unique role name
            **attributes: Additional role attributes

        Returns:
            Created Role object

        Raises:
            ValueError: If role already exists
        """
        if not name:
            raise ValueError("Role name is required")

        with self._lock:
            self._authorize(actor, "create_role")
            if name in self._roles:
                raise ValueError(f"Role '{name}' already exists")
            if len(self._roles) >= MAX_ROLES:
                raise RoleLimitError(f"more than {MAX_ROLES} roles")

            role = Role(
                name=name,
                is_system=False,
                privileges=attributes.get('privileges', {}),
                members=set(attributes.get('members', [])),
                parent_roles=set(attributes.get('parent_roles', []))
            )
            self._check_privilege_count(role.privileges)
            if len(role.members) > MAX_ROLE_MEMBERS:          # AUD14-11-F1
                raise RoleLimitError(
                    f"more than {MAX_ROLE_MEMBERS} members in one role")
            self._roles[name] = role
            # Hierarchy (cycles / depth) is NOT refused here: the confirmed
            # AUD14-9 contract allows them at grant time and denies at check
            # time (fail closed, iterative walk; see get_effective_privileges).
            self._version.bump()
            return role

    def drop_role(self, name: str, actor: Optional[str] = None) -> bool:
        """
        Drop a role.

        Args:
            name: Role to drop

        Returns:
            True if dropped

        Raises:
            ValueError: If trying to drop system role
        """
        with self._lock:
            self._authorize(actor, "drop_role")
            if name not in self._roles:
                return False

            role = self._roles[name]
            if role.is_system:
                raise ValueError(f"Cannot drop system role '{name}'")

            del self._roles[name]
            self._version.bump()
            return True

    def get_role(self, name: str) -> Optional[Role]:
        """Get role by name."""
        with self._lock:
            return self._roles.get(name)

    def list_roles(self) -> List[Role]:
        """List all roles."""
        with self._lock:
            return list(self._roles.values())

    def grant_role(self, role_name: str, grantee: str,
                   actor: Optional[str] = None) -> bool:
        """
        Grant role to user or another role.

        Args:
            role_name: Role to grant
            grantee: Username or role name to receive the role

        Returns:
            True if granted
        """
        with self._lock:
            self._authorize(actor, "grant_role")
            if role_name not in self._roles:
                return False

            role = self._roles[role_name]
            if (grantee not in role.members
                    and len(role.members) >= MAX_ROLE_MEMBERS):
                raise RoleLimitError(
                    f"role '{role_name}' has {MAX_ROLE_MEMBERS} members")
            role.members.add(grantee)
            self._version.bump()
            return True

    def revoke_role(self, role_name: str, grantee: str,
                   actor: Optional[str] = None) -> bool:
        """
        Revoke role from user or another role.

        Args:
            role_name: Role to revoke
            grantee: Username or role name to revoke from

        Returns:
            True if revoked
        """
        with self._lock:
            self._authorize(actor, "revoke_role")
            if role_name not in self._roles:
                return False

            role = self._roles[role_name]
            role.members.discard(grantee)
            self._version.bump()
            return True

    def add_privilege(
        self,
        role_name: str,
        object_name: str,
        privilege: Privilege,
        actor: Optional[str] = None
    ) -> bool:
        """Add privilege to role (actor rule: see ``_authorize``)."""
        with self._lock:
            self._authorize(actor, "add_privilege")
            if role_name not in self._roles:
                return False

            role = self._roles[role_name]
            if privilege not in role.privileges.get(object_name, ()):
                if (self._count_privileges(role.privileges)
                        >= MAX_ROLE_PRIVILEGES):
                    raise RoleLimitError(
                        f"role '{role_name}' has {MAX_ROLE_PRIVILEGES} "
                        "privileges (cap)")
            if object_name not in role.privileges:
                role.privileges[object_name] = set()

            role.privileges[object_name].add(privilege)
            self._version.bump()
            return True

    def remove_privilege(
        self,
        role_name: str,
        object_name: str,
        privilege: Privilege,
        actor: Optional[str] = None
    ) -> bool:
        """Remove privilege from role (actor rule: see ``_authorize``)."""
        with self._lock:
            self._authorize(actor, "remove_privilege")
            if role_name not in self._roles:
                return False

            role = self._roles[role_name]
            if object_name in role.privileges:
                role.privileges[object_name].discard(privilege)
                self._version.bump()
                return True
            return False

    def add_parent_role(self, role_name: str, parent_role: str,
                               actor: Optional[str] = None) -> bool:
        """Make ``role_name`` inherit from ``parent_role``. False if unknown."""
        with self._lock:
            self._authorize(actor, "add_parent_role")
            if role_name not in self._roles:
                return False
            parents = self._roles[role_name].parent_roles
            if parent_role in parents:
                return True
            parents.add(parent_role)   # cycles/depth: denied at check time (AUD14-9)
            self._version.bump()
            return True

    def remove_parent_role(self, role_name: str, parent_role: str,
                                  actor: Optional[str] = None) -> bool:
        """Remove ``parent_role`` from ``role_name``'s parents. False if unknown."""
        with self._lock:
            self._authorize(actor, "remove_parent_role")
            if role_name not in self._roles:
                return False
            self._roles[role_name].parent_roles.discard(parent_role)
            self._version.bump()
            return True

    def replace_roles(self, roles: Dict[str, Role]) -> None:
        """Replace all roles (e.g. when loading persisted metadata or a
        replicated security state).

        Raises:
            RoleLimitError: more than MAX_ROLES roles, or a role over
                MAX_ROLE_PRIVILEGES privileges or MAX_ROLE_MEMBERS members
                (AUD14-11). Nothing is replaced, so an oversized state is
                refused, never half-loaded. Callers replacing users and roles
                together call this first (AUD14-11-F1).

        Inheritance depth and cycles are deliberately not checked here:
        like ``add_parent_role``, a stored over-deep or cyclic hierarchy is
        accepted and denied at check time (``get_effective_privileges``
        raises RoleLimitError), which keeps the AUD14-9 contract.
        """
        self.validate_roles(roles)
        with self._lock:
            self._roles.clear()
            self._roles.update(roles)
            self._version.bump()

    def validate_roles(self, roles: Dict[str, Role]) -> None:
        """Raise RoleLimitError if ``roles`` breaks a size cap (no mutation)."""
        if len(roles) > MAX_ROLES:
            raise RoleLimitError(f"more than {MAX_ROLES} roles")
        for r in roles.values():
            self._check_privilege_count(r.privileges)
            if len(r.members) > MAX_ROLE_MEMBERS:
                raise RoleLimitError(
                    f"more than {MAX_ROLE_MEMBERS} members in one role")

    def acl_version(self) -> int:
        """Version counter; bumps on every mutation affecting ACL decisions."""
        return self._version.value

    def bump_version(self) -> int:
        """Bump the version after an out-of-band mutation of a Role object."""
        return self._version.bump()

    def drop_object_privileges(self, object_name: str) -> int:
        """Remove ``object_name`` from every role's privileges (object dropped).

        Returns:
            Number of roles changed (the version bumps only if > 0).
        """
        with self._lock:
            n = 0
            for r in self._roles.values():
                if r.privileges.pop(object_name, None) is not None:
                    n += 1
            if n:
                self._version.bump()
            return n

    def governed_objects(self) -> Set[str]:
        """Object names with a non-empty, non-wildcard privilege in any role."""
        with self._lock:
            return {obj for r in self._roles.values()
                    for obj, privs in r.privileges.items()
                    if obj != '*' and privs}

    @staticmethod
    def _count_privileges(privileges: Dict[str, Set[Privilege]]) -> int:
        return sum(len(p) for p in privileges.values())

    def _check_privilege_count(
            self, privileges: Dict[str, Set[Privilege]]) -> None:
        if self._count_privileges(privileges) > MAX_ROLE_PRIVILEGES:
            raise RoleLimitError(
                f"more than {MAX_ROLE_PRIVILEGES} privileges in one role")

    def _parents(self, name: str) -> List[str]:
        role = self._roles.get(name)
        if role is None:
            return []
        return [p for p in role.parent_roles if isinstance(p, str)]

    def get_effective_privileges(
        self,
        role_name: str,
        visited: Optional[Set[str]] = None
    ) -> Dict[str, Set[Privilege]]:
        """
        Get all privileges for a role, including inherited ones.

        Iterative breadth-first walk (AUD14-11); a visited set makes cycles
        and diamonds terminate. Unknown roles contribute nothing.

        Args:
            role_name: Role to get privileges for
            visited: Roles to skip (already resolved by the caller)

        Returns:
            Dict mapping object names to privilege sets (copies)

        Raises:
            RoleLimitError: the hierarchy is deeper than
                MAX_ROLE_INHERITANCE_DEPTH or spans more than MAX_ROLES
                roles (fail closed: nothing is returned).
        """
        seen: Set[str] = set(visited) if visited else set()
        privileges: Dict[str, Set[Privilege]] = {}
        frontier = [role_name]
        depth = 0
        with self._lock:
            while frontier:
                if depth > MAX_ROLE_INHERITANCE_DEPTH:
                    raise RoleLimitError(
                        "role inheritance deeper than "
                        f"{MAX_ROLE_INHERITANCE_DEPTH}")
                nxt: List[str] = []
                for name in frontier:
                    if name in seen:
                        continue
                    seen.add(name)
                    if len(seen) > MAX_ROLES:
                        raise RoleLimitError(
                            f"more than {MAX_ROLES} roles to resolve")
                    role = self._roles.get(name)
                    if role is None:
                        continue
                    for obj, privs in role.privileges.items():
                        privileges.setdefault(obj, set()).update(privs)
                    nxt.extend(p for p in role.parent_roles if p not in seen)
                frontier = nxt
                depth += 1
        if visited is not None:
            visited.update(seen)
        return privileges

    def has_privilege(
        self,
        role_name: str,
        object_name: str,
        privilege: Privilege
    ) -> bool:
        """Check if role has a specific privilege on an object.

        An unresolvable hierarchy (RoleLimitError) denies (fail closed).
        """
        try:
            privileges = self.get_effective_privileges(role_name)
        except RoleLimitError:
            return False

        # Check specific object
        if object_name in privileges:
            if privilege in privileges[object_name]:
                return True
            if Privilege.ALL in privileges[object_name]:
                return True

        # Check wildcard
        if '*' in privileges:
            if privilege in privileges['*']:
                return True
            if Privilege.ALL in privileges['*']:
                return True

        return False
