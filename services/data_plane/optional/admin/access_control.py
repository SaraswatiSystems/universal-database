"""
Access Control - Phase 21

Implements GRANT/REVOKE and privilege checking for database objects.
"""

import dataclasses
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, FrozenSet, List, Optional, Set, Tuple
from datetime import datetime
import threading

from .interface import (
    IAccessControl, Permission, Privilege, ObjectType
)
from .users import (  # noqa: F401 (re-export)
    UserManager, RoleManager, SYSTEM_GRANTOR, VersionCounter,
    authorize_admin_actor
)

GRANTEE_USER = 'user'
GRANTEE_ROLE = 'role'
GRANTEE_TYPES = (GRANTEE_USER, GRANTEE_ROLE)

MAX_ROLE_DEPTH = 32
"""AUD14-9: longest parent-role chain followed when resolving a user's
roles. A deeper hierarchy denies the check (fail closed)."""

MAX_ROLES_RESOLVED = 1024
"""AUD14-9: most distinct roles one privilege check may visit."""

_PermKey = Tuple[str, str, ObjectType, str]


def _perm_copy(perm: Permission) -> Permission:
    """Detached copy of a grant (AUD14-10: callers never get live state)."""
    return dataclasses.replace(perm, privileges=set(perm.privileges),
                               provenance=list(perm.provenance))


_ProvKey = Tuple[Privilege, str]
_Unit = Tuple[_PermKey, Privilege, str]


def _prov(perm: Permission) -> Dict[_ProvKey, bool]:
    """AUD14-10 r3: provenance as {(privilege, grantor): grant_option}."""
    out: Dict[_ProvKey, bool] = {}
    for p, g, o in perm.provenance:
        out[(p, g)] = out.get((p, g), False) or bool(o)
    return out


def _set_prov(perm: Permission, prov: Dict[_ProvKey, bool]) -> None:
    """Store ``prov`` on ``perm`` and re-derive the legacy fields."""
    perm.provenance = [(p, g, o) for (p, g), o in prov.items()]
    perm.privileges = {p for p, _ in prov}
    if prov:
        perm.granted_by = next(iter(prov))[1]
    opt = {p for (p, _), o in prov.items() if o}
    perm.with_grant_option = bool(prov) and perm.privileges <= opt


def _normalize_prov(perm: Permission) -> Dict[_ProvKey, bool]:
    """Provenance of a loaded grant; the pre-round-3 format (one granted_by
    and one with_grant_option per grant) is expanded per privilege."""
    if not perm.provenance:
        return {(p if isinstance(p, Privilege) else Privilege[p],
                 perm.granted_by): bool(perm.with_grant_option)
                for p in perm.privileges}
    out: Dict[_ProvKey, bool] = {}
    for entry in perm.provenance:
        p, g, o = entry
        if isinstance(p, str):
            p = Privilege[p]
        if not isinstance(p, Privilege) or not isinstance(g, str):
            raise ValueError(f"bad provenance entry {entry!r}")
        out[(p, g)] = out.get((p, g), False) or o is True
    return out


class RoleHierarchyError(Exception):
    """Role hierarchy too deep or too wide to resolve (AUD14-9)."""


class AccessControl(IAccessControl):
    """
    Access control service for database objects.

    Handles GRANT/REVOKE operations and privilege checks.
    """

    def __init__(
        self,
        user_manager: UserManager,
        role_manager: RoleManager
    ):
        self._user_manager = user_manager
        self._role_manager = role_manager
        # AUD14-7: RoleManager authorises actors against this user manager.
        if hasattr(role_manager, 'bind_user_manager'):
            role_manager.bind_user_manager(user_manager)
        # AUD14-9: keys are (grantee_type, grantee, object_type, object_name)
        # so a user and a role with the same name never share a grant.
        self._permissions: Dict[_PermKey, Permission] = {}
        self._lock = threading.RLock()
        self._version = VersionCounter()
        self._governed_cache: Optional[Tuple[int, FrozenSet[str]]] = None

    # -- AUD14-9 helpers ---------------------------------------------------

    def _is_user(self, name: str) -> bool:
        return self._user_manager.get_user(name) is not None

    def _is_role(self, name: str) -> bool:
        return (self._role_manager is not None
                and self._role_manager.get_role(name) is not None)

    def _resolve_grantee_type(self, grantee: str,
                              grantee_type: Optional[str],
                              existing_only: bool = False) -> str:
        """Return 'user' or 'role' for ``grantee``.

        An explicit ``grantee_type`` must be 'user' or 'role'. With None the
        type is inferred: an existing user -> 'user', an existing role ->
        'role'; a name that is both is ambiguous and raises (fail closed).
        A name that is neither is 'user' unless ``existing_only`` and only a
        role-typed grant exists for it (e.g. revoking from a dropped role).
        """
        if grantee_type is not None:
            if grantee_type not in GRANTEE_TYPES:
                raise ValueError(
                    f"grantee_type must be 'user' or 'role', got {grantee_type!r}")
            return grantee_type
        is_user, is_role = self._is_user(grantee), self._is_role(grantee)
        if is_user and is_role:
            raise ValueError(
                f"'{grantee}' is both a user and a role; pass "
                "grantee_type='user' or grantee_type='role'")
        if is_role:
            return GRANTEE_ROLE
        if not is_user and existing_only:
            types = {k[0] for k in self._permissions if k[1] == grantee}
            if types == {GRANTEE_ROLE}:
                return GRANTEE_ROLE
        return GRANTEE_USER

    def _role_closure(self, roles: Any) -> List[str]:
        """Roles reachable from ``roles`` through parent_roles (BFS).

        Cycles are detected by a visited set; a chain longer than
        MAX_ROLE_DEPTH or more than MAX_ROLES_RESOLVED roles raises
        RoleHierarchyError (callers deny). Unknown roles are skipped.
        """
        rm = self._role_manager
        frontier = [r for r in roles if isinstance(r, str)]
        if rm is None:
            return list(dict.fromkeys(frontier))
        order: List[str] = []
        seen: Set[str] = set()
        depth = 0
        with rm._lock:
            while frontier:
                if depth > MAX_ROLE_DEPTH:
                    raise RoleHierarchyError(
                        f"role hierarchy deeper than {MAX_ROLE_DEPTH}")
                nxt: List[str] = []
                for name in frontier:
                    if name in seen:
                        continue  # cycle or diamond
                    seen.add(name)
                    order.append(name)
                    if len(order) > MAX_ROLES_RESOLVED:
                        raise RoleHierarchyError(
                            f"more than {MAX_ROLES_RESOLVED} roles to resolve")
                    role = rm._roles.get(name)
                    if role is None:
                        continue
                    nxt.extend(p for p in role.parent_roles
                               if isinstance(p, str) and p not in seen)
                frontier = nxt
                depth += 1
        return order

    def _role_own_privileges(self, role_name: str) -> Dict[str, Set[Privilege]]:
        """Copy of a role's own (non-inherited) defined privileges."""
        rm = self._role_manager
        if rm is None:
            return {}
        with rm._lock:
            role = rm._roles.get(role_name)
            if role is None:
                return {}
            return {o: set(p) for o, p in role.privileges.items()}

    @staticmethod
    def _privs_allow(privs: Any, privilege: Privilege) -> bool:
        return privilege in privs or Privilege.ALL in privs

    def _active_user(self, username: Any) -> Any:
        """The live user if it exists and is active, else None."""
        if not isinstance(username, str):
            return None
        user = self._user_manager.get_user(username)
        if user is None or user.is_active is not True:
            return None
        return user

    def grant(
        self,
        privileges: Set[Privilege],
        object_type: ObjectType,
        object_name: str,
        grantee: str,
        granted_by: str,
        with_grant_option: bool = False,
        grantee_type: Optional[str] = None
    ) -> Permission:
        """
        Grant privileges on an object.

        Args:
            privileges: Set of privileges to grant
            object_type: Type of database object
            object_name: Name of the object
            grantee: Username or role receiving the grant
            granted_by: Username granting the privilege
            with_grant_option: Whether grantee can grant to others
            grantee_type: 'user' or 'role' (AUD14-9). None infers it from
                the existing user/role; a name that is both raises ValueError.

        Returns:
            Permission object representing the grant

        Raises:
            ValueError: If no privileges are given.
            PermissionError: If granted_by is not the SYSTEM_GRANTOR, not a
                superuser, and does not hold every requested privilege WITH
                GRANT OPTION on the object; or if a non-superuser grants to
                themselves.
        """
        if not privileges:
            raise ValueError("At least one privilege is required")

        with self._lock:
            gtype = self._resolve_grantee_type(grantee, grantee_type)
            self._authorize_grant(
                privileges, object_type, object_name, grantee, granted_by,
                gtype
            )
            key = (gtype, grantee, object_type, object_name)

            perm = self._permissions.get(key)
            if perm is None:
                perm = Permission(
                    grantee=grantee,
                    object_type=object_type,
                    object_name=object_name,
                    privileges=set(),
                    granted_by=granted_by,
                    with_grant_option=with_grant_option,
                    grantee_type=gtype
                )
                self._permissions[key] = perm
            # AUD14-10 r3: provenance per (privilege, grantor), each with
            # its own grant-option flag; never merged across grantors.
            prov = _prov(perm)
            for p in privileges:
                prov[(p, granted_by)] = (prov.get((p, granted_by), False)
                                         or bool(with_grant_option))
            _set_prov(perm, prov)

            self._version.bump()
            return _perm_copy(perm)

    def _authorize_grant(
        self,
        privileges: Set[Privilege],
        object_type: ObjectType,
        object_name: str,
        grantee: str,
        granted_by: str,
        grantee_type: str = GRANTEE_USER
    ) -> None:
        """Raise PermissionError unless granted_by may make this grant."""
        if granted_by == SYSTEM_GRANTOR:
            return
        grantor = self._user_manager.get_user(granted_by) if granted_by else None
        if grantor is None or not grantor.is_active:
            raise PermissionError(
                f"Grantor '{granted_by}' is not an active user"
            )
        if grantor.is_superuser:
            return
        if grantee_type == GRANTEE_USER and grantee == granted_by:
            raise PermissionError(
                f"User '{granted_by}' cannot grant privileges to themselves"
            )
        try:
            own_roles = set(self._role_closure(grantor.roles))
        except RoleHierarchyError as e:
            raise PermissionError(
                f"Cannot resolve roles of '{granted_by}': {e}") from None
        if grantee_type == GRANTEE_ROLE and grantee in own_roles:
            # Granting to a role you belong to is a self-grant: it would let a
            # member re-grant a revoked privilege back to the role it holds
            # that privilege (and grant option) through. AUD14-9: roles the
            # grantor inherits through parent_roles count too.
            raise PermissionError(
                f"User '{granted_by}' cannot grant privileges to role "
                f"'{grantee}' they are a member of"
            )
        missing = [
            p for p in privileges
            if not self.can_grant(granted_by, p, object_type, object_name)
        ]
        if missing:
            names = ", ".join(sorted(p.name for p in missing))
            raise PermissionError(
                f"User '{granted_by}' lacks WITH GRANT OPTION for {names} on "
                f"{object_type.name} '{object_name}'"
            )

    def revoke(
        self,
        privileges: Set[Privilege],
        object_type: ObjectType,
        object_name: str,
        grantee: str,
        actor: Optional[str] = None,
        grantee_type: Optional[str] = None,
        grant_option_only: bool = False,
        cascade: bool = True
    ) -> bool:
        """
        Revoke privileges (or only the grant option) on an object.

        AUD14-10: by default the revoke cascades by reachability: grants on
        the object that were reachable from a trusted root (SYSTEM_GRANTOR,
        superuser, 'admin' role holder) before the revoke and are not after
        it are removed. Grants already unreachable are left alone.

        Args:
            privileges: Set of privileges to revoke (empty = revoke all)
            object_type: Type of database object
            object_name: Name of the object
            grantee: Username or role to revoke from
            actor: Who revokes (AUD14-7, same rule as
                ``UserManager.add_role``). ``None`` is the documented
                in-process default used by the engine facade ``acl_revoke``
                (admin-gated there): allowed with no principal bound, needs an
                admin-role principal otherwise.
            grantee_type: 'user' or 'role' (AUD14-9); None infers it as in
                ``grant`` (ambiguous names raise ValueError).
            grant_option_only: AUD14-10 (REVOKE GRANT OPTION FOR): keep the
                privileges, drop only the grant option of the named
                privileges (from every grantor; round 3). An ALL grant
                option is dropped too (fail closed).
            cascade: AUD14-10: also revoke dependent grants (default True);
                False deletes only the target grant.

        Returns:
            True if any privilege or grant option was revoked

        Raises:
            PermissionError: actor not authorised
        """
        with self._lock:
            authorize_admin_actor(self._user_manager, actor, "revoke")
            gtype = self._resolve_grantee_type(grantee, grantee_type,
                                               existing_only=True)
            key = (gtype, grantee, object_type, object_name)

            perm = self._permissions.get(key)
            if perm is None:
                return False
            scope = {(object_type, object_name)}
            before = self._reachable(scope) if cascade else set()

            revoke_all = not privileges or Privilege.ALL in privileges
            prov = _prov(perm)
            if grant_option_only:
                # Per privilege (every grantor); an ALL grant option is
                # dropped by revoking any privilege's option (fail closed).
                hits = [k for k, o in prov.items() if o and (
                    revoke_all or k[0] in privileges
                    or k[0] == Privilege.ALL)]
                if not hits:
                    return False
                for k in hits:
                    prov[k] = False
                _set_prov(perm, prov)
            elif revoke_all:
                del self._permissions[key]
            else:
                hits = [k for k in prov if k[0] in privileges]
                if not hits:
                    return False
                for k in hits:
                    del prov[k]
                if prov:
                    _set_prov(perm, prov)
                else:
                    del self._permissions[key]

            if cascade:
                self._sweep(before, scope)
            self._version.bump()
            return True

    # -- AUD14-10 round 2: reachability from trusted roots ------------------

    def _grantor_info(self, name: Any) -> Tuple[bool, FrozenSet[str], bool]:
        """(is_root, role closure, exists) for a grantor name.

        Roots are SYSTEM_GRANTOR, superusers and holders of the 'admin' role
        (directly or through parent roles). is_active is ignored, so
        deactivation never changes reachability. Unknown users and
        unresolvable role hierarchies are not roots and hold no roles.
        """
        if name == SYSTEM_GRANTOR:
            return True, frozenset(), True
        if not isinstance(name, str):
            return False, frozenset(), False
        try:
            user = self._user_manager.get_user(name)
            if user is None:
                return False, frozenset(), False
            if user.is_superuser is True:
                return True, frozenset(), True
            roles = frozenset(self._role_closure(set(user.roles)))
        except Exception:
            return False, frozenset(), False
        return 'admin' in roles, roles, True

    def _reachable(self, objects: Optional[Set[Tuple[ObjectType, str]]] = None
                   ) -> Set[_Unit]:
        """AUD14-10: the (grant key, privilege, grantor) units reachable
        from roots (round 3: one unit per provenance entry).

        A unit (privilege P of a grant on object O, granted by G) is
        reachable iff G is a root, or G holds P (or ALL) WITH GRANT OPTION
        on O through a reachable unit granted to G as a user or to a role in
        G's role closure. Computed as a forward worklist from the roots, so
        a cycle with no root path stays unreachable. ``objects`` limits the
        walk (None = every object). Caller holds ``self._lock``.
        """
        by_obj: Dict[Tuple[ObjectType, str], List[_PermKey]] = {}
        for key in self._permissions:
            obj = (key[2], key[3])
            if objects is None or obj in objects:
                by_obj.setdefault(obj, []).append(key)
        info_cache: Dict[Any, Tuple[bool, FrozenSet[str], bool]] = {}

        def info(name: Any) -> Tuple[bool, FrozenSet[str], bool]:
            if name not in info_cache:
                info_cache[name] = self._grantor_info(name)
            return info_cache[name]

        reached: Set[_Unit] = set()
        for keys in by_obj.values():
            by_grantor: Dict[Any, List[_Unit]] = {}
            opt: Dict[_Unit, bool] = {}
            for key in keys:
                for (p, g), o in _prov(self._permissions[key]).items():
                    u = (key, p, g)
                    by_grantor.setdefault(g, []).append(u)
                    opt[u] = o
            users_by_role: Dict[str, List[Any]] = {}
            queue: List[_Unit] = []
            for g, units in by_grantor.items():
                root, roles, _ = info(g)
                for r in roles:
                    users_by_role.setdefault(r, []).append(g)
                if root:
                    queue.extend(units)
            held: Dict[Any, Set[Privilege]] = {}
            while queue:
                unit = queue.pop()
                if unit in reached:
                    continue
                reached.add(unit)
                key, p, _g = unit
                if not opt[unit]:
                    continue
                if key[0] == GRANTEE_ROLE:
                    recipients = users_by_role.get(key[1], [])
                elif key[1] in by_grantor and info(key[1])[2]:
                    recipients = [key[1]]
                else:
                    recipients = []
                for rcpt in recipients:
                    hs = held.setdefault(rcpt, set())
                    if p in hs:
                        continue
                    hs.add(p)
                    for u in by_grantor.get(rcpt, ()):
                        if u not in reached and (u[1] == p
                                                 or p == Privilege.ALL):
                            queue.append(u)
        return reached

    def _sweep(self, before: Set[_Unit],
               objects: Optional[Set[Tuple[ObjectType, str]]]) -> int:
        """Remove units reachable in ``before`` but not now (scoped diff).

        Grants that were already unreachable (stale, e.g. loaded by
        ``_admin_load`` or replication) are never touched. Removing an
        unreachable unit never changes the reachability of another unit,
        so one pass suffices. Caller holds ``self._lock``.
        """
        after = self._reachable(objects)
        lost: Dict[_PermKey, List[_ProvKey]] = {}
        for key, p, g in before - after:
            lost.setdefault(key, []).append((p, g))
        changed = 0
        for key, units in lost.items():
            perm = self._permissions.get(key)
            if perm is None:
                continue
            prov = _prov(perm)
            hit = [u for u in units if u in prov]
            if not hit:
                continue
            for u in hit:
                del prov[u]
            changed += 1
            if prov:
                _set_prov(perm, prov)
            else:
                del self._permissions[key]
        return changed

    def cascade_principal_change(self, change: Callable[[], Any]) -> Any:
        """AUD14-10: run a user/role change and cascade its effect on grants.

        Computes the reachable grant set over all objects, runs ``change``
        (e.g. ``UserManager.remove_role``/``drop_user``/``alter_user``),
        then removes only the grants that it made unreachable. This is the
        hook the engine facade calls around role removal, drop_user and
        superuser loss (AUD14-10-ENG2). Returns ``change()``'s result;
        if ``change`` raises nothing is swept.
        """
        with self._lock:
            before = self._reachable(None)
            result = change()
            if self._sweep(before, None):
                self._version.bump()
            return result

    def remove_user_role(self, username: str, role_name: str,
                         actor: str) -> bool:
        """``UserManager.remove_role`` with the AUD14-10 cascade."""
        return self.cascade_principal_change(
            lambda: self._user_manager.remove_role(username, role_name, actor))

    def drop_user(self, username: str, actor: Optional[str] = None) -> bool:
        """``UserManager.drop_user`` with the AUD14-10 cascade: grants the
        dropped user made (and grants resting on them) are removed."""
        return self.cascade_principal_change(
            lambda: self._user_manager.drop_user(username, actor=actor))

    def alter_user(self, username: str, *, actor: Optional[str] = None,
                   **changes: Any) -> Any:
        """``UserManager.alter_user`` with the AUD14-10 cascade (loss of
        superuser or of the admin role). Deactivation does not cascade."""
        return self.cascade_principal_change(
            lambda: self._user_manager.alter_user(username, actor=actor,
                                                  **changes))

    def find_orphan_grants(self, actor: Optional[str] = None
                           ) -> List[Permission]:
        """AUD14-10: grants (or parts of grants) unreachable from a root.

        Admin-only (``authorize_admin_actor``). Each returned copy holds
        only the unreachable privileges. Nothing is deleted.
        """
        with self._lock:
            authorize_admin_actor(self._user_manager, actor,
                                  "find_orphan_grants")
            reached = self._reachable(None)
            out: List[Permission] = []
            for key, perm in self._permissions.items():
                lost = {k: o for k, o in _prov(perm).items()
                        if (key, k[0], k[1]) not in reached}
                if lost:
                    c = _perm_copy(perm)
                    _set_prov(c, lost)
                    out.append(c)
            return out

    def check_privilege(
        self,
        username: str,
        privilege: Privilege,
        object_type: ObjectType,
        object_name: str
    ) -> bool:
        """
        Check if user has privilege on object.

        AUD14-9: only grants typed 'user' match the user and only grants
        typed 'role' match its roles; an inactive or unknown user is denied
        (superusers too); grants to a parent role are inherited by its child
        roles (bounded by MAX_ROLE_DEPTH, cycles skipped). A hierarchy that
        cannot be resolved, or any lookup error, denies (fail closed).

        Args:
            username: User to check
            privilege: Required privilege
            object_type: Type of database object
            object_name: Name of the object

        Returns:
            True if user has the privilege
        """
        try:
            return self._check_privilege(username, privilege, object_type,
                                         object_name)
        except Exception:
            return False

    def _check_privilege(self, username: str, privilege: Privilege,
                         object_type: ObjectType, object_name: str) -> bool:
        user = self._active_user(username)
        if user is None:
            return False
        if user.is_superuser is True:
            return True
        roles = self._role_closure(set(user.roles))
        role_privs = [self._role_own_privileges(r) for r in roles]

        with self._lock:
            if self._check_direct_permission(
                GRANTEE_USER, username, privilege, object_type, object_name
            ):
                return True
            for role_name in roles:
                if self._check_direct_permission(
                    GRANTEE_ROLE, role_name, privilege, object_type,
                    object_name
                ):
                    return True

        for privs in role_privs:
            for obj in (object_name, '*'):
                if obj in privs and self._privs_allow(privs[obj], privilege):
                    return True
        return False

    def _check_direct_permission(
        self,
        grantee_type: str,
        grantee: str,
        privilege: Privilege,
        object_type: ObjectType,
        object_name: str
    ) -> bool:
        """Check if a typed grantee has a grant on the object or '*'."""
        for obj in (object_name, '*'):
            perm = self._permissions.get(
                (grantee_type, grantee, object_type, obj))
            if perm is not None and self._privs_allow(perm.privileges,
                                                      privilege):
                return True
        return False

    def get_permissions(
        self,
        grantee: Optional[str] = None,
        object_name: Optional[str] = None,
        grantee_type: Optional[str] = None
    ) -> List[Permission]:
        """
        Get permissions, optionally filtered.

        Args:
            grantee: Filter by grantee
            object_name: Filter by object name
            grantee_type: Filter by 'user' or 'role' (AUD14-9)

        Returns:
            List of matching permissions
        """
        with self._lock:
            results = []

            for (ptype, perm_grantee, obj_type, obj_name), perm in \
                    self._permissions.items():
                if grantee_type and ptype != grantee_type:
                    continue
                if grantee and perm_grantee != grantee:
                    continue
                if object_name and obj_name != object_name:
                    continue
                results.append(_perm_copy(perm))

            return results

    def can_grant(
        self,
        username: str,
        privilege: Privilege,
        object_type: ObjectType,
        object_name: str
    ) -> bool:
        """
        Check if user can grant a privilege to others.

        Args:
            username: User to check
            privilege: Privilege to grant
            object_type: Type of database object
            object_name: Name of the object

        Returns:
            True if user can grant the privilege
        """
        try:
            user = self._active_user(username)
            if user is None:
                return False
            if user.is_superuser is True:
                return True
            roles = self._role_closure(set(user.roles))
        except Exception:
            return False

        with self._lock:
            keys = [(GRANTEE_USER, username)]
            for role_name in roles:
                if role_name == 'admin':
                    return True
                keys.append((GRANTEE_ROLE, role_name))
            for gtype, name in keys:
                perm = self._permissions.get(
                    (gtype, name, object_type, object_name))
                if perm is not None and self._privs_allow(
                        {p for p, _g, o in perm.provenance if o}, privilege):
                    return True
            return False

    def get_user_privileges(
        self,
        username: str,
        object_type: Optional[ObjectType] = None
    ) -> Dict[str, Set[Privilege]]:
        """
        Get all privileges for a user on all objects.

        Args:
            username: User to get privileges for
            object_type: Optional filter by object type

        Returns:
            Dict mapping object names to privilege sets
        """
        try:
            user = self._active_user(username)
            if user is None:
                return {}
            if user.is_superuser is True:
                return {'*': {Privilege.ALL}}
            roles = self._role_closure(set(user.roles))
        except Exception:
            return {}

        privileges: Dict[str, Set[Privilege]] = {}
        wanted = {(GRANTEE_USER, username)} | {(GRANTEE_ROLE, r) for r in roles}
        with self._lock:
            for (gtype, grantee, obj_type, obj_name), perm in \
                    self._permissions.items():
                if (gtype, grantee) not in wanted:
                    continue
                if object_type and obj_type != object_type:
                    continue
                privileges.setdefault(obj_name, set()).update(perm.privileges)
        for role_name in roles:
            for obj_name, privs in self._role_own_privileges(role_name).items():
                privileges.setdefault(obj_name, set()).update(privs)
        return privileges

    def revoke_all(self, grantee: str, actor: Optional[str] = None,
                   grantee_type: Optional[str] = None,
                   cascade: bool = True) -> int:
        """
        Revoke all permissions from a user or role.

        Args:
            grantee: Username or role name

        Returns:
            Number of permissions revoked

        Raises:
            PermissionError: actor not authorised (rule as in ``revoke``;
                ``None`` is the in-process default)
        """
        with self._lock:
            authorize_admin_actor(self._user_manager, actor, "revoke_all")
            gtype = self._resolve_grantee_type(grantee, grantee_type,
                                               existing_only=True)
            to_remove = [
                key for key in self._permissions
                if key[0] == gtype and key[1] == grantee
            ]

            scope = {(k[2], k[3]) for k in to_remove}
            before = self._reachable(scope) if (to_remove and cascade) \
                else set()
            for key in to_remove:
                del self._permissions[key]

            if to_remove:
                if cascade:
                    # AUD14-10: dependent grants that lost their path to a
                    # root go too (scoped before/after difference).
                    self._sweep(before, scope)
                self._version.bump()
            return len(to_remove)

    def transfer_permissions(
        self,
        from_grantee: str,
        to_grantee: str,
        actor: Optional[str] = None,
        from_type: Optional[str] = None,
        to_type: Optional[str] = None
    ) -> int:
        """
        Transfer all permissions from one user/role to another.

        Args:
            from_grantee: Source user or role
            to_grantee: Target user or role

        Returns:
            Number of permissions transferred

        Raises:
            PermissionError: actor not authorised (rule as in ``revoke``)
        """
        with self._lock:
            authorize_admin_actor(self._user_manager, actor,
                                  "transfer_permissions")
            ftype = self._resolve_grantee_type(from_grantee, from_type,
                                               existing_only=True)
            ttype = self._resolve_grantee_type(to_grantee, to_type)
            transferred = 0

            to_update = []
            for key, perm in self._permissions.items():
                if key[0] == ftype and key[1] == from_grantee:
                    to_update.append((key, perm))

            for (_, _, obj_type, obj_name), perm in to_update:
                new_key = (ttype, to_grantee, obj_type, obj_name)

                if new_key in self._permissions:
                    # Merge provenance (grant options OR-ed per entry)
                    tgt = self._permissions[new_key]
                    merged = _prov(tgt)
                    for k, o in _prov(perm).items():
                        merged[k] = merged.get(k, False) or o
                    _set_prov(tgt, merged)
                else:
                    # Create new permission
                    new_perm = Permission(
                        grantee=to_grantee,
                        object_type=obj_type,
                        object_name=obj_name,
                        privileges=perm.privileges.copy(),
                        granted_by=perm.granted_by,
                        with_grant_option=perm.with_grant_option,
                        grantee_type=ttype,
                        provenance=list(perm.provenance)
                    )
                    self._permissions[new_key] = new_perm

                transferred += 1

            # Remove old permissions
            for key, _ in to_update:
                del self._permissions[key]

            if transferred:
                self._version.bump()
            return transferred

    def clear(self, actor: Optional[str] = None) -> None:
        """Remove every grant.

        Raises:
            PermissionError: actor not authorised (rule as in ``revoke``)
        """
        with self._lock:
            authorize_admin_actor(self._user_manager, actor, "clear")
            self._permissions.clear()
            self._version.bump()

    def replace_permissions(
        self,
        permissions: Any
    ) -> None:
        """Replace all grants (load/restore of persisted metadata).

        ``permissions`` is a dict (its keys are ignored) or an iterable of
        Permission objects; keys are rebuilt from each grant's
        ``grantee_type``. AUD14-9 migration: a grant without a type (metadata
        written before AUD14-9) is typed 'role' when its grantee is a role
        and not a user, else 'user' (an ambiguous legacy grant therefore
        never reaches the role). Call after users and roles are loaded.
        AUD14-10 r3: a grant without ``provenance`` (old format) is expanded
        to one entry per privilege with its ``granted_by`` and
        ``with_grant_option``; loaded grants are never swept.

        Raises:
            ValueError: a grant has an unknown grantee_type (nothing changes)
        """
        perms = permissions.values() if isinstance(permissions, dict) \
            else list(permissions)
        rebuilt: Dict[_PermKey, Permission] = {}
        for perm in perms:
            gtype = perm.grantee_type
            if gtype is None:
                gtype = (GRANTEE_ROLE if self._is_role(perm.grantee)
                         and not self._is_user(perm.grantee) else GRANTEE_USER)
                perm.grantee_type = gtype
            elif gtype not in GRANTEE_TYPES:
                raise ValueError(
                    f"grant for {perm.grantee!r} has bad grantee_type "
                    f"{gtype!r}")
            # AUD14-10 r3: expand the old one-grantor format per privilege.
            try:
                prov = _normalize_prov(perm)
            except (KeyError, TypeError, ValueError) as e:
                raise ValueError(
                    f"grant for {perm.grantee!r} has bad provenance: {e}"
                ) from None
            _set_prov(perm, prov)
            rebuilt[(gtype, perm.grantee, perm.object_type,
                     perm.object_name)] = perm
        with self._lock:
            self._permissions.clear()
            self._permissions.update(rebuilt)
            self._version.bump()

    def drop_object_grants(self, object_type: ObjectType,
                           object_name: str) -> int:
        """Remove every grant on ``(object_type, object_name)``, all grantees.

        Used when the object itself is dropped (AUD6-6-CALL: a dropped
        procedure's EXECUTE grants must not apply to a later procedure of the
        same name). Role-level privileges are the RoleManager's business.

        Returns:
            Number of grants removed (the version bumps only if > 0).
        """
        with self._lock:
            keys = [k for k in self._permissions
                    if k[2] == object_type and k[3] == object_name]
            for k in keys:
                del self._permissions[k]
            if keys:
                self._version.bump()
            return len(keys)

    def bump_version(self) -> int:
        """Bump the version after an out-of-band mutation of the grant map."""
        return self._version.bump()

    def acl_version(self) -> int:
        """Combined ACL version of this service and its role/user managers.

        Strictly increases on every mutation that can change an ACL decision
        (each component is monotonic), so it is safe as a cache key.
        Reading it never bumps it.
        """
        v = self._version.value
        for mgr in (self._role_manager, self._user_manager):
            fn = getattr(mgr, 'acl_version', None)
            if fn is not None:
                v += fn()
        return v

    def governed_tables(self) -> FrozenSet[str]:
        """Tables with at least one table-specific grant (direct or in a role).

        The '*' wildcard grants but never governs. Cached per acl_version().
        """
        version = self.acl_version()
        cached = self._governed_cache
        if cached is not None and cached[0] == version:
            return cached[1]
        with self._lock:
            names = {name for (_, _, otype, name), perm in self._permissions.items()
                     if otype == ObjectType.TABLE and name != '*'
                     and perm.privileges}
        if self._role_manager is not None and hasattr(
                self._role_manager, 'governed_objects'):
            names |= self._role_manager.governed_objects()
        result = frozenset(names)
        self._governed_cache = (version, result)
        return result
