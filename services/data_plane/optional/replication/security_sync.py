"""AR-SEC-2: replicate security state as monotonically versioned log entries.

Leader side: :class:`SecurityVersionTracker` exports the leader engine's
security state (secure tables, declarative RLS policies, column policies,
security users, admin users/roles/grants), fingerprints it, and bumps a
monotonic version whenever the fingerprint changes.  The replication
service stamps every shipped entry with ``(sec_epoch, sec_version)`` and
prepends a ``SEC_STATE`` entry carrying the full state whenever the
version moved (or a follower was (re)registered).

Follower side: :func:`apply_security_state` replaces the follower's
security state with the shipped one.  The applier marks the follower
synced only when its applied ``(epoch, version)`` reaches the highest
version seen in the latest batch, and only when the state was complete
(no memory-only callables).  Everything else stays fail-closed through
the AR-SEC-1 ``replica_unsynced`` flag.

See ``docs/design/REPL_SECURITY.md``.
"""

import datetime
import hashlib
import json
import threading
import uuid
from typing import Any, Callable, Dict, Optional, Tuple

SEC_STATE_OP = 'SEC_STATE'
SEC_STATE_TABLE = '__security__'
STATE_FORMAT = 1


def _admin_enc(obj: Any) -> Dict[str, Any]:
    """JSON-safe encoding of an admin dataclass (User/Role/Permission)."""
    import dataclasses
    import enum

    def enc(v: Any) -> Any:
        if isinstance(v, enum.Enum):
            return v.name
        if isinstance(v, datetime.datetime):
            return {'__dt__': v.isoformat()}
        if isinstance(v, (set, frozenset)):
            return sorted(enc(x) for x in v)
        if isinstance(v, dict):
            return {str(k): enc(x) for k, x in v.items()}
        if isinstance(v, (list, tuple)):
            return [enc(x) for x in v]
        return v
    return {f.name: enc(getattr(obj, f.name)) for f in dataclasses.fields(obj)}


def export_security_state(engine: Any) -> Dict[str, Any]:
    """Export ``engine``'s security state as a JSON-safe dict.

    ``complete`` is False when the leader holds state that cannot ship
    (custom ``filter_fn``/``check_fn`` RLS policies, ``mask_fn`` column
    policies); a follower that receives an incomplete state stays
    fail-closed.

    Args:
        engine: The leader ``DatabaseEngine``.

    Returns:
        ``{format, complete, secure, rls_policies, column_policies,
        sec_users, acl}`` where ``acl`` is None when admin is disabled.
    """
    complete = True
    reg = engine._registry
    gate = engine._sec_gate
    with engine._sec_lock:
        rls_defs = [dict(d) for d in engine._sec_rls_defs]
        sec_users = json.loads(json.dumps(engine._sec_users, sort_keys=True))
        secure = sorted(gate._secure) if gate is not None else []
    declared = {(d['table'], d['name']) for d in rls_defs}
    rls = getattr(engine, '_sec_rls', None)
    for t, pols in list(getattr(rls, '_policies', {}).items()):
        for pol in list(pols):
            if (t, pol.name) not in declared or pol.check_fn is not None:
                complete = False
    cols = []
    cs = reg.col_security
    for pol in list(getattr(cs, '_policies', {}).values()):
        if pol.mask_fn is not None:
            complete = False
            continue
        cols.append({'table': pol.table, 'column': pol.column,
                     'allowed_roles': sorted(pol.allowed_roles),
                     'visible_roles': sorted(pol.visible_roles),
                     'masking_type': pol.masking_type.name,
                     'mask_value': pol.mask_value, 'enabled': pol.enabled})
    cols.sort(key=lambda c: (c['table'], c['column']))
    rls_defs.sort(key=lambda d: (d['table'], d['name']))
    acl = None
    um, rm, ac = reg.user_manager, reg.role_manager, reg.access_control
    if um is not None and rm is not None and ac is not None:
        acl = _snapshot_acl(um, rm, ac)
        if acl is None:
            complete = False  # never stabilised: follower stays fail-closed
            acl = {'users': [], 'roles': [], 'grants': [], 'unstable': True}
    return {'format': STATE_FORMAT, 'complete': complete, 'secure': secure,
            'rls_policies': rls_defs, 'column_policies': cols,
            'sec_users': sec_users, 'acl': acl,
            'mask_hash_key': (reg.col_security.export_hash_key().hex()
                              if reg.col_security is not None else None)}


_ACL_SNAPSHOT_TRIES = 5


def _acl_once(um: Any, rm: Any, ac: Any) -> Dict[str, Any]:
    """One ACL snapshot holding at most ONE admin lock at a time.

    ``AccessControl.check_privilege`` holds ``ac._lock`` and then takes
    ``rm._lock``; nesting the three locks here would form an ABBA cycle
    (fvars3_abba).  Each manager is copied under its own lock only.
    """
    with um._lock:
        users = [_admin_enc(u) for u in um._users.values()]
    with rm._lock:
        roles = [_admin_enc(r) for r in rm._roles.values()]
    with ac._lock:
        grants = [_admin_enc(p) for p in ac._permissions.values()]
    return {'users': sorted(users, key=lambda u: u['username']),
            'roles': sorted(roles, key=lambda r: r['name']),
            'grants': sorted(grants, key=lambda g: (g['grantee'], g['object_type'],
                                                    g['object_name']))}


def _snapshot_acl(um: Any, rm: Any, ac: Any) -> Optional[Dict[str, Any]]:
    """Consistent ACL snapshot without nested locks.

    Re-reads until two consecutive per-manager snapshots are identical
    (bounded); returns None if they never agree (caller fails closed).
    """
    prev = _acl_once(um, rm, ac)
    for _ in range(_ACL_SNAPSHOT_TRIES):
        cur = _acl_once(um, rm, ac)
        if state_digest(cur) == state_digest(prev):
            return cur
        prev = cur
    return None


def state_digest(state: Dict[str, Any]) -> str:
    """SHA-256 of the canonical JSON form of ``state``."""
    return hashlib.sha256(json.dumps(state, sort_keys=True, default=str)
                          .encode('utf-8')).hexdigest()


class SecurityVersionTracker:
    """Leader-side monotonic security version (one per leader incarnation).

    ``epoch`` is random per tracker, so a restarted leader (version reset
    to 0) never looks "older" to a follower: a follower synced under a
    different epoch is treated as unsynced until it applies a state of
    the current epoch.
    """

    def __init__(self, source: Callable[[], Dict[str, Any]]) -> None:
        """Args: source: returns the current exported security state."""
        self._source = source
        self._lock = threading.Lock()
        self.epoch: str = uuid.uuid4().hex
        self.version: int = 0
        self._digest: Optional[str] = None
        self._force = True

    def force_reship(self) -> None:
        """Ship the full state with the next batch (new/re-added follower)."""
        with self._lock:
            self._force = True

    def poll(self, force: bool = False) -> Tuple[int, Optional[Dict[str, Any]]]:
        """Re-export the state; bump the version on change.

        Returns:
            ``(version, payload)``: ``payload`` is the SEC_STATE data to
            ship (``{epoch, version, digest, state}``) when the state
            changed or a reship is pending, else None.
        """
        state = self._source()
        digest = state_digest(state)
        with self._lock:
            changed = digest != self._digest
            if changed:
                self.version += 1
                self._digest = digest
            if not (changed or force or self._force):
                return self.version, None
            self._force = False
            return self.version, {'epoch': self.epoch, 'version': self.version,
                                  'digest': digest, 'state': state}


def _dt(v: Any) -> Any:
    return datetime.datetime.fromisoformat(v['__dt__']) if isinstance(v, dict) else v


def _apply_acl(engine: Any, acl: Dict[str, Any]) -> None:
    from services.data_plane.optional.admin.interface import (
        ObjectType, Permission, Privilege, Role, User)
    users = {}
    for u in acl['users']:
        u = dict(u, created_at=_dt(u['created_at']), last_login=_dt(u.get('last_login')),
                 roles=set(u.get('roles', ())))
        users[u['username']] = User(**u)
    roles = {}
    for r in acl['roles']:
        r = dict(r, created_at=_dt(r['created_at']), members=set(r.get('members', ())),
                 parent_roles=set(r.get('parent_roles', ())),
                 privileges={k: {Privilege[p] for p in v}
                             for k, v in (r.get('privileges') or {}).items()})
        roles[r['name']] = Role(**r)
    perms = {}
    for g in acl['grants']:
        g = dict(g, granted_at=_dt(g['granted_at']),
                 object_type=ObjectType[g['object_type']],
                 privileges={Privilege[p] for p in g['privileges']})
        # AUD14-9-ENG: typed key, so a user and a role grant with the same
        # name/object never collide (legacy untyped grants keep None).
        perms[(g.get('grantee_type'), g['grantee'], g['object_type'],
               g['object_name'])] = Permission(**g)
    reg = engine._registry
    # AUD14-11-F1: roles first, so a RoleLimitError replaces nothing.
    reg.role_manager.replace_roles(roles)
    reg.user_manager.replace_users(users)
    reg.access_control.replace_permissions(perms)
    if getattr(engine, '_admin_path', None):
        engine._admin_save()


def apply_security_state(engine: Any, state: Dict[str, Any]) -> bool:
    """Replace ``engine``'s security state with ``state`` (trusted, unbound).

    Returns:
        True when the follower now holds the complete leader state; False
        when the state is incomplete or the follower cannot hold part of it
        (e.g. ACL shipped but the follower has no admin services).  The
        caller keeps the follower fail-closed on False.

    Raises:
        ValueError: Unknown state format.
    """
    if state.get('format') != STATE_FORMAT:
        raise ValueError(f"unsupported security state format {state.get('format')!r}")
    from services.data_plane.optional.security.column_security import (
        ColumnPolicy, MaskingType)
    ok = bool(state.get('complete'))
    gate = engine._sec_gate
    # Secure (default-deny) tables: tighten first, then loosen.
    want = set(state.get('secure', []))
    for t in want - set(gate._secure):
        gate.set_secure(t, True)
    for t in set(gate._secure) - want:
        gate.set_secure(t, False)
    # RLS: replace every policy with the declarative leader set.
    rls = engine._sec_rls
    new_defs = list(state.get('rls_policies', []))
    for spec in new_defs:
        engine.security_add_rls_policy(
            spec['table'], spec['name'], column=spec['column'],
            match=spec.get('match', 'user'), operations=spec.get('operations', ('ALL',)),
            description=spec.get('description', ''))
    keep = {(d['table'], d['name']) for d in new_defs}
    for t, pols in list(rls._policies.items()):
        for pol in list(pols):
            if (t, pol.name) not in keep:
                engine.security_remove_rls_policy(t, pol.name)
    # Column policies.
    cs = engine._registry.col_security
    if cs is None:
        ok = ok and not state.get('column_policies')
    else:
        want_cols = {(d['table'], d['column']): d for d in state.get('column_policies', [])}
        for d in want_cols.values():
            cs.add_policy(ColumnPolicy(
                table=d['table'], column=d['column'],
                allowed_roles=set(d.get('allowed_roles', [])),
                visible_roles=set(d.get('visible_roles', ['*'])),
                masking_type=MaskingType[d.get('masking_type', 'FULL')],
                mask_value=d.get('mask_value', '***'), enabled=d.get('enabled', True)))
        for key in list(cs._policies.keys()):
            if key not in want_cols:
                cs.remove_policy(*key)
        # AUD14-12-ENG: adopt the leader's HASH masking key (fail closed).
        hk = state.get('mask_hash_key')
        if hk is not None:
            try:
                cs.set_hash_key(bytes.fromhex(hk), persist=True)
            except (ValueError, TypeError, OSError):
                ok = False
    with engine._sec_lock:
        engine._sec_users.clear()
        engine._sec_users.update(json.loads(json.dumps(state.get('sec_users', {}))))
    engine._sec_save()
    acl = state.get('acl')
    if acl is not None and acl.get('unstable'):
        ok = False  # leader ACL never stabilised: keep follower ACL, stay closed
    elif acl is not None:
        if engine._registry.user_manager is None or engine._registry.access_control is None:
            ok = False
        else:
            from services.data_plane.optional.admin.users import RoleLimitError
            try:
                _apply_acl(engine, acl)
            except RoleLimitError:
                ok = False  # over-cap leader ACL: keep follower ACL, stay closed
    return ok
