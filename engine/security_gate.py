"""SecurityGate: the single enforcement point for RLS, column masking and
DENIED auditing (TODO P0 'Column-level security and RLS are never enforced',
option A: session identity).

Semantics:
- principal None = trusted embedded caller: everything allowed, no calls.
- ``active`` is False when no RLS/column policy exists and no table is marked
  secure; then read()/check_write() return immediately without touching the
  services.
- Tables without a policy are allowed, unless marked ``secure=True``
  (default-deny: reads return nothing, writes raise).
- Fail closed: an exception raised while evaluating a policy denies.
- ACL (SEC-ACL): a table with at least one table-specific ACL grant (direct or
  in a role; '*' grants but never governs) is ACL-governed. Reading it needs an
  ACL SELECT grant, writing it the matching INSERT/UPDATE/DELETE grant
  (UPDATE/DELETE also need SELECT). Roles come ONLY from the admin
  user_manager entry of the principal's user name; a principal missing from
  the store is denied. RLS-bypass principals (admin) and user_manager
  superusers bypass. Decisions are cached by AccessControl.acl_version().
  Tables with no ACL grant behave exactly as before.
"""

import threading
from typing import Any, Dict, List, Optional, Set

from services.data_plane.optional.security.context import Principal
from services.data_plane.optional.security.row_level_security import (
    RLSContext, RLSOperation)

_OPS = {
    "SELECT": RLSOperation.SELECT,
    "INSERT": RLSOperation.INSERT,
    "UPDATE": RLSOperation.UPDATE,
    "DELETE": RLSOperation.DELETE,
}


class SecurityGate:
    """Applies RLS + column masking on reads and RLS checks on writes."""

    def __init__(self, rls_service: Any, column_security_service: Any,
                 audit_log: Any = None, acl: Any = None,
                 system_action: Any = None) -> None:
        """Wrap existing RowLevelSecurity / ColumnSecurity / AuditLogger.

        Args:
            acl: AccessControl (registry.access_control) or None (no ACL).
            system_action: callable -> bool; True while the engine runs a
                system action (FK cascade) that skips the ACL.
        """
        self._rls = rls_service
        self._cols = column_security_service
        self._audit = audit_log
        self._acl = acl
        self._system_action = system_action
        self._acl_cache: Dict[Any, bool] = {}
        self._acl_cache_version: Any = None
        self._lock = threading.RLock()
        self._secure: Set[str] = set()
        # AR-SEC-1: True on a replication follower whose security state
        # (users, roles, RLS, column policies, ACL) is not replicated yet.
        self.replica_unsynced: bool = False

    # -- configuration -------------------------------------------------
    def set_secure(self, table: str, secure: bool = True) -> None:
        """Mark ``table`` default-deny (True) or default-allow (False)."""
        with self._lock:
            if secure:
                self._secure.add(table)
            else:
                self._secure.discard(table)

    def is_secure(self, table: str) -> bool:
        """Return True if ``table`` is default-deny."""
        return table in self._secure

    @property
    def active(self) -> bool:
        """False when nothing is configured: callers may skip the gate.

        Reads the services' policy dicts directly (no method calls) so the
        check is O(1) and side-effect free.
        """
        if self._secure:
            return True
        if self._acl is not None and self._governed() != frozenset():
            return True  # non-empty, or None = ACL error (fail closed)
        return bool(getattr(self._rls, "_policies", None)) or \
            bool(getattr(self._cols, "_policies", None))

    def table_restricted(self, table: str) -> bool:
        """True if ``table`` has an RLS/column policy or is marked secure."""
        if table in self._secure:
            return True
        if self._acl is not None and self._is_governed(table):
            return True
        if (getattr(self._rls, "_policies", None) or {}).get(table):
            return True
        return any(k[0] == table for k in self._col_policy_keys())

    def masked_columns(self, table: str) -> Set[str]:
        """Columns of ``table`` that carry an enabled column policy."""
        cols = self._col_policy_keys()
        return {k[1] for k, pol in cols.items()
                if k[0] == table and getattr(pol, "enabled", True)}

    def bypasses(self, principal: Principal) -> bool:
        """True if ``principal`` bypasses RLS (admin/superuser or bypass user)."""
        return self._bypass(self._ctx(principal))

    def table_readable(self, table: str, principal: Principal) -> bool:
        """Table-level read decision (SEC-VIS; SEC-ACL adds the ACL here only).

        bypass -> True; enabled SELECT RLS policy -> True; secure without
        one -> False. A policy-check error raises PermissionError (audited
        "policy evaluation failed"), exactly as ``read()`` does.
        """
        try:
            if self._bypass(self._ctx(principal)):
                return True
            if not self._acl_allows(table, principal, "SELECT"):
                return False
            if self._has_policy(table, RLSOperation.SELECT):
                return True
            return table not in self._secure
        except PermissionError:
            raise
        except Exception as exc:  # fail closed
            self._deny(table, "SELECT", principal,
                       f"policy evaluation failed: {type(exc).__name__}: {exc}")
            return False

    def view_row(self, table: str, row: Dict[str, Any],
                 principal: Optional[Principal]) -> Optional[Dict[str, Any]]:
        """The row as ``principal`` may see it (masked), or None if invisible.

        A row that is merely invisible is not audited (used per row to match
        DML predicates). A policy-evaluation error fails closed exactly as
        ``read()`` does (AUD27-6): ACCESS_DENIED is audited and
        PermissionError raised, so a row is never dropped silently.
        """
        if principal is None or not self.active:
            return row
        try:
            ctx = self._ctx(principal)
            if not self.table_readable(table, principal):
                return None
            if not self._bypass(ctx) and self._has_policy(table, RLSOperation.SELECT):
                if not self._rls.check_row_access(table, row, ctx, RLSOperation.SELECT):
                    return None
            if self._cols.get_policies_for_table(table):
                return self._cols.mask_row(table, row, set(principal.roles))
        except PermissionError:
            raise
        except Exception as exc:  # noqa: BLE001 - fail closed
            self._deny(table, "SELECT", principal,
                       f"policy evaluation failed: {type(exc).__name__}: {exc}")
        return row

    def mask_only(self, table: str, rows: List[Dict[str, Any]],
                  principal: Optional[Principal]) -> List[Dict[str, Any]]:
        """Apply column masking only (RLS already enforced by the write path).

        A masking error fails closed like ``read()`` (AUD27-6): audited
        ACCESS_DENIED plus PermissionError, never a raw exception.
        """
        if principal is None or not self.active:
            return rows
        try:
            if not self._cols.get_policies_for_table(table):
                return rows
            return self._cols.mask_rows(table, rows, set(principal.roles))
        except PermissionError:
            raise
        except Exception as exc:  # noqa: BLE001 - fail closed
            self._deny(table, "SELECT", principal,
                       f"policy evaluation failed: {type(exc).__name__}: {exc}")
        return rows

    # -- ACL (SEC-ACL) -------------------------------------------------
    def _governed(self) -> Optional[frozenset]:
        """ACL-governed tables, or None if the ACL state can't be computed
        (governed_tables()/acl_version() raised). None = fail closed: the gate
        is active and EVERY table counts as governed."""
        try:
            self._acl.acl_version()
            from engine.database_engine import is_internal_table
            return frozenset(t for t in self._acl.governed_tables()
                             if not is_internal_table(t))  # never governs internals
        except Exception as exc:  # noqa: BLE001
            self._audit_acl_error(exc)
            return None

    def _is_governed(self, table: str) -> bool:
        g = self._governed()
        return g is None or table in g

    def _audit_acl_error(self, exc: BaseException) -> None:
        """Audit an ACL evaluation error, at most once per 60 s."""
        import time
        now = time.monotonic()
        if now - getattr(self, "_acl_err_at", -1e9) < 60:
            return
        self._acl_err_at = now
        if self._audit is not None:
            try:
                self._audit.log_access_denied(
                    "system", "table", "*", "ACL",
                    reason=f"ACL evaluation failed: {type(exc).__name__}: {exc}")
            except Exception:  # noqa: BLE001
                pass

    def acl_governed(self, table: str) -> bool:
        """True if ``table`` is ACL-governed (True for every table on ACL error)."""
        return self._acl is not None and self._is_governed(table)

    def _in_system_action(self) -> bool:
        fn = self._system_action
        try:
            return bool(fn()) if fn is not None else False
        except Exception:  # noqa: BLE001
            return False

    def _acl_allows(self, table: str, principal: Principal, priv: str) -> bool:
        """ACL decision for ``priv`` on ``table`` (no audit). Fail closed.

        On an ACL-state error every table is governed; only the RLS admin
        bypass (no ACL lookup needed) and system actions still pass.
        """
        ac = self._acl
        if ac is None:
            return True
        governed = self._governed()
        if governed is not None and table not in governed:
            return True
        if self._in_system_action():
            return True
        try:
            if self._bypass(self._ctx(principal)):
                return True
        except Exception:  # noqa: BLE001
            return False
        if governed is None:
            return False  # ACL state unknown: deny all but the RLS admin bypass
        try:
            version = ac.acl_version()
            key = (principal.user, table, priv)
            with self._lock:
                if self._acl_cache_version != version:
                    self._acl_cache = {}
                    self._acl_cache_version = version
                hit = self._acl_cache.get(key)
            if hit is not None:
                return hit
            from services.data_plane.optional.admin.interface import (
                ObjectType, Privilege)
            um = getattr(ac, "_user_manager", None)
            user = um.get_user(principal.user) if um is not None else None
            if user is None or not getattr(user, "is_active", True):
                ok = False  # unknown or inactive user: no grants
            elif getattr(user, "is_superuser", False):
                ok = True
            else:
                ok = bool(ac.check_privilege(principal.user, Privilege[priv],
                                             ObjectType.TABLE, table))
            with self._lock:
                if self._acl_cache_version == version:
                    self._acl_cache[key] = ok
            return ok
        except Exception as exc:  # noqa: BLE001 - fail closed
            self._audit_acl_error(exc)
            return False

    def table_writable(self, table: str, op: str,
                       principal: Optional[Principal]) -> None:
        """Statement-level ACL check for a write. UPDATE/DELETE also need
        SELECT. Raises PermissionError (audited) when denied; no-op for
        ungoverned tables, trusted callers and bypass principals."""
        if principal is None or self._acl is None:
            return
        op_u = op.upper()
        if not self._is_governed(table):
            return
        need = [op_u] + (["SELECT"] if op_u in ("UPDATE", "DELETE") else [])
        for priv in need:
            if not self._acl_allows(table, principal, priv):
                self._deny(table, op_u, principal, f"no ACL {priv} grant")

    # -- helpers -------------------------------------------------------
    @staticmethod
    def _ctx(p: Principal) -> RLSContext:
        return RLSContext(user_id=p.user,
                          tenant_id=p.attributes.get("tenant_id"),
                          roles=sorted(p.roles),
                          attributes=dict(p.attributes))

    def _bypass(self, ctx: RLSContext) -> bool:
        fn = getattr(self._rls, "_should_bypass", None)
        return bool(fn(ctx)) if fn is not None else False

    def _has_policy(self, table: str, op: RLSOperation) -> bool:
        return any(getattr(pol, "enabled", True) and pol.applies_to(op)
                   for pol in list(self._rls.get_policies(table)))

    def _col_policy_keys(self) -> Dict[Any, Any]:
        """Snapshot of the column-policy dict (AUD27-6; it is replaced,
        never mutated, by ColumnSecurity writers)."""
        snap = getattr(self._cols, "_snapshot", None)
        if snap is not None:
            return snap()
        return dict(getattr(self._cols, "_policies", None) or {})

    def _deny(self, table: str, op: str, p: Principal, reason: str) -> None:
        if self._audit is not None:
            self._audit.log_access_denied(
                p.user, "table", table, op, reason=reason,
                tenant_id=p.attributes.get("tenant_id"))
        raise PermissionError(
            f"{op} on '{table}' denied for user '{p.user}': {reason}")

    def require_synced(self, p: Optional[Principal]) -> None:
        """Refuse a principal-bound call on an unsynced follower (AR-SEC-1).

        No admin exemption: a follower has no replicated users or roles.
        Unbound (trusted, p is None) calls are allowed.

        Raises:
            PermissionError: The follower is unsynced and ``p`` is bound.
        """
        if self.replica_unsynced and p is not None:
            self._deny('*', 'REPLICA', p, 'follower security state unsynced')

    def log_rls_filtered(self, table: str, op: str, principal: Optional[Principal],
                         count: int) -> None:
        """Audit that an UPDATE/DELETE by ``principal`` skipped ``count`` rows
        hidden by RLS (RLS_FILTERED). No-op when nothing was filtered, no
        principal is bound or no audit log is configured."""
        if principal is None or count <= 0 or self._audit is None:
            return
        from datetime import datetime
        from services.data_plane.optional.security.audit_log import (
            AuditAction, AuditEvent, AuditSeverity)
        self._audit.log(AuditEvent(
            event_id=self._audit._generate_event_id(),
            timestamp=datetime.utcnow(),
            action=AuditAction.RLS_FILTERED,
            severity=AuditSeverity.INFO,
            user_id=principal.user,
            tenant_id=principal.attributes.get("tenant_id"),
            resource_type="table",
            resource_name=table,
            success=True,
            metadata={"op": op.upper(), "rows_filtered": int(count)},
        ))

    # -- enforcement ---------------------------------------------------
    def read(self, table: str, rows: List[Dict[str, Any]],
             principal: Optional[Principal]) -> List[Dict[str, Any]]:
        """Filter and mask SOURCE rows (before projection) for ``principal``.

        Raises PermissionError (and audits) if a policy raises.
        """
        if principal is None or not self.active:
            return rows
        ctx = self._ctx(principal)
        if not self._acl_allows(table, principal, "SELECT"):
            self._deny(table, "SELECT", principal, "no ACL SELECT grant")
        try:
            if not self._bypass(ctx) and self._has_policy(table, RLSOperation.SELECT):
                rows = [r for r in rows if self._rls.check_row_access(
                    table, r, ctx, RLSOperation.SELECT)]
            elif not self.table_readable(table, principal):
                if self._audit is not None:
                    self._audit.log_access_denied(
                        principal.user, "table", table, "SELECT",
                        reason="secure table has no SELECT policy",
                        tenant_id=principal.attributes.get("tenant_id"))
                return []
            if self._cols.get_policies_for_table(table):
                rows = self._cols.mask_rows(table, rows, set(principal.roles))
        except PermissionError:
            raise
        except Exception as exc:  # fail closed
            self._deny(table, "SELECT", principal,
                       f"policy evaluation failed: {type(exc).__name__}: {exc}")
        return rows

    def check_write(self, table: str, op: str,
                    old_row: Optional[Dict[str, Any]],
                    new_row: Optional[Dict[str, Any]],
                    principal: Optional[Principal]) -> None:
        """Allow or deny one row write. ``op`` is INSERT, UPDATE or DELETE.

        Raises PermissionError and records an ACCESS_DENIED audit event.
        """
        if principal is None or not self.active:
            return
        op_u = op.upper()
        rls_op = _OPS.get(op_u)
        if rls_op is None or rls_op is RLSOperation.SELECT:
            raise ValueError(f"unknown write op {op!r}")
        self.table_writable(table, op_u, principal)
        ctx = self._ctx(principal)
        try:
            if self._bypass(ctx):
                return
            if not self._has_policy(table, rls_op):
                if table in self._secure:
                    self._deny(table, op_u, principal,
                               "secure table has no policy for this operation")
                return
            if rls_op is RLSOperation.INSERT:
                ok = self._rls.check_row_insert(table, new_row or {}, ctx)
            elif rls_op is RLSOperation.UPDATE:
                ok = self._rls.check_row_update(table, old_row or {},
                                                new_row or {}, ctx)
            else:
                ok = self._rls.check_row_access(table, old_row or {}, ctx,
                                                RLSOperation.DELETE)
        except PermissionError:
            raise
        except Exception as exc:  # fail closed
            self._deny(table, op_u, principal,
                       f"policy evaluation failed: {type(exc).__name__}: {exc}")
        if not ok:
            self._deny(table, op_u, principal, "row-level security policy")


__all__ = ["SecurityGate"]
