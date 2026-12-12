# Row-Level Security (RLS)
# Phase 9.1: Fine-grained access control at the row level

from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Optional, Set
from enum import Enum
import logging
import warnings

_logger = logging.getLogger(__name__)


class RLSWriteCoverageWarning(UserWarning):
    """A table has an RLS policy for SELECT but none for some write ops.

    Without INSERT/UPDATE/DELETE coverage a user can write rows they then
    cannot see (plant rows into another tenant) and probe hidden keys, e.g.
    a duplicate-primary-key error on INSERT reveals that a hidden row
    exists (AUD27-8). Add a policy for every write operation, or one with
    ``RLSOperation.ALL``.
    """


class RLSOperation(Enum):
    """Operations that RLS policies apply to."""
    SELECT = "SELECT"
    INSERT = "INSERT"
    UPDATE = "UPDATE"
    DELETE = "DELETE"
    ALL = "ALL"


@dataclass
class RLSContext:
    """Context for evaluating RLS policies.

    Contains information about the current user/session
    that policies can use to filter rows.
    """
    user_id: str
    tenant_id: Optional[str] = None
    roles: List[str] = field(default_factory=list)
    attributes: Dict[str, Any] = field(default_factory=dict)

    def has_role(self, role: str) -> bool:
        """Check if context has a specific role."""
        return role in self.roles

    def get_attribute(self, name: str, default: Any = None) -> Any:
        """Get a context attribute."""
        return self.attributes.get(name, default)


@dataclass
class RLSPolicy:
    """Row-Level Security Policy definition.

    Defines conditions that rows must meet for a user
    to access them.
    """
    name: str
    table: str
    operations: Set[RLSOperation]
    # Filter function: (row, context) -> bool
    filter_fn: Callable[[Dict[str, Any], RLSContext], bool]
    # Optional check function for INSERT/UPDATE: (new_row, context) -> bool
    check_fn: Optional[Callable[[Dict[str, Any], RLSContext], bool]] = None
    enabled: bool = True
    description: str = ""

    def applies_to(self, operation: RLSOperation) -> bool:
        """Check if policy applies to an operation."""
        if RLSOperation.ALL in self.operations:
            return True
        return operation in self.operations


class RowLevelSecurity:
    """Row-Level Security enforcement.

    Provides fine-grained access control by filtering rows
    based on user context and defined policies.

    Example:
        rls = RowLevelSecurity()

        # Policy: Users can only see their own orders
        rls.add_policy(RLSPolicy(
            name="user_orders",
            table="orders",
            operations={RLSOperation.ALL},
            filter_fn=lambda row, ctx: row.get('user_id') == ctx.user_id
        ))

        # Filter rows based on current user
        context = RLSContext(user_id="user123")
        visible_orders = rls.filter_rows("orders", all_orders, context)
    """

    def __init__(self):
        # table -> list of policies
        self._policies: Dict[str, List[RLSPolicy]] = {}
        # Bypass users (e.g., admins)
        self._bypass_users: Set[str] = set()
        # Bypass roles
        self._bypass_roles: Set[str] = {"admin", "superuser"}

    def add_policy(self, policy: RLSPolicy, warn: bool = True) -> None:
        """Add an RLS policy.

        Args:
            policy: RLS policy to add
            warn: emit the write-coverage warning now. Bulk loaders pass
                False and call :meth:`check_write_coverage` once per table
                after loading (AUD27-8).
        """
        if policy.table not in self._policies:
            self._policies[policy.table] = []
        self._policies[policy.table].append(policy)
        if warn:
            self._warn_write_coverage(policy)

    def check_write_coverage(self, table: str) -> List[str]:
        """Warn once for ``table`` if SELECT is covered but some write op is
        not; return the uncovered write ops (empty when covered)."""
        missing = self.missing_write_coverage(table)
        if missing:
            msg = (f"RLS policies on table {table!r} cover SELECT but no "
                   f"policy covers {', '.join(missing)}: users can write rows "
                   f"they cannot see and probe hidden keys. Add policies for "
                   f"those operations or use RLSOperation.ALL.")
            _logger.warning(msg)
            warnings.warn(msg, RLSWriteCoverageWarning, stacklevel=2)
        return missing

    _WRITE_OPS = (RLSOperation.INSERT, RLSOperation.UPDATE, RLSOperation.DELETE)

    def missing_write_coverage(self, table: str) -> List[str]:
        """Write operations no policy on ``table`` covers, when some policy
        covers SELECT (empty list otherwise). See RLSWriteCoverageWarning."""
        pols = list(self._policies.get(table, []))
        if not any(p.applies_to(RLSOperation.SELECT) for p in pols):
            return []
        return [op.value for op in self._WRITE_OPS
                if not any(p.applies_to(op) for p in pols)]

    def _warn_write_coverage(self, policy: RLSPolicy) -> None:
        """Warn (warnings + logging) when ``policy`` covers SELECT and the
        table still lacks a policy for INSERT/UPDATE/DELETE (AUD27-8)."""
        if not policy.applies_to(RLSOperation.SELECT):
            return
        missing = self.missing_write_coverage(policy.table)
        if not missing:
            return
        msg = (f"RLS policy {policy.name!r} on table {policy.table!r} covers "
               f"SELECT but no policy covers {', '.join(missing)}: users can "
               f"write rows they cannot see and probe hidden keys (e.g. a "
               f"duplicate primary key). Add policies for those operations "
               f"or use RLSOperation.ALL.")
        _logger.warning(msg)
        warnings.warn(msg, RLSWriteCoverageWarning, stacklevel=3)

    def remove_policy(self, table: str, policy_name: str) -> bool:
        """Remove an RLS policy by name.

        Args:
            table: Table name
            policy_name: Policy name

        Returns:
            True if policy was removed
        """
        if table not in self._policies:
            return False

        original_len = len(self._policies[table])
        self._policies[table] = [
            p for p in self._policies[table]
            if p.name != policy_name
        ]
        return len(self._policies[table]) < original_len

    def enable_policy(self, table: str, policy_name: str) -> bool:
        """Enable an RLS policy.

        Args:
            table: Table name
            policy_name: Policy name

        Returns:
            True if policy was found and enabled
        """
        for policy in self._policies.get(table, []):
            if policy.name == policy_name:
                policy.enabled = True
                return True
        return False

    def disable_policy(self, table: str, policy_name: str) -> bool:
        """Disable an RLS policy.

        Args:
            table: Table name
            policy_name: Policy name

        Returns:
            True if policy was found and disabled
        """
        for policy in self._policies.get(table, []):
            if policy.name == policy_name:
                policy.enabled = False
                return True
        return False

    def add_bypass_user(self, user_id: str) -> None:
        """Add a user that bypasses RLS checks."""
        self._bypass_users.add(user_id)

    def remove_bypass_user(self, user_id: str) -> None:
        """Remove a user from RLS bypass."""
        self._bypass_users.discard(user_id)

    def add_bypass_role(self, role: str) -> None:
        """Add a role that bypasses RLS checks."""
        self._bypass_roles.add(role)

    def _should_bypass(self, context: RLSContext) -> bool:
        """Check if context should bypass RLS."""
        if context.user_id in self._bypass_users:
            return True
        for role in context.roles:
            if role in self._bypass_roles:
                return True
        return False

    def filter_rows(
        self,
        table: str,
        rows: List[Dict[str, Any]],
        context: RLSContext,
        operation: RLSOperation = RLSOperation.SELECT
    ) -> List[Dict[str, Any]]:
        """Filter rows based on RLS policies.

        Args:
            table: Table name
            rows: List of rows to filter
            context: User context for policy evaluation
            operation: Operation being performed

        Returns:
            Filtered list of rows visible to user
        """
        if self._should_bypass(context):
            return rows

        policies = self._get_applicable_policies(table, operation)
        if not policies:
            return rows

        return [
            row for row in rows
            if self._row_passes_policies(row, context, policies)
        ]

    def check_row_access(
        self,
        table: str,
        row: Dict[str, Any],
        context: RLSContext,
        operation: RLSOperation
    ) -> bool:
        """Check if user can access a specific row.

        Args:
            table: Table name
            row: Row to check
            context: User context
            operation: Operation being performed

        Returns:
            True if access is allowed
        """
        if self._should_bypass(context):
            return True

        policies = self._get_applicable_policies(table, operation)
        if not policies:
            return True

        return self._row_passes_policies(row, context, policies)

    def check_row_insert(
        self,
        table: str,
        row: Dict[str, Any],
        context: RLSContext
    ) -> bool:
        """Check if user can insert a row.

        Args:
            table: Table name
            row: Row to insert
            context: User context

        Returns:
            True if insert is allowed
        """
        if self._should_bypass(context):
            return True

        policies = self._get_applicable_policies(table, RLSOperation.INSERT)
        for policy in policies:
            if policy.check_fn and not policy.check_fn(row, context):
                return False
            # Also check filter_fn (user should only insert rows they can see)
            if not policy.filter_fn(row, context):
                return False

        return True

    def check_row_update(
        self,
        table: str,
        old_row: Dict[str, Any],
        new_row: Dict[str, Any],
        context: RLSContext
    ) -> bool:
        """Check if user can update a row.

        Args:
            table: Table name
            old_row: Existing row
            new_row: Updated row
            context: User context

        Returns:
            True if update is allowed
        """
        if self._should_bypass(context):
            return True

        policies = self._get_applicable_policies(table, RLSOperation.UPDATE)
        for policy in policies:
            # Check access to old row
            if not policy.filter_fn(old_row, context):
                return False
            # Check that new row is also visible
            if not policy.filter_fn(new_row, context):
                return False
            # Run check function if defined
            if policy.check_fn and not policy.check_fn(new_row, context):
                return False

        return True

    def _get_applicable_policies(
        self,
        table: str,
        operation: RLSOperation
    ) -> List[RLSPolicy]:
        """Get policies applicable to table and operation."""
        return [
            p for p in self._policies.get(table, [])
            if p.enabled and p.applies_to(operation)
        ]

    def _row_passes_policies(
        self,
        row: Dict[str, Any],
        context: RLSContext,
        policies: List[RLSPolicy]
    ) -> bool:
        """Check if row passes all policies (AND logic)."""
        for policy in policies:
            if not policy.filter_fn(row, context):
                return False
        return True

    def get_policies(self, table: str) -> List[RLSPolicy]:
        """Get all policies for a table.

        Args:
            table: Table name

        Returns:
            List of RLS policies
        """
        return self._policies.get(table, []).copy()

    def list_tables_with_rls(self) -> List[str]:
        """List tables that have RLS policies.

        Returns:
            List of table names
        """
        return list(self._policies.keys())

    def get_stats(self) -> Dict[str, Any]:
        """Get RLS statistics.

        Returns:
            Statistics dict
        """
        total_policies = sum(len(p) for p in self._policies.values())
        enabled_policies = sum(
            1 for policies in self._policies.values()
            for p in policies if p.enabled
        )

        return {
            "tables_with_rls": len(self._policies),
            "total_policies": total_policies,
            "enabled_policies": enabled_policies,
            "bypass_users": len(self._bypass_users),
            "bypass_roles": len(self._bypass_roles),
        }


# Common policy builders
def tenant_isolation_policy(table: str, tenant_column: str = "tenant_id") -> RLSPolicy:
    """Create a tenant isolation policy.

    Args:
        table: Table name
        tenant_column: Column containing tenant ID

    Returns:
        RLS policy for tenant isolation
    """
    return RLSPolicy(
        name=f"{table}_tenant_isolation",
        table=table,
        operations={RLSOperation.ALL},
        # AUD14-12: a context without a tenant sees no rows (fail closed).
        filter_fn=lambda row, ctx: (
            ctx.tenant_id is not None and
            row.get(tenant_column) == ctx.tenant_id
        ),
        description=f"Isolate {table} by tenant"
    )


def owner_only_policy(table: str, owner_column: str = "owner_id") -> RLSPolicy:
    """Create an owner-only access policy.

    Args:
        table: Table name
        owner_column: Column containing owner user ID

    Returns:
        RLS policy for owner-only access
    """
    return RLSPolicy(
        name=f"{table}_owner_only",
        table=table,
        operations={RLSOperation.ALL},
        filter_fn=lambda row, ctx: row.get(owner_column) == ctx.user_id,
        description=f"Only owner can access {table} rows"
    )


def department_policy(table: str, dept_column: str = "department") -> RLSPolicy:
    """Create a department-based access policy.

    Args:
        table: Table name
        dept_column: Column containing department

    Returns:
        RLS policy for department access

    A row matches when its department equals the context's ``department``
    attribute and both are not None (a row without a department never
    matches a context without one, AUD14-12). The ``manager`` role is
    intentionally granted SELECT on every department's rows (cross-
    department read); this is the only exception.
    """
    def _match(row: Dict[str, Any], ctx: "RLSContext") -> bool:
        if ctx.has_role("manager"):
            return True  # explicit: managers read all departments
        dept = ctx.get_attribute("department")
        return dept is not None and row.get(dept_column) == dept

    return RLSPolicy(
        name=f"{table}_department",
        table=table,
        operations={RLSOperation.SELECT},
        filter_fn=_match,
        description=f"Access {table} by department"
    )
