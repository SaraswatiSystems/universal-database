"""
Constraint Validator - Phase 13

Unified validator for all constraint types.
"""

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Callable, Tuple
import threading

from .interface import (
    IConstraintManager,
    Constraint,
    ConstraintType,
    ConstraintViolation,
    IForeignKeyResolver,
)
from .foreign_key import ForeignKeyManager, ForeignKeyConstraint
from .check_constraint import CheckConstraintManager, CheckConstraint
from .unique_constraint import UniqueConstraintManager, UniqueConstraint
from .default_value import DefaultValueManager, DefaultValue


@dataclass
class ValidationResult:
    """Result of constraint validation."""
    is_valid: bool
    violations: List[ConstraintViolation] = field(default_factory=list)
    applied_defaults: Dict[str, Any] = field(default_factory=dict)

    def __bool__(self) -> bool:
        return self.is_valid


class ConstraintValidator(IConstraintManager):
    """
    Unified constraint validator and manager.

    Combines:
    - Foreign key constraints
    - Check constraints
    - Unique constraints
    - Default values

    Provides a single interface for all constraint operations.
    """

    def __init__(self, fk_resolver: Optional[IForeignKeyResolver] = None):
        self._foreign_keys = ForeignKeyManager(fk_resolver)
        self._checks = CheckConstraintManager()
        self._uniques = UniqueConstraintManager()
        self._defaults = DefaultValueManager()
        self._lock = threading.RLock()
        # Insert writers validate outside the engine's table lock. Each in-flight insert
        # records the table's CHECK generation it validated against (per thread) until
        # on_insert; adding a CHECK bumps the generation and drains older writers.
        self._pending_lock = threading.Lock()
        self._check_gen: Dict[str, int] = {}
        self._pending: Dict[str, Dict[int, int]] = {}

    def set_fk_resolver(self, resolver: IForeignKeyResolver) -> None:
        """Set the foreign key resolver."""
        self._foreign_keys.set_resolver(resolver)
        engine = getattr(resolver, '_engine', None)
        if engine is not None and hasattr(engine, 'get_schema'):
            self._checks.set_schema_source(lambda t, e=engine: self._engine_columns(e, t))

    @staticmethod
    def _engine_columns(engine: Any, table: str) -> Optional[List[str]]:
        """Column names of *table*, or None (skip validation) while reloading
        persisted constraints or when the table is not in the catalog."""
        if getattr(engine, '_loading_constraints', False):
            return None
        try:
            if not engine.table_exists(table):
                return None
            return list(engine.get_schema(table).keys())
        except Exception:
            return None

    # ============== Constraint Management ==============

    def add_constraint(self, constraint: Constraint) -> bool:
        """Add a constraint of any type."""
        with self._lock:
            if isinstance(constraint, ForeignKeyConstraint):
                self._foreign_keys.add_foreign_key(constraint)
            elif isinstance(constraint, CheckConstraint):
                self._checks.add_check(constraint)
                with self._pending_lock:
                    t = constraint.table_name
                    self._check_gen[t] = self._check_gen.get(t, 0) + 1
            elif isinstance(constraint, UniqueConstraint):
                self._uniques.add_unique(constraint)
            else:
                raise ValueError(f"Unknown constraint type: {type(constraint)}")
            return True

    def remove_constraint(self, table_name: str, constraint_name: str) -> bool:
        """Remove a constraint by name."""
        with self._lock:
            # Try each manager
            if self._foreign_keys.remove_foreign_key(table_name, constraint_name):
                return True
            if self._checks.remove_check(table_name, constraint_name):
                return True
            if self._uniques.remove_unique(table_name, constraint_name):
                return True
            return False

    def get_constraints(self, table_name: str) -> List[Constraint]:
        """Get all constraints for a table."""
        with self._lock:
            result: List[Constraint] = []
            result.extend(self._foreign_keys.get_foreign_keys(table_name))
            result.extend(self._checks.get_checks(table_name))
            result.extend(self._uniques.get_uniques(table_name))
            return result

    def enable_constraint(self, table_name: str, constraint_name: str) -> bool:
        """Enable a constraint."""
        with self._lock:
            for constraint in self.get_constraints(table_name):
                if constraint.name == constraint_name:
                    constraint.enabled = True
                    return True
            return False

    def disable_constraint(self, table_name: str, constraint_name: str) -> bool:
        """Disable a constraint."""
        with self._lock:
            for constraint in self.get_constraints(table_name):
                if constraint.name == constraint_name:
                    constraint.enabled = False
                    return True
            return False

    # ============== Default Values ==============

    def set_default(self, default: DefaultValue) -> None:
        """Set a default value for a column."""
        self._defaults.set_default(default)

    def remove_default(self, table_name: str, column_name: str) -> bool:
        """Remove a default value."""
        return self._defaults.remove_default(table_name, column_name)

    def create_sequence(self, name: str, **kwargs) -> None:
        """Create a sequence for auto-increment."""
        self._defaults.create_sequence(name, **kwargs)

    # ============== Validation ==============

    def validate_insert(
        self,
        table_name: str,
        row: Dict[str, Any]
    ) -> List[ConstraintViolation]:
        """Validate all constraints for an insert."""
        violations = []

        with self._lock:
            # Apply defaults first
            row = self._defaults.apply_defaults(table_name, row)

        # Foreign keys read other tables through the engine (taking table locks), so
        # they run outside self._lock to avoid an ABBA deadlock with deletes.
        violations.extend(self._foreign_keys.validate_insert(table_name, row))

        with self._lock:
            # Validate check constraints
            violations.extend(
                self._checks.validate(table_name, row)
            )

            # Validate unique constraints
            violations.extend(
                self._uniques.validate_insert(table_name, row)
            )

        return violations

    def validate_update(
        self,
        table_name: str,
        old_row: Dict[str, Any],
        new_row: Dict[str, Any]
    ) -> List[ConstraintViolation]:
        """Validate all constraints for an update."""
        violations = []

        # Outside self._lock: FK checks take engine table locks (see validate_insert).
        violations.extend(self._foreign_keys.validate_update(table_name, old_row, new_row))

        with self._lock:
            # Validate check constraints
            violations.extend(
                self._checks.validate(table_name, new_row)
            )

            # Validate unique constraints
            violations.extend(
                self._uniques.validate_update(table_name, old_row, new_row)
            )

        return violations

    def validate_update_batch(
        self,
        table_name: str,
        pairs: List[Tuple[Dict[str, Any], Dict[str, Any]]]
    ) -> List[ConstraintViolation]:
        """Validate all constraints for one multi-row UPDATE statement.

        FK and CHECK are checked per row; UNIQUE is checked at statement end
        against the final state (see ``UniqueConstraintManager.validate_update_batch``).
        """
        violations: List[ConstraintViolation] = []
        for old_row, new_row in pairs:
            violations.extend(self._foreign_keys.validate_update(table_name, old_row, new_row))
        with self._lock:
            for _, new_row in pairs:
                violations.extend(self._checks.validate(table_name, new_row))
            violations.extend(self._uniques.validate_update_batch(table_name, pairs))
        return violations

    def validate_delete(
        self,
        table_name: str,
        row: Dict[str, Any]
    ) -> List[ConstraintViolation]:
        """Validate deletion doesn't violate referencing constraints."""
        # Outside self._lock: FK checks take engine table locks (see validate_insert).
        return self._foreign_keys.validate_delete(table_name, row)

    def validate_and_apply_defaults(
        self,
        table_name: str,
        row: Dict[str, Any]
    ) -> ValidationResult:
        """
        Validate a row for insert and apply defaults.

        Returns:
            ValidationResult with validation status and applied defaults
        """
        with self._pending_lock:
            self._pending.setdefault(table_name, {})[threading.get_ident()] = \
                self._check_gen.get(table_name, 0)
        with self._lock:
            # Store original values
            original = dict(row)

            # Apply defaults
            row = self._defaults.apply_defaults(table_name, row)

            # Find what was applied
            applied = {
                k: v for k, v in row.items()
                if k not in original or original[k] is None
            }

        # Validate outside self._lock (FK checks take engine table locks).
        try:
            violations = self.validate_insert(table_name, row)
        except BaseException:
            self._end_pending(table_name)
            raise
        if violations:
            self._end_pending(table_name)  # rejected: this insert will not write
        if True:
            return ValidationResult(
                is_valid=len(violations) == 0,
                violations=violations,
                applied_defaults=applied
            )

    # ============== Index Maintenance ==============

    def on_insert(self, table_name: str, row: Dict[str, Any]) -> None:
        """Update indexes after insert."""
        self._end_pending(table_name)
        self._uniques.on_insert(table_name, row)

    def _end_pending(self, table_name: str) -> None:
        """Forget this thread's in-flight insert on ``table_name``."""
        with self._pending_lock:
            waiting = self._pending.get(table_name)
            if waiting:
                waiting.pop(threading.get_ident(), None)

    def check_generation(self, table_name: str) -> int:
        """Number of CHECK constraints ever added to ``table_name`` (monotonic)."""
        with self._pending_lock:
            return self._check_gen.get(table_name, 0)

    def wait_for_writers(self, table_name: str, generation: int, timeout: float) -> None:
        """Wait until no insert that validated before ``generation`` can still write.

        Writers on the calling thread and on dead threads are ignored (a dead thread
        cannot write; an insert that failed after validation leaves a stale entry that
        its thread's next insert on the table overwrites).

        Raises:
            TimeoutError: other live writers did not finish within ``timeout`` seconds.
        """
        import time
        me = threading.get_ident()
        deadline = time.monotonic() + timeout
        while True:
            with self._pending_lock:
                waiting = self._pending.get(table_name, {})
                stale = [t for t, g in waiting.items() if g < generation and t != me]
                if stale:
                    alive = {th.ident for th in threading.enumerate()}
                    for t in [t for t in stale if t not in alive]:
                        waiting.pop(t, None)
                    stale = [t for t in stale if t in alive]
            if not stale:
                return
            if time.monotonic() >= deadline:
                raise TimeoutError(f"In-flight inserts on '{table_name}' did not finish "
                                   f"within {timeout}s")
            time.sleep(0.0005)

    def on_update(
        self,
        table_name: str,
        old_row: Dict[str, Any],
        new_row: Dict[str, Any]
    ) -> None:
        """Update indexes after update."""
        self._uniques.on_update(table_name, old_row, new_row)

    def on_update_batch(
        self,
        table_name: str,
        pairs: List[Tuple[Dict[str, Any], Dict[str, Any]]]
    ) -> None:
        """Update indexes after a multi-row update (old keys out, then new keys in)."""
        self._uniques.on_update_batch(table_name, pairs)

    def on_delete(self, table_name: str, row: Dict[str, Any]) -> None:
        """Update indexes after delete."""
        self._uniques.on_delete(table_name, row)

    # ============== Cascade Operations ==============

    def execute_delete_cascade(
        self,
        table_name: str,
        row: Dict[str, Any]
    ) -> Dict[str, int]:
        """Execute cascading delete operations."""
        return self._foreign_keys.execute_delete_cascade(table_name, row)

    def execute_update_cascade(
        self,
        table_name: str,
        old_row: Dict[str, Any],
        new_row: Dict[str, Any]
    ) -> Dict[str, int]:
        """Execute cascading update operations."""
        return self._foreign_keys.execute_update_cascade(table_name, old_row, new_row)

    # ============== Specialized Accessors ==============

    @property
    def foreign_keys(self) -> ForeignKeyManager:
        """Access the foreign key manager."""
        return self._foreign_keys

    @property
    def checks(self) -> CheckConstraintManager:
        """Access the check constraint manager."""
        return self._checks

    @property
    def uniques(self) -> UniqueConstraintManager:
        """Access the unique constraint manager."""
        return self._uniques

    @property
    def defaults(self) -> DefaultValueManager:
        """Access the default value manager."""
        return self._defaults

    # ============== Bulk Operations ==============

    def validate_bulk_insert(
        self,
        table_name: str,
        rows: List[Dict[str, Any]]
    ) -> Dict[int, List[ConstraintViolation]]:
        """
        Validate multiple rows for bulk insert.

        Returns:
            Dict mapping row index to violations (only invalid rows included)
        """
        violations_by_row = {}

        for i, row in enumerate(rows):  # no outer lock: FK checks take engine table locks
            violations = self.validate_insert(table_name, row)
            if violations:
                violations_by_row[i] = violations

        return violations_by_row

    def drop_table_constraints(self, table_name: str) -> int:
        """
        Remove all constraints for a table.

        Returns:
            Number of constraints removed
        """
        count = 0

        with self._lock:
            for constraint in self.get_constraints(table_name):
                if self.remove_constraint(table_name, constraint.name):
                    count += 1

            # Remove defaults
            defaults = self._defaults.get_defaults(table_name)
            for col_name in list(defaults.keys()):
                if self._defaults.remove_default(table_name, col_name):
                    count += 1

        return count

    def get_table_summary(self, table_name: str) -> Dict[str, Any]:
        """
        Get a summary of all constraints for a table.

        Returns:
            Dict with constraint counts and details
        """
        with self._lock:
            fks = self._foreign_keys.get_foreign_keys(table_name)
            checks = self._checks.get_checks(table_name)
            uniques = self._uniques.get_uniques(table_name)
            defaults = self._defaults.get_defaults(table_name)

            return {
                "table_name": table_name,
                "foreign_keys": len(fks),
                "check_constraints": len(checks),
                "unique_constraints": len(uniques),
                "default_values": len(defaults),
                "total_constraints": len(fks) + len(checks) + len(uniques),
                "foreign_key_names": [fk.name for fk in fks],
                "check_names": [c.name for c in checks],
                "unique_names": [u.name for u in uniques],
                "columns_with_defaults": list(defaults.keys()),
            }
