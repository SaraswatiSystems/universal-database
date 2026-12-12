"""
Foreign Key Constraints - Phase 13

Implements referential integrity with CASCADE, SET NULL, RESTRICT actions.
"""

from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Callable, Dict, List, Optional, Set, Tuple
import threading

from .interface import (
    validate_column_list, validate_constraint_name,
    Constraint,
    ConstraintType,
    ConstraintViolation,
    ConstraintViolationError,
    IForeignKeyResolver,
)


class ForeignKeyAction(Enum):
    """Actions for ON DELETE / ON UPDATE."""
    NO_ACTION = "no_action"      # Check at end of statement
    RESTRICT = "restrict"        # Check immediately, prevent
    CASCADE = "cascade"          # Propagate change
    SET_NULL = "set_null"        # Set to NULL
    SET_DEFAULT = "set_default"  # Set to default value


@dataclass
class ForeignKeyConstraint(Constraint):
    """
    Foreign key constraint definition.

    Example:
        FOREIGN KEY (dept_id) REFERENCES departments(id)
        ON DELETE CASCADE ON UPDATE SET NULL
    """
    # Referencing side (this table)
    referencing_columns: List[str] = field(default_factory=list)

    # Referenced side (parent table)
    referenced_table: str = ""
    referenced_columns: List[str] = field(default_factory=list)

    # Actions
    on_delete: ForeignKeyAction = ForeignKeyAction.NO_ACTION
    on_update: ForeignKeyAction = ForeignKeyAction.NO_ACTION

    def __post_init__(self):
        self.constraint_type = ConstraintType.FOREIGN_KEY
        if not self.columns:
            self.columns = self.referencing_columns

    def validate_structure(self) -> Optional[str]:
        """Validate constraint structure."""
        if not self.referencing_columns:
            return "Foreign key must specify referencing columns"
        if not self.referenced_table:
            return "Foreign key must specify referenced table"
        if not self.referenced_columns:
            return "Foreign key must specify referenced columns"
        if len(self.referencing_columns) != len(self.referenced_columns):
            return "Number of referencing and referenced columns must match"
        return None


class ParentKeyCache:
    """Per-(parent table, columns) key set for FK parent checks.

    Correctness rests on ``invalidate(table)`` being called (under the writer's
    table lock) after EVERY storage mutation of ``table``: each call bumps a
    per-table version and drops its sets. A set is stored only if the version
    did not move while it was loaded. Only positive hits are trusted; a miss
    falls back to the resolver, so a stale set can never reject a valid row.
    The cache is inert until ``enable(loader)`` is called by whoever wires the
    invalidation hook.
    """

    BUILD_AFTER = 32  # lookups without an invalidation before a set is built

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._versions: Dict[str, int] = {}
        self._quiet: Dict[str, int] = {}
        self._sets: Dict[Tuple[str, Tuple[str, ...]], Tuple[int, frozenset]] = {}
        self._loader: Optional[Callable[[str], List[Dict[str, Any]]]] = None

    def enable(self, loader: Callable[[str], List[Dict[str, Any]]]) -> None:
        """Activate with a ``table -> rows`` loader (reads committed storage)."""
        with self._lock:
            self._loader = loader
            self._sets.clear()

    def disable(self) -> None:
        """Deactivate and drop every set."""
        with self._lock:
            self._loader = None
            self._sets.clear()

    @property
    def enabled(self) -> bool:
        """True once a loader has been supplied."""
        return self._loader is not None

    def invalidate(self, table: Optional[str] = None) -> None:
        """Forget cached keys of ``table`` (all tables when None)."""
        with self._lock:
            if table is None:
                for t in list(self._versions):
                    self._versions[t] += 1
                self._quiet.clear()
                self._sets.clear()
                return
            self._versions[table] = self._versions.get(table, 0) + 1
            self._quiet[table] = 0
            for k in [k for k in self._sets if k[0] == table]:
                del self._sets[k]

    def contains(self, table: str, values: Dict[str, Any]) -> bool:
        """True only if the key is known present; False means "ask the resolver"."""
        if any(v is None for v in values.values()):
            return False
        cols = tuple(sorted(values))
        key = tuple(values[c] for c in cols)
        with self._lock:
            loader = self._loader
            if loader is None:
                return False
            version = self._versions.get(table, 0)
            entry = self._sets.get((table, cols))
            if entry is not None and entry[0] == version:
                return key in entry[1]
            quiet = self._quiet.get(table, 0) + 1
            self._quiet[table] = quiet
            if quiet < self.BUILD_AFTER:
                return False
        try:
            keys = frozenset(tuple(r.get(c) for c in cols) for r in loader(table))
        except Exception:
            return False
        with self._lock:
            if self._loader is loader and self._versions.get(table, 0) == version:
                self._sets[(table, cols)] = (version, keys)
        return key in keys


class ForeignKeyManager:
    """
    Manages foreign key constraints for all tables.

    Supports:
    - Adding/removing foreign keys
    - Validating referential integrity
    - CASCADE, SET NULL, RESTRICT actions
    - Circular reference detection
    """

    def __init__(self, resolver: Optional[IForeignKeyResolver] = None):
        self._constraints: Dict[str, Dict[str, ForeignKeyConstraint]] = {}
        # Map: referenced_table -> list of (referencing_table, constraint_name)
        self._reverse_index: Dict[str, List[Tuple[str, str]]] = {}
        self._resolver = resolver
        # (table, column) -> default value, used by ON DELETE SET DEFAULT
        self._default_provider: Optional[Callable[[str, str], Any]] = None
        self._lock = threading.RLock()
        self.parent_keys = ParentKeyCache()

    def invalidate_parent_keys(self, table: Optional[str] = None) -> None:
        """Drop cached parent keys of ``table``; call after every write to it."""
        self.parent_keys.invalidate(table)

    def set_default_provider(self, provider: Callable[[str, str], Any]) -> None:
        """Set the ``(table, column) -> default`` callable for ON DELETE SET DEFAULT."""
        self._default_provider = provider

    def set_resolver(self, resolver: IForeignKeyResolver) -> None:
        """Set the foreign key resolver for lookups."""
        self._resolver = resolver

    def add_foreign_key(self, fk: ForeignKeyConstraint) -> None:
        """
        Add a foreign key constraint.

        Args:
            fk: Foreign key constraint to add

        Raises:
            ValueError: If constraint is invalid or creates a cycle
        """
        validate_constraint_name(fk.name)
        validate_constraint_name(fk.table_name, "table name")
        validate_column_list(fk.referencing_columns, "referencing_columns")
        validate_constraint_name(fk.referenced_table, "referenced table")
        validate_column_list(fk.referenced_columns, "referenced_columns")
        error = fk.validate_structure()
        if error:
            raise ValueError(error)

        # Check for circular references
        if self._creates_cycle(fk):
            raise ValueError(
                f"Foreign key creates circular reference: "
                f"{fk.table_name} -> {fk.referenced_table}"
            )

        with self._lock:
            if fk.table_name not in self._constraints:
                self._constraints[fk.table_name] = {}

            if fk.name in self._constraints[fk.table_name]:
                raise ValueError(
                    f"Constraint '{fk.name}' already exists on table '{fk.table_name}'"
                )

            self._constraints[fk.table_name][fk.name] = fk

            # Update reverse index
            if fk.referenced_table not in self._reverse_index:
                self._reverse_index[fk.referenced_table] = []
            self._reverse_index[fk.referenced_table].append(
                (fk.table_name, fk.name)
            )

    def remove_foreign_key(self, table_name: str, constraint_name: str) -> bool:
        """Remove a foreign key constraint."""
        with self._lock:
            if table_name not in self._constraints:
                return False
            if constraint_name not in self._constraints[table_name]:
                return False

            fk = self._constraints[table_name][constraint_name]
            del self._constraints[table_name][constraint_name]

            # Update reverse index
            if fk.referenced_table in self._reverse_index:
                self._reverse_index[fk.referenced_table] = [
                    (t, n) for t, n in self._reverse_index[fk.referenced_table]
                    if not (t == table_name and n == constraint_name)
                ]

            return True

    def get_foreign_keys(self, table_name: str) -> List[ForeignKeyConstraint]:
        """Get all foreign keys for a table."""
        with self._lock:
            if table_name not in self._constraints:
                return []
            return list(self._constraints[table_name].values())

    def get_referencing_constraints(
        self,
        referenced_table: str
    ) -> List[ForeignKeyConstraint]:
        """Get all foreign keys that reference a table."""
        with self._lock:
            result = []
            refs = self._reverse_index.get(referenced_table, [])
            for ref_table, constraint_name in refs:
                if ref_table in self._constraints:
                    if constraint_name in self._constraints[ref_table]:
                        result.append(self._constraints[ref_table][constraint_name])
            return result

    def validate_insert(
        self,
        table_name: str,
        row: Dict[str, Any]
    ) -> List[ConstraintViolation]:
        """
        Validate foreign key constraints for an insert.

        Checks that all referenced values exist in parent tables.
        """
        violations = []

        if not self._resolver:
            return violations

        with self._lock:
            foreign_keys = dict(self._constraints.get(table_name, {}))
        if True:  # resolver calls run outside self._lock (ABBA with engine table locks)

            for fk in foreign_keys.values():
                if not fk.enabled:
                    continue

                # Build lookup values
                lookup = {}
                all_null = True
                for ref_col, parent_col in zip(
                    fk.referencing_columns, fk.referenced_columns
                ):
                    value = row.get(ref_col)
                    if value is not None:
                        all_null = False
                    lookup[parent_col] = value

                # NULL values don't violate FK (standard SQL behavior)
                if all_null:
                    continue

                # Check if referenced row exists
                if self.parent_keys.contains(fk.referenced_table, lookup):
                    continue
                parent_row = self._resolver.lookup_referenced_row(
                    fk.referenced_table, lookup
                )

                if parent_row is None:
                    violations.append(ConstraintViolation(
                        constraint_name=fk.name,
                        constraint_type=ConstraintType.FOREIGN_KEY,
                        table_name=table_name,
                        column_name=", ".join(fk.referencing_columns),
                        message=(
                            f"Foreign key '{fk.name}' violated: referenced row in "
                            f"'{fk.referenced_table}' not found"
                        ),
                        violating_value=lookup,
                        details={
                            "referenced_table": fk.referenced_table,
                            "referenced_columns": fk.referenced_columns,
                            "values": lookup,
                        }
                    ))

        return violations

    def validate_update(
        self,
        table_name: str,
        old_row: Dict[str, Any],
        new_row: Dict[str, Any]
    ) -> List[ConstraintViolation]:
        """
        Validate foreign key constraints for an update.

        Checks:
        1. New FK values reference existing parent rows
        2. If this is a referenced table, handle ON UPDATE action
        """
        violations = []

        if not self._resolver:
            return violations

        # Check outgoing FK constraints (this table references others)
        with self._lock:
            foreign_keys = dict(self._constraints.get(table_name, {}))
        if True:  # resolver calls run outside self._lock (ABBA with engine table locks)

            for fk in foreign_keys.values():
                if not fk.enabled:
                    continue

                # Check if FK columns changed
                changed = False
                for col in fk.referencing_columns:
                    if old_row.get(col) != new_row.get(col):
                        changed = True
                        break

                if not changed:
                    continue

                # Validate new values
                lookup = {}
                all_null = True
                for ref_col, parent_col in zip(
                    fk.referencing_columns, fk.referenced_columns
                ):
                    value = new_row.get(ref_col)
                    if value is not None:
                        all_null = False
                    lookup[parent_col] = value

                if all_null:
                    continue

                if self.parent_keys.contains(fk.referenced_table, lookup):
                    continue
                parent_row = self._resolver.lookup_referenced_row(
                    fk.referenced_table, lookup
                )

                if parent_row is None:
                    violations.append(ConstraintViolation(
                        constraint_name=fk.name,
                        constraint_type=ConstraintType.FOREIGN_KEY,
                        table_name=table_name,
                        column_name=", ".join(fk.referencing_columns),
                        message=(
                            f"Foreign key '{fk.name}' violated: referenced row in "
                            f"'{fk.referenced_table}' not found"
                        ),
                        violating_value=lookup,
                    ))

        # Incoming FKs: changing a referenced key must not orphan child rows.
        for fk in self.get_referencing_constraints(table_name):
            if not fk.enabled:
                continue
            if all(old_row.get(c) == new_row.get(c) for c in fk.referenced_columns):
                continue
            old_values = {c: old_row.get(c) for c in fk.referenced_columns}
            children = self._resolver.find_referencing_rows(
                fk.table_name, fk.referencing_columns, old_values
            )
            if children:
                violations.append(ConstraintViolation(
                    constraint_name=fk.name,
                    constraint_type=ConstraintType.FOREIGN_KEY,
                    table_name=table_name,
                    column_name=", ".join(fk.referenced_columns),
                    message=(
                        f"Foreign key '{fk.name}' violated: cannot change key, "
                        f"rows in '{fk.table_name}' reference this row"
                    ),
                    violating_value=old_values,
                ))

        return violations

    def validate_delete(
        self,
        table_name: str,
        row: Dict[str, Any]
    ) -> List[ConstraintViolation]:
        """
        Validate that deleting a row doesn't violate referencing FKs.

        For RESTRICT/NO_ACTION: return violation if references exist
        For CASCADE: delete referencing rows (handled by execute_delete_cascade)
        For SET_NULL: set FK columns to NULL (handled by execute_delete_cascade)
        """
        violations = []

        if not self._resolver:
            return violations

        # Find all constraints that reference this table
        referencing = self.get_referencing_constraints(table_name)  # takes the lock itself
        if True:  # resolver calls run outside self._lock (ABBA with engine table locks)

            for fk in referencing:
                if not fk.enabled:
                    continue

                # For CASCADE and SET_NULL, no validation error
                if fk.on_delete in (ForeignKeyAction.CASCADE, ForeignKeyAction.SET_NULL,
                                    ForeignKeyAction.SET_DEFAULT):
                    continue

                # Build referenced values
                ref_values = {}
                for i, col in enumerate(fk.referenced_columns):
                    ref_values[fk.referencing_columns[i]] = row.get(col)

                # Check for referencing rows
                referencing_rows = self._resolver.find_referencing_rows(
                    fk.table_name,
                    fk.referencing_columns,
                    ref_values
                )

                if referencing_rows:
                    violations.append(ConstraintViolation(
                        constraint_name=fk.name,
                        constraint_type=ConstraintType.FOREIGN_KEY,
                        table_name=fk.table_name,
                        column_name=", ".join(fk.referencing_columns),
                        message=(
                            f"Foreign key '{fk.name}' violated: cannot delete, "
                            f"rows in '{fk.table_name}' reference this row"
                        ),
                        violating_value=ref_values,
                        details={
                            "referencing_count": len(referencing_rows),
                            "on_delete": fk.on_delete.value,
                        }
                    ))

        return violations

    def execute_delete_cascade(
        self,
        table_name: str,
        row: Dict[str, Any]
    ) -> Dict[str, int]:
        """
        Execute cascading delete actions.

        Returns:
            Dict mapping table name to number of affected rows
        """
        affected = {}

        if not self._resolver:
            return affected

        # Snapshot under the lock, call the resolver outside it: the resolver
        # re-enters the engine (table locks, nested cascades) -> no lock inversion.
        with self._lock:
            referencing = list(self.get_referencing_constraints(table_name))

        for fk in referencing:
            if not fk.enabled:
                continue

            # Build referenced values
            ref_values = {}
            for i, col in enumerate(fk.referenced_columns):
                ref_values[fk.referencing_columns[i]] = row.get(col)

            if fk.on_delete == ForeignKeyAction.CASCADE:
                count = self._resolver.delete_referencing_rows(
                    fk.table_name,
                    fk.referencing_columns,
                    ref_values
                )
                affected[fk.table_name] = affected.get(fk.table_name, 0) + count

            elif fk.on_delete == ForeignKeyAction.SET_NULL:
                count = self._resolver.set_null_referencing_rows(
                    fk.table_name,
                    fk.referencing_columns,
                    ref_values
                )
                affected[fk.table_name] = affected.get(fk.table_name, 0) + count

            elif fk.on_delete == ForeignKeyAction.SET_DEFAULT:
                provider = self._default_provider
                new_values = {c: (provider(fk.table_name, c) if provider else None)
                              for c in fk.referencing_columns}
                if all(v is None for v in new_values.values()):
                    count = self._resolver.set_null_referencing_rows(
                        fk.table_name, fk.referencing_columns, ref_values)
                else:
                    # The DEFAULT can't be checked against the parent at CREATE time
                    # (the parent may be inserted later); fail closed here instead:
                    # the parent DELETE raises and its statement rolls back.
                    try:
                        count = self._resolver.update_referencing_rows(
                            fk.table_name, fk.referencing_columns, ref_values, new_values)
                    except ConstraintViolationError as e:
                        raise ConstraintViolationError([ConstraintViolation(
                            constraint_name=fk.name,
                            constraint_type=ConstraintType.FOREIGN_KEY,
                            table_name=fk.table_name,
                            column_name=", ".join(fk.referencing_columns),
                            message=(f"ON DELETE SET DEFAULT of '{fk.name}' would set "
                                     f"{fk.table_name}({', '.join(fk.referencing_columns)}) "
                                     f"to a default with no row in "
                                     f"'{fk.referenced_table}'"),
                            violating_value=new_values,
                        )]) from e
                affected[fk.table_name] = affected.get(fk.table_name, 0) + count

        return affected

    def execute_update_cascade(
        self,
        table_name: str,
        old_row: Dict[str, Any],
        new_row: Dict[str, Any]
    ) -> Dict[str, int]:
        """
        Execute cascading update actions.

        Returns:
            Dict mapping table name to number of affected rows
        """
        affected = {}

        if not self._resolver:
            return affected

        referencing = self.get_referencing_constraints(table_name)  # takes the lock itself
        if True:  # resolver calls run outside self._lock (ABBA with engine table locks)

            for fk in referencing:
                if not fk.enabled:
                    continue

                # Check if referenced columns changed
                changed = False
                for col in fk.referenced_columns:
                    if old_row.get(col) != new_row.get(col):
                        changed = True
                        break

                if not changed:
                    continue

                # Build old and new values
                old_values = {}
                new_values = {}
                for i, col in enumerate(fk.referenced_columns):
                    old_values[fk.referencing_columns[i]] = old_row.get(col)
                    new_values[fk.referencing_columns[i]] = new_row.get(col)

                if fk.on_update == ForeignKeyAction.CASCADE:
                    count = self._resolver.update_referencing_rows(
                        fk.table_name,
                        fk.referencing_columns,
                        old_values,
                        new_values
                    )
                    affected[fk.table_name] = affected.get(fk.table_name, 0) + count

                elif fk.on_update == ForeignKeyAction.SET_NULL:
                    count = self._resolver.set_null_referencing_rows(
                        fk.table_name,
                        fk.referencing_columns,
                        old_values
                    )
                    affected[fk.table_name] = affected.get(fk.table_name, 0) + count

        return affected

    def _creates_cycle(self, new_fk: ForeignKeyConstraint) -> bool:
        """
        Check if adding this FK creates a circular reference.

        Uses DFS to detect cycles in the reference graph.
        """
        # Build reference graph
        graph: Dict[str, Set[str]] = {}

        with self._lock:
            for table, constraints in self._constraints.items():
                if table not in graph:
                    graph[table] = set()
                for fk in constraints.values():
                    graph[table].add(fk.referenced_table)

        # Add the new FK
        if new_fk.table_name not in graph:
            graph[new_fk.table_name] = set()
        graph[new_fk.table_name].add(new_fk.referenced_table)

        # DFS to detect cycle
        visited = set()
        rec_stack = set()

        def has_cycle(node: str) -> bool:
            visited.add(node)
            rec_stack.add(node)

            for neighbor in graph.get(node, set()):
                if neighbor not in visited:
                    if has_cycle(neighbor):
                        return True
                elif neighbor in rec_stack:
                    return True

            rec_stack.remove(node)
            return False

        return has_cycle(new_fk.table_name)

    def get_all_constraints(self) -> Dict[str, List[ForeignKeyConstraint]]:
        """Get all foreign key constraints."""
        with self._lock:
            return {
                table: list(fks.values())
                for table, fks in self._constraints.items()
            }
