"""
Unique Constraints - Phase 13

Implements UNIQUE constraints including multi-column and partial unique constraints.
"""

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Callable, Set, Tuple
import threading

from .interface import (
    validate_column_list, validate_constraint_name,
    Constraint,
    ConstraintType,
    ConstraintViolation,
)


@dataclass
class UniqueConstraint(Constraint):
    """
    Unique constraint definition.

    Example:
        UNIQUE (email)
        UNIQUE (first_name, last_name)
        UNIQUE (email) WHERE deleted = false  -- Partial unique
    """
    # Columns that must be unique together
    unique_columns: List[str] = field(default_factory=list)

    # Optional WHERE clause for partial unique
    where_clause: Optional[str] = None
    where_fn: Optional[Callable[[Dict[str, Any]], bool]] = None

    # Whether NULL values are considered distinct (default: True in SQL)
    nulls_distinct: bool = True

    def __post_init__(self):
        self.constraint_type = ConstraintType.UNIQUE
        if not self.columns:
            self.columns = self.unique_columns

    def get_key_values(self, row: Dict[str, Any]) -> Optional[Tuple]:
        """
        Get the key values for uniqueness check.

        Returns None if any value is NULL and nulls_distinct is True.
        """
        values = []
        for col in self.unique_columns:
            val = row.get(col)
            if val is None and self.nulls_distinct:
                return None  # NULLs don't violate unique
            values.append(val)
        return tuple(values)


class UniqueIndex:
    """
    In-memory unique index for efficient constraint checking.

    Maintains a set of unique key tuples for fast lookup.
    """

    def __init__(self, nulls_distinct: bool = True):
        self._keys: Set[Tuple] = set()
        self._nulls_distinct = nulls_distinct
        self.stale = False  # set when a write was skipped (constraint disabled)
        self.version = 0    # bumped on every change; guards a lock-free rebuild

    def add(self, key: Tuple) -> bool:
        """
        Add a key to the index.

        Returns:
            True if added, False if duplicate
        """
        if key is None:
            return True  # NULL keys always succeed

        if key in self._keys:
            return False

        self._keys.add(key)
        self.version += 1
        return True

    def remove(self, key: Tuple) -> bool:
        """Remove a key from the index."""
        if key is None:
            return True

        if key in self._keys:
            self._keys.discard(key)
            self.version += 1
            return True
        return False

    def contains(self, key: Tuple) -> bool:
        """Check if key exists."""
        if key is None:
            return False
        return key in self._keys

    def clear(self) -> None:
        """Clear all keys."""
        self._keys.clear()

    def __len__(self) -> int:
        return len(self._keys)


class UniqueConstraintManager:
    """
    Manages UNIQUE constraints for all tables.

    Features:
    - Multi-column unique constraints
    - Partial unique constraints (WHERE clause)
    - NULLS DISTINCT / NULLS NOT DISTINCT
    - Efficient index-based checking
    """

    def __init__(self):
        # table -> constraint_name -> UniqueConstraint
        self._constraints: Dict[str, Dict[str, UniqueConstraint]] = {}
        # table -> constraint_name -> UniqueIndex
        self._indexes: Dict[str, Dict[str, UniqueIndex]] = {}
        self._lock = threading.RLock()
        # table -> rows reader (set by the engine); used to rebuild stale indexes
        self._row_source: Optional[Callable[[str], List[Dict[str, Any]]]] = None
        self._stale_tables: Set[str] = set()  # tables with a stale index (lock-free hint)

    def set_row_source(self, fn: Optional[Callable[[str], List[Dict[str, Any]]]]) -> None:
        """Set the ``table -> rows`` reader used to rebuild stale indexes."""
        self._row_source = fn

    def refresh_stale(self, table_name: str) -> None:
        """Rebuild the indexes of enabled constraints that missed writes while disabled.

        Must be called with NO service lock held: the row source reads through the
        engine (table locks). The rebuilt index is installed only if no write touched
        the old index meanwhile (version check); otherwise it stays stale and the
        next call retries.
        """
        source = self._row_source
        if source is None or table_name not in self._stale_tables:
            return
        with self._lock:
            idx = self._indexes.get(table_name, {})
            if not any(i.stale for i in idx.values()):
                self._stale_tables.discard(table_name)
                return
            todo = [(name, idx[name].version)
                    for name, unique in self._constraints.get(table_name, {}).items()
                    if unique.enabled and idx[name].stale]
        if not todo:
            return
        rows = source(table_name)
        for name, version in todo:
            with self._lock:
                index = self._indexes.get(table_name, {}).get(name)
                unique = self._constraints.get(table_name, {}).get(name)
                if (index is None or unique is None or not unique.enabled
                        or index.version != version or not index.stale):
                    continue
                self.rebuild_index(table_name, name, rows)

    def add_unique(
        self,
        unique: UniqueConstraint,
        existing_rows: Optional[List[Dict[str, Any]]] = None
    ) -> None:
        """
        Add a UNIQUE constraint.

        Args:
            unique: Unique constraint to add
            existing_rows: Existing rows to validate and index

        Raises:
            ValueError: If constraint is invalid, duplicate, or existing data violates it
        """
        validate_constraint_name(unique.name)
        validate_constraint_name(unique.table_name, "table name")
        validate_column_list(unique.unique_columns)

        with self._lock:
            if unique.table_name not in self._constraints:
                self._constraints[unique.table_name] = {}
                self._indexes[unique.table_name] = {}

            if unique.name in self._constraints[unique.table_name]:
                raise ValueError(
                    f"Constraint '{unique.name}' already exists on table '{unique.table_name}'"
                )

            # Create index
            index = UniqueIndex(unique.nulls_distinct)

            # Validate and index existing rows
            if existing_rows:
                for row in existing_rows:
                    # Check partial unique WHERE clause
                    if unique.where_fn and not unique.where_fn(row):
                        continue

                    key = unique.get_key_values(row)
                    if key is not None and not index.add(key):
                        raise ValueError(
                            f"Existing data violates unique constraint '{unique.name}': "
                            f"duplicate key {key}"
                        )

            self._constraints[unique.table_name][unique.name] = unique
            self._indexes[unique.table_name][unique.name] = index

    def remove_unique(self, table_name: str, constraint_name: str) -> bool:
        """Remove a UNIQUE constraint."""
        with self._lock:
            if table_name not in self._constraints:
                return False
            if constraint_name not in self._constraints[table_name]:
                return False

            del self._constraints[table_name][constraint_name]
            del self._indexes[table_name][constraint_name]
            return True

    def key_exists(self, table_name: str, values: Dict[str, Any]) -> Optional[bool]:
        """Point lookup of a key in an enabled, non-partial UNIQUE index.

        Args:
            table_name: Table to look in
            values: column -> value; the column set must equal a constraint's columns

        Returns:
            True/False if such a constraint covers exactly these columns, else None
            (caller must fall back to scanning). Pure in-memory read; never calls out.
        """
        cols = set(values)
        self.refresh_stale(table_name)
        with self._lock:
            constraints = self._constraints.get(table_name)
            if not constraints:
                return None
            for name, unique in constraints.items():
                if (not unique.enabled or self._indexes[table_name][name].stale
                        or unique.where_fn is not None
                        or unique.where_clause or set(unique.unique_columns) != cols):
                    continue
                key = tuple(values[c] for c in unique.unique_columns)
                if any(v is None for v in key):
                    return None  # NULL keys aren't indexed; let the scan decide
                return self._indexes[table_name][name].contains(key)
        return None

    def get_uniques(self, table_name: str) -> List[UniqueConstraint]:
        """Get all UNIQUE constraints for a table."""
        with self._lock:
            if table_name not in self._constraints:
                return []
            return list(self._constraints[table_name].values())

    def validate_insert(
        self,
        table_name: str,
        row: Dict[str, Any]
    ) -> List[ConstraintViolation]:
        """
        Validate a row for unique constraints before insert.

        Args:
            table_name: Name of the table
            row: Row data to validate

        Returns:
            List of violations (empty if valid)
        """
        violations = []

        with self._lock:
            constraints = self._constraints.get(table_name, {})
            indexes = self._indexes.get(table_name, {})

            for name, unique in constraints.items():
                if not unique.enabled:
                    continue

                # Check partial unique WHERE clause
                if unique.where_fn and not unique.where_fn(row):
                    continue

                key = unique.get_key_values(row)
                if key is None:
                    continue  # NULL values don't violate

                index = indexes[name]
                if index.contains(key):
                    violations.append(ConstraintViolation(
                        constraint_name=unique.name,
                        constraint_type=ConstraintType.UNIQUE,
                        table_name=table_name,
                        column_name=", ".join(unique.unique_columns),
                        message=(
                            f"Unique constraint '{unique.name}' violated: duplicate key {key}"
                        ),
                        violating_value=key,
                        details={
                            "columns": unique.unique_columns,
                            "key": key,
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
        Validate unique constraints for an update.

        The old key is temporarily removed for the check.
        """
        violations = []

        with self._lock:
            constraints = self._constraints.get(table_name, {})
            indexes = self._indexes.get(table_name, {})

            for name, unique in constraints.items():
                if not unique.enabled:
                    continue

                # Get old and new keys
                old_in_scope = not unique.where_fn or unique.where_fn(old_row)
                new_in_scope = not unique.where_fn or unique.where_fn(new_row)

                old_key = unique.get_key_values(old_row) if old_in_scope else None
                new_key = unique.get_key_values(new_row) if new_in_scope else None

                # If keys are the same, no violation possible
                if old_key == new_key:
                    continue

                if new_key is None:
                    continue  # NULL values don't violate

                index = indexes[name]

                # Check if new key already exists (excluding old key)
                if old_key != new_key and index.contains(new_key):
                    violations.append(ConstraintViolation(
                        constraint_name=unique.name,
                        constraint_type=ConstraintType.UNIQUE,
                        table_name=table_name,
                        column_name=", ".join(unique.unique_columns),
                        message=(
                            f"Unique constraint '{unique.name}' violated: duplicate key {new_key}"
                        ),
                        violating_value=new_key,
                        details={
                            "columns": unique.unique_columns,
                            "key": new_key,
                        }
                    ))

        return violations

    def validate_update_batch(
        self,
        table_name: str,
        pairs: List[Tuple[Dict[str, Any], Dict[str, Any]]]
    ) -> List[ConstraintViolation]:
        """Statement-level UNIQUE check for a multi-row update.

        The old keys of all updated rows are excluded; the new keys must be
        unique among themselves and against the untouched rows. A swap such as
        ``SET u = 3 - u`` over u=1,2 therefore succeeds.

        Args:
            table_name: Name of the table
            pairs: ``(old_row, new_row)`` for every row the statement updates

        Returns:
            List of violations (at most one per constraint)
        """
        violations: List[ConstraintViolation] = []
        with self._lock:
            constraints = self._constraints.get(table_name, {})
            indexes = self._indexes.get(table_name, {})
            for name, unique in constraints.items():
                if not unique.enabled:
                    continue
                index = indexes[name]
                old_keys: Set[Tuple] = set()
                new_keys: List[Tuple] = []
                for old_row, new_row in pairs:
                    if not unique.where_fn or unique.where_fn(old_row):
                        k = unique.get_key_values(old_row)
                        if k is not None:
                            old_keys.add(k)
                    if not unique.where_fn or unique.where_fn(new_row):
                        k = unique.get_key_values(new_row)
                        if k is not None:
                            new_keys.append(k)
                seen: Set[Tuple] = set()
                for key in new_keys:
                    dup = key in seen or (key not in old_keys and index.contains(key))
                    seen.add(key)
                    if dup:
                        violations.append(ConstraintViolation(
                            constraint_name=unique.name,
                            constraint_type=ConstraintType.UNIQUE,
                            table_name=table_name,
                            column_name=", ".join(unique.unique_columns),
                            message=(
                                f"Unique constraint '{unique.name}' violated: duplicate key {key}"
                            ),
                            violating_value=key,
                            details={"columns": unique.unique_columns, "key": key},
                        ))
                        break
        return violations

    def on_update_batch(
        self,
        table_name: str,
        pairs: List[Tuple[Dict[str, Any], Dict[str, Any]]]
    ) -> None:
        """Apply a multi-row update to the indexes: all old keys out, then new keys in.

        Applying ``on_update`` row by row would lose keys on a swap.
        """
        with self._lock:
            constraints = self._constraints.get(table_name, {})
            indexes = self._indexes.get(table_name, {})
            for name, unique in constraints.items():
                index = indexes[name]
                if not unique.enabled:
                    index.stale = True
                    index.version += 1
                    self._stale_tables.add(table_name)
                    continue
                keyed = []
                for old_row, new_row in pairs:
                    o = (unique.get_key_values(old_row)
                         if not unique.where_fn or unique.where_fn(old_row) else None)
                    n = (unique.get_key_values(new_row)
                         if not unique.where_fn or unique.where_fn(new_row) else None)
                    if o != n:
                        keyed.append((o, n))
                for o, _ in keyed:
                    if o is not None:
                        index.remove(o)
                for _, n in keyed:
                    if n is not None:
                        index.add(n)

    def on_insert(self, table_name: str, row: Dict[str, Any]) -> None:
        """
        Update indexes after a successful insert.

        Call this AFTER the row has been inserted and validated.
        """
        with self._lock:
            constraints = self._constraints.get(table_name, {})
            indexes = self._indexes.get(table_name, {})

            for name, unique in constraints.items():
                if not unique.enabled:
                    indexes[name].stale = True  # missed a write; key_exists won't trust it
                    indexes[name].version += 1
                    self._stale_tables.add(table_name)
                    continue

                if unique.where_fn and not unique.where_fn(row):
                    continue

                key = unique.get_key_values(row)
                if key is not None:
                    indexes[name].add(key)

    def on_update(
        self,
        table_name: str,
        old_row: Dict[str, Any],
        new_row: Dict[str, Any]
    ) -> None:
        """
        Update indexes after a successful update.

        Call this AFTER the row has been updated and validated.
        """
        with self._lock:
            constraints = self._constraints.get(table_name, {})
            indexes = self._indexes.get(table_name, {})

            for name, unique in constraints.items():
                if not unique.enabled:
                    indexes[name].stale = True  # missed a write; key_exists won't trust it
                    indexes[name].version += 1
                    self._stale_tables.add(table_name)
                    continue

                old_in_scope = not unique.where_fn or unique.where_fn(old_row)
                new_in_scope = not unique.where_fn or unique.where_fn(new_row)

                old_key = unique.get_key_values(old_row) if old_in_scope else None
                new_key = unique.get_key_values(new_row) if new_in_scope else None

                index = indexes[name]

                if old_key != new_key:
                    if old_key is not None:
                        index.remove(old_key)
                    if new_key is not None:
                        index.add(new_key)

    def on_delete(self, table_name: str, row: Dict[str, Any]) -> None:
        """
        Update indexes after a successful delete.

        Call this AFTER the row has been deleted.
        """
        with self._lock:
            constraints = self._constraints.get(table_name, {})
            indexes = self._indexes.get(table_name, {})

            for name, unique in constraints.items():
                if not unique.enabled:
                    indexes[name].stale = True  # missed a write; key_exists won't trust it
                    indexes[name].version += 1
                    self._stale_tables.add(table_name)
                    continue

                if unique.where_fn and not unique.where_fn(row):
                    continue

                key = unique.get_key_values(row)
                if key is not None:
                    indexes[name].remove(key)

    def rebuild_index(
        self,
        table_name: str,
        constraint_name: str,
        rows: List[Dict[str, Any]]
    ) -> None:
        """Rebuild a unique index from scratch."""
        with self._lock:
            if table_name not in self._constraints:
                return
            if constraint_name not in self._constraints[table_name]:
                return

            unique = self._constraints[table_name][constraint_name]
            index = UniqueIndex(unique.nulls_distinct)

            for row in rows:
                if unique.where_fn and not unique.where_fn(row):
                    continue
                key = unique.get_key_values(row)
                if key is not None:
                    index.add(key)

            self._indexes[table_name][constraint_name] = index

    def get_all_constraints(self) -> Dict[str, List[UniqueConstraint]]:
        """Get all UNIQUE constraints."""
        with self._lock:
            return {
                table: list(uniques.values())
                for table, uniques in self._constraints.items()
            }
