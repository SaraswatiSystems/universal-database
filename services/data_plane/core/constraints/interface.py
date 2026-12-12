"""
Constraint Interfaces - Phase 13

Defines abstract interfaces for constraint management.
"""

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Dict, List, Optional, Callable, Set


class ConstraintType(Enum):
    """Types of constraints supported."""
    FOREIGN_KEY = "foreign_key"
    CHECK = "check"
    UNIQUE = "unique"
    NOT_NULL = "not_null"
    PRIMARY_KEY = "primary_key"
    DEFAULT = "default"


class ConstraintViolationError(ValueError):
    """Raised when a write violates one or more constraints."""

    def __init__(self, violations: List["ConstraintViolation"]):
        self.violations = violations
        super().__init__("; ".join(v.message for v in violations))


@dataclass
class ConstraintViolation:
    """Represents a constraint violation."""
    constraint_name: str
    constraint_type: ConstraintType
    table_name: str
    column_name: Optional[str]
    message: str
    violating_value: Any = None
    details: Dict[str, Any] = field(default_factory=dict)


@dataclass
class Constraint:
    """Base constraint definition."""
    name: str
    table_name: str
    constraint_type: ConstraintType = ConstraintType.CHECK  # Default, overridden by subclasses
    columns: List[str] = field(default_factory=list)
    is_deferrable: bool = False
    is_deferred: bool = False
    enabled: bool = True

    def get_key(self) -> str:
        """Get unique key for this constraint."""
        return f"{self.table_name}.{self.name}"


class IConstraintManager(ABC):
    """Interface for constraint management."""

    @abstractmethod
    def add_constraint(self, constraint: Constraint) -> bool:
        """
        Add a constraint to a table.

        Args:
            constraint: The constraint to add

        Returns:
            True if added successfully

        Raises:
            ValueError: If constraint is invalid or duplicate
        """
        pass

    @abstractmethod
    def remove_constraint(self, table_name: str, constraint_name: str) -> bool:
        """
        Remove a constraint from a table.

        Args:
            table_name: Name of the table
            constraint_name: Name of the constraint

        Returns:
            True if removed successfully
        """
        pass

    @abstractmethod
    def get_constraints(self, table_name: str) -> List[Constraint]:
        """
        Get all constraints for a table.

        Args:
            table_name: Name of the table

        Returns:
            List of constraints
        """
        pass

    @abstractmethod
    def validate_insert(
        self,
        table_name: str,
        row: Dict[str, Any]
    ) -> List[ConstraintViolation]:
        """
        Validate a row before insert.

        Args:
            table_name: Name of the table
            row: Row data to validate

        Returns:
            List of violations (empty if valid)
        """
        pass

    @abstractmethod
    def validate_update(
        self,
        table_name: str,
        old_row: Dict[str, Any],
        new_row: Dict[str, Any]
    ) -> List[ConstraintViolation]:
        """
        Validate a row update.

        Args:
            table_name: Name of the table
            old_row: Current row data
            new_row: Updated row data

        Returns:
            List of violations (empty if valid)
        """
        pass

    @abstractmethod
    def validate_delete(
        self,
        table_name: str,
        row: Dict[str, Any]
    ) -> List[ConstraintViolation]:
        """
        Validate a row deletion (check referencing constraints).

        Args:
            table_name: Name of the table
            row: Row data being deleted

        Returns:
            List of violations (empty if valid)
        """
        pass

    @abstractmethod
    def enable_constraint(self, table_name: str, constraint_name: str) -> bool:
        """Enable a disabled constraint."""
        pass

    @abstractmethod
    def disable_constraint(self, table_name: str, constraint_name: str) -> bool:
        """Disable a constraint (for bulk operations)."""
        pass


class IForeignKeyResolver(ABC):
    """Interface for resolving foreign key references."""

    @abstractmethod
    def lookup_referenced_row(
        self,
        table_name: str,
        column_values: Dict[str, Any]
    ) -> Optional[Dict[str, Any]]:
        """
        Look up a row by column values.

        Args:
            table_name: Table to look up in
            column_values: Column name -> value mapping

        Returns:
            The matching row or None
        """
        pass

    @abstractmethod
    def find_referencing_rows(
        self,
        referencing_table: str,
        referencing_columns: List[str],
        referenced_values: Dict[str, Any]
    ) -> List[Dict[str, Any]]:
        """
        Find rows that reference given values.

        Args:
            referencing_table: Table with the foreign key
            referencing_columns: Foreign key columns
            referenced_values: Values being referenced

        Returns:
            List of referencing rows
        """
        pass

    @abstractmethod
    def update_referencing_rows(
        self,
        referencing_table: str,
        referencing_columns: List[str],
        old_values: Dict[str, Any],
        new_values: Dict[str, Any]
    ) -> int:
        """
        Update referencing rows (for CASCADE).

        Returns:
            Number of rows updated
        """
        pass

    @abstractmethod
    def delete_referencing_rows(
        self,
        referencing_table: str,
        referencing_columns: List[str],
        referenced_values: Dict[str, Any]
    ) -> int:
        """
        Delete referencing rows (for CASCADE).

        Returns:
            Number of rows deleted
        """
        pass

    @abstractmethod
    def set_null_referencing_rows(
        self,
        referencing_table: str,
        referencing_columns: List[str],
        referenced_values: Dict[str, Any]
    ) -> int:
        """
        Set NULL on referencing rows (for SET NULL).

        Returns:
            Number of rows updated
        """
        pass


def validate_constraint_name(value: Any, label: str = "name") -> str:
    """Return ``value`` if it is a non-empty str, else raise.

    Raises:
        TypeError: ``value`` is not a str.
        ValueError: ``value`` is empty.
    """
    if not isinstance(value, str):
        raise TypeError(f"constraint {label} must be a string")
    if not value:
        raise ValueError(f"constraint {label} must not be empty")
    return value


def validate_column_list(columns: Any, label: str = "columns",
                         allow_empty: bool = False) -> List[str]:
    """Validate a column list for a constraint definition (AUD6-4).

    ``columns`` must be a list or tuple of non-empty str with no duplicates.
    A bare str is refused (it would be read as a list of characters).
    Error text is fixed and never echoes the argument.

    Raises:
        TypeError: not a list/tuple, or an element is not a str.
        ValueError: empty (unless ``allow_empty``), empty name, or duplicates.
    """
    if not isinstance(columns, (list, tuple)):
        raise TypeError(f"{label} must be a list of column names")
    if not columns and not allow_empty:
        raise ValueError(f"{label} must be a non-empty list of column names")
    for c in columns:
        if not isinstance(c, str):
            raise TypeError(f"{label} must be a list of column names")
        if not c:
            raise ValueError(f"{label} must not contain an empty column name")
    if len(set(columns)) != len(columns):
        raise ValueError(f"{label} must not contain duplicate column names")
    return list(columns)
