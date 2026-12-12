# Catalog Service Interface

from abc import ABC, abstractmethod
from typing import Any, Callable, Dict, List, Optional


class CatalogService(ABC):
    @abstractmethod
    def register_table(self, table_name: str, schema: Dict[str, type]) -> None:
        """Register a table with the given schema.

        Args:
            table_name: Name of the table to register.
            schema: Mapping of column names to their types.

        Raises:
            ValueError: If the table already exists.
        """
        raise NotImplementedError

    @abstractmethod
    def get_schema(self, table_name: str) -> Dict[str, type]:
        """Get the schema for a table.

        Args:
            table_name: Name of the table.

        Returns:
            Mapping of column names to their types.

        Raises:
            KeyError: If the table does not exist.
        """
        raise NotImplementedError

    @abstractmethod
    def list_tables(self) -> List[str]:
        """List all registered table names.

        Returns:
            List of table names.
        """
        raise NotImplementedError

    # ------------------------------------------------------------------
    # Computed / virtual columns
    # ------------------------------------------------------------------

    @abstractmethod
    def add_computed_column(
        self, table_name: str, column_name: str, expression: str
    ) -> None:
        """Register a virtual column computed from an expression.

        The expression is evaluated against row values at read time.
        Supported expressions use column names as variables and standard
        arithmetic / comparison operators (e.g. ``'price * quantity'``).

        Args:
            table_name: Target table.
            column_name: Name for the new computed column.
            expression: Python expression string referencing existing columns.

        Raises:
            KeyError: If the table does not exist.
            ValueError: If the column name already exists (regular or computed).
        """
        raise NotImplementedError

    @abstractmethod
    def get_computed_columns(self, table_name: str) -> Dict[str, str]:
        """Return all computed columns for a table.

        Args:
            table_name: Target table.

        Returns:
            Mapping of computed column name to its expression string.

        Raises:
            KeyError: If the table does not exist.
        """
        raise NotImplementedError

    @abstractmethod
    def remove_computed_column(self, table_name: str, column_name: str) -> None:
        """Remove a computed column from a table.

        Args:
            table_name: Target table.
            column_name: The computed column to remove.

        Raises:
            KeyError: If the table or computed column does not exist.
        """
        raise NotImplementedError

    @abstractmethod
    def evaluate_computed_columns(
        self, table_name: str, row: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Evaluate all computed columns for a given row.

        Returns a *new* dict that contains all original columns plus
        the computed ones.

        Args:
            table_name: Target table.
            row: The data row to evaluate against.

        Returns:
            A new dict with original and computed values.

        Raises:
            KeyError: If the table does not exist.
        """
        raise NotImplementedError

    # ------------------------------------------------------------------
    # Schema diff and comparison
    # ------------------------------------------------------------------

    @abstractmethod
    def schema_diff(
        self, schema_a: Dict[str, type], schema_b: Dict[str, type]
    ) -> Dict[str, Any]:
        """Compare two schemas and return the differences.

        Args:
            schema_a: The "before" schema.
            schema_b: The "after" schema.

        Returns:
            A dict with keys:
            - ``'added'``: dict of columns present in *b* but not *a*.
            - ``'removed'``: dict of columns present in *a* but not *b*.
            - ``'modified'``: dict mapping column names to
              ``{'old': old_type, 'new': new_type}`` for type changes.
        """
        raise NotImplementedError

    # ------------------------------------------------------------------
    # Automatic migration generation
    # ------------------------------------------------------------------

    @abstractmethod
    def generate_migration(
        self,
        table_name: str,
        old_schema: Dict[str, type],
        new_schema: Dict[str, type],
    ) -> List[Dict[str, Any]]:
        """Generate a list of DDL operations to transform *old_schema* into *new_schema*.

        Each operation is a dict with at least an ``'action'`` key describing
        the change (e.g. ``'ADD_COLUMN'``, ``'DROP_COLUMN'``,
        ``'MODIFY_COLUMN'``).

        Args:
            table_name: The table these schemas belong to.
            old_schema: Current schema.
            new_schema: Desired schema.

        Returns:
            Ordered list of migration operations.
        """
        raise NotImplementedError

    # ------------------------------------------------------------------
    # Complex schema transformations
    # ------------------------------------------------------------------

    @abstractmethod
    def transform_column(
        self,
        table_name: str,
        column_name: str,
        transform_fn: Callable[[Any], Any],
        new_type: Optional[type] = None,
    ) -> int:
        """Apply a transformation function to every value in a column.

        Optionally changes the column type in the schema. The
        ``transform_fn`` receives the current value and must return the
        new value.

        Args:
            table_name: Target table.
            column_name: Column to transform.
            transform_fn: ``value -> new_value`` callable.
            new_type: If provided, update the column type in the schema.

        Returns:
            Number of rows transformed.

        Raises:
            KeyError: If the table or column does not exist.
        """
        raise NotImplementedError
