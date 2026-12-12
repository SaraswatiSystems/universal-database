"""
Default Values - Phase 13

Implements DEFAULT values for columns including literals, expressions, and sequences.
"""

from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Dict, List, Optional, Callable, Union
import threading
import time
import uuid
from datetime import datetime, date

from .interface import validate_constraint_name


class DefaultValueType(Enum):
    """Types of default values."""
    LITERAL = "literal"           # Static value: DEFAULT 0, DEFAULT 'active'
    EXPRESSION = "expression"     # Computed: DEFAULT CURRENT_TIMESTAMP
    SEQUENCE = "sequence"         # Auto-increment: DEFAULT nextval('seq')
    FUNCTION = "function"         # Custom function: DEFAULT gen_random_uuid()


@dataclass
class DefaultValue:
    """
    Default value definition for a column.

    Examples:
        DEFAULT 0
        DEFAULT 'pending'
        DEFAULT CURRENT_TIMESTAMP
        DEFAULT nextval('user_id_seq')
    """
    table_name: str
    column_name: str
    default_type: DefaultValueType
    value: Any = None                    # For LITERAL type
    expression: Optional[str] = None     # For EXPRESSION type
    sequence_name: Optional[str] = None  # For SEQUENCE type
    generator_fn: Optional[Callable[[], Any]] = None  # For FUNCTION type


class Sequence:
    """
    Auto-increment sequence for generating unique IDs.

    Thread-safe implementation with configurable start, increment, and limits.
    """

    def __init__(
        self,
        name: str,
        start: int = 1,
        increment: int = 1,
        min_value: int = 1,
        max_value: int = 2**63 - 1,
        cycle: bool = False
    ):
        self.name = name
        self._current = start - increment  # Will be incremented on first nextval
        self._increment = increment
        self._min_value = min_value
        self._max_value = max_value
        self._cycle = cycle
        self._lock = threading.Lock()

    def nextval(self) -> int:
        """Get the next value in the sequence."""
        with self._lock:
            next_val = self._current + self._increment

            if self._increment > 0 and next_val > self._max_value:
                if self._cycle:
                    next_val = self._min_value
                else:
                    raise ValueError(
                        f"Sequence '{self.name}' reached maximum value {self._max_value}"
                    )
            elif self._increment < 0 and next_val < self._min_value:
                if self._cycle:
                    next_val = self._max_value
                else:
                    raise ValueError(
                        f"Sequence '{self.name}' reached minimum value {self._min_value}"
                    )

            self._current = next_val
            return next_val

    def currval(self) -> int:
        """Get the current value (last returned)."""
        with self._lock:
            return self._current

    def setval(self, value: int, is_called: bool = True) -> int:
        """
        Set the sequence value.

        Args:
            value: New value
            is_called: If True, next nextval returns value+increment
                      If False, next nextval returns value
        """
        with self._lock:
            if is_called:
                self._current = value
            else:
                self._current = value - self._increment
            return self._current

    def reset(self, start: Optional[int] = None) -> None:
        """Reset sequence to start value."""
        with self._lock:
            if start is not None:
                self._current = start - self._increment
            else:
                self._current = self._min_value - self._increment


class DefaultValueManager:
    """
    Manages default values for all table columns.

    Features:
    - Literal defaults (static values)
    - Expression defaults (CURRENT_TIMESTAMP, etc.)
    - Sequence defaults (auto-increment)
    - Custom function defaults (UUID, etc.)
    """

    def __init__(self):
        # table -> column -> DefaultValue
        self._defaults: Dict[str, Dict[str, DefaultValue]] = {}
        # sequence_name -> Sequence
        self._sequences: Dict[str, Sequence] = {}
        self._lock = threading.RLock()
        # table -> columns whose explicit NULL is kept (nullable columns)
        self._keep_null: Dict[str, frozenset] = {}

        # Built-in expression evaluators
        self._expressions = {
            'CURRENT_TIMESTAMP': lambda: datetime.now(),
            'CURRENT_DATE': lambda: date.today(),
            'CURRENT_TIME': lambda: datetime.now().time(),
            'NOW()': lambda: datetime.now(),
            'LOCALTIME': lambda: datetime.now().time(),
            'LOCALTIMESTAMP': lambda: datetime.now(),
            'UNIX_TIMESTAMP': lambda: int(time.time()),
            'UUID': lambda: str(uuid.uuid4()),
            'GEN_RANDOM_UUID()': lambda: str(uuid.uuid4()),
            'RANDOM()': lambda: __import__('random').random(),
        }

    def create_sequence(
        self,
        name: str,
        start: int = 1,
        increment: int = 1,
        min_value: int = 1,
        max_value: int = 2**63 - 1,
        cycle: bool = False
    ) -> Sequence:
        """
        Create a new sequence.

        Args:
            name: Unique sequence name
            start: Starting value
            increment: Increment amount (can be negative)
            min_value: Minimum value
            max_value: Maximum value
            cycle: Whether to cycle when limit reached

        Returns:
            The created Sequence
        """
        with self._lock:
            if name in self._sequences:
                raise ValueError(f"Sequence '{name}' already exists")

            seq = Sequence(name, start, increment, min_value, max_value, cycle)
            self._sequences[name] = seq
            return seq

    def drop_sequence(self, name: str) -> bool:
        """Drop a sequence."""
        with self._lock:
            if name in self._sequences:
                del self._sequences[name]
                return True
            return False

    def get_sequence(self, name: str) -> Optional[Sequence]:
        """Get a sequence by name."""
        with self._lock:
            return self._sequences.get(name)

    def set_default(self, default: DefaultValue) -> None:
        """
        Set a default value for a column.

        Args:
            default: Default value definition

        Raises:
            TypeError: table or column name is not a str.
            ValueError: table or column name is empty.
        """
        validate_constraint_name(default.table_name, "table name")
        validate_constraint_name(default.column_name, "column name")
        with self._lock:
            if default.table_name not in self._defaults:
                self._defaults[default.table_name] = {}

            # Validate sequence exists if needed
            if default.default_type == DefaultValueType.SEQUENCE:
                if default.sequence_name not in self._sequences:
                    # Auto-create sequence
                    self.create_sequence(default.sequence_name)

            self._defaults[default.table_name][default.column_name] = default

    def remove_default(self, table_name: str, column_name: str) -> bool:
        """Remove a default value."""
        with self._lock:
            if table_name not in self._defaults:
                return False
            if column_name not in self._defaults[table_name]:
                return False

            del self._defaults[table_name][column_name]
            return True

    def get_defaults(self, table_name: str) -> Dict[str, DefaultValue]:
        """Get all defaults for a table."""
        with self._lock:
            if table_name not in self._defaults:
                return {}
            return dict(self._defaults[table_name])

    def apply_defaults(
        self,
        table_name: str,
        row: Dict[str, Any],
        columns: Optional[List[str]] = None,
        keep_null: Optional[Any] = None
    ) -> Dict[str, Any]:
        """
        Apply default values to a row.

        Args:
            table_name: Name of the table
            row: Row data (modified in place)
            columns: Optional list of columns to apply defaults for.
                    If None, applies to all missing columns.
            keep_null: Columns whose explicit ``None`` stays NULL (SQL semantics
                    for nullable columns). Defaults to the set registered with
                    :meth:`set_keep_null`. An omitted column still gets its default.

        Returns:
            The modified row
        """
        with self._lock:
            defaults = self._defaults.get(table_name, {})
            if keep_null is None:
                keep_null = self._keep_null.get(table_name, ())

            for col_name, default in defaults.items():
                # Skip if column already has a value
                if col_name in row and row[col_name] is not None:
                    continue
                # Explicit NULL in a nullable column stays NULL
                if col_name in row and col_name in keep_null:
                    continue

                # Skip if not in requested columns
                if columns is not None and col_name not in columns:
                    continue

                # Generate default value
                value = self._generate_value(default)
                row[col_name] = value

            return row

    def set_keep_null(self, table_name: str, columns: Any) -> None:
        """Register the columns of ``table_name`` whose explicit NULL is kept."""
        with self._lock:
            cols = frozenset(columns or ())
            if cols:
                self._keep_null[table_name] = cols
            else:
                self._keep_null.pop(table_name, None)

    def has_default(self, table_name: str, column_name: str) -> bool:
        """Return True if ``column_name`` has a DEFAULT."""
        with self._lock:
            return column_name in self._defaults.get(table_name, {})

    def get_default_value(
        self,
        table_name: str,
        column_name: str
    ) -> Any:
        """
        Get the default value for a specific column.

        Returns:
            The default value, or None if no default defined
        """
        with self._lock:
            defaults = self._defaults.get(table_name, {})
            default = defaults.get(column_name)

            if default is None:
                return None

            return self._generate_value(default)

    def _generate_value(self, default: DefaultValue) -> Any:
        """Generate a value based on the default definition."""
        if default.default_type == DefaultValueType.LITERAL:
            return default.value

        elif default.default_type == DefaultValueType.EXPRESSION:
            expr = default.expression.upper() if default.expression else ""
            if expr in self._expressions:
                return self._expressions[expr]()
            # Try to evaluate as Python expression (carefully)
            return self._evaluate_expression(default.expression)

        elif default.default_type == DefaultValueType.SEQUENCE:
            seq = self._sequences.get(default.sequence_name)
            if seq:
                return seq.nextval()
            raise ValueError(f"Sequence '{default.sequence_name}' not found")

        elif default.default_type == DefaultValueType.FUNCTION:
            if default.generator_fn:
                return default.generator_fn()
            return None

        return None

    def _evaluate_expression(self, expression: str) -> Any:
        """
        Safely evaluate a simple expression.

        Only supports basic literals and built-in expressions.
        """
        if not expression:
            return None

        expr = expression.strip()

        # Check built-in expressions
        expr_upper = expr.upper()
        if expr_upper in self._expressions:
            return self._expressions[expr_upper]()

        # Try parsing as literal
        # NULL
        if expr_upper == 'NULL':
            return None

        # Boolean
        if expr_upper == 'TRUE':
            return True
        if expr_upper == 'FALSE':
            return False

        # String literal
        if (expr.startswith("'") and expr.endswith("'")) or \
           (expr.startswith('"') and expr.endswith('"')):
            return expr[1:-1]

        # Number
        try:
            if '.' in expr:
                return float(expr)
            return int(expr)
        except ValueError:
            pass

        # Unknown expression
        return None

    def get_all_defaults(self) -> Dict[str, Dict[str, DefaultValue]]:
        """Get all default values."""
        with self._lock:
            return {
                table: dict(defaults)
                for table, defaults in self._defaults.items()
            }

    def get_all_sequences(self) -> Dict[str, Sequence]:
        """Get all sequences."""
        with self._lock:
            return dict(self._sequences)


# Convenience functions for common defaults
def literal_default(
    table_name: str,
    column_name: str,
    value: Any
) -> DefaultValue:
    """Create a literal default value."""
    return DefaultValue(
        table_name=table_name,
        column_name=column_name,
        default_type=DefaultValueType.LITERAL,
        value=value
    )


def timestamp_default(table_name: str, column_name: str) -> DefaultValue:
    """Create a CURRENT_TIMESTAMP default."""
    return DefaultValue(
        table_name=table_name,
        column_name=column_name,
        default_type=DefaultValueType.EXPRESSION,
        expression="CURRENT_TIMESTAMP"
    )


def sequence_default(
    table_name: str,
    column_name: str,
    sequence_name: Optional[str] = None
) -> DefaultValue:
    """Create a sequence-based default (auto-increment)."""
    seq_name = sequence_name or f"{table_name}_{column_name}_seq"
    return DefaultValue(
        table_name=table_name,
        column_name=column_name,
        default_type=DefaultValueType.SEQUENCE,
        sequence_name=seq_name
    )


def uuid_default(table_name: str, column_name: str) -> DefaultValue:
    """Create a UUID default."""
    return DefaultValue(
        table_name=table_name,
        column_name=column_name,
        default_type=DefaultValueType.FUNCTION,
        generator_fn=lambda: str(uuid.uuid4())
    )
