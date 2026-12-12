"""
Declarative Constraints Module - Phase 13

Provides foreign keys, check constraints, unique constraints, and default values.
"""

from .interface import (
    IConstraintManager,
    ConstraintType,
    ConstraintViolation,
    Constraint,
)
from .foreign_key import (
    ForeignKeyConstraint,
    ForeignKeyAction,
    ForeignKeyManager,
    ParentKeyCache,
)
from .check_constraint import (
    CheckConstraint,
    CheckConstraintManager,
)
from .unique_constraint import (
    UniqueConstraint,
    UniqueConstraintManager,
)
from .default_value import (
    DefaultValue,
    DefaultValueType,
    DefaultValueManager,
)
from .constraint_validator import (
    ConstraintValidator,
    ValidationResult,
)

__all__ = [
    # Interfaces
    'IConstraintManager',
    'ConstraintType',
    'ConstraintViolation',
    'Constraint',
    # Foreign Keys
    'ForeignKeyConstraint',
    'ForeignKeyAction',
    'ForeignKeyManager',
    'ParentKeyCache',
    # Check Constraints
    'CheckConstraint',
    'CheckConstraintManager',
    # Unique Constraints
    'UniqueConstraint',
    'UniqueConstraintManager',
    # Default Values
    'DefaultValue',
    'DefaultValueType',
    'DefaultValueManager',
    # Validation
    'ConstraintValidator',
    'ValidationResult',
]
