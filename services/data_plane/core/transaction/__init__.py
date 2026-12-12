"""
Transaction Service Module

Provides ACID transaction management with configurable isolation levels,
deadlock detection, lock escalation, and predicate locking.
"""

from .interface import IsolationLevel, TransactionService
from .local import (
    InProcessTransactionService,
    DeadlockError,
    LockTimeoutError,
    PredicateLockManager,
    LockEscalationManager,
)

__all__ = [
    # Enums
    'IsolationLevel',
    # Interfaces
    'TransactionService',
    # Implementation
    'InProcessTransactionService',
    # Exceptions
    'DeadlockError',
    'LockTimeoutError',
    # Advanced locking
    'PredicateLockManager',
    'LockEscalationManager',
]
