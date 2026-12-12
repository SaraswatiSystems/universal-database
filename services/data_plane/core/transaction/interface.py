# Transaction Service Interface

from abc import ABC, abstractmethod
from typing import Any, Dict, Optional
from enum import Enum


class IsolationLevel(Enum):
    """Transaction isolation levels."""
    READ_UNCOMMITTED = 1
    READ_COMMITTED = 2
    REPEATABLE_READ = 3
    SERIALIZABLE = 4


class TransactionService(ABC):
    """Abstract base class for transaction services."""

    @abstractmethod
    def begin(self, isolation_level: IsolationLevel = IsolationLevel.READ_COMMITTED) -> str:
        """Begin a new transaction.

        Args:
            isolation_level: Desired isolation level

        Returns:
            Transaction ID
        """
        raise NotImplementedError

    @abstractmethod
    def commit(self, txn_id: str) -> None:
        """Commit a transaction.

        Args:
            txn_id: Transaction ID
        """
        raise NotImplementedError

    @abstractmethod
    def rollback(self, txn_id: str) -> None:
        """Rollback a transaction.

        Args:
            txn_id: Transaction ID
        """
        raise NotImplementedError

    @abstractmethod
    def acquire_lock(self, txn_id: str, resource: str, lock_type: str = 'exclusive') -> bool:
        """Acquire a lock on a resource.

        Args:
            txn_id: Transaction ID
            resource: Resource identifier (e.g., table name, row key)
            lock_type: 'shared' or 'exclusive'

        Returns:
            True if lock acquired
        """
        raise NotImplementedError

    @abstractmethod
    def release_lock(self, txn_id: str, resource: str) -> None:
        """Release a lock on a resource.

        Args:
            txn_id: Transaction ID
            resource: Resource identifier
        """
        raise NotImplementedError

    @abstractmethod
    def get_transaction(self, txn_id: str) -> Optional[Dict[str, Any]]:
        """Get transaction metadata.

        Args:
            txn_id: Transaction ID

        Returns:
            Transaction metadata or None
        """
        raise NotImplementedError

    @abstractmethod
    def active_transactions(self) -> int:
        """Get count of active transactions.

        Returns:
            Number of active transactions
        """
        raise NotImplementedError

    @abstractmethod
    def savepoint(self, txn_id: str, name: str) -> str:
        """Create a named savepoint within a transaction.

        Args:
            txn_id: Transaction ID
            name: Savepoint name

        Returns:
            Savepoint ID
        """
        raise NotImplementedError

    @abstractmethod
    def rollback_to_savepoint(self, txn_id: str, name: str) -> None:
        """Rollback a transaction to a named savepoint.

        Locks acquired after the savepoint are released and operations
        performed after the savepoint are discarded. Savepoints created
        after the named savepoint are also removed.

        Args:
            txn_id: Transaction ID
            name: Savepoint name to rollback to
        """
        raise NotImplementedError

    @abstractmethod
    def release_savepoint(self, txn_id: str, name: str) -> None:
        """Release (discard) a named savepoint.

        The savepoint is removed but all locks and operations acquired
        since the savepoint are kept.

        Args:
            txn_id: Transaction ID
            name: Savepoint name to release
        """
        raise NotImplementedError

    @abstractmethod
    def set_transaction_timeout(self, txn_id: str, timeout_seconds: float) -> None:
        """Set a timeout on a transaction.

        If the transaction is still active after *timeout_seconds* from
        its start time, it will be automatically aborted.

        Args:
            txn_id: Transaction ID
            timeout_seconds: Timeout in seconds
        """
        raise NotImplementedError
