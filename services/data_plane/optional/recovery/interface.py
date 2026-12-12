# Recovery Service Interface

from abc import ABC, abstractmethod
from typing import List, Dict, Any


class RecoveryService(ABC):
    """Interface for crash recovery and WAL replay."""

    @abstractmethod
    def replay_wal(self, wal_path: str) -> int:
        """Replay write-ahead log to recover from crash.

        Args:
            wal_path: Path to WAL file

        Returns:
            Number of operations replayed
        """
        pass

    @abstractmethod
    def verify_consistency(self) -> bool:
        """Verify database consistency after recovery.

        Returns:
            True if consistent, False otherwise
        """
        pass

    @abstractmethod
    def get_recovery_stats(self) -> Dict[str, Any]:
        """Get recovery statistics.

        Returns:
            Recovery statistics
        """
        pass


class UndoLogService(ABC):
    """Interface for undo logs used in transaction rollback."""

    @abstractmethod
    def begin_transaction(self, txn_id: str) -> None:
        """Begin tracking undo log for a transaction.

        Args:
            txn_id: Transaction ID
        """
        pass

    @abstractmethod
    def log_operation(self, txn_id: str, operation: str, table: str,
                     old_value: Any, new_value: Any) -> None:
        """Log an operation for potential undo.

        Args:
            txn_id: Transaction ID
            operation: Operation type (INSERT/UPDATE/DELETE)
            table: Table name
            old_value: Old value (before operation)
            new_value: New value (after operation)
        """
        pass

    @abstractmethod
    def rollback_transaction(self, txn_id: str) -> int:
        """Rollback a transaction using undo log.

        Args:
            txn_id: Transaction ID

        Returns:
            Number of operations rolled back
        """
        pass

    @abstractmethod
    def commit_transaction(self, txn_id: str) -> None:
        """Commit a transaction and discard undo log.

        Args:
            txn_id: Transaction ID
        """
        pass

    @abstractmethod
    def get_undo_log(self, txn_id: str) -> List[Dict[str, Any]]:
        """Get undo log for a transaction.

        Args:
            txn_id: Transaction ID

        Returns:
            List of undo log entries
        """
        pass
