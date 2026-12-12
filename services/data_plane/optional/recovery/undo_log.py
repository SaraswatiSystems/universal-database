# Undo Log Service Implementation

import copy
from typing import Dict, Any, List
from services.data_plane.optional.recovery.interface import UndoLogService


class InMemoryUndoLogService(UndoLogService):
    """In-memory undo log service for transaction rollback."""

    def __init__(self, storage_service):
        """Initialize undo log service.

        Args:
            storage_service: Storage service to apply undo operations
        """
        self._storage = storage_service
        self._undo_logs = {}  # txn_id -> list of undo entries
        self._active_transactions = set()

    def begin_transaction(self, txn_id: str) -> None:
        """Begin tracking undo log for a transaction.

        Args:
            txn_id: Transaction ID
        """
        if txn_id in self._active_transactions:
            raise ValueError(f"Transaction {txn_id} already has an active undo log")

        self._active_transactions.add(txn_id)
        self._undo_logs[txn_id] = []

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
        if txn_id not in self._active_transactions:
            raise ValueError(f"Transaction {txn_id} has no active undo log")

        undo_entry = {
            'operation': operation,
            'table': table,
            'old_value': copy.deepcopy(old_value),
            'new_value': copy.deepcopy(new_value),
        }

        if txn_id not in self._undo_logs:
            self._undo_logs[txn_id] = []
        self._undo_logs[txn_id].append(undo_entry)

    def rollback_transaction(self, txn_id: str) -> int:
        """Rollback a transaction using undo log.

        Args:
            txn_id: Transaction ID

        Returns:
            Number of operations rolled back
        """
        if txn_id not in self._undo_logs:
            # No undo log for this transaction
            return 0

        undo_log = self._undo_logs[txn_id]
        operations_undone = 0

        # Process undo log in reverse order (LIFO)
        for entry in reversed(undo_log):
            try:
                self._undo_operation(entry)
                operations_undone += 1
            except Exception as e:
                # Log error but continue with rollback
                print(f"Warning: Failed to undo operation: {e}")

        # Clean up undo log
        del self._undo_logs[txn_id]
        self._active_transactions.discard(txn_id)

        return operations_undone

    def commit_transaction(self, txn_id: str) -> None:
        """Commit a transaction and discard undo log.

        Args:
            txn_id: Transaction ID
        """
        # Discard undo log since transaction is committed
        if txn_id in self._undo_logs:
            del self._undo_logs[txn_id]
        self._active_transactions.discard(txn_id)

    def get_undo_log(self, txn_id: str) -> List[Dict[str, Any]]:
        """Get undo log for a transaction.

        Args:
            txn_id: Transaction ID

        Returns:
            List of undo log entries
        """
        return copy.deepcopy(self._undo_logs.get(txn_id, []))

    def _undo_operation(self, entry: Dict[str, Any]) -> None:
        """Undo a single operation.

        Args:
            entry: Undo log entry
        """
        operation = entry['operation']
        table = entry['table']
        old_value = entry['old_value']
        new_value = entry['new_value']

        if operation == 'INSERT':
            # Undo INSERT by deleting the record
            # We need to match by the inserted value
            if new_value is not None:
                # Create a predicate to match the inserted record
                predicate = self._create_match_predicate(new_value)
                self._storage.delete(table, predicate)

        elif operation == 'UPDATE':
            # Undo UPDATE by restoring old value
            if old_value is not None:
                # Match by ID field (assuming 'id' exists in record)
                # This is a simplification - in a real system we'd track primary keys
                if 'id' in old_value:
                    predicate = lambda r: r.get('id') == old_value['id']
                else:
                    # Fallback to matching by old value fields (may not work if values changed)
                    predicate = self._create_match_predicate(old_value)
                self._storage.update(table, predicate, old_value)

        elif operation == 'DELETE':
            # Undo DELETE by reinserting the record
            if old_value is not None:
                self._storage.insert(table, old_value)

        else:
            raise ValueError(f"Unknown operation type: {operation}")

    def _create_match_predicate(self, record: Dict[str, Any]) -> callable:
        """Create a predicate to match a specific record.

        Args:
            record: Record to match

        Returns:
            Predicate function
        """
        def predicate(row: Dict[str, Any]) -> bool:
            # Match all fields in the record
            for key, value in record.items():
                if row.get(key) != value:
                    return False
            return True

        return predicate

    def get_stats(self) -> Dict[str, Any]:
        """Get undo log statistics.

        Returns:
            Undo log statistics
        """
        total_entries = sum(len(log) for log in self._undo_logs.values())

        return {
            'active_transactions': len(self._active_transactions),
            'total_undo_entries': total_entries,
            'transactions_with_logs': len(self._undo_logs),
        }
