# Transaction Coordinator
# Phase 10.4: High-level coordination for distributed transactions

from collections import deque
from dataclasses import dataclass, field
from typing import Any, Callable, Deque, Dict, List, Optional, Set, Tuple
from datetime import datetime
from enum import Enum
import threading
import uuid

from .two_phase_commit import TwoPhaseCommitCoordinator, Participant, TransactionState
from .saga import SagaOrchestrator, SagaDefinition, SagaState
from .distributed_lock import DistributedLockManager, LockType


class TransactionMode(Enum):
    """Transaction execution modes."""
    TWO_PHASE_COMMIT = "2PC"  # Strong consistency
    SAGA = "SAGA"  # Eventual consistency
    LOCAL = "LOCAL"  # Single node


@dataclass
class CoordinatorConfig:
    """Configuration for transaction coordinator."""
    coordinator_id: str = "coordinator-1"
    default_mode: TransactionMode = TransactionMode.TWO_PHASE_COMMIT
    timeout_seconds: int = 30
    retry_attempts: int = 3
    lock_expiry_seconds: int = 60
    enable_deadlock_detection: bool = True
    # Bound on the in-memory result history (oldest dropped).
    max_history: int = 10000
    # Durable 2PC decision log (append-only fsynced JSONL); None keeps the
    # in-memory simulation.
    two_pc_log_path: Optional[str] = None


@dataclass
class TransactionResult:
    """Result of a distributed transaction."""
    success: bool
    transaction_id: str
    mode: TransactionMode
    started_at: datetime
    completed_at: datetime
    participants: List[str]
    data: Dict[str, Any] = field(default_factory=dict)
    error: Optional[str] = None


class TransactionCoordinator:
    """High-level Transaction Coordinator.

    Provides a unified interface for distributed transactions,
    supporting both 2PC and Saga patterns.

    Example:
        config = CoordinatorConfig(coordinator_id="main-coordinator")
        coordinator = TransactionCoordinator(config)

        # Register participants
        coordinator.register_node("node-1", storage1.prepare, storage1.commit, storage1.abort)
        coordinator.register_node("node-2", storage2.prepare, storage2.commit, storage2.abort)

        # Execute distributed transaction using 2PC
        result = coordinator.execute_transaction(
            participants=["node-1", "node-2"],
            operations=[
                {"node": "node-1", "operation": "insert", "data": {...}},
                {"node": "node-2", "operation": "insert", "data": {...}},
            ],
            mode=TransactionMode.TWO_PHASE_COMMIT
        )

        # Or use Saga for long-running operations
        coordinator.register_saga(order_processing_saga)
        result = coordinator.execute_saga("order-processing", {"order_id": "123"})
    """

    def __init__(self, config: Optional[CoordinatorConfig] = None):
        """Initialize transaction coordinator.

        Args:
            config: Coordinator configuration
        """
        self.config = config or CoordinatorConfig()

        # Initialize components
        self._2pc = TwoPhaseCommitCoordinator(
            coordinator_id=self.config.coordinator_id,
            timeout_seconds=self.config.timeout_seconds,
            retry_attempts=self.config.retry_attempts,
            log_path=self.config.two_pc_log_path
        )

        self._saga = SagaOrchestrator()

        self._locks = DistributedLockManager(
            default_timeout_seconds=self.config.timeout_seconds,
            expiry_seconds=self.config.lock_expiry_seconds
        )

        # Node registry: node_id -> (prepare_fn, commit_fn, abort_fn)
        self._nodes: Dict[str, tuple] = {}

        # Transaction history
        self._history: Deque[TransactionResult] = deque(maxlen=self.config.max_history)

        self._lock = threading.RLock()

    def register_node(
        self,
        node_id: str,
        prepare_fn: Callable[[str, Dict[str, Any]], bool],
        commit_fn: Callable[[str], bool],
        abort_fn: Callable[[str], bool]
    ) -> None:
        """Register a node for distributed transactions.

        Args:
            node_id: Unique node identifier
            prepare_fn: Function to prepare transaction
            commit_fn: Function to commit transaction
            abort_fn: Function to abort transaction
        """
        with self._lock:
            self._nodes[node_id] = (prepare_fn, commit_fn, abort_fn)

            # Register with 2PC coordinator
            participant = Participant(
                participant_id=node_id,
                prepare_fn=prepare_fn,
                commit_fn=commit_fn,
                abort_fn=abort_fn
            )
            self._2pc.register_participant(participant)

    def unregister_node(self, node_id: str) -> bool:
        """Unregister a node.

        Args:
            node_id: Node to unregister

        Returns:
            True if node was removed
        """
        with self._lock:
            if node_id in self._nodes:
                del self._nodes[node_id]
                self._2pc.unregister_participant(node_id)
                return True
            return False

    def register_saga(self, saga: SagaDefinition) -> None:
        """Register a saga definition.

        Args:
            saga: Saga to register
        """
        self._saga.register_saga(saga)

    def execute_transaction(
        self,
        participants: List[str],
        data: Optional[Dict[str, Any]] = None,
        mode: Optional[TransactionMode] = None,
        acquire_locks: bool = True
    ) -> TransactionResult:
        """Execute a distributed transaction.

        Args:
            participants: List of participant node IDs
            data: Transaction data
            mode: Transaction mode (default from config)
            acquire_locks: Whether to acquire distributed locks

        Returns:
            Transaction result
        """
        mode = mode or self.config.default_mode
        started_at = datetime.utcnow()
        txn_id = str(uuid.uuid4())

        # Validate participants
        for p_id in participants:
            if p_id not in self._nodes:
                return TransactionResult(
                    success=False,
                    transaction_id=txn_id,
                    mode=mode,
                    started_at=started_at,
                    completed_at=datetime.utcnow(),
                    participants=participants,
                    error=f"Unknown participant: {p_id}"
                )

        acquired: List[str] = []
        try:
            # Acquire locks in sorted order so two transactions over the
            # same nodes cannot deadlock on lock order.
            if acquire_locks:
                for p_id in sorted(set(participants)):
                    self._locks.acquire(
                        f"node:{p_id}",
                        txn_id,
                        LockType.EXCLUSIVE,
                        timeout=self.config.timeout_seconds
                    )
                    acquired.append(p_id)

            if mode == TransactionMode.TWO_PHASE_COMMIT:
                result, error = self._execute_2pc(txn_id, participants, data or {})
            elif mode == TransactionMode.SAGA:
                raise ValueError("Use execute_saga for saga transactions")
            else:
                # Local mode - prepare all, then commit all
                result, error = self._execute_local(txn_id, participants, data or {})

            transaction_result = TransactionResult(
                success=result,
                transaction_id=txn_id,
                mode=mode,
                started_at=started_at,
                completed_at=datetime.utcnow(),
                participants=participants,
                data=data or {},
                error=error
            )

        except Exception as e:
            transaction_result = TransactionResult(
                success=False,
                transaction_id=txn_id,
                mode=mode,
                started_at=started_at,
                completed_at=datetime.utcnow(),
                participants=participants,
                error=str(e)
            )

        finally:
            # Release locks
            for p_id in acquired:
                self._locks.release(f"node:{p_id}", txn_id)

        # Record in history
        with self._lock:
            self._history.append(transaction_result)

        return transaction_result

    def _execute_2pc(
        self,
        txn_id: str,
        participants: List[str],
        data: Dict[str, Any]
    ) -> Tuple[bool, Optional[str]]:
        """Execute transaction using 2PC.

        Returns:
            (committed, error). An IN_DOUBT 2PC txn reports False with an
            error naming the 2PC txn id; recover_2pc() finishes it.
        """
        actual_txn_id = self._2pc.begin_transaction(participants, data)
        success = self._2pc.execute_transaction(actual_txn_id)
        if success:
            return True, None
        txn = self._2pc.get_transaction(actual_txn_id)
        state = txn.state.value if txn else "UNKNOWN"
        err = txn.error if txn and txn.error else "prepare failed"
        return False, f"2PC txn {actual_txn_id} {state}: {err}"

    def recover_2pc(self) -> List[str]:
        """Retry phase 2 of unfinished (IN_DOUBT / ABORTING) 2PC txns."""
        return self._2pc.recover()

    def _execute_local(
        self,
        txn_id: str,
        participants: List[str],
        data: Dict[str, Any]
    ) -> Tuple[bool, Optional[str]]:
        """Execute transaction locally (no 2PC, no recovery).

        Prepare every participant; a NO vote or a raising prepare aborts
        every participant prepared so far plus the failing one. Then commit
        each; a False return or exception is a failure. Local mode has no
        decision log, so a commit failure after another node committed is a
        partial commit and is reported as such.

        Returns:
            (success, error)
        """
        prepared: List[str] = []

        def _abort(ids: List[str]) -> None:
            for abort_id in ids:
                try:
                    self._nodes[abort_id][2](txn_id)
                except Exception:
                    pass

        for p_id in participants:
            prepare_fn = self._nodes[p_id][0]
            try:
                ok = bool(prepare_fn(txn_id, data))
            except Exception as e:
                _abort(prepared + [p_id])
                return False, f"prepare raised on {p_id}: {type(e).__name__}"
            if not ok:
                _abort(prepared + [p_id])
                return False, f"prepare refused by {p_id}"
            prepared.append(p_id)

        committed: List[str] = []
        failed: List[str] = []
        for p_id in participants:
            commit_fn = self._nodes[p_id][1]
            try:
                ok = bool(commit_fn(txn_id))
            except Exception:
                ok = False
            (committed if ok else failed).append(p_id)

        if failed:
            if committed:
                return False, (f"partial commit: committed {committed}, "
                               f"failed {failed}")
            return False, f"commit failed on {failed}"
        return True, None

    def execute_saga(
        self,
        saga_id: str,
        context: Optional[Dict[str, Any]] = None
    ) -> TransactionResult:
        """Execute a saga transaction.

        Args:
            saga_id: Saga definition ID
            context: Initial saga context

        Returns:
            Transaction result
        """
        started_at = datetime.utcnow()

        try:
            execution_id = self._saga.start_saga(saga_id, context)
            success = self._saga.execute(execution_id)

            execution = self._saga.get_execution(execution_id)

            result = TransactionResult(
                success=success,
                transaction_id=execution_id,
                mode=TransactionMode.SAGA,
                started_at=started_at,
                completed_at=datetime.utcnow(),
                participants=[],  # Saga doesn't have traditional participants
                data=context or {},
                error=execution.error if execution else None
            )

        except Exception as e:
            result = TransactionResult(
                success=False,
                transaction_id=str(uuid.uuid4()),
                mode=TransactionMode.SAGA,
                started_at=started_at,
                completed_at=datetime.utcnow(),
                participants=[],
                error=str(e)
            )

        # Record in history
        with self._lock:
            self._history.append(result)

        return result

    def acquire_lock(
        self,
        resource_id: str,
        owner_id: str,
        lock_type: LockType = LockType.EXCLUSIVE,
        timeout: Optional[int] = None
    ) -> bool:
        """Acquire a distributed lock.

        Args:
            resource_id: Resource to lock
            owner_id: Owner ID
            lock_type: Lock type
            timeout: Acquisition timeout (0 for non-blocking)

        Returns:
            True if lock acquired
        """
        try:
            # Use non-blocking mode for timeout == 0
            blocking = timeout is None or timeout > 0
            lock = self._locks.acquire(resource_id, owner_id, lock_type, timeout, blocking)
            return lock is not None
        except TimeoutError:
            return False

    def release_lock(self, resource_id: str, owner_id: str) -> bool:
        """Release a distributed lock.

        Args:
            resource_id: Resource
            owner_id: Owner

        Returns:
            True if lock released
        """
        return self._locks.release(resource_id, owner_id)

    def get_transaction_state(self, txn_id: str) -> Optional[TransactionState]:
        """Get state of a 2PC transaction.

        Args:
            txn_id: Transaction ID

        Returns:
            Transaction state
        """
        return self._2pc.get_transaction_state(txn_id)

    def get_saga_state(self, execution_id: str) -> Optional[SagaState]:
        """Get state of a saga execution.

        Args:
            execution_id: Saga execution ID

        Returns:
            Saga state
        """
        return self._saga.get_execution_state(execution_id)

    def abort_transaction(self, txn_id: str) -> bool:
        """Abort a transaction.

        Args:
            txn_id: Transaction ID

        Returns:
            True if aborted
        """
        # Try 2PC first
        if self._2pc.abort_transaction(txn_id):
            return True

        # Try saga
        return self._saga.abort_execution(txn_id)

    def detect_deadlocks(self) -> List[List[str]]:
        """Detect distributed deadlocks.

        Returns:
            List of cycles (deadlock chains)
        """
        if not self.config.enable_deadlock_detection:
            return []
        return self._locks.detect_deadlock()

    def get_history(
        self,
        limit: int = 100,
        success_only: Optional[bool] = None
    ) -> List[TransactionResult]:
        """Get transaction history.

        Args:
            limit: Maximum results
            success_only: Filter by success status

        Returns:
            List of transaction results
        """
        with self._lock:
            results = list(self._history)

        if success_only is not None:
            results = [r for r in results if r.success == success_only]

        return results[-limit:]

    def get_stats(self) -> Dict[str, Any]:
        """Get coordinator statistics.

        Returns:
            Statistics dict
        """
        with self._lock:
            history_stats = {
                "total_transactions": len(self._history),
                "successful": sum(1 for r in self._history if r.success),
                "failed": sum(1 for r in self._history if not r.success),
            }

            mode_counts = {}
            for r in self._history:
                mode = r.mode.value
                mode_counts[mode] = mode_counts.get(mode, 0) + 1

        return {
            "coordinator_id": self.config.coordinator_id,
            "registered_nodes": len(self._nodes),
            "history": history_stats,
            "by_mode": mode_counts,
            "2pc": self._2pc.get_stats(),
            "saga": self._saga.get_stats(),
            "locks": self._locks.get_stats(),
        }


# Helper function to create a simple distributed storage node
def create_storage_node(
    storage_service,
    node_id: str
) -> tuple:
    """Create prepare/commit/abort functions for a storage service.

    Args:
        storage_service: Storage service instance
        node_id: Node identifier

    Returns:
        Tuple of (prepare_fn, commit_fn, abort_fn)
    """
    pending_operations: Dict[str, Dict[str, Any]] = {}

    def prepare(txn_id: str, data: Dict[str, Any]) -> bool:
        """Prepare operation - validate and stage."""
        try:
            # Store operation for later commit
            pending_operations[txn_id] = data
            return True
        except Exception:
            return False

    def commit(txn_id: str) -> bool:
        """Commit staged operation."""
        try:
            data = pending_operations.pop(txn_id, None)
            if data is None:
                return False

            # Execute the actual operation
            operation = data.get('operation')
            if operation == 'insert':
                storage_service.insert(data['table'], data['row'])
            elif operation == 'update':
                storage_service.update(data['table'], data['predicate'], data['updates'])
            elif operation == 'delete':
                storage_service.delete(data['table'], data['predicate'])

            return True
        except Exception:
            return False

    def abort(txn_id: str) -> bool:
        """Abort and discard staged operation."""
        pending_operations.pop(txn_id, None)
        return True

    return (prepare, commit, abort)
