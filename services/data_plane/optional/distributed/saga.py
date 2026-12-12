# Saga Pattern for Long-Running Transactions
# Phase 10.2: Compensating transactions for distributed systems

from collections import OrderedDict, deque
from dataclasses import dataclass, field
from typing import Any, Callable, Deque, Dict, List, Optional
from datetime import datetime
from enum import Enum
import threading
import time
import uuid


class SagaState(Enum):
    """States for saga execution."""
    PENDING = "PENDING"
    RUNNING = "RUNNING"
    COMPENSATING = "COMPENSATING"
    COMPLETED = "COMPLETED"
    COMPENSATED = "COMPENSATED"
    # At least one compensation raised: effects of that step are NOT undone.
    # retry_execution() re-runs the failed compensations.
    COMPENSATION_FAILED = "COMPENSATION_FAILED"
    FAILED = "FAILED"


class SagaStateError(RuntimeError):
    """Raised when a saga execution is driven from an invalid state
    (for example executed twice)."""


class StepState(Enum):
    """States for saga step."""
    PENDING = "PENDING"
    EXECUTING = "EXECUTING"
    COMPLETED = "COMPLETED"
    COMPENSATING = "COMPENSATING"
    COMPENSATED = "COMPENSATED"
    COMPENSATION_FAILED = "COMPENSATION_FAILED"
    FAILED = "FAILED"


@dataclass
class SagaStep:
    """Definition of a saga step.

    Each step has an action and a compensating action.
    If the saga fails, compensating actions are executed in reverse order.
    """
    name: str
    # Forward action: (context) -> result
    action: Callable[[Dict[str, Any]], Any]
    # Compensation action: (context, action_result) -> bool
    compensation: Callable[[Dict[str, Any], Any], bool]
    # Optional timeout in seconds, checked after the action returns: the
    # action cannot be interrupted, but an action that took longer than
    # this is treated as failed (and, having run, is compensated).
    timeout: Optional[float] = None
    # Whether step is critical (failure aborts saga)
    critical: bool = True


@dataclass
class StepExecution:
    """Execution state of a saga step."""
    step_name: str
    state: StepState
    started_at: Optional[datetime] = None
    completed_at: Optional[datetime] = None
    result: Any = None
    error: Optional[str] = None


@dataclass
class SagaDefinition:
    """Definition of a saga with ordered steps."""
    saga_id: str
    name: str
    steps: List[SagaStep]
    metadata: Dict[str, Any] = field(default_factory=dict)


@dataclass
class SagaExecution:
    """Execution instance of a saga."""
    execution_id: str
    saga_id: str
    state: SagaState
    context: Dict[str, Any]
    step_executions: Dict[str, StepExecution]
    current_step: int
    started_at: datetime
    completed_at: Optional[datetime] = None
    error: Optional[str] = None


class SagaOrchestrator:
    """Saga Pattern Orchestrator.

    Implements the Saga pattern for managing long-running distributed
    transactions with compensating actions.

    Unlike 2PC, Saga does not hold locks during the entire transaction.
    Instead, each step commits immediately and has a compensating action
    that can undo its effects if a later step fails.

    Example:
        orchestrator = SagaOrchestrator()

        # Define saga for order processing
        saga = SagaDefinition(
            saga_id="order-processing",
            name="Process Order",
            steps=[
                SagaStep(
                    name="reserve_inventory",
                    action=reserve_inventory,
                    compensation=release_inventory
                ),
                SagaStep(
                    name="process_payment",
                    action=charge_customer,
                    compensation=refund_customer
                ),
                SagaStep(
                    name="ship_order",
                    action=create_shipment,
                    compensation=cancel_shipment
                ),
            ]
        )

        orchestrator.register_saga(saga)

        # Execute saga
        execution_id = orchestrator.start_saga("order-processing", {
            "order_id": "12345",
            "customer_id": "cust-1",
            "items": [{"sku": "WIDGET", "qty": 2}]
        })

        result = orchestrator.execute(execution_id)
    """

    def __init__(self, max_executions: int = 10000, max_history: int = 10000):
        """Initialize saga orchestrator.

        Args:
            max_executions: Cap on tracked executions; the oldest finished
                ones are evicted first, start_saga raises RuntimeError if
                every tracked execution is unfinished
            max_history: Cap on the in-memory event history (oldest dropped)
        """
        if max_executions < 1 or max_history < 1:
            raise ValueError("max_executions and max_history must be >= 1")
        self.max_executions = max_executions
        # Registered saga definitions
        self._sagas: Dict[str, SagaDefinition] = {}

        # Executions, insertion ordered (bounded, see _evict_finished)
        self._executions: "OrderedDict[str, SagaExecution]" = OrderedDict()

        # Execution history (bounded)
        self._history: Deque[Dict[str, Any]] = deque(maxlen=max_history)

        self._lock = threading.RLock()

    def register_saga(self, saga: SagaDefinition) -> None:
        """Register a saga definition.

        Args:
            saga: Saga definition to register
        """
        with self._lock:
            self._sagas[saga.saga_id] = saga

    def unregister_saga(self, saga_id: str) -> bool:
        """Unregister a saga definition.

        Args:
            saga_id: Saga to unregister

        Returns:
            True if saga was removed
        """
        with self._lock:
            if saga_id in self._sagas:
                del self._sagas[saga_id]
                return True
            return False

    def start_saga(
        self,
        saga_id: str,
        context: Optional[Dict[str, Any]] = None
    ) -> str:
        """Start a new saga execution.

        Args:
            saga_id: Saga definition ID
            context: Initial context data

        Returns:
            Execution ID

        Raises:
            ValueError: If saga not found
        """
        with self._lock:
            if saga_id not in self._sagas:
                raise ValueError(f"Saga {saga_id} not found")

            saga = self._sagas[saga_id]
            self._evict_finished()
            execution_id = str(uuid.uuid4())

            # Initialize step executions
            step_executions = {}
            for step in saga.steps:
                step_executions[step.name] = StepExecution(
                    step_name=step.name,
                    state=StepState.PENDING
                )

            execution = SagaExecution(
                execution_id=execution_id,
                saga_id=saga_id,
                state=SagaState.PENDING,
                context=context or {},
                step_executions=step_executions,
                current_step=0,
                started_at=datetime.utcnow()
            )

            self._executions[execution_id] = execution
            self._log_event(execution_id, "START", {"saga_id": saga_id})

            return execution_id

    def execute(self, execution_id: str) -> bool:
        """Execute a saga.

        Args:
            execution_id: Execution ID

        Returns:
            True if saga completed successfully

        Raises:
            ValueError: If execution not found
        """
        with self._lock:
            execution = self._executions.get(execution_id)
            if not execution:
                raise ValueError(f"Execution {execution_id} not found")

            saga = self._sagas.get(execution.saga_id)
            if not saga:
                raise ValueError(f"Saga {execution.saga_id} not found")

            if execution.state != SagaState.PENDING:
                raise SagaStateError(
                    f"Execution {execution_id} already executed "
                    f"(state {execution.state.value})")
            execution.state = SagaState.RUNNING

        return self._run(execution, saga)

    def _run(self, execution: SagaExecution, saga: SagaDefinition) -> bool:
        """Run forward steps (skipping completed ones), compensating on failure."""
        success = self._execute_forward(execution, saga)

        if not success:
            # Compensate completed steps in reverse order
            self._execute_compensation(execution, saga)

        return success

    def _execute_forward(
        self,
        execution: SagaExecution,
        saga: SagaDefinition
    ) -> bool:
        """Execute saga steps forward.

        Args:
            execution: Saga execution
            saga: Saga definition

        Returns:
            True if all steps succeeded
        """
        for i, step in enumerate(saga.steps):
            execution.current_step = i
            step_exec = execution.step_executions[step.name]
            if step_exec.state == StepState.COMPLETED:
                continue  # already done in an earlier attempt

            step_exec.state = StepState.EXECUTING
            step_exec.started_at = datetime.utcnow()
            self._log_event(execution.execution_id, "STEP_START", {
                "step": step.name, "index": i
            })

            try:
                # Execute step action
                t0 = time.monotonic()
                result = step.action(execution.context)
                elapsed = time.monotonic() - t0

                step_exec.result = result
                step_exec.state = StepState.COMPLETED
                step_exec.completed_at = datetime.utcnow()

                if step.timeout is not None and elapsed > step.timeout:
                    # The action ran, so it stays COMPLETED and gets
                    # compensated; the saga treats it as a failure.
                    execution.error = (f"Step {step.name} exceeded timeout "
                                       f"{step.timeout}s ({elapsed:.3f}s)")
                    self._log_event(execution.execution_id, "STEP_TIMEOUT", {
                        "step": step.name, "index": i})
                    return False

                # Update context with result
                execution.context[f"{step.name}_result"] = result

                self._log_event(execution.execution_id, "STEP_COMPLETE", {
                    "step": step.name, "index": i
                })

            except Exception as e:
                step_exec.state = StepState.FAILED
                step_exec.error = str(e)
                step_exec.completed_at = datetime.utcnow()

                execution.error = f"Step {step.name} failed: {e}"

                self._log_event(execution.execution_id, "STEP_FAILED", {
                    "step": step.name, "index": i, "error": str(e)
                })

                if step.critical:
                    return False

        # All steps completed
        with self._lock:
            execution.state = SagaState.COMPLETED
            execution.completed_at = datetime.utcnow()
            self._log_event(execution.execution_id, "COMPLETED", {})

        return True

    def _execute_compensation(
        self,
        execution: SagaExecution,
        saga: SagaDefinition
    ) -> None:
        """Execute compensating actions in reverse order.

        Args:
            execution: Saga execution
            saga: Saga definition
        """
        with self._lock:
            execution.state = SagaState.COMPENSATING
            self._log_event(execution.execution_id, "COMPENSATING", {})

        # Compensate completed steps in reverse order
        for i in range(len(saga.steps) - 1, -1, -1):
            step = saga.steps[i]
            step_exec = execution.step_executions[step.name]

            # Compensate completed steps (and retry failed compensations)
            if step_exec.state not in (StepState.COMPLETED,
                                       StepState.COMPENSATION_FAILED):
                continue

            step_exec.state = StepState.COMPENSATING
            self._log_event(execution.execution_id, "COMPENSATE_START", {
                "step": step.name, "index": i
            })

            try:
                # Execute compensation
                step.compensation(execution.context, step_exec.result)

                step_exec.state = StepState.COMPENSATED

                self._log_event(execution.execution_id, "COMPENSATE_COMPLETE", {
                    "step": step.name, "index": i
                })

            except Exception as e:
                step_exec.state = StepState.COMPENSATION_FAILED
                step_exec.error = f"Compensation failed: {e}"

                self._log_event(execution.execution_id, "COMPENSATE_FAILED", {
                    "step": step.name, "index": i, "error": str(e)
                })

        # Update final state
        with self._lock:
            all_compensated = all(
                se.state in (StepState.COMPENSATED, StepState.PENDING, StepState.FAILED)
                for se in execution.step_executions.values()
            )

            if all_compensated:
                execution.state = SagaState.COMPENSATED
            else:
                execution.state = SagaState.COMPENSATION_FAILED

            execution.completed_at = datetime.utcnow()
            self._log_event(execution.execution_id, "COMPENSATION_DONE", {
                "state": execution.state.value
            })

    def get_execution(self, execution_id: str) -> Optional[SagaExecution]:
        """Get saga execution by ID.

        Args:
            execution_id: Execution ID

        Returns:
            Execution or None
        """
        with self._lock:
            return self._executions.get(execution_id)

    def get_execution_state(self, execution_id: str) -> Optional[SagaState]:
        """Get saga execution state.

        Args:
            execution_id: Execution ID

        Returns:
            Execution state or None
        """
        execution = self.get_execution(execution_id)
        return execution.state if execution else None

    def get_step_states(self, execution_id: str) -> Dict[str, StepState]:
        """Get states of all steps in an execution.

        Args:
            execution_id: Execution ID

        Returns:
            Dict of step name to state
        """
        execution = self.get_execution(execution_id)
        if not execution:
            return {}

        return {
            name: se.state for name, se in execution.step_executions.items()
        }

    def abort_execution(self, execution_id: str) -> bool:
        """Abort a saga execution and run compensations.

        Args:
            execution_id: Execution ID

        Returns:
            True if execution was aborted
        """
        with self._lock:
            execution = self._executions.get(execution_id)
            if not execution:
                return False

            if execution.state not in (SagaState.PENDING,
                                       SagaState.COMPENSATION_FAILED):
                # finished, or being driven by execute() right now
                return False

            saga = self._sagas.get(execution.saga_id)
            if not saga:
                return False
            execution.state = SagaState.COMPENSATING

        self._execute_compensation(execution, saga)
        return True

    def retry_execution(self, execution_id: str) -> bool:
        """Retry the failed compensations of a COMPENSATION_FAILED execution.

        Compensations run again, in reverse order, only for steps whose
        compensation raised. Compensations must therefore tolerate being
        called again.

        Args:
            execution_id: Execution ID

        Returns:
            True if every compensation has now succeeded (state COMPENSATED)
        """
        with self._lock:
            execution = self._executions.get(execution_id)
            if not execution:
                return False

            if execution.state != SagaState.COMPENSATION_FAILED:
                return False

            saga = self._sagas.get(execution.saga_id)
            if not saga:
                return False
            execution.state = SagaState.COMPENSATING

        self._execute_compensation(execution, saga)
        return execution.state == SagaState.COMPENSATED

    def _log_event(self, execution_id: str, event: str, data: Dict[str, Any]) -> None:
        """Log saga event.

        Args:
            execution_id: Execution ID
            event: Event type
            data: Event data
        """
        self._history.append({
            "timestamp": datetime.utcnow().isoformat(),
            "execution_id": execution_id,
            "event": event,
            "data": data
        })

    def _evict_finished(self) -> None:
        """Drop the oldest finished executions above max_executions."""
        if len(self._executions) < self.max_executions:
            return
        for exec_id in list(self._executions):
            if self._executions[exec_id].state in (SagaState.COMPLETED,
                                                   SagaState.COMPENSATED):
                del self._executions[exec_id]
                if len(self._executions) < self.max_executions:
                    return
        raise RuntimeError("too many unfinished saga executions")

    def cleanup_old_executions(self, max_age_seconds: int = 3600) -> int:
        """Clean up old completed executions.

        Args:
            max_age_seconds: Maximum age for executions

        Returns:
            Number of executions cleaned up
        """
        from datetime import timedelta

        cutoff = datetime.utcnow() - timedelta(seconds=max_age_seconds)
        removed = 0

        with self._lock:
            to_remove = []
            for exec_id, execution in self._executions.items():
                if execution.state in (SagaState.COMPLETED, SagaState.COMPENSATED):
                    if execution.completed_at and execution.completed_at < cutoff:
                        to_remove.append(exec_id)

            for exec_id in to_remove:
                del self._executions[exec_id]
                removed += 1

        return removed

    def get_stats(self) -> Dict[str, Any]:
        """Get orchestrator statistics.

        Returns:
            Statistics dict
        """
        with self._lock:
            state_counts = {}
            for execution in self._executions.values():
                state = execution.state.value
                state_counts[state] = state_counts.get(state, 0) + 1

            return {
                "registered_sagas": len(self._sagas),
                "active_executions": len(self._executions),
                "execution_states": state_counts,
                "history_entries": len(self._history),
            }


# Helper functions for common saga patterns

def create_transfer_saga(
    debit_fn: Callable[[str, float], bool],
    credit_fn: Callable[[str, float], bool],
    reverse_debit_fn: Callable[[str, float], bool],
    reverse_credit_fn: Callable[[str, float], bool]
) -> SagaDefinition:
    """Create a money transfer saga.

    Args:
        debit_fn: Function to debit account
        credit_fn: Function to credit account
        reverse_debit_fn: Function to reverse debit
        reverse_credit_fn: Function to reverse credit

    Returns:
        Saga definition for money transfer
    """
    return SagaDefinition(
        saga_id="money-transfer",
        name="Money Transfer",
        steps=[
            SagaStep(
                name="debit_source",
                action=lambda ctx: debit_fn(ctx["source_account"], ctx["amount"]),
                compensation=lambda ctx, _: reverse_debit_fn(ctx["source_account"], ctx["amount"])
            ),
            SagaStep(
                name="credit_destination",
                action=lambda ctx: credit_fn(ctx["dest_account"], ctx["amount"]),
                compensation=lambda ctx, _: reverse_credit_fn(ctx["dest_account"], ctx["amount"])
            ),
        ]
    )
