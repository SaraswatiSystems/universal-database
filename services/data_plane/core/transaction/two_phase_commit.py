# Two-Phase Commit (2PC) for Distributed Transactions
# Implements a coordinator and participant model with crash recovery support.
#
# STANDALONE / NOT WIRED (AUD8-I-6): nothing imports this module. The facade's
# 2PC (DatabaseEngine 2PC methods, registry.two_phase_commit) uses
# services/data_plane/optional/distributed/two_phase_commit.py instead.

import uuid
import time
import threading
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional
from enum import Enum


class DistributedTransactionState(Enum):
    """States for a distributed transaction following the 2PC protocol."""
    PREPARING = "PREPARING"
    PREPARED = "PREPARED"
    COMMITTING = "COMMITTING"
    COMMITTED = "COMMITTED"
    ABORTING = "ABORTING"
    ABORTED = "ABORTED"


@dataclass
class DistributedTransaction:
    """Represents a distributed transaction managed by the 2PC protocol.

    Attributes:
        txn_id: Unique identifier for the distributed transaction.
        participants: List of participant identifiers involved in this transaction.
        state: Current state of the distributed transaction.
        created_at: Timestamp when the transaction was created.
        prepared_at: Timestamp when all participants voted to prepare.
        decided_at: Timestamp when the final commit/abort decision was made.
        coordinator_id: Identifier of the coordinator managing this transaction.
        participant_votes: Mapping of participant id to their prepare vote.
    """
    txn_id: str
    participants: List[str]
    state: DistributedTransactionState = DistributedTransactionState.PREPARING
    created_at: float = field(default_factory=time.time)
    prepared_at: Optional[float] = None
    decided_at: Optional[float] = None
    coordinator_id: str = ""
    participant_votes: Dict[str, bool] = field(default_factory=dict)


class TwoPhaseCommitParticipant:
    """A participant in the two-phase commit protocol.

    Each participant can vote on whether to commit or abort a transaction
    and maintains a local log for crash recovery.

    Args:
        participant_id: Unique identifier for this participant.
    """

    def __init__(self, participant_id: str) -> None:
        """Initialize the participant.

        Args:
            participant_id: Unique identifier for this participant.
        """
        self._participant_id = participant_id
        self._lock = threading.Lock()

        # Transaction states tracked by this participant:
        # txn_id -> {'state': str, 'prepared_at': float|None, 'decided_at': float|None}
        self._transactions: Dict[str, Dict[str, Any]] = {}

        # In-memory recovery log: list of (timestamp, txn_id, action) tuples
        self._recovery_log: List[tuple] = []

        # Callback to simulate local work validation. When set, called during
        # prepare to decide whether to vote yes or no.
        self._prepare_validator: Optional[Any] = None

    @property
    def participant_id(self) -> str:
        """Return the participant identifier."""
        return self._participant_id

    @property
    def recovery_log(self) -> List[tuple]:
        """Return the recovery log entries."""
        with self._lock:
            return list(self._recovery_log)

    def set_prepare_validator(self, validator: Any) -> None:
        """Set a callable that determines the prepare vote.

        The validator is called with (txn_id,) and should return True to
        vote yes or False to vote no.

        Args:
            validator: Callable[[str], bool] or None.
        """
        self._prepare_validator = validator

    def register_transaction(self, txn_id: str) -> None:
        """Register a transaction that this participant is part of.

        Args:
            txn_id: The distributed transaction identifier.
        """
        with self._lock:
            self._transactions[txn_id] = {
                'state': 'active',
                'prepared_at': None,
                'decided_at': None,
            }
            self._log(txn_id, 'REGISTERED')

    def prepare(self, txn_id: str) -> bool:
        """Phase 1: Vote on whether to commit the transaction.

        The participant checks if it can commit its local portion of the
        transaction and votes yes (True) or no (False).

        Args:
            txn_id: The distributed transaction identifier.

        Returns:
            True if the participant votes to commit, False otherwise.

        Raises:
            KeyError: If the transaction is not registered.
            ValueError: If the transaction is not in a valid state to prepare.
        """
        with self._lock:
            txn = self._get_transaction_or_error(txn_id)

            if txn['state'] not in ('active',):
                raise ValueError(
                    f"Participant {self._participant_id}: transaction {txn_id} "
                    f"cannot prepare from state '{txn['state']}'"
                )

            # Determine vote
            vote = True
            if self._prepare_validator is not None:
                try:
                    vote = bool(self._prepare_validator(txn_id))
                except Exception:
                    vote = False

            if vote:
                txn['state'] = 'prepared'
                txn['prepared_at'] = time.time()
                self._log(txn_id, 'VOTE_YES')
            else:
                txn['state'] = 'aborted'
                txn['decided_at'] = time.time()
                self._log(txn_id, 'VOTE_NO')

            return vote

    def commit(self, txn_id: str) -> bool:
        """Phase 2: Commit the transaction locally.

        Called by the coordinator after all participants voted yes.

        Args:
            txn_id: The distributed transaction identifier.

        Returns:
            True if the commit succeeded.

        Raises:
            KeyError: If the transaction is not registered.
            ValueError: If the transaction is not in the prepared state.
        """
        with self._lock:
            txn = self._get_transaction_or_error(txn_id)

            if txn['state'] != 'prepared':
                raise ValueError(
                    f"Participant {self._participant_id}: transaction {txn_id} "
                    f"cannot commit from state '{txn['state']}'"
                )

            txn['state'] = 'committed'
            txn['decided_at'] = time.time()
            self._log(txn_id, 'COMMITTED')
            return True

    def rollback(self, txn_id: str) -> bool:
        """Rollback (abort) the transaction locally.

        Can be called at any point before the transaction is committed.

        Args:
            txn_id: The distributed transaction identifier.

        Returns:
            True if the rollback succeeded.

        Raises:
            KeyError: If the transaction is not registered.
            ValueError: If the transaction has already been committed.
        """
        with self._lock:
            txn = self._get_transaction_or_error(txn_id)

            if txn['state'] == 'committed':
                raise ValueError(
                    f"Participant {self._participant_id}: transaction {txn_id} "
                    f"is already committed and cannot be rolled back"
                )

            if txn['state'] == 'aborted':
                return True  # Already aborted, idempotent

            txn['state'] = 'aborted'
            txn['decided_at'] = time.time()
            self._log(txn_id, 'ABORTED')
            return True

    def get_state(self, txn_id: str) -> str:
        """Get the local state of a transaction.

        Args:
            txn_id: The distributed transaction identifier.

        Returns:
            The current state string for the transaction.

        Raises:
            KeyError: If the transaction is not registered.
        """
        with self._lock:
            txn = self._get_transaction_or_error(txn_id)
            return txn['state']

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _get_transaction_or_error(self, txn_id: str) -> Dict[str, Any]:
        """Return the transaction dict or raise KeyError. Caller must hold _lock."""
        txn = self._transactions.get(txn_id)
        if txn is None:
            raise KeyError(
                f"Participant {self._participant_id}: unknown transaction {txn_id}"
            )
        return txn

    def _log(self, txn_id: str, action: str) -> None:
        """Append an entry to the in-memory recovery log. Caller must hold _lock."""
        self._recovery_log.append((time.time(), txn_id, action))


class TwoPhaseCommitCoordinator:
    """Coordinator for the two-phase commit protocol.

    Manages distributed transactions across multiple participants, driving
    the prepare and commit/abort phases and maintaining a decision log for
    crash recovery.

    Args:
        coordinator_id: Unique identifier for this coordinator.
        timeout: Seconds to wait for participant responses before aborting.
    """

    DEFAULT_TIMEOUT = 30.0  # seconds

    def __init__(
        self,
        coordinator_id: str = "",
        timeout: float = DEFAULT_TIMEOUT,
    ) -> None:
        """Initialize the coordinator.

        Args:
            coordinator_id: Unique identifier for this coordinator.
            timeout: Seconds to wait for participant responses before aborting.
        """
        self._coordinator_id = coordinator_id or f"coord_{uuid.uuid4().hex[:8]}"
        self._timeout = timeout
        self._lock = threading.Lock()

        # Active distributed transactions: txn_id -> DistributedTransaction
        self._transactions: Dict[str, DistributedTransaction] = {}

        # Registered participant objects: participant_id -> TwoPhaseCommitParticipant
        self._participants: Dict[str, TwoPhaseCommitParticipant] = {}

        # In-memory coordinator decision log for crash recovery:
        # list of (timestamp, txn_id, decision) entries
        self._decision_log: List[tuple] = []

    @property
    def coordinator_id(self) -> str:
        """Return the coordinator identifier."""
        return self._coordinator_id

    @property
    def decision_log(self) -> List[tuple]:
        """Return the coordinator decision log entries."""
        with self._lock:
            return list(self._decision_log)

    def register_participant(self, participant: TwoPhaseCommitParticipant) -> None:
        """Register a participant that can take part in distributed transactions.

        Args:
            participant: The participant instance to register.
        """
        with self._lock:
            self._participants[participant.participant_id] = participant

    def begin_distributed(self, participants: List[str]) -> str:
        """Begin a new distributed transaction spanning the given participants.

        Args:
            participants: List of participant identifiers that will take part
                in this transaction. All must have been previously registered.

        Returns:
            The distributed transaction identifier.

        Raises:
            ValueError: If the participant list is empty or contains
                unregistered participant identifiers.
        """
        if not participants:
            raise ValueError("At least one participant is required")

        with self._lock:
            unknown = [p for p in participants if p not in self._participants]
            if unknown:
                raise ValueError(
                    f"Unknown participants: {unknown}. "
                    f"Register them first with register_participant()."
                )

            txn_id = f"dtxn_{uuid.uuid4().hex[:12]}"
            dtxn = DistributedTransaction(
                txn_id=txn_id,
                participants=list(participants),
                state=DistributedTransactionState.PREPARING,
                coordinator_id=self._coordinator_id,
            )
            self._transactions[txn_id] = dtxn
            self._log_decision(txn_id, 'BEGIN')

            # Notify each participant about the new transaction
            for pid in participants:
                self._participants[pid].register_transaction(txn_id)

        return txn_id

    def prepare(self, distributed_txn_id: str) -> bool:
        """Phase 1: Send prepare requests to all participants and collect votes.

        All participants must vote yes for the prepare phase to succeed.
        If any participant votes no or times out, the transaction moves to
        the ABORTING state.

        Args:
            distributed_txn_id: The distributed transaction identifier.

        Returns:
            True if all participants voted yes, False otherwise.

        Raises:
            KeyError: If the distributed transaction is not found.
            ValueError: If the transaction is not in the PREPARING state.
        """
        with self._lock:
            dtxn = self._get_dtxn_or_error(distributed_txn_id)
            if dtxn.state != DistributedTransactionState.PREPARING:
                raise ValueError(
                    f"Transaction {distributed_txn_id} cannot prepare "
                    f"from state {dtxn.state.value}"
                )
            participant_ids = list(dtxn.participants)
            participant_objs = {
                pid: self._participants[pid] for pid in participant_ids
            }

        # Collect votes (outside the coordinator lock so participants can
        # work concurrently if needed in the future).
        all_voted_yes = True
        votes: Dict[str, bool] = {}

        for pid, participant in participant_objs.items():
            try:
                vote = self._prepare_with_timeout(participant, distributed_txn_id)
                votes[pid] = vote
                if not vote:
                    all_voted_yes = False
            except Exception:
                # Treat any exception (timeout, error) as a no vote
                votes[pid] = False
                all_voted_yes = False

        with self._lock:
            dtxn = self._get_dtxn_or_error(distributed_txn_id)
            dtxn.participant_votes = votes

            if all_voted_yes:
                dtxn.state = DistributedTransactionState.PREPARED
                dtxn.prepared_at = time.time()
                self._log_decision(distributed_txn_id, 'PREPARED')
            else:
                dtxn.state = DistributedTransactionState.ABORTING
                self._log_decision(distributed_txn_id, 'ABORT_DECIDED')

        return all_voted_yes

    def commit_distributed(self, distributed_txn_id: str) -> bool:
        """Phase 2: Commit the distributed transaction on all participants.

        Should only be called after a successful prepare phase. Sends commit
        to all participants that voted yes.

        Args:
            distributed_txn_id: The distributed transaction identifier.

        Returns:
            True if all participants committed successfully.

        Raises:
            KeyError: If the distributed transaction is not found.
            ValueError: If the transaction is not in the PREPARED state.
        """
        with self._lock:
            dtxn = self._get_dtxn_or_error(distributed_txn_id)
            if dtxn.state != DistributedTransactionState.PREPARED:
                raise ValueError(
                    f"Transaction {distributed_txn_id} cannot commit "
                    f"from state {dtxn.state.value}"
                )
            dtxn.state = DistributedTransactionState.COMMITTING
            self._log_decision(distributed_txn_id, 'COMMIT_DECIDED')

            participant_ids = list(dtxn.participants)
            participant_objs = {
                pid: self._participants[pid] for pid in participant_ids
            }

        all_committed = True
        for pid, participant in participant_objs.items():
            try:
                result = participant.commit(distributed_txn_id)
                if not result:
                    all_committed = False
            except Exception:
                all_committed = False

        with self._lock:
            dtxn = self._get_dtxn_or_error(distributed_txn_id)
            dtxn.state = DistributedTransactionState.COMMITTED
            dtxn.decided_at = time.time()
            self._log_decision(distributed_txn_id, 'COMMITTED')

        return all_committed

    def rollback_distributed(self, distributed_txn_id: str) -> None:
        """Abort (rollback) a distributed transaction on all participants.

        Can be called at any point before the transaction is fully committed.
        Sends rollback to all participants.

        Args:
            distributed_txn_id: The distributed transaction identifier.

        Raises:
            KeyError: If the distributed transaction is not found.
            ValueError: If the transaction has already been committed.
        """
        with self._lock:
            dtxn = self._get_dtxn_or_error(distributed_txn_id)
            if dtxn.state == DistributedTransactionState.COMMITTED:
                raise ValueError(
                    f"Transaction {distributed_txn_id} is already committed "
                    f"and cannot be rolled back"
                )

            dtxn.state = DistributedTransactionState.ABORTING
            self._log_decision(distributed_txn_id, 'ABORT_DECIDED')

            participant_ids = list(dtxn.participants)
            participant_objs = {
                pid: self._participants[pid] for pid in participant_ids
            }

        for pid, participant in participant_objs.items():
            try:
                participant.rollback(distributed_txn_id)
            except Exception:
                pass  # Best effort rollback

        with self._lock:
            dtxn = self._get_dtxn_or_error(distributed_txn_id)
            dtxn.state = DistributedTransactionState.ABORTED
            dtxn.decided_at = time.time()
            self._log_decision(distributed_txn_id, 'ABORTED')

    def get_transaction(self, distributed_txn_id: str) -> Optional[DistributedTransaction]:
        """Get the distributed transaction object.

        Args:
            distributed_txn_id: The distributed transaction identifier.

        Returns:
            The DistributedTransaction or None if not found.
        """
        with self._lock:
            return self._transactions.get(distributed_txn_id)

    def get_transaction_state(self, distributed_txn_id: str) -> DistributedTransactionState:
        """Get the current state of a distributed transaction.

        Args:
            distributed_txn_id: The distributed transaction identifier.

        Returns:
            The current state.

        Raises:
            KeyError: If the distributed transaction is not found.
        """
        with self._lock:
            dtxn = self._get_dtxn_or_error(distributed_txn_id)
            return dtxn.state

    def recover(self) -> Dict[str, str]:
        """Recover in-progress transactions after a coordinator restart.

        Examines the decision log to determine the correct resolution for
        any transactions that were in progress when the coordinator stopped.

        Returns:
            A dict mapping txn_id to the recovery action taken
            ('commit', 'abort', or 'none').
        """
        with self._lock:
            recovery_actions: Dict[str, str] = {}

            for txn_id, dtxn in self._transactions.items():
                if dtxn.state == DistributedTransactionState.COMMITTED:
                    recovery_actions[txn_id] = 'none'
                elif dtxn.state == DistributedTransactionState.ABORTED:
                    recovery_actions[txn_id] = 'none'
                elif dtxn.state == DistributedTransactionState.COMMITTING:
                    # Decision was commit but not all participants acknowledged.
                    # Must re-drive commit.
                    recovery_actions[txn_id] = 'commit'
                elif dtxn.state in (
                    DistributedTransactionState.PREPARING,
                    DistributedTransactionState.PREPARED,
                    DistributedTransactionState.ABORTING,
                ):
                    # No commit decision logged, safe to abort.
                    recovery_actions[txn_id] = 'abort'

            return recovery_actions

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _get_dtxn_or_error(self, txn_id: str) -> DistributedTransaction:
        """Return the distributed transaction or raise KeyError. Caller must hold _lock."""
        dtxn = self._transactions.get(txn_id)
        if dtxn is None:
            raise KeyError(f"Unknown distributed transaction: {txn_id}")
        return dtxn

    def _log_decision(self, txn_id: str, decision: str) -> None:
        """Append an entry to the coordinator decision log. Caller must hold _lock."""
        self._decision_log.append((time.time(), txn_id, decision))

    def _prepare_with_timeout(
        self,
        participant: TwoPhaseCommitParticipant,
        txn_id: str,
    ) -> bool:
        """Send a prepare request to a participant with timeout handling.

        Uses a background thread to enforce the timeout. If the participant
        does not respond within the configured timeout, the vote is
        treated as a no.

        Args:
            participant: The participant to send prepare to.
            txn_id: The distributed transaction identifier.

        Returns:
            True if the participant voted yes within the timeout.
        """
        result: List[bool] = []
        exception_holder: List[Exception] = []

        def _do_prepare() -> None:
            try:
                vote = participant.prepare(txn_id)
                result.append(vote)
            except Exception as exc:
                exception_holder.append(exc)

        thread = threading.Thread(target=_do_prepare, daemon=True)
        thread.start()
        thread.join(timeout=self._timeout)

        if thread.is_alive():
            # Participant did not respond in time
            return False

        if exception_holder:
            return False

        return result[0] if result else False
