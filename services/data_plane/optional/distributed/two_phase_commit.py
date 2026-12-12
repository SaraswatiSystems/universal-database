# Two-Phase Commit (2PC) Protocol
# Phase 10.1: Atomic distributed transactions

from collections import deque
from dataclasses import dataclass, field
from typing import Any, Callable, Deque, Dict, List, Optional, Set
from datetime import datetime, timedelta
from enum import Enum
import json
import os
import threading
import uuid
import time


class TransactionState(Enum):
    """States for distributed transaction."""
    INITIATED = "INITIATED"
    PREPARING = "PREPARING"
    PREPARED = "PREPARED"
    COMMITTING = "COMMITTING"
    COMMITTED = "COMMITTED"
    ABORTING = "ABORTING"
    ABORTED = "ABORTED"
    # Commit was decided (decision record written) but at least one
    # participant has not acknowledged it. recover() retries phase 2.
    IN_DOUBT = "IN_DOUBT"
    UNKNOWN = "UNKNOWN"


class TransactionStateError(RuntimeError):
    """Raised when a 2PC transaction is driven from an invalid state
    (for example executed twice)."""


class TwoPCLogCorruptError(RuntimeError):
    """Raised when the durable 2PC log has a corrupt record that is not
    the torn final line."""


class ParticipantState(Enum):
    """States for transaction participant."""
    INITIAL = "INITIAL"
    PREPARED = "PREPARED"
    COMMITTED = "COMMITTED"
    ABORTED = "ABORTED"
    FAILED = "FAILED"


@dataclass
class ParticipantVote:
    """Vote from a participant."""
    participant_id: str
    vote: bool  # True = prepared/yes, False = abort/no
    timestamp: datetime
    message: Optional[str] = None


@dataclass
class Participant:
    """Represents a participant in distributed transaction.

    Each participant is a node that can prepare, commit, or abort.
    """
    participant_id: str
    # Callbacks for 2PC protocol
    prepare_fn: Callable[[str, Dict[str, Any]], bool]
    commit_fn: Callable[[str], bool]
    abort_fn: Callable[[str], bool]
    # Optional health check
    health_check_fn: Optional[Callable[[], bool]] = None
    # When True the coordinator may call commit_fn more than once in a
    # single phase 2 attempt (retry on exception). Default False: commit_fn
    # is called once per attempt; recover() re-invokes it for participants
    # that never acknowledged, as 2PC recovery requires.
    commit_idempotent: bool = False

    state: ParticipantState = ParticipantState.INITIAL
    last_contact: Optional[datetime] = None


@dataclass
class DistributedTransaction:
    """Represents a distributed transaction."""
    txn_id: str
    coordinator_id: str
    participants: List[str]
    state: TransactionState
    created_at: datetime
    updated_at: datetime
    timeout_at: datetime
    data: Dict[str, Any] = field(default_factory=dict)
    votes: Dict[str, ParticipantVote] = field(default_factory=dict)
    error: Optional[str] = None
    # Participants that acknowledged the phase 2 decision.
    acked: Set[str] = field(default_factory=set)
    # "COMMIT" / "ABORT" once the decision is recorded.
    decision: Optional[str] = None

    def is_all_prepared(self) -> bool:
        """Check if all participants voted to prepare."""
        if len(self.votes) != len(self.participants):
            return False
        return all(v.vote for v in self.votes.values())

    def is_timed_out(self) -> bool:
        """Check if transaction has timed out."""
        return datetime.utcnow() > self.timeout_at


_TERMINAL = (TransactionState.COMMITTED, TransactionState.ABORTED)


class TwoPhaseCommitCoordinator:
    """Two-Phase Commit (2PC) Protocol Coordinator.

    Phase 1 (Prepare): every participant votes; any NO, error, missing
    participant or an expired ``timeout_at`` aborts the transaction.

    Decision: with ``log_path`` set, a fsynced DECISION record is appended
    to an append-only JSONL log before phase 2 starts. Without ``log_path``
    the log is in memory only and the coordinator is a simulation: a
    process crash loses every decision.

    Phase 2 (Commit/Abort): fail closed. If any participant fails or is
    missing, the transaction is left IN_DOUBT (commit) or ABORTING (abort),
    never reported COMMITTED/ABORTED; ``recover()`` retries the
    participants that have not acknowledged. Recovery re-invokes
    ``commit_fn`` / ``abort_fn``, so participants must tolerate a repeated
    call for the same txn id (standard 2PC requirement). Within one phase 2
    attempt ``commit_fn`` is not retried unless the participant sets
    ``commit_idempotent=True``.

    A transaction can be executed only once (TransactionStateError
    otherwise).

    Example:
        coordinator = TwoPhaseCommitCoordinator("coord-1", log_path="2pc.jsonl")
        coordinator.register_participant(Participant("node-1", p, c, a))
        txn_id = coordinator.begin_transaction(["node-1"], data={...})
        ok = coordinator.execute_transaction(txn_id)
        # after a restart: register participants, then
        coordinator.recover()
    """

    def __init__(
        self,
        coordinator_id: str,
        timeout_seconds: int = 30,
        retry_attempts: int = 3,
        log_path: Optional[str] = None,
        max_log_entries: int = 10000,
        max_transactions: int = 10000,
    ):
        """Initialize 2PC coordinator.

        Args:
            coordinator_id: Unique coordinator identifier
            timeout_seconds: Transaction timeout in seconds (enforced up to
                the commit decision)
            retry_attempts: Retry attempts for prepare/abort (and commit for
                idempotent participants)
            log_path: Durable append-only JSONL decision log. None = in-memory
                simulation (not crash safe).
            max_log_entries: Cap on in-memory log entries and the number of
                file records before the file log is compacted
            max_transactions: Cap on tracked transactions; the oldest
                finished ones are evicted first

        Raises:
            ValueError: on invalid limits
            TwoPCLogCorruptError: if the durable log is corrupt
        """
        if retry_attempts < 1:
            raise ValueError("retry_attempts must be >= 1")
        if max_log_entries < 1 or max_transactions < 1:
            raise ValueError("max_log_entries and max_transactions must be >= 1")
        self.coordinator_id = coordinator_id
        self.timeout_seconds = timeout_seconds
        self.retry_attempts = retry_attempts
        self.max_log_entries = max_log_entries
        self.max_transactions = max_transactions
        self.log_path = log_path

        self._participants: Dict[str, Participant] = {}
        self._transactions: Dict[str, DistributedTransaction] = {}
        # Bounded in-memory event log (diagnostics).
        self._transaction_log: Deque[Dict[str, Any]] = deque(maxlen=max_log_entries)
        # Txns currently being driven by execute/recover (skip in recover).
        self._active: Set[str] = set()
        self._file_records = 0

        self._lock = threading.RLock()
        self._log_lock = threading.Lock()

        if log_path is not None:
            self._replay_log()

    # ------------------------------------------------------------------
    # Participants
    # ------------------------------------------------------------------

    def register_participant(self, participant: Participant) -> None:
        """Register a transaction participant."""
        with self._lock:
            self._participants[participant.participant_id] = participant

    def unregister_participant(self, participant_id: str) -> bool:
        """Unregister a participant. Returns True if it was removed."""
        with self._lock:
            if participant_id in self._participants:
                del self._participants[participant_id]
                return True
            return False

    # ------------------------------------------------------------------
    # Transactions
    # ------------------------------------------------------------------

    def begin_transaction(
        self,
        participants: List[str],
        data: Optional[Dict[str, Any]] = None
    ) -> str:
        """Begin a new distributed transaction.

        Args:
            participants: Distinct participant IDs to include
            data: Transaction data passed to prepare_fn (not logged)

        Returns:
            Transaction ID

        Raises:
            ValueError: If a participant is unknown, duplicated or the list
                is empty
        """
        if not participants:
            raise ValueError("participants must not be empty")
        if len(set(participants)) != len(participants):
            raise ValueError("duplicate participant ids")
        with self._lock:
            for p_id in participants:
                if p_id not in self._participants:
                    raise ValueError(f"Participant {str(p_id)[:64]!r} not found")
            self._evict_finished()

            txn_id = str(uuid.uuid4())
            now = datetime.utcnow()
            txn = DistributedTransaction(
                txn_id=txn_id,
                coordinator_id=self.coordinator_id,
                participants=list(participants),
                state=TransactionState.INITIATED,
                created_at=now,
                updated_at=now,
                timeout_at=now + timedelta(seconds=self.timeout_seconds),
                data=data or {}
            )
            self._transactions[txn_id] = txn
            self._log_event(txn_id, "BEGIN", {"participants": list(participants)})
            return txn_id

    def execute_transaction(self, txn_id: str) -> bool:
        """Execute a distributed transaction using 2PC (once).

        Returns:
            True only if every participant acknowledged COMMIT. False if the
            txn aborted, or the commit decision was made but is IN_DOUBT
            (some participant failed; ``recover()`` finishes it).

        Raises:
            ValueError: If transaction not found
            TransactionStateError: If the txn was already executed
        """
        with self._lock:
            txn = self._transactions.get(txn_id)
            if not txn:
                raise ValueError(f"Transaction {txn_id} not found")
            if txn.state != TransactionState.INITIATED or txn_id in self._active:
                raise TransactionStateError(
                    f"Transaction {txn_id} already executed (state {txn.state.value})")
            self._active.add(txn_id)
            txn.state = TransactionState.PREPARING
        try:
            if txn.is_timed_out():
                txn.error = "transaction timed out before prepare"
                self._decide(txn, "ABORT")
                self._phase_abort(txn)
                return False

            prepare_success = self._phase_prepare(txn)
            if prepare_success and txn.is_timed_out():
                prepare_success = False
                txn.error = "transaction timed out during prepare"
            if prepare_success:
                self._decide(txn, "COMMIT")
                return self._phase_commit(txn)
            self._decide(txn, "ABORT")
            self._phase_abort(txn)
            return False
        finally:
            with self._lock:
                self._active.discard(txn_id)

    def _decide(self, txn: DistributedTransaction, decision: str) -> None:
        """Record the phase 2 decision (durably when a log path is set)."""
        with self._lock:
            txn.decision = decision
            txn.state = (TransactionState.COMMITTING if decision == "COMMIT"
                         else TransactionState.ABORTING)
            txn.updated_at = datetime.utcnow()
            self._log_event(txn.txn_id, "DECISION", {"decision": decision})

    def _phase_prepare(self, txn: DistributedTransaction) -> bool:
        """Execute prepare phase. Returns True if all participants voted YES."""
        with self._lock:
            txn.state = TransactionState.PREPARING
            txn.updated_at = datetime.utcnow()
            self._log_event(txn.txn_id, "PREPARE_START", {}, durable=False)

        all_prepared = True
        for p_id in txn.participants:
            if txn.is_timed_out():
                all_prepared = False
                txn.error = "transaction timed out during prepare"
                break
            with self._lock:
                participant = self._participants.get(p_id)
            if not participant:
                all_prepared = False
                txn.votes[p_id] = ParticipantVote(
                    participant_id=p_id, vote=False,
                    timestamp=datetime.utcnow(), message="Participant not found")
                break

            success = self._call_with_retry(
                lambda: participant.prepare_fn(txn.txn_id, txn.data),
                self.retry_attempts)
            txn.votes[p_id] = ParticipantVote(
                participant_id=p_id, vote=success, timestamp=datetime.utcnow())
            participant.state = ParticipantState.PREPARED if success else ParticipantState.FAILED
            participant.last_contact = datetime.utcnow()
            if not success:
                all_prepared = False
                break

        with self._lock:
            txn.state = TransactionState.PREPARED if all_prepared else TransactionState.ABORTING
            txn.updated_at = datetime.utcnow()
            self._log_event(txn.txn_id, "PREPARE_END", {"success": all_prepared},
                            durable=False)
        return all_prepared

    def _phase_commit(self, txn: DistributedTransaction) -> bool:
        """Send COMMIT to every participant that has not acknowledged.

        Returns True only when all participants acknowledged; otherwise the
        txn is left IN_DOUBT.
        """
        with self._lock:
            txn.state = TransactionState.COMMITTING
            txn.updated_at = datetime.utcnow()

        failed: List[str] = []
        for p_id in txn.participants:
            if p_id in txn.acked:
                continue
            with self._lock:
                participant = self._participants.get(p_id)
            if not participant:
                failed.append(p_id)
                continue
            attempts = self.retry_attempts if participant.commit_idempotent else 1
            success = self._call_with_retry(lambda: participant.commit_fn(txn.txn_id), attempts)
            participant.last_contact = datetime.utcnow()
            if success:
                participant.state = ParticipantState.COMMITTED
                with self._lock:
                    txn.acked.add(p_id)
                    self._log_event(txn.txn_id, "ACK", {"participant": p_id})
            else:
                participant.state = ParticipantState.FAILED
                failed.append(p_id)

        with self._lock:
            txn.updated_at = datetime.utcnow()
            if failed:
                txn.state = TransactionState.IN_DOUBT
                txn.error = f"commit not acknowledged by {len(failed)} participant(s)"
                self._log_event(txn.txn_id, "IN_DOUBT", {"pending": failed}, durable=False)
                return False
            txn.state = TransactionState.COMMITTED
            txn.error = None
            self._log_event(txn.txn_id, "END", {"state": "COMMITTED"})
        return True

    def _phase_abort(self, txn: DistributedTransaction) -> bool:
        """Send ABORT to every participant that has not acknowledged.

        Returns True when every participant acknowledged (state ABORTED);
        otherwise the txn stays ABORTING for recover().
        """
        with self._lock:
            txn.state = TransactionState.ABORTING
            txn.updated_at = datetime.utcnow()

        failed: List[str] = []
        for p_id in txn.participants:
            if p_id in txn.acked:
                continue
            with self._lock:
                participant = self._participants.get(p_id)
            if not participant:
                failed.append(p_id)
                continue
            success = self._call_with_retry(lambda: participant.abort_fn(txn.txn_id),
                                            self.retry_attempts)
            participant.last_contact = datetime.utcnow()
            if success:
                participant.state = ParticipantState.ABORTED
                with self._lock:
                    txn.acked.add(p_id)
                    self._log_event(txn.txn_id, "ACK", {"participant": p_id})
            else:
                participant.state = ParticipantState.FAILED
                failed.append(p_id)

        with self._lock:
            txn.updated_at = datetime.utcnow()
            if failed:
                txn.state = TransactionState.ABORTING
                if not txn.error:
                    txn.error = f"abort not acknowledged by {len(failed)} participant(s)"
                return False
            txn.state = TransactionState.ABORTED
            self._log_event(txn.txn_id, "END", {"state": "ABORTED"})
        return True

    def _call_with_retry(self, fn: Callable[[], bool], attempts: int) -> bool:
        """Call fn up to ``attempts`` times on exception; truthy result = success."""
        for attempt in range(attempts):
            try:
                return bool(fn())
            except Exception:
                if attempt < attempts - 1:
                    time.sleep(0.1 * (attempt + 1))
        return False

    # ------------------------------------------------------------------
    # Log
    # ------------------------------------------------------------------

    def _log_event(self, txn_id: str, event: str, data: Dict[str, Any],
                   durable: bool = True) -> None:
        """Append an event to the in-memory log and, for protocol records
        (BEGIN/DECISION/ACK/END), to the fsynced file log."""
        rec = {
            "timestamp": datetime.utcnow().isoformat(),
            "txn_id": txn_id,
            "event": event,
            "data": data,
        }
        self._transaction_log.append(rec)
        if self.log_path is None or not durable:
            return
        line = json.dumps(rec, separators=(",", ":")) + "\n"
        with self._log_lock:
            fd = os.open(self.log_path, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o600)
            try:
                os.write(fd, line.encode("utf-8"))
                os.fsync(fd)
            finally:
                os.close(fd)
            self._file_records += 1
        if event == "END" and self._file_records > self.max_log_entries:
            self._compact_log()

    def _compact_log(self) -> None:
        """Rewrite the file log keeping only records of unfinished txns."""
        with self._lock:
            live = {t for t, txn in self._transactions.items() if txn.state not in _TERMINAL}
            with self._log_lock:
                keep: List[str] = []
                with open(self.log_path, "r", encoding="utf-8") as f:
                    for line in f:
                        try:
                            rec = json.loads(line)
                        except ValueError:
                            continue
                        if rec.get("txn_id") in live:
                            keep.append(line if line.endswith("\n") else line + "\n")
                tmp = self.log_path + ".tmp"
                with open(tmp, "w", encoding="utf-8") as f:
                    f.writelines(keep)
                    f.flush()
                    os.fsync(f.fileno())
                os.replace(tmp, self.log_path)
                dfd = os.open(os.path.dirname(os.path.abspath(self.log_path)), os.O_RDONLY)
                try:
                    os.fsync(dfd)
                finally:
                    os.close(dfd)
                self._file_records = len(keep)

    def _fsync_truncate(self, size: int) -> None:
        """Truncate the file log to ``size`` bytes and fsync it."""
        with open(self.log_path, "r+b") as tf:
            tf.truncate(size)
            tf.flush()
            os.fsync(tf.fileno())

    def _replay_log(self) -> None:
        """Rebuild unfinished transactions from the durable log.

        A txn with a COMMIT decision and no END becomes IN_DOUBT; one with
        no decision is presumed aborted (ABORTING). A torn final line is
        ignored; any other unparseable line raises TwoPCLogCorruptError.
        """
        if not os.path.exists(self.log_path):
            return
        with open(self.log_path, "rb") as f:
            raw = f.read()
        # DIST-2PC-LOG-F1: split on bytes so a torn multi-byte UTF-8 tail
        # is detected per line. Every complete record ends with b"\n".
        lines = raw.split(b"\n")
        tail_unterminated = lines[-1] != b""
        if not tail_unterminated:
            lines.pop()
        txns: Dict[str, DistributedTransaction] = {}
        ended: Set[str] = set()
        offset = 0
        for i, bline in enumerate(lines):
            is_last = i == len(lines) - 1
            try:
                rec = json.loads(bline.decode("utf-8"))
                txn_id = rec["txn_id"]
                event = rec["event"]
                data = rec.get("data") or {}
                if not isinstance(data, dict):
                    raise TypeError("data")
            except (ValueError, KeyError, TypeError, AttributeError):
                # UnicodeDecodeError and JSONDecodeError are ValueErrors.
                if is_last:
                    # torn tail: cut it so later appends start on a fresh line
                    self._fsync_truncate(offset)
                    break
                raise TwoPCLogCorruptError(
                    f"corrupt 2PC log record at line {i + 1}") from None
            if is_last and tail_unterminated:
                # Complete record missing only its newline: terminate it so
                # the next append does not join it.
                with open(self.log_path, "ab") as tf:
                    tf.write(b"\n")
                    tf.flush()
                    os.fsync(tf.fileno())
            offset += len(bline) + 1
            self._file_records += 1
            if event == "BEGIN":
                now = datetime.utcnow()
                txns[txn_id] = DistributedTransaction(
                    txn_id=txn_id, coordinator_id=self.coordinator_id,
                    participants=list(data.get("participants", [])),
                    state=TransactionState.ABORTING, created_at=now, updated_at=now,
                    timeout_at=now)
            elif txn_id in txns:
                txn = txns[txn_id]
                if event == "DECISION":
                    txn.decision = data.get("decision")
                    txn.acked.clear()
                    txn.state = (TransactionState.IN_DOUBT if txn.decision == "COMMIT"
                                 else TransactionState.ABORTING)
                elif event == "ACK":
                    txn.acked.add(data.get("participant"))
                elif event == "END":
                    ended.add(txn_id)
        for txn_id, txn in txns.items():
            if txn_id in ended:
                continue
            if txn.decision is None:
                # presumed abort: phase 2 never started
                txn.decision = "ABORT"
                txn.acked.clear()
            self._transactions[txn_id] = txn

    # ------------------------------------------------------------------
    # Queries / admin
    # ------------------------------------------------------------------

    def get_transaction(self, txn_id: str) -> Optional[DistributedTransaction]:
        """Get transaction by ID, or None."""
        with self._lock:
            return self._transactions.get(txn_id)

    def get_transaction_state(self, txn_id: str) -> Optional[TransactionState]:
        """Get transaction state, or None."""
        txn = self.get_transaction(txn_id)
        return txn.state if txn else None

    def abort_transaction(self, txn_id: str) -> bool:
        """Manually abort a transaction that has no commit decision.

        Returns:
            True if the abort was decided and every participant acknowledged
            it; False if unknown, finished, being executed, already decided
            COMMIT, or some participant has not acknowledged yet (recover()
            retries it).
        """
        with self._lock:
            txn = self._transactions.get(txn_id)
            if not txn or txn.state in _TERMINAL or txn_id in self._active:
                return False
            if txn.decision == "COMMIT":
                return False
            self._active.add(txn_id)
        try:
            if txn.decision is None:
                self._decide(txn, "ABORT")
            return self._phase_abort(txn)
        finally:
            with self._lock:
                self._active.discard(txn_id)

    def recover(self) -> List[str]:
        """Finish every unfinished transaction that is not being executed.

        COMMIT-decided txns (COMMITTING / IN_DOUBT) retry commit on the
        unacknowledged participants; ABORT-decided or undecided txns
        (presumed abort) retry abort. Call after re-registering participants
        following a restart.

        Returns:
            IDs of transactions that reached COMMITTED or ABORTED
        """
        with self._lock:
            todo = []
            for txn_id, txn in self._transactions.items():
                if txn_id in self._active or txn.state in _TERMINAL:
                    continue
                if txn.state == TransactionState.INITIATED and not txn.is_timed_out():
                    continue
                todo.append(txn)
                self._active.add(txn_id)
        finished = []
        for txn in todo:
            try:
                if txn.decision == "COMMIT":
                    ok = self._phase_commit(txn)
                else:
                    if txn.decision is None:
                        self._decide(txn, "ABORT")
                    ok = self._phase_abort(txn)
                if ok:
                    finished.append(txn.txn_id)
            finally:
                with self._lock:
                    self._active.discard(txn.txn_id)
        return finished

    def recover_pending_transactions(self) -> List[str]:
        """Backward-compatible alias of recover()."""
        return self.recover()

    def _evict_finished(self) -> None:
        """Keep at most max_transactions entries by dropping the oldest
        finished ones. Raises RuntimeError if all tracked txns are live."""
        if len(self._transactions) < self.max_transactions:
            return
        for txn_id in list(self._transactions):
            if self._transactions[txn_id].state in _TERMINAL:
                del self._transactions[txn_id]
                if len(self._transactions) < self.max_transactions:
                    return
        raise RuntimeError("too many unfinished 2PC transactions")

    def cleanup_old_transactions(self, max_age_seconds: int = 3600) -> int:
        """Remove finished (COMMITTED/ABORTED) txns older than max_age_seconds."""
        cutoff = datetime.utcnow() - timedelta(seconds=max_age_seconds)
        with self._lock:
            to_remove = [t for t, txn in self._transactions.items()
                         if txn.state in _TERMINAL and txn.updated_at < cutoff]
            for txn_id in to_remove:
                del self._transactions[txn_id]
        return len(to_remove)

    def get_stats(self) -> Dict[str, Any]:
        """Get coordinator statistics."""
        with self._lock:
            state_counts: Dict[str, int] = {}
            for txn in self._transactions.values():
                state_counts[txn.state.value] = state_counts.get(txn.state.value, 0) + 1
            return {
                "coordinator_id": self.coordinator_id,
                "total_participants": len(self._participants),
                "active_transactions": len(self._transactions),
                "transaction_states": state_counts,
                "log_entries": len(self._transaction_log),
                "durable": self.log_path is not None,
            }
