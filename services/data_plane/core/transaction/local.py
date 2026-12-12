# In-process Transaction Service implementation
# Features: fine-grained per-resource locking, wait-for graph deadlock
# detection, configurable lock timeouts, lock upgrade support.
#
# PredicateLockManager and LockEscalationManager below are STANDALONE / NOT
# WIRED (AUD8-I-6): the facade's transactions use table-level strict 2PL in
# InProcessTransactionService; only tests/test_phase24.py exercises them.

import contextlib
import uuid
import time
import threading
from typing import Any, Callable, Dict, Iterator, List, Optional, Set, Tuple
from collections import OrderedDict
from services.data_plane.core.transaction.interface import TransactionService, IsolationLevel


class DeadlockError(Exception):
    """Raised when a deadlock is detected among transactions."""
    pass


class LockTimeoutError(Exception):
    """Raised when a lock cannot be acquired within the timeout."""
    pass


class _ResourceLock:
    """Per-resource lock state.

    Each resource has its own condition variable so that transactions
    waiting on *different* resources do not block each other.
    """
    __slots__ = ('holders', 'waiters', 'cond')

    def __init__(self):
        self.holders: Dict[str, str] = {}      # txn_id -> lock_type
        self.waiters: List[tuple] = []          # [(txn_id, lock_type, threading.Event)]
        self.cond = threading.Condition(threading.Lock())


class PredicateLockManager:
    """Predicate-based locking for SERIALIZABLE isolation.

    Standalone, not wired into DatabaseEngine (AUD8-I-6).

    Prevents phantom reads by locking ranges/predicates rather than
    individual rows. When a transaction scans with a predicate, a
    predicate lock is acquired. Subsequent inserts/updates/deletes
    that would affect the predicate range must wait.
    """

    def __init__(self):
        self._locks: Dict[str, List[Dict]] = {}  # table -> list of predicate locks
        self._lock = threading.Lock()

    def acquire_predicate_lock(self, txn_id: str, table_name: str,
                               predicate_key: str, lock_type: str = 'shared') -> bool:
        """Acquire a predicate lock for a scan range.

        Args:
            txn_id: Transaction ID.
            table_name: Table being scanned.
            predicate_key: String representation of the predicate/range.
            lock_type: 'shared' for reads, 'exclusive' for writes.

        Returns:
            True if lock acquired.
        """
        with self._lock:
            if table_name not in self._locks:
                self._locks[table_name] = []

            # Check for conflicts
            for existing in self._locks[table_name]:
                if existing['txn_id'] == txn_id:
                    continue
                if existing['predicate_key'] == predicate_key:
                    if lock_type == 'exclusive' or existing['lock_type'] == 'exclusive':
                        return False  # Conflict

            self._locks[table_name].append({
                'txn_id': txn_id,
                'predicate_key': predicate_key,
                'lock_type': lock_type,
            })
            return True

    def release_predicate_locks(self, txn_id: str) -> int:
        """Release all predicate locks held by a transaction."""
        count = 0
        with self._lock:
            for table_name in list(self._locks.keys()):
                before = len(self._locks[table_name])
                self._locks[table_name] = [
                    l for l in self._locks[table_name] if l['txn_id'] != txn_id
                ]
                count += before - len(self._locks[table_name])
                if not self._locks[table_name]:
                    del self._locks[table_name]
        return count

    def check_conflict(self, txn_id: str, table_name: str,
                       predicate_key: str) -> bool:
        """Check if an operation would conflict with existing predicate locks."""
        with self._lock:
            for existing in self._locks.get(table_name, []):
                if existing['txn_id'] == txn_id:
                    continue
                if existing['predicate_key'] == predicate_key:
                    return True  # Conflict exists
            return False

    def get_locks(self, txn_id: str = None) -> Dict[str, List[Dict]]:
        """Get all predicate locks, optionally filtered by transaction."""
        with self._lock:
            if txn_id:
                result = {}
                for table, locks in self._locks.items():
                    filtered = [l for l in locks if l['txn_id'] == txn_id]
                    if filtered:
                        result[table] = filtered
                return result
            return {k: list(v) for k, v in self._locks.items()}

    def get_stats(self) -> Dict[str, Any]:
        """Return lock statistics."""
        with self._lock:
            total = sum(len(v) for v in self._locks.values())
            return {
                'total_predicate_locks': total,
                'tables_locked': len(self._locks),
            }


class LockEscalationManager:
    """Automatic lock escalation from row to page to table level.

    Standalone, not wired into DatabaseEngine (AUD8-I-6).

    When a transaction holds too many fine-grained locks on the same
    table, escalates to a coarser-grained lock to prevent lock table
    memory exhaustion.
    """

    ROW_TO_PAGE_THRESHOLD = 50    # Escalate row->page after this many row locks
    PAGE_TO_TABLE_THRESHOLD = 10  # Escalate page->table after this many page locks

    def __init__(self, row_threshold: int = 50, page_threshold: int = 10):
        self._row_threshold = row_threshold
        self._page_threshold = page_threshold
        self._lock_counts: Dict[str, Dict[str, Dict[str, int]]] = {}  # txn -> table -> {level: count}
        self._escalated: Dict[str, Dict[str, str]] = {}  # txn -> table -> current_level
        self._lock = threading.Lock()
        self._stats = {'escalations_row_to_page': 0, 'escalations_page_to_table': 0,
                       'total_escalations': 0}

    def record_lock(self, txn_id: str, table_name: str,
                    lock_level: str = 'row') -> str:
        """Record a lock acquisition and check for escalation.

        Args:
            txn_id: Transaction ID.
            table_name: Table name.
            lock_level: 'row', 'page', or 'table'.

        Returns:
            The effective lock level after potential escalation.
        """
        with self._lock:
            # Check if already escalated
            if txn_id in self._escalated:
                current = self._escalated.get(txn_id, {}).get(table_name)
                if current == 'table':
                    return 'table'
                if current == 'page' and lock_level == 'row':
                    return 'page'

            # Initialize tracking
            if txn_id not in self._lock_counts:
                self._lock_counts[txn_id] = {}
            if table_name not in self._lock_counts[txn_id]:
                self._lock_counts[txn_id][table_name] = {'row': 0, 'page': 0, 'table': 0}

            self._lock_counts[txn_id][table_name][lock_level] += 1
            counts = self._lock_counts[txn_id][table_name]

            # Check for escalation
            if counts['row'] >= self._row_threshold and lock_level == 'row':
                if txn_id not in self._escalated:
                    self._escalated[txn_id] = {}
                self._escalated[txn_id][table_name] = 'page'
                self._stats['escalations_row_to_page'] += 1
                self._stats['total_escalations'] += 1
                return 'page'

            if counts['page'] >= self._page_threshold:
                if txn_id not in self._escalated:
                    self._escalated[txn_id] = {}
                self._escalated[txn_id][table_name] = 'table'
                self._stats['escalations_page_to_table'] += 1
                self._stats['total_escalations'] += 1
                return 'table'

            return lock_level

    def get_effective_level(self, txn_id: str, table_name: str) -> str:
        """Get the current effective lock level for a transaction on a table."""
        with self._lock:
            return self._escalated.get(txn_id, {}).get(table_name, 'row')

    def release(self, txn_id: str) -> None:
        """Release all tracking for a transaction."""
        with self._lock:
            self._lock_counts.pop(txn_id, None)
            self._escalated.pop(txn_id, None)

    def get_stats(self) -> Dict[str, Any]:
        """Return escalation statistics."""
        with self._lock:
            active = sum(1 for txn in self._escalated.values() for _ in txn)
            return {
                **self._stats,
                'active_escalated_locks': active,
            }


class InProcessTransactionService(TransactionService):
    """In-process transaction service with fine-grained per-resource locks,
    deadlock detection via wait-for graph, and configurable lock timeouts."""

    DEFAULT_LOCK_TIMEOUT = 10.0  # seconds
    COMPLETED_HISTORY = 10000  # finished txn records kept for status queries

    def __init__(self, lock_timeout: float = DEFAULT_LOCK_TIMEOUT,
                 default_txn_timeout_s: Optional[float] = None,
                 timeout_handler: Optional[Callable[[str], None]] = None,
                 completed_history: int = COMPLETED_HISTORY):
        """Initialize the transaction service.

        Args:
            lock_timeout: Maximum seconds to wait for a lock before raising
                          LockTimeoutError. Set to 0 for no waiting.
            default_txn_timeout_s: Idle timeout applied to every txn (None =
                no idle timeout, the historical behaviour). A txn with no
                activity (begin, lock grant, :meth:`touch`) for this long, and
                not currently waiting for a lock, is timed out.
            timeout_handler: Called with the txn id when a txn times out
                (explicit or idle). It must end the txn (e.g. the facade's
                rollback, which undoes writes before the locks go). None =
                :meth:`abort_transaction` (locks released, no data undo). A
                handler that raises leaves the txn active; it is retried on
                the next monitor tick.
            completed_history: How many finished txn records to keep (LRU) so
                status queries and "not active" checks work after the end.
        """
        self._lock_timeout = lock_timeout
        if default_txn_timeout_s is not None and default_txn_timeout_s <= 0:
            raise ValueError("default_txn_timeout_s must be positive or None")
        self._default_txn_timeout = default_txn_timeout_s
        self._timeout_handler = timeout_handler
        self._completed_max = max(1, int(completed_history))
        # Finished txns (committed / rolled_back / aborted), oldest first.
        self._completed: "OrderedDict[str, Dict[str, Any]]" = OrderedDict()

        # Global metadata lock — only protects _transactions, _txn_locks,
        # _resource_locks bookkeeping, NOT individual resources.
        self._meta_lock = threading.Lock()

        # Active txns only; finished ones move to the bounded ``_completed``.
        self._transactions: Dict[str, Dict[str, Any]] = {}
        self._txn_locks: Dict[str, Set[str]] = {}   # txn_id -> {resource, ...}

        # Per-resource lock objects (lazily created)
        self._resource_locks: Dict[str, _ResourceLock] = {}

        # Wait-for graph: waiter_txn -> set of holder_txns it is waiting on
        self._wait_for: Dict[str, Set[str]] = {}

        self._next_txn_id = 1

        # Savepoints: txn_id -> OrderedDict[name -> snapshot]
        self._savepoints: Dict[str, OrderedDict] = {}

        # Predicate lock manager for SERIALIZABLE isolation
        self._predicate_locks = PredicateLockManager()

        # Lock escalation manager (row -> page -> table)
        self._lock_escalation = LockEscalationManager()

        # Start background timeout monitor daemon thread
        self._timeout_stop = threading.Event()
        self._timeout_thread = threading.Thread(
            target=self._timeout_monitor, daemon=True, name="txn-timeout-monitor"
        )
        self._timeout_thread.start()

    # ------------------------------------------------------------------
    # Transaction lifecycle
    # ------------------------------------------------------------------

    def begin(self, isolation_level: IsolationLevel = IsolationLevel.READ_COMMITTED) -> str:
        """Begin a new transaction."""
        with self._meta_lock:
            txn_id = f"txn_{self._next_txn_id}"
            self._next_txn_id += 1

            self._transactions[txn_id] = {
                'id': txn_id,
                'status': 'active',
                'isolation_level': isolation_level,
                'start_time': time.time(),
                'last_activity': time.monotonic(),
                'operations': [],
                'timeout': None,
            }

            # Initialize empty savepoint chain for this transaction
            self._savepoints[txn_id] = OrderedDict()

            return txn_id

    def commit(self, txn_id: str) -> None:
        """Commit a transaction and release all its locks."""
        with self._meta_lock:
            txn = self._get_transaction_or_error(txn_id)
            if txn['status'] != 'active':
                raise ValueError(f"Transaction {txn_id} is not active")

            txn['status'] = 'committed'
            txn['end_time'] = time.time()
            resources = self._retire_locked(txn_id, txn)

        # Release locks outside meta_lock to avoid ordering issues
        self._release_all(txn_id, resources)

    def rollback(self, txn_id: str) -> None:
        """Rollback a transaction and release all its locks."""
        with self._meta_lock:
            txn = self._get_transaction_or_error(txn_id)
            if txn['status'] not in ('active', 'aborted'):
                raise ValueError(f"Cannot rollback transaction {txn_id} with status {txn['status']}")

            txn['status'] = 'rolled_back'
            txn['end_time'] = time.time()
            if txn_id not in self._transactions:
                return  # aborted earlier: locks already released, record retired
            resources = self._retire_locked(txn_id, txn)

        self._release_all(txn_id, resources)

    def touch(self, txn_id: str) -> None:
        """Record activity on an active txn (resets its idle timeout). No-op
        for unknown or finished txns."""
        with self._meta_lock:
            txn = self._transactions.get(txn_id)
            if txn is not None:
                txn['last_activity'] = time.monotonic()

    def _retire_locked(self, txn_id: str, txn: Dict[str, Any]) -> List[str]:
        """Move a finished txn from ``_transactions`` to the bounded
        ``_completed`` LRU and return its held resources. Caller holds
        ``_meta_lock``."""
        resources = list(self._txn_locks.get(txn_id, set()))
        self._savepoints.pop(txn_id, None)
        self._wait_for.pop(txn_id, None)
        self._transactions.pop(txn_id, None)
        txn['operations'] = []
        self._completed[txn_id] = txn
        self._completed.move_to_end(txn_id)
        while len(self._completed) > self._completed_max:
            self._completed.popitem(last=False)
        return resources

    def _release_all(self, txn_id: str, resources: List[str]) -> None:
        """Release a finished txn's locks and drop its lock bookkeeping."""
        for resource in resources:
            self._release_resource_lock(txn_id, resource)
        with self._meta_lock:
            self._txn_locks.pop(txn_id, None)
            self._wait_for.pop(txn_id, None)
        self._predicate_locks.release_predicate_locks(txn_id)
        self._lock_escalation.release(txn_id)

    # ------------------------------------------------------------------
    # Lock management (fine-grained, per-resource)
    # ------------------------------------------------------------------

    def acquire_lock(self, txn_id: str, resource: str,
                     lock_type: str = 'exclusive',
                     timeout: Optional[float] = None) -> bool:
        """Acquire a lock on a resource with deadlock detection.

        Args:
            txn_id: Transaction requesting the lock
            resource: Resource identifier (e.g. "table:users", "row:users:42")
            lock_type: 'shared' or 'exclusive'
            timeout: Override default timeout (seconds). 0 = no wait.

        Returns:
            True if the lock was acquired

        Raises:
            DeadlockError: If acquiring this lock would cause a deadlock
            LockTimeoutError: If lock could not be acquired within timeout
            ValueError: If transaction is not active or lock_type is invalid
        """
        if lock_type not in ('shared', 'exclusive'):
            raise ValueError(f"Invalid lock type: {lock_type}")

        with self._meta_lock:
            txn = self._get_transaction_or_error(txn_id)
            if txn['status'] != 'active':
                raise ValueError(f"Transaction {txn_id} is not active")
            txn['last_activity'] = time.monotonic()
        return self._acquire(txn_id, resource, lock_type, timeout)

    def _locked_rl(self, resource: str) -> _ResourceLock:
        """Return the live lock object for ``resource`` with its ``cond``
        ACQUIRED. Empty entries are pruned under their own ``cond``, so a
        stale object (pruned between lookup and acquire) is detected here and
        the lookup retried. Caller must release ``rl.cond``."""
        while True:
            rl = self._resource_locks.get(resource) or self._get_or_create_resource_lock(resource)
            rl.cond.acquire()
            if self._resource_locks.get(resource) is rl:
                return rl
            rl.cond.release()

    def _maybe_prune(self, resource: str, rl: _ResourceLock) -> None:
        """Drop ``resource``'s entry if nobody holds or waits on it. Caller
        holds ``rl.cond`` (lock order: rl.cond, then _meta_lock)."""
        if not rl.holders and not rl.waiters:
            with self._meta_lock:
                if self._resource_locks.get(resource) is rl:
                    del self._resource_locks[resource]

    def _note_grant(self, rl: _ResourceLock, txn_id: str, resource: str,
                    lock_type: str) -> None:
        """Record a grant made under ``rl.cond``. A txn that was timed out or
        aborted while waiting is refused (the grant is undone) so a finished
        txn can never hold a lock. Waiters are woken so they refresh their
        wait-for edges against the new holder."""
        with self._meta_lock:
            txn = self._transactions.get(txn_id)
            # Only ``stmt:`` ids live outside _transactions; any other missing
            # id has ended (even if aged out of the completed history).
            if txn is None and not txn_id.startswith('stmt:'):
                ended = True
            else:
                ended = False
                if txn is not None:
                    txn['last_activity'] = time.monotonic()
                self._txn_locks.setdefault(txn_id, set()).add(resource)
            self._wait_for.pop(txn_id, None)
        if ended:
            rl.holders.pop(txn_id, None)
            rl.cond.notify_all()
            self._maybe_prune(resource, rl)
            raise ValueError(f"Transaction {txn_id} is not active")
        if rl.waiters:
            rl.cond.notify_all()

    def _acquire(self, txn_id: str, resource: str, lock_type: str,
                 timeout: Optional[float]) -> bool:
        """Grant/wait path shared by transactions and statement read locks."""
        wait_timeout = timeout if timeout is not None else self._lock_timeout
        rl = self._locked_rl(resource)
        try:
            return self._acquire_held(rl, txn_id, resource, lock_type, wait_timeout)
        finally:
            rl.cond.release()

    def _acquire_held(self, rl: _ResourceLock, txn_id: str, resource: str,
                      lock_type: str, wait_timeout: float) -> bool:
        """Body of :meth:`_acquire`; caller holds ``rl.cond``."""
        # Fast path: check if we already hold a compatible lock
        if txn_id in rl.holders:
            current = rl.holders[txn_id]
            if current == lock_type or current == 'exclusive':
                return True
            # Upgrade shared -> exclusive
            if lock_type == 'exclusive':
                if len(rl.holders) == 1:
                    rl.holders[txn_id] = 'exclusive'
                    return True
                # Need to wait for other holders to release
                # Fall through to wait logic

        # Check if lock is immediately grantable
        if self._can_grant(rl, txn_id, lock_type):
            rl.holders[txn_id] = lock_type
            self._note_grant(rl, txn_id, resource, lock_type)
            return True

        if wait_timeout <= 0:
            self._maybe_prune(resource, rl)
            return False

        # --- Must wait ---

        # Register in wait-for graph and check for deadlocks
        holders_blocking = self._get_blocking_holders(rl, txn_id, lock_type)
        with self._meta_lock:
            self._wait_for[txn_id] = holders_blocking
            if self._detect_deadlock(txn_id):
                del self._wait_for[txn_id]
                raise DeadlockError(
                    f"Deadlock detected: transaction {txn_id} would create a cycle "
                    f"while waiting for {lock_type} lock on {resource}"
                )

        # Wait on the resource's condition variable. Grants are phase-fair
        # (LOCK-READER-STARVE): readers wait only behind X waiters ahead of
        # them, new writers are strict FIFO; see `_can_grant`.
        waiter = (txn_id, lock_type, None)
        rl.waiters.append(waiter)
        try:
            deadline = time.monotonic() + wait_timeout
            while not self._can_grant(rl, txn_id, lock_type):
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    # Clean up wait-for graph
                    with self._meta_lock:
                        self._wait_for.pop(txn_id, None)
                    raise LockTimeoutError(
                        f"Timeout acquiring {lock_type} lock on {resource} "
                        f"for transaction {txn_id} after {wait_timeout:.1f}s"
                    )
                rl.cond.wait(timeout=remaining)
                if self._can_grant(rl, txn_id, lock_type):
                    break
                # Holders may have changed while we slept (a barging
                # grant, a release then re-grant): refresh our edges so a
                # cycle that formed after we started waiting is found.
                blockers = self._get_blocking_holders(rl, txn_id, lock_type)
                with self._meta_lock:
                    if self._transactions.get(txn_id) is None \
                            and not txn_id.startswith('stmt:'):
                        self._wait_for.pop(txn_id, None)
                        raise ValueError(f"Transaction {txn_id} is not active")
                    self._wait_for[txn_id] = blockers
                    if self._detect_deadlock(txn_id):
                        del self._wait_for[txn_id]
                        raise DeadlockError(
                            f"Deadlock detected: transaction {txn_id} would "
                            f"create a cycle while waiting for {lock_type} "
                            f"lock on {resource}")
        finally:
            rl.waiters.remove(waiter)
            if lock_type == 'exclusive':
                rl.cond.notify_all()  # readers held back by this waiter re-check

        # Acquired
        rl.holders[txn_id] = lock_type
        self._note_grant(rl, txn_id, resource, lock_type)
        return True

    def release_lock(self, txn_id: str, resource: str) -> None:
        """Release a lock on a resource."""
        self._release_resource_lock(txn_id, resource)

    @contextlib.contextmanager
    def read_lock(self, resources: Any, timeout: Optional[float] = None) -> Iterator[str]:
        """Hold shared locks on ``resources`` for one statement (no transaction needed).

        The locks are taken in sorted order through the same grant/wait path writers
        use, so a reader excludes uncommitted writers for the WHOLE read (not just a
        check before it), and waits are visible to deadlock detection.

        Args:
            resources: Iterable of resource ids (e.g. ``"table:users"``).
            timeout: Seconds to wait per resource (default: the service lock timeout).

        Yields:
            The statement lock id (``stmt:<thread>:<seq>``).

        Raises:
            DeadlockError / LockTimeoutError: as :meth:`acquire_lock`.
        """
        with self._stmt_lock(resources, 'shared', timeout) as stmt_id:
            yield stmt_id

    @contextlib.contextmanager
    def write_lock(self, resources: Any, timeout: Optional[float] = None) -> Iterator[str]:
        """Hold exclusive locks on ``resources`` for one autocommit statement.

        Mirrors :meth:`read_lock`: the locks are taken in sorted order under a
        ``stmt:`` id through the transaction grant/wait path, so an autocommit
        writer waits for (never overwrites) another transaction's uncommitted
        writes, and readers/transactions wait for it.

        Args:
            resources: Iterable of resource ids (e.g. ``"table:users"``).
            timeout: Seconds to wait per resource (default: the service lock timeout).

        Yields:
            The statement lock id.

        Raises:
            DeadlockError / LockTimeoutError: as :meth:`acquire_lock`.
        """
        with self._stmt_lock(resources, 'exclusive', timeout) as stmt_id:
            yield stmt_id

    def stmt_try_fast(self, resource: str, mode: str) -> Optional[str]:
        """Grant an uncontended statement lock on ``resource`` without waiting.

        Returns the statement id to pass to :meth:`stmt_release_fast`, or None
        when another holder/waiter conflicts (use :meth:`write_lock` /
        :meth:`read_lock`, which wait). Same grant rule as the fast path of
        :meth:`_stmt_lock`.
        """
        counter = self.__dict__.get('_stmt_counter')
        if counter is None:
            import itertools
            counter = self.__dict__.setdefault('_stmt_counter', itertools.count(1))
        # PERF-G7: inline _locked_rl's hit path (one dict get + acquire).
        rl = self._resource_locks.get(resource)
        if rl is not None:
            rl.cond.acquire()
            if self._resource_locks.get(resource) is not rl:  # pruned: retry
                rl.cond.release()
                rl = self._locked_rl(resource)
        else:
            rl = self._locked_rl(resource)
        try:
            h = rl.holders
            if rl.waiters or (h and (mode != 'shared' or 'exclusive' in h.values())):
                return None
            stmt_id = f"stmt:{threading.get_ident()}:{next(counter)}"
            h[stmt_id] = mode
            return stmt_id
        finally:
            rl.cond.release()

    def stmt_release_fast(self, resource: str, stmt_id: str) -> None:
        """Release a lock granted by :meth:`stmt_try_fast`."""
        rl = self._resource_locks.get(resource)
        if rl is None:
            return
        cond = rl.cond
        cond.acquire()  # PERF-G7: no Condition.__enter__/__exit__ frames
        try:
            rl.holders.pop(stmt_id, None)
            if rl.waiters:
                cond.notify_all()
        finally:
            cond.release()

    def holders_of(self, resource: str) -> Dict[str, str]:
        """Snapshot of ``resource``'s holders: lock id -> 'shared' / 'exclusive'."""
        rl = self._resource_locks.get(resource)
        if rl is None:
            return {}
        with rl.cond:
            return dict(rl.holders)

    @contextlib.contextmanager
    def _stmt_lock(self, resources: Any, mode: str,
                   timeout: Optional[float]) -> Iterator[str]:
        """Statement-scoped locks of ``mode`` on ``resources`` (sorted order).

        Uncontended fast path (one resource, no other holder or waiter, or only
        shared holders for a shared request): granted under the resource's own
        condition lock, with no wait-for / txn-lock bookkeeping. A statement
        holding one lock and waiting for nothing cannot be part of a deadlock
        cycle; anyone who later waits on it still sees it in ``holders``.
        """
        counter = self.__dict__.get('_stmt_counter')
        if counter is None:
            import itertools
            counter = self.__dict__.setdefault('_stmt_counter', itertools.count(1))
        stmt_id = f"stmt:{threading.get_ident()}:{next(counter)}"
        if isinstance(resources, (list, tuple)) and len(resources) == 1:
            resource = resources[0]
            rl = self._locked_rl(resource)
            try:
                fast = not rl.waiters and (
                    not rl.holders or (mode == 'shared'
                                       and 'exclusive' not in rl.holders.values()))
                if fast:
                    rl.holders[stmt_id] = mode
            finally:
                rl.cond.release()
            if fast:
                try:
                    yield stmt_id
                finally:
                    with rl.cond:
                        rl.holders.pop(stmt_id, None)
                        if rl.waiters:
                            rl.cond.notify_all()
                return
        held: List[str] = []
        try:
            for resource in sorted(set(resources)):
                if not self._acquire(stmt_id, resource, mode, timeout):
                    raise LockTimeoutError(f"Could not acquire {mode} lock on {resource}")
                held.append(resource)
            yield stmt_id
        finally:
            for resource in held:
                self._release_resource_lock(stmt_id, resource)
            with self._meta_lock:
                self._txn_locks.pop(stmt_id, None)
                self._wait_for.pop(stmt_id, None)

    def has_locks(self, resource: str) -> bool:
        """True if any transaction or statement currently holds ``resource``."""
        rl = self._resource_locks.get(resource)
        if rl is None:
            return False
        with rl.cond:
            return bool(rl.holders)

    def writer_of(self, resource: str) -> Optional[str]:
        """The txn id holding ``resource`` exclusively, or None."""
        rl = self._resource_locks.get(resource)
        if rl is None:
            return None
        with rl.cond:
            for txn, kind in rl.holders.items():
                if kind == 'exclusive':
                    return txn
        return None

    def wait_no_writer(self, resource: str, timeout: Optional[float] = None,
                       ignore_txn: Optional[str] = None) -> None:
        """Block until no transaction (other than ``ignore_txn``) holds ``resource``
        exclusively — read-committed for readers outside the writer's transaction.

        Raises:
            LockTimeoutError: if a writer still holds it after ``timeout`` seconds.
        """
        import time as _time
        wait = self._lock_timeout if timeout is None else timeout
        deadline = _time.monotonic() + wait
        rl = self._locked_rl(resource)
        try:
            while any(kind == 'exclusive' and txn != ignore_txn
                      for txn, kind in rl.holders.items()):
                remaining = deadline - _time.monotonic()
                if remaining <= 0:
                    raise LockTimeoutError(
                        f"Timed out after {wait}s waiting for the uncommitted writer on {resource}")
                rl.cond.wait(timeout=remaining)
            self._maybe_prune(resource, rl)
        finally:
            rl.cond.release()

    # ------------------------------------------------------------------
    # Query helpers
    # ------------------------------------------------------------------

    def get_transaction(self, txn_id: str) -> Optional[Dict[str, Any]]:
        """Get transaction metadata (active, or among the last
        ``completed_history`` finished txns; older ones return None)."""
        with self._meta_lock:
            txn = self._transactions.get(txn_id)
            return txn if txn is not None else self._completed.get(txn_id)

    def get_status(self, txn_id: str) -> Optional[str]:
        """'active' / 'committed' / 'rolled_back' / 'aborted', or None when
        the id is unknown or aged out of the completed history."""
        txn = self.get_transaction(txn_id)
        return None if txn is None else txn['status']

    def active_transactions(self) -> int:
        """Get count of active transactions."""
        with self._meta_lock:
            return sum(1 for txn in self._transactions.values() if txn['status'] == 'active')

    def abort_transaction(self, txn_id: str, reason: str = '') -> None:
        """Abort a transaction (used for deadlock resolution).

        Args:
            txn_id: Transaction ID
            reason: Abort reason
        """
        with self._meta_lock:
            txn = self._get_transaction_or_error(txn_id)
            if txn['status'] != 'active':
                return
            txn['status'] = 'aborted'
            txn['abort_reason'] = reason
            txn['end_time'] = time.time()
            resources = self._retire_locked(txn_id, txn)

        self._release_all(txn_id, resources)

    def get_lock_info(self, resource: str) -> Dict[str, Any]:
        """Get information about locks on a resource."""
        rl = self._resource_locks.get(resource)
        if not rl:
            return {'resource': resource, 'locks': [], 'waiters': []}

        with rl.cond:
            locks = [{'transaction': tid, 'type': lt} for tid, lt in rl.holders.items()]
            waiters = [{'transaction': tid, 'type': lt} for tid, lt, _ in rl.waiters]
            return {'resource': resource, 'locks': locks, 'waiters': waiters}

    def get_transaction_locks(self, txn_id: str) -> Set[str]:
        """Get all resources locked by a transaction."""
        with self._meta_lock:
            return self._txn_locks.get(txn_id, set()).copy()

    def deadlock_detect(self) -> bool:
        """Check if any deadlock exists in the current wait-for graph.

        Returns:
            True if a deadlock cycle is detected
        """
        with self._meta_lock:
            for txn_id in self._wait_for:
                if self._detect_deadlock(txn_id):
                    return True
        return False

    def cleanup_completed_transactions(self, max_age_seconds: int = 300) -> int:
        """Clean up old completed transactions.

        Args:
            max_age_seconds: Maximum age in seconds

        Returns:
            Number of transactions cleaned up
        """
        with self._meta_lock:
            current_time = time.time()
            to_remove = []

            # Finished txns live only in the bounded ``_completed`` history.
            for txn_id, txn in self._completed.items():
                if current_time - txn.get('end_time', current_time) > max_age_seconds:
                    to_remove.append(txn_id)

            for txn_id in to_remove:
                del self._completed[txn_id]
                self._txn_locks.pop(txn_id, None)
                self._wait_for.pop(txn_id, None)
                self._savepoints.pop(txn_id, None)

            return len(to_remove)

    # ------------------------------------------------------------------
    # Predicate locks & lock escalation
    # ------------------------------------------------------------------

    def acquire_predicate_lock(self, txn_id: str, table_name: str,
                               predicate_key: str,
                               lock_type: str = 'shared') -> bool:
        """Acquire a predicate lock for SERIALIZABLE isolation.

        Args:
            txn_id: Transaction ID.
            table_name: Table being scanned.
            predicate_key: String representation of the predicate/range.
            lock_type: 'shared' for reads, 'exclusive' for writes.

        Returns:
            True if lock acquired, False on conflict.
        """
        # Validate against an active registered transaction when one exists,
        # but allow callers that manage transactions externally (e.g. the
        # PredicateLockManager used directly in tests) to pass any txn_id.
        with self._meta_lock:
            txns = self._transactions if hasattr(self, '_transactions') else {}
            if txn_id in txns:
                txn = self._get_transaction_or_error(txn_id)
                if txn['status'] != 'active':
                    raise ValueError(f"Transaction {txn_id} is not active")

        return self._predicate_locks.acquire_predicate_lock(
            txn_id, table_name, predicate_key, lock_type
        )

    def get_predicate_lock_stats(self) -> Dict[str, Any]:
        """Return predicate lock statistics.

        Returns:
            Dictionary with total_predicate_locks and tables_locked counts.
        """
        return self._predicate_locks.get_stats()

    def get_lock_escalation_stats(self) -> Dict[str, Any]:
        """Return lock escalation statistics.

        Returns:
            Dictionary with escalation counts and active escalated locks.
        """
        return self._lock_escalation.get_stats()

    # ------------------------------------------------------------------
    # Savepoints
    # ------------------------------------------------------------------

    def savepoint(self, txn_id: str, name: str) -> str:
        """Create a named savepoint within a transaction.

        Snapshots the current lock set and operations list index so that
        a later rollback_to_savepoint can restore this state.

        Args:
            txn_id: Transaction ID
            name: Savepoint name (must be unique within the transaction)

        Returns:
            Savepoint ID (formatted as ``<txn_id>_sp_<name>``)

        Raises:
            KeyError: If the transaction does not exist
            ValueError: If the transaction is not active or the name is
                        already used
        """
        with self._meta_lock:
            txn = self._get_transaction_or_error(txn_id)
            if txn['status'] != 'active':
                raise ValueError(f"Transaction {txn_id} is not active")

            sp_chain = self._savepoints.get(txn_id)
            if sp_chain is None:
                sp_chain = OrderedDict()
                self._savepoints[txn_id] = sp_chain

            if name in sp_chain:
                raise ValueError(
                    f"Savepoint '{name}' already exists in transaction {txn_id}"
                )

            sp_chain[name] = {
                'locks': set(self._txn_locks.get(txn_id, set())),
                'operations': len(txn['operations']),
                'created_at': time.time(),
            }

            return f"{txn_id}_sp_{name}"

    def rollback_to_savepoint(self, txn_id: str, name: str) -> None:
        """Rollback a transaction to a named savepoint.

        * Locks acquired after the savepoint are released.
        * Operations recorded after the savepoint are discarded.
        * Savepoints created after *name* are removed; older savepoints
          (including *name* itself) are kept.

        Args:
            txn_id: Transaction ID
            name: Savepoint name

        Raises:
            KeyError: If the transaction or savepoint does not exist
            ValueError: If the transaction is not active
        """
        with self._meta_lock:
            txn = self._get_transaction_or_error(txn_id)
            if txn['status'] != 'active':
                raise ValueError(f"Transaction {txn_id} is not active")

            sp_chain = self._savepoints.get(txn_id)
            if sp_chain is None or name not in sp_chain:
                raise KeyError(
                    f"Savepoint '{name}' does not exist in transaction {txn_id}"
                )

            snapshot = sp_chain[name]

            # Determine locks to release: those acquired after the savepoint
            current_locks = self._txn_locks.get(txn_id, set())
            locks_to_release = current_locks - snapshot['locks']

            # Truncate operations list to the savepoint index
            txn['operations'] = txn['operations'][:snapshot['operations']]

            # Remove savepoints created after *name*
            keys = list(sp_chain.keys())
            idx = keys.index(name)
            for later_key in keys[idx + 1:]:
                del sp_chain[later_key]

            # Update tracked lock set to the snapshot
            self._txn_locks[txn_id] = set(snapshot['locks'])

        # Release locks outside the meta_lock to avoid ordering issues
        for resource in locks_to_release:
            self._release_resource_lock(txn_id, resource)

    def release_savepoint(self, txn_id: str, name: str) -> None:
        """Release (discard) a named savepoint.

        The savepoint metadata is removed but all locks and operations
        acquired since the savepoint are retained.

        Args:
            txn_id: Transaction ID
            name: Savepoint name

        Raises:
            KeyError: If the transaction or savepoint does not exist
            ValueError: If the transaction is not active
        """
        with self._meta_lock:
            txn = self._get_transaction_or_error(txn_id)
            if txn['status'] != 'active':
                raise ValueError(f"Transaction {txn_id} is not active")

            sp_chain = self._savepoints.get(txn_id)
            if sp_chain is None or name not in sp_chain:
                raise KeyError(
                    f"Savepoint '{name}' does not exist in transaction {txn_id}"
                )

            del sp_chain[name]

    # ------------------------------------------------------------------
    # Transaction timeout
    # ------------------------------------------------------------------

    def set_transaction_timeout(self, txn_id: str, timeout_seconds: float) -> None:
        """Set a timeout on a transaction.

        If the transaction is still active after *timeout_seconds* from
        its start time, it will be automatically aborted by the
        background timeout monitor.

        Args:
            txn_id: Transaction ID
            timeout_seconds: Timeout in seconds (must be positive)

        Raises:
            KeyError: If the transaction does not exist
            ValueError: If the transaction is not active or timeout is
                        not positive
        """
        if timeout_seconds <= 0:
            raise ValueError("timeout_seconds must be positive")

        with self._meta_lock:
            txn = self._get_transaction_or_error(txn_id)
            if txn['status'] != 'active':
                raise ValueError(f"Transaction {txn_id} is not active")
            txn['timeout'] = timeout_seconds

    def cleanup_timed_out_transactions(self) -> int:
        """Check all active transactions and abort those past their timeout.

        Returns:
            Number of transactions aborted
        """
        now = time.time()
        mono = time.monotonic()
        idle = self._default_txn_timeout
        to_abort: List[str] = []

        with self._meta_lock:
            for txn_id, txn in self._transactions.items():
                if txn['status'] != 'active':
                    continue
                timeout = txn.get('timeout')
                if timeout is not None and now - txn['start_time'] >= timeout:
                    to_abort.append(txn_id)
                elif (idle is not None and txn_id not in self._wait_for
                      and mono - txn.get('last_activity', mono) >= idle):
                    to_abort.append(txn_id)  # idle, and not blocked on a lock

        ended = 0
        for txn_id in to_abort:
            handler = self._timeout_handler
            try:
                if handler is not None:
                    handler(txn_id)
                else:
                    self.abort_transaction(txn_id, reason='transaction timeout')
                ended += 1
            except Exception:
                pass  # handler failed: txn stays active, retried next tick
        return ended

    def close(self, timeout: Optional[float] = 5.0) -> None:
        """Stop and join the timeout monitor thread. Idempotent."""
        self._timeout_stop.set()
        t = self._timeout_thread
        if t is not None and t.is_alive() and t is not threading.current_thread():
            t.join(timeout)

    def _timeout_monitor(self) -> None:
        """Background daemon that periodically checks for timed-out transactions."""
        while not self._timeout_stop.is_set():
            try:
                self.cleanup_timed_out_transactions()
            except Exception:
                pass  # Best-effort: don't crash the monitor thread
            idle = self._default_txn_timeout
            self._timeout_stop.wait(timeout=1.0 if idle is None else min(1.0, max(0.05, idle / 4)))

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _get_transaction_or_error(self, txn_id: str) -> Dict[str, Any]:
        """Get transaction or raise error if not found.  Caller must hold _meta_lock."""
        txn = self._transactions.get(txn_id)
        if txn is None:
            txn = self._completed.get(txn_id)
        if not txn:
            raise KeyError(f"Unknown transaction: {txn_id}")
        return txn

    def _get_or_create_resource_lock(self, resource: str) -> _ResourceLock:
        """Get or create the per-resource lock object."""
        with self._meta_lock:
            rl = self._resource_locks.get(resource)
            if rl is None:
                rl = _ResourceLock()
                self._resource_locks[resource] = rl
            return rl

    def _can_grant(self, rl: _ResourceLock, txn_id: str, lock_type: str) -> bool:
        """Check if a lock can be granted.  Caller must hold rl.cond."""
        if not rl.holders and not rl.waiters:
            return True

        if lock_type == 'shared':
            # LOCK-READER-STARVE (phase-fair): a reader is granted with no
            # other X holder and no X waiter ahead of it in the queue, so on an
            # X release every reader queued before the next X waiter is
            # admitted as one batch; later readers queue behind that X.
            # Current holders may re-enter.
            if any(lt == 'exclusive' for tid, lt in rl.holders.items() if tid != txn_id):
                return False
            if txn_id in rl.holders:
                return True
            return not any(lt == 'exclusive'
                           for _, lt, _ in self._waiters_ahead(rl, txn_id))

        if lock_type == 'exclusive':
            # Exclusive requires either no holders or only self
            if any(tid != txn_id for tid in rl.holders):
                return False
            if txn_id in rl.holders:
                return True  # upgrade / re-entry: current path, no queueing
            # New exclusive requester: strict FIFO, it must be the head of
            # the queue (no waiter of any mode ahead; supersedes the
            # DUR-CONCURRENT-LOCK "skip shared waiters" rule). A caller not
            # yet queued needs an empty queue.
            return not self._waiters_ahead(rl, txn_id)

        return False

    @staticmethod
    def _waiters_ahead(rl: _ResourceLock, txn_id: str) -> List[Tuple[str, str, Any]]:
        """Waiters queued ahead of ``txn_id`` (whole queue if not queued).

        Caller must hold rl.cond.
        """
        for i, w in enumerate(rl.waiters):
            if w[0] == txn_id:
                return rl.waiters[:i]
        return list(rl.waiters)

    def _get_blocking_holders(self, rl: _ResourceLock, txn_id: str,
                              lock_type: str) -> Set[str]:
        """Return the txn_ids we wait for: conflicting holders plus queue-order
        edges (waiters ahead that `_can_grant` makes us wait behind).
        Caller holds rl.cond."""
        blockers = set()
        for tid, lt in rl.holders.items():
            if tid == txn_id:
                continue
            if lock_type == 'exclusive':
                blockers.add(tid)
            elif lock_type == 'shared' and lt == 'exclusive':
                blockers.add(tid)
        if txn_id not in rl.holders:
            for tid, lt, _ in self._waiters_ahead(rl, txn_id):
                if tid != txn_id and (lock_type == 'exclusive' or lt == 'exclusive'):
                    blockers.add(tid)
        return blockers

    def _detect_deadlock(self, start_txn: str) -> bool:
        """DFS cycle detection in the wait-for graph.

        Caller must hold _meta_lock.

        Args:
            start_txn: Transaction ID to start search from

        Returns:
            True if a cycle is detected that includes start_txn
        """
        visited: Set[str] = set()
        stack = [start_txn]

        while stack:
            current = stack.pop()
            if current in visited:
                if current == start_txn:
                    return True  # Cycle back to start
                continue
            visited.add(current)

            for next_txn in self._wait_for.get(current, set()):
                if next_txn == start_txn:
                    return True  # Direct cycle
                if next_txn not in visited:
                    stack.append(next_txn)

        return False

    def _release_resource_lock(self, txn_id: str, resource: str) -> None:
        """Release a single resource lock and wake up waiters."""
        rl = self._resource_locks.get(resource)
        if not rl:
            return

        with rl.cond:
            if txn_id in rl.holders:
                del rl.holders[txn_id]
            # Wake all waiters so they can re-check
            rl.cond.notify_all()
            self._maybe_prune(resource, rl)

        with self._meta_lock:
            if txn_id in self._txn_locks:
                self._txn_locks[txn_id].discard(resource)
