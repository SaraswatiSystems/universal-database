# Distributed Lock Manager
# Phase 10.3: Distributed locking for coordination

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Set
from datetime import datetime, timedelta
from enum import Enum
import threading
import uuid
import time


class LockType(Enum):
    """Types of distributed locks."""
    EXCLUSIVE = "EXCLUSIVE"  # Write lock
    SHARED = "SHARED"  # Read lock


class LockState(Enum):
    """Lock states."""
    FREE = "FREE"
    LOCKED = "LOCKED"
    WAITING = "WAITING"


@dataclass
class DistributedLock:
    """Represents a distributed lock."""
    resource_id: str
    lock_type: LockType
    owner_id: str
    acquired_at: datetime
    expires_at: Optional[datetime] = None
    metadata: Dict[str, Any] = field(default_factory=dict)
    # Monotonic per-manager fencing token; a resource holder passes it to
    # the protected service, which rejects tokens older than the newest
    # it has seen (see DistributedLockManager.validate_fencing_token).
    fencing_token: int = 0

    def is_expired(self) -> bool:
        """Check if lock has expired."""
        if self.expires_at is None:
            return False
        return datetime.utcnow() > self.expires_at


@dataclass
class LockRequest:
    """Request to acquire a lock."""
    request_id: str
    resource_id: str
    lock_type: LockType
    requester_id: str
    requested_at: datetime
    timeout_at: Optional[datetime] = None


class DistributedLockManager:
    """Distributed Lock Manager.

    Provides distributed locking for coordinating access to shared resources
    across multiple nodes/processes.

    Features:
    - Exclusive (write) and shared (read) locks
    - Lock timeout and automatic expiration
    - Fair queuing for lock requests
    - Deadlock detection (basic)

    Example:
        lock_mgr = DistributedLockManager()

        # Acquire exclusive lock
        lock = lock_mgr.acquire("resource-1", "node-1", LockType.EXCLUSIVE)
        try:
            # Do work with exclusive access
            pass
        finally:
            lock_mgr.release("resource-1", "node-1")

        # Context manager usage
        with lock_mgr.lock("resource-1", "node-1", LockType.EXCLUSIVE):
            # Do work
            pass
    """

    def __init__(
        self,
        default_timeout_seconds: int = 30,
        expiry_seconds: int = 60
    ):
        """Initialize lock manager.

        Args:
            default_timeout_seconds: Default timeout for lock acquisition
            expiry_seconds: Time after which locks auto-expire
        """
        self.default_timeout = default_timeout_seconds
        self.expiry_seconds = expiry_seconds

        # Active locks: resource_id -> list of locks (for shared)
        self._locks: Dict[str, List[DistributedLock]] = {}

        # Waiting queue: resource_id -> list of requests
        self._waiting: Dict[str, List[LockRequest]] = {}

        # Owner's locks: owner_id -> set of resource_ids
        self._owner_locks: Dict[str, Set[str]] = {}

        self._lock = threading.RLock()
        # One condition per resource with waiters; removed when the resource
        # has neither locks nor waiters (_cleanup_resource).
        self._conditions: Dict[str, threading.Condition] = {}
        self._fence_counter = 0

    def acquire(
        self,
        resource_id: str,
        owner_id: str,
        lock_type: LockType = LockType.EXCLUSIVE,
        timeout: Optional[float] = None,
        blocking: bool = True
    ) -> Optional[DistributedLock]:
        """Acquire a lock on a resource.

        Args:
            resource_id: Resource to lock
            owner_id: Owner acquiring the lock
            lock_type: Type of lock (exclusive or shared)
            timeout: Seconds to wait. None = default timeout; 0 = a
                non-blocking try (same as blocking=False)
            blocking: If False, return None immediately when not available

        Returns:
            Lock object if acquired, None if a non-blocking try failed.
            Re-acquiring a held lock returns it; a SHARED -> EXCLUSIVE
            upgrade returns the lock with lock_type EXCLUSIVE, or None
            (non-blocking) / TimeoutError (blocking) if it cannot upgrade.
            The held SHARED lock is kept when an upgrade fails.

        Raises:
            ValueError: If timeout is negative
            TimeoutError: If blocking and timeout exceeded
        """
        timeout = timeout if timeout is not None else self.default_timeout
        if timeout < 0:
            raise ValueError("timeout must be >= 0")
        if timeout == 0:
            blocking = False
        deadline = time.monotonic() + timeout

        with self._lock:
            existing = self._get_owner_lock(resource_id, owner_id)
            upgrade = (existing is not None and existing.lock_type == LockType.SHARED
                       and lock_type == LockType.EXCLUSIVE)
            if existing is not None and not upgrade:
                return existing

            got = self._attempt(resource_id, owner_id, lock_type, existing, upgrade)
            if got is not None or not blocking:
                if got is None:
                    self._cleanup_resource(resource_id)
                return got

            request = LockRequest(
                request_id=str(uuid.uuid4()),
                resource_id=resource_id,
                lock_type=lock_type,
                requester_id=owner_id,
                requested_at=datetime.utcnow(),
                timeout_at=datetime.utcnow() + timedelta(seconds=timeout)
            )
            self._waiting.setdefault(resource_id, []).append(request)
            condition = self._conditions.get(resource_id)
            if condition is None:
                condition = threading.Condition(self._lock)
                self._conditions[resource_id] = condition

            try:
                while True:
                    got = self._attempt(resource_id, owner_id, lock_type, existing,
                                        upgrade)
                    if got is not None:
                        return got
                    if upgrade and self._get_owner_lock(resource_id, owner_id) is None:
                        raise TimeoutError(
                            f"Shared lock on {resource_id} lost while upgrading")
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        raise TimeoutError(
                            f"Lock acquisition timed out for {resource_id}")
                    # Poll at most every 0.5 s so expired locks are noticed.
                    condition.wait(timeout=min(remaining, 0.5))
            finally:
                self._remove_request(resource_id, request.request_id)
                self._cleanup_resource(resource_id)
                # Our departure may unblock someone queued behind us.
                self._notify_waiters(resource_id)

    def _attempt(
        self,
        resource_id: str,
        owner_id: str,
        lock_type: LockType,
        existing: Optional[DistributedLock],
        upgrade: bool
    ) -> Optional[DistributedLock]:
        """One acquisition or upgrade attempt (caller holds self._lock)."""
        if upgrade:
            self._cleanup_expired(resource_id)
            held = self._get_owner_lock(resource_id, owner_id)
            if held is not None and self._can_upgrade(resource_id, owner_id):
                held.lock_type = LockType.EXCLUSIVE
                held.fencing_token = self._next_token()
                return held
            return None
        return self._try_acquire(resource_id, owner_id, lock_type)

    def _next_token(self) -> int:
        self._fence_counter += 1
        return self._fence_counter

    def validate_fencing_token(self, resource_id: str, owner_id: str, token: int) -> bool:
        """Return True if owner currently holds resource with this token."""
        with self._lock:
            self._cleanup_expired(resource_id)
            held = self._get_owner_lock(resource_id, owner_id)
            return held is not None and held.fencing_token == token

    def _try_acquire(
        self,
        resource_id: str,
        owner_id: str,
        lock_type: LockType
    ) -> Optional[DistributedLock]:
        """Try to acquire lock immediately.

        Args:
            resource_id: Resource to lock
            owner_id: Owner ID
            lock_type: Lock type

        Returns:
            Lock if acquired, None otherwise
        """
        # Clean up expired locks first
        self._cleanup_expired(resource_id)

        current_locks = self._locks.get(resource_id, [])

        if lock_type == LockType.EXCLUSIVE:
            # Exclusive lock requires no existing locks
            if current_locks:
                return None
        else:
            # Shared lock requires no exclusive locks
            for lock in current_locks:
                if lock.lock_type == LockType.EXCLUSIVE:
                    return None

        # Check waiting queue (fairness)
        waiting = self._waiting.get(resource_id, [])
        if waiting:
            # Only acquire if we're first in queue
            if waiting[0].requester_id != owner_id:
                # A queued upgrade blocks everyone else
                if any(l.owner_id == waiting[0].requester_id for l in current_locks):
                    return None
                # Check if we can acquire shared with other shared waiters
                if lock_type == LockType.SHARED:
                    if waiting[0].lock_type == LockType.EXCLUSIVE:
                        return None
                else:
                    return None

        # Acquire the lock
        lock = DistributedLock(
            resource_id=resource_id,
            lock_type=lock_type,
            owner_id=owner_id,
            acquired_at=datetime.utcnow(),
            expires_at=datetime.utcnow() + timedelta(seconds=self.expiry_seconds),
            fencing_token=self._next_token()
        )

        if resource_id not in self._locks:
            self._locks[resource_id] = []
        self._locks[resource_id].append(lock)

        if owner_id not in self._owner_locks:
            self._owner_locks[owner_id] = set()
        self._owner_locks[owner_id].add(resource_id)

        return lock

    def release(self, resource_id: str, owner_id: str) -> bool:
        """Release a lock.

        Args:
            resource_id: Resource to unlock
            owner_id: Owner releasing the lock

        Returns:
            True if lock was released
        """
        with self._lock:
            locks = self._locks.get(resource_id, [])

            # Find and remove owner's lock
            for i, lock in enumerate(locks):
                if lock.owner_id == owner_id:
                    locks.pop(i)

                    # Clean up empty lists
                    if not locks:
                        del self._locks[resource_id]

                    # Update owner tracking
                    if owner_id in self._owner_locks:
                        self._owner_locks[owner_id].discard(resource_id)
                        if not self._owner_locks[owner_id]:
                            del self._owner_locks[owner_id]

                    # Notify waiters
                    self._notify_waiters(resource_id)
                    self._cleanup_resource(resource_id)

                    return True

            return False

    def release_all(self, owner_id: str) -> int:
        """Release all locks held by an owner.

        Args:
            owner_id: Owner whose locks to release

        Returns:
            Number of locks released
        """
        with self._lock:
            resources = self._owner_locks.get(owner_id, set()).copy()
            count = 0

            for resource_id in resources:
                if self.release(resource_id, owner_id):
                    count += 1

            return count

    def refresh(self, resource_id: str, owner_id: str) -> bool:
        """Refresh a lock's expiration time.

        Args:
            resource_id: Resource
            owner_id: Owner

        Returns:
            True if lock was refreshed
        """
        with self._lock:
            lock = self._get_owner_lock(resource_id, owner_id)
            if lock:
                lock.expires_at = datetime.utcnow() + timedelta(seconds=self.expiry_seconds)
                return True
            return False

    def is_locked(self, resource_id: str) -> bool:
        """Check if resource is locked.

        Args:
            resource_id: Resource to check

        Returns:
            True if resource has any locks
        """
        with self._lock:
            self._cleanup_expired(resource_id)
            return bool(self._locks.get(resource_id))

    def get_lock_info(self, resource_id: str) -> List[DistributedLock]:
        """Get information about locks on a resource.

        Args:
            resource_id: Resource

        Returns:
            List of active locks
        """
        with self._lock:
            self._cleanup_expired(resource_id)
            return self._locks.get(resource_id, []).copy()

    def get_owner_locks(self, owner_id: str) -> Set[str]:
        """Get resources locked by an owner.

        Args:
            owner_id: Owner

        Returns:
            Set of locked resource IDs
        """
        with self._lock:
            return self._owner_locks.get(owner_id, set()).copy()

    def _get_owner_lock(
        self,
        resource_id: str,
        owner_id: str
    ) -> Optional[DistributedLock]:
        """Get lock owned by specific owner."""
        locks = self._locks.get(resource_id, [])
        for lock in locks:
            if lock.owner_id == owner_id:
                return lock
        return None

    def _can_upgrade(self, resource_id: str, owner_id: str) -> bool:
        """Check if owner can upgrade shared to exclusive."""
        locks = self._locks.get(resource_id, [])
        # Can upgrade only if owner has the only lock
        return len(locks) == 1 and locks[0].owner_id == owner_id

    def _cleanup_expired(self, resource_id: str) -> None:
        """Remove expired locks for a resource."""
        locks = self._locks.get(resource_id, [])
        active_locks = [l for l in locks if not l.is_expired()]

        # Track removed owners
        removed_owners = set(l.owner_id for l in locks) - set(l.owner_id for l in active_locks)

        if len(active_locks) != len(locks):
            if active_locks:
                self._locks[resource_id] = active_locks
            else:
                del self._locks[resource_id]

            # Update owner tracking
            for owner_id in removed_owners:
                if owner_id in self._owner_locks:
                    self._owner_locks[owner_id].discard(resource_id)
                    if not self._owner_locks[owner_id]:
                        del self._owner_locks[owner_id]

    def _remove_request(self, resource_id: str, request_id: str) -> None:
        """Remove one request from the waiting queue."""
        waiting = [r for r in self._waiting.get(resource_id, [])
                   if r.request_id != request_id]
        if waiting:
            self._waiting[resource_id] = waiting
        else:
            self._waiting.pop(resource_id, None)

    def _cleanup_resource(self, resource_id: str) -> None:
        """Drop the condition of a resource with no locks and no waiters."""
        if not self._locks.get(resource_id) and not self._waiting.get(resource_id):
            self._conditions.pop(resource_id, None)

    def _remove_from_waiting(self, resource_id: str, owner_id: str) -> None:
        """Remove owner from waiting queue."""
        waiting = [r for r in self._waiting.get(resource_id, [])
                   if r.requester_id != owner_id]
        if waiting:
            self._waiting[resource_id] = waiting
        else:
            self._waiting.pop(resource_id, None)

    def _notify_waiters(self, resource_id: str) -> None:
        """Notify waiters that lock may be available."""
        cond = self._conditions.get(resource_id)
        if cond is not None:
            with cond:
                cond.notify_all()

    def detect_deadlock(self) -> List[List[str]]:
        """Detect potential deadlocks.

        Returns:
            List of cycles (owner IDs involved in deadlock)
        """
        # Build wait-for graph
        # owner_a waits for owner_b if owner_a is waiting for a resource held by owner_b
        wait_for: Dict[str, Set[str]] = {}

        with self._lock:
            for resource_id, waiting_list in self._waiting.items():
                locks = self._locks.get(resource_id, [])
                holders = {l.owner_id for l in locks}

                for request in waiting_list:
                    waiter = request.requester_id
                    if waiter not in wait_for:
                        wait_for[waiter] = set()
                    wait_for[waiter].update(holders - {waiter})

        # Find cycles using DFS
        cycles = []
        visited = set()
        rec_stack = set()
        path = []

        def dfs(node: str) -> bool:
            visited.add(node)
            rec_stack.add(node)
            path.append(node)

            for neighbor in wait_for.get(node, []):
                if neighbor not in visited:
                    if dfs(neighbor):
                        return True
                elif neighbor in rec_stack:
                    # Found cycle
                    cycle_start = path.index(neighbor)
                    cycles.append(path[cycle_start:])
                    return True

            path.pop()
            rec_stack.remove(node)
            return False

        for node in wait_for:
            if node not in visited:
                dfs(node)

        return cycles

    def lock(
        self,
        resource_id: str,
        owner_id: str,
        lock_type: LockType = LockType.EXCLUSIVE,
        timeout: Optional[int] = None
    ):
        """Context manager for acquiring and releasing locks.

        Args:
            resource_id: Resource to lock
            owner_id: Owner ID
            lock_type: Lock type
            timeout: Acquisition timeout

        Returns:
            Context manager
        """
        return _LockContext(self, resource_id, owner_id, lock_type, timeout)

    def get_stats(self) -> Dict[str, Any]:
        """Get lock manager statistics.

        Returns:
            Statistics dict
        """
        with self._lock:
            total_locks = sum(len(locks) for locks in self._locks.values())
            total_waiting = sum(len(reqs) for reqs in self._waiting.values())

            lock_types = {LockType.EXCLUSIVE.value: 0, LockType.SHARED.value: 0}
            for locks in self._locks.values():
                for lock in locks:
                    lock_types[lock.lock_type.value] += 1

            return {
                "locked_resources": len(self._locks),
                "total_locks": total_locks,
                "lock_types": lock_types,
                "waiting_requests": total_waiting,
                "unique_owners": len(self._owner_locks),
            }


class _LockContext:
    """Context manager for distributed locks."""

    def __init__(
        self,
        manager: DistributedLockManager,
        resource_id: str,
        owner_id: str,
        lock_type: LockType,
        timeout: Optional[int]
    ):
        self._manager = manager
        self._resource_id = resource_id
        self._owner_id = owner_id
        self._lock_type = lock_type
        self._timeout = timeout
        self._lock: Optional[DistributedLock] = None

    def __enter__(self) -> DistributedLock:
        self._lock = self._manager.acquire(
            self._resource_id,
            self._owner_id,
            self._lock_type,
            self._timeout
        )
        return self._lock

    def __exit__(self, exc_type, exc_val, exc_tb):
        if self._lock:
            self._manager.release(self._resource_id, self._owner_id)
        return False
