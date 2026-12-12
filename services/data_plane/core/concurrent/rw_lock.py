"""
Read-Write Lock Implementation

Provides a lock that allows multiple concurrent readers or a single writer.
Writers have priority to prevent starvation.
"""

import threading
from typing import Optional


class ReadWriteLock:
    """
    A read-write lock allowing multiple readers or a single writer.

    This implementation uses writer-preference to prevent writer starvation.
    When a writer is waiting, new readers will block until the writer completes.

    Usage:
        rw_lock = ReadWriteLock()

        # For reading
        rw_lock.acquire_read()
        try:
            # read operations
        finally:
            rw_lock.release_read()

        # For writing
        rw_lock.acquire_write()
        try:
            # write operations
        finally:
            rw_lock.release_write()

    Or use context managers:
        with ReadLockContext(rw_lock):
            # read operations

        with WriteLockContext(rw_lock):
            # write operations
    """

    def __init__(self):
        self._cond = threading.Condition(threading.Lock())
        self._readers = 0        # active reader count
        self._writer = False     # a writer currently holds the lock
        self._writers_waiting = 0  # writers waiting to acquire
        self._writer_thread = None
        self._writer_reads = 0   # re-entrant reads by the write-lock holder
        self._reader_threads: dict = {}  # thread id -> normal reads held

    def _check_invariants(self) -> None:
        """Counters must never go negative or disagree (call under _cond)."""
        if (self._readers < 0 or self._writer_reads < 0 or self._writers_waiting < 0
                or self._readers != sum(self._reader_threads.values())
                or (self._writer_reads and not self._writer)):
            raise RuntimeError(
                f"ReadWriteLock invariant violated: readers={self._readers} "
                f"writer_reads={self._writer_reads} waiting={self._writers_waiting}")

    def _add_reads(self, tid: int, n: int) -> None:
        if n:
            self._readers += n
            self._reader_threads[tid] = self._reader_threads.get(tid, 0) + n

    def acquire_read(self, timeout=None):
        """Acquire the read lock, blocking while a writer holds or is waiting."""
        deadline = None
        if timeout is not None:
            import time as _time
            deadline = _time.monotonic() + timeout

        tid = threading.get_ident()
        with self._cond:
            if self._writer and self._writer_thread == tid:
                # The write-lock holder may read its own table (e.g. a DML
                # predicate subquery); only that thread passes.
                self._writer_reads += 1
                return True
            while self._writer or (self._writers_waiting > 0 and tid not in self._reader_threads):
                if deadline is not None:
                    import time as _time
                    remaining = deadline - _time.monotonic()
                    if remaining <= 0:
                        return False
                    self._cond.wait(remaining)
                else:
                    self._cond.wait()
            self._add_reads(tid, 1)
        return True

    def release_read(self):
        """Release the read lock.

        Raises:
            RuntimeError: if this thread holds no read lock.
        """
        tid = threading.get_ident()
        with self._cond:
            if self._writer_reads > 0 and self._writer_thread == tid:
                self._writer_reads -= 1
                return
            held = self._reader_threads.get(tid, 0)
            if held <= 0:
                raise RuntimeError("release_read: this thread holds no read lock")
            if held == 1:
                del self._reader_threads[tid]
            else:
                self._reader_threads[tid] = held - 1
            self._readers -= 1
            self._check_invariants()
            if self._readers == 0:
                self._cond.notify_all()

    def acquire_write(self, timeout=None):
        """Acquire the write lock exclusively.

        Raises:
            RuntimeError: if this thread already holds a read lock (upgrade is
                not supported: two upgraders would deadlock) or the write lock.
        """
        deadline = None
        if timeout is not None:
            import time as _time
            deadline = _time.monotonic() + timeout

        tid = threading.get_ident()
        with self._cond:
            if self._reader_threads.get(tid):
                raise RuntimeError("lock upgrade not supported: release the read lock first")
            if self._writer and self._writer_thread == tid:
                raise RuntimeError("write lock is not re-entrant; use ReentrantReadWriteLock")
            self._writers_waiting += 1
            try:
                while self._writer or self._readers > 0:
                    if deadline is not None:
                        import time as _time
                        remaining = deadline - _time.monotonic()
                        if remaining <= 0:
                            return False
                        self._cond.wait(remaining)
                    else:
                        self._cond.wait()
                self._writer = True
                self._writer_thread = tid
            finally:
                self._writers_waiting -= 1
                if not self._writer or self._writer_thread != tid:
                    self._cond.notify_all()  # readers blocked on our waiting
        return True

    def _end_write(self, tid: int, extra_reads: int = 0) -> None:
        """Drop write ownership; outstanding writer reads become normal reads."""
        self._add_reads(tid, self._writer_reads + extra_reads)
        self._writer_reads = 0
        self._writer = False
        self._writer_thread = None
        self._check_invariants()
        self._cond.notify_all()

    def release_write(self):
        """Release the write lock.

        Re-entrant reads taken while writing stay held as normal reads by this
        thread and must still be released with ``release_read``.

        Raises:
            RuntimeError: if this thread does not hold the write lock.
        """
        tid = threading.get_ident()
        with self._cond:
            if not self._writer or self._writer_thread != tid:
                raise RuntimeError("release_write: this thread does not hold the write lock")
            self._end_write(tid)

    def is_read_locked(self):
        with self._cond:
            return self._readers > 0

    def is_write_locked(self):
        with self._cond:
            return self._writer

    def reader_count(self):
        with self._cond:
            return self._readers

    def upgrade_to_write(self, timeout=None):
        """Release one read and acquire the write lock (not atomic)."""
        self.release_read()
        return self.acquire_write(timeout)

    def downgrade_to_read(self):
        """Atomically turn the held write lock into a read lock."""
        tid = threading.get_ident()
        with self._cond:
            if not self._writer or self._writer_thread != tid:
                raise RuntimeError("downgrade_to_read: this thread does not hold the write lock")
            self._end_write(tid, extra_reads=1)


class ReadLockContext:
    """Context manager for read lock."""

    def __init__(self, rw_lock: ReadWriteLock, timeout: Optional[float] = None):
        self._lock = rw_lock
        self._timeout = timeout
        self._acquired = False

    def __enter__(self) -> 'ReadLockContext':
        self._acquired = self._lock.acquire_read(self._timeout)
        if not self._acquired:
            raise TimeoutError("Failed to acquire read lock")
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        if self._acquired:
            self._lock.release_read()
        return False


class WriteLockContext:
    """Context manager for write lock."""

    def __init__(self, rw_lock: ReadWriteLock, timeout: Optional[float] = None):
        self._lock = rw_lock
        self._timeout = timeout
        self._acquired = False

    def __enter__(self) -> 'WriteLockContext':
        self._acquired = self._lock.acquire_write(self._timeout)
        if not self._acquired:
            raise TimeoutError("Failed to acquire write lock")
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        if self._acquired:
            self._lock.release_write()
        return False


class ReentrantReadWriteLock(ReadWriteLock):
    """
    A reentrant read-write lock.

    Allows the same thread to acquire the lock multiple times.
    The lock must be released the same number of times it was acquired.
    """

    def __init__(self):
        super().__init__()
        self._reader_counts: dict = {}  # thread_id -> count
        self._writer_count = 0

    def acquire_read(self, timeout: Optional[float] = None) -> bool:
        thread_id = threading.current_thread().ident

        with self._cond:
            # Allow reentrant read if already holding read lock
            if thread_id in self._reader_counts:
                self._reader_counts[thread_id] += 1
                return True

            # Allow read if we hold the write lock (downgrade)
            if self._writer_thread == thread_id:
                self._reader_counts[thread_id] = 1
                self._add_reads(thread_id, 1)
                return True

        # Otherwise, normal acquire
        result = super().acquire_read(timeout)
        if result:
            with self._cond:
                self._reader_counts[thread_id] = self._reader_counts.get(thread_id, 0) + 1
        return result

    def release_read(self) -> None:
        thread_id = threading.current_thread().ident

        with self._cond:
            if thread_id not in self._reader_counts:
                raise RuntimeError("Cannot release: no read lock held by this thread")

            self._reader_counts[thread_id] -= 1
            if self._reader_counts[thread_id] == 0:
                del self._reader_counts[thread_id]
                self._reader_threads.pop(thread_id, None)
                self._readers -= 1
                self._check_invariants()
                if self._readers == 0:
                    self._cond.notify_all()

    def acquire_write(self, timeout: Optional[float] = None) -> bool:
        thread_id = threading.current_thread().ident

        with self._cond:
            # Allow reentrant write if already holding write lock
            if self._writer_thread == thread_id:
                self._writer_count += 1
                return True
            if thread_id in self._reader_counts:
                raise RuntimeError("lock upgrade not supported: release the read lock first")

        # Otherwise, normal acquire
        result = super().acquire_write(timeout)
        if result:
            with self._cond:
                self._writer_count = 1
        return result

    def release_write(self) -> None:
        thread_id = threading.current_thread().ident

        with self._cond:
            if self._writer_thread != thread_id:
                raise RuntimeError("Cannot release: no write lock held by this thread")

            self._writer_count -= 1
            if self._writer_count == 0:
                self._end_write(thread_id)
