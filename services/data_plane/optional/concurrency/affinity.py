# Connection-Affinity Thread Pinning
# Phase 23 — Priority 14a
#
# Uses consistent hashing to pin connections to worker threads,
# improving cache locality and reducing lock contention.

import hashlib
import queue
import threading
import time
from typing import Any, Callable, Dict, List, Optional, Tuple


class ConnectionAffinityPool:
    """Thread pool with connection-affinity routing via consistent hashing.

    Each connection ID is consistently mapped to the same worker thread
    using MD5-based hashing with virtual nodes, ensuring cache-local
    execution and reducing cross-thread contention.

    Threading model: every worker owns one dedicated daemon thread (started
    lazily on first ``execute_on_worker``) fed by a FIFO queue, so operations
    for one connection run sequentially on the same OS thread.  The caller
    blocks until the result is ready.  A call made from inside a worker
    thread targeting that same worker runs inline (avoids self-deadlock).
    More generally, the chain of workers a logical call passes through is
    tracked in thread-local state; any nested call targeting a worker already
    in the chain (A->B->A) runs inline instead of blocking forever.  An
    optional ``timeout`` bounds the wait.  After ``shutdown()`` calls raise
    ``RuntimeError``.

    Health: ``mark_unhealthy`` removes a worker from routing without removing
    its ring slots; keys walk clockwise to the next healthy worker and return
    to their original worker after ``mark_healthy``.

    Args:
        num_workers: Number of worker threads in the pool.
        virtual_nodes: Virtual nodes per worker for consistent hashing.
    """

    def __init__(self, num_workers: int = 4, virtual_nodes: int = 64):
        self._num_workers = num_workers
        self._virtual_nodes = virtual_nodes
        self._lock = threading.Lock()

        # Worker metadata: worker_id -> stats
        self._workers: Dict[str, Dict[str, Any]] = {}
        # Consistent hash ring: sorted list of (hash_value, worker_id)
        self._ring: List[Tuple[int, str]] = []

        # Per-worker stats
        self._worker_stats: Dict[str, Dict[str, Any]] = {}
        # Unhealthy worker ids (skipped by routing)
        self._unhealthy: set = set()
        # Dedicated threads: worker_id -> (thread, queue)
        self._threads: Dict[str, Tuple[threading.Thread, "queue.Queue"]] = {}
        self._closed = False
        # Per-thread chain of worker ids the current logical call runs under
        self._local = threading.local()

        # Initialize workers
        for i in range(num_workers):
            wid = f"worker_{i}"
            self.add_worker(wid)

    # -- worker management -------------------------------------------------

    def add_worker(self, worker_id: str) -> None:
        """Add a worker to the pool and update the hash ring.

        Args:
            worker_id: Unique worker identifier.
        """
        with self._lock:
            if worker_id in self._workers:
                return
            self._workers[worker_id] = {'active': True}
            self._worker_stats[worker_id] = {
                'operations': 0,
                'total_latency_ms': 0.0,
                'connections_routed': 0,
            }
            for vn in range(self._virtual_nodes):
                key = f"{worker_id}:{vn}"
                h = self._hash(key)
                self._ring.append((h, worker_id))
            self._ring.sort(key=lambda x: x[0])

    def remove_worker(self, worker_id: str) -> bool:
        """Remove a worker from the pool and redistribute its hash slots.

        Args:
            worker_id: Worker to remove.

        Returns:
            True if worker was removed.
        """
        with self._lock:
            if worker_id not in self._workers:
                return False
            del self._workers[worker_id]
            self._worker_stats.pop(worker_id, None)
            self._unhealthy.discard(worker_id)
            self._ring = [(h, w) for h, w in self._ring if w != worker_id]
            entry = self._threads.pop(worker_id, None)
            if entry is not None:
                # Enqueue the sentinel under the lock that execute_on_worker
                # holds while enqueuing, so no operation lands after it.
                entry[1].put(None)  # stop after draining queued work
        return True

    def mark_unhealthy(self, worker_id: str) -> bool:
        """Exclude a worker from routing; its keys fail over along the ring.

        Returns:
            True if the worker exists.
        """
        with self._lock:
            if worker_id not in self._workers:
                return False
            self._unhealthy.add(worker_id)
            return True

    def mark_healthy(self, worker_id: str) -> bool:
        """Return a worker to routing; its original keys route back to it.

        Returns:
            True if the worker exists.
        """
        with self._lock:
            if worker_id not in self._workers:
                return False
            self._unhealthy.discard(worker_id)
            return True

    def is_healthy(self, worker_id: str) -> bool:
        """Return True if the worker exists and is healthy."""
        with self._lock:
            return worker_id in self._workers and worker_id not in self._unhealthy

    # -- routing -----------------------------------------------------------

    def route(self, connection_id: str) -> str:
        """Route a connection to a worker using consistent hashing.

        Args:
            connection_id: Unique connection identifier.

        Returns:
            Worker ID that should handle this connection.

        Raises:
            ValueError: If no workers are available.
        """
        with self._lock:
            return self._route_locked(connection_id)

    def _route_locked(self, connection_id: str) -> str:
        """Route under ``self._lock`` (caller holds it)."""
        if not self._ring:
            raise ValueError("No workers available")
        h = self._hash(connection_id)
        lo, hi = 0, len(self._ring)
        while lo < hi:
            mid = (lo + hi) // 2
            if self._ring[mid][0] < h:
                lo = mid + 1
            else:
                hi = mid
        n = len(self._ring)
        worker_id = None
        for step in range(n):
            cand = self._ring[(lo + step) % n][1]
            if cand not in self._unhealthy:
                worker_id = cand
                break
        if worker_id is None:
            raise ValueError("No healthy workers available")
        self._worker_stats[worker_id]['connections_routed'] += 1
        return worker_id

    def execute_on_worker(self, connection_id: str,
                          operation: Callable[[], Any],
                          timeout: Optional[float] = None) -> Any:
        """Route to the affinity worker and execute the operation.

        Args:
            connection_id: Connection identifier for routing.
            operation: Callable to execute on the worker's dedicated thread.
            timeout: Optional seconds to wait for the result.

        Returns:
            Result of the operation (exceptions are re-raised in the caller).

        Raises:
            RuntimeError: If the pool has been shut down.
            TimeoutError: If ``timeout`` elapses before the result is ready
                (the operation may still run later).
        """
        chain: Tuple[str, ...] = getattr(self._local, 'chain', ())
        with self._lock:
            if self._closed:
                raise RuntimeError("ConnectionAffinityPool is shut down")
            # Route and look up/start the queue under one lock so a
            # concurrent remove_worker cannot orphan a freshly started thread.
            worker_id = self._route_locked(connection_id)
            q = None if worker_id in chain else self._get_queue_locked(worker_id)
            done = threading.Event()
            box: Dict[str, Any] = {}
            if q is not None:
                # Enqueue under the same lock remove_worker/shutdown use for
                # the stop sentinel, so the operation always precedes it and
                # is never lost (queues are unbounded; put never blocks).
                q.put((operation, done, box, chain + (worker_id,)))
        start = time.monotonic()
        try:
            if q is None:  # re-entrant: worker already in this call chain
                return operation()
            if not done.wait(timeout):
                raise TimeoutError(
                    f"operation on {worker_id} did not finish within {timeout}s")
            if 'error' in box:
                raise box['error']
            return box.get('result')
        finally:
            elapsed_ms = (time.monotonic() - start) * 1000
            with self._lock:
                stats = self._worker_stats.get(worker_id)
                if stats:
                    stats['operations'] += 1
                    stats['total_latency_ms'] += elapsed_ms

    # -- stats -------------------------------------------------------------

    def get_worker_stats(self, worker_id: str) -> Optional[Dict[str, Any]]:
        """Get statistics for a specific worker."""
        with self._lock:
            stats = self._worker_stats.get(worker_id)
            if stats is None:
                return None
            ops = stats['operations']
            return {
                **stats,
                'avg_latency_ms': (stats['total_latency_ms'] / ops
                                   if ops > 0 else 0.0),
            }

    def get_all_stats(self) -> Dict[str, Dict[str, Any]]:
        """Get statistics for all workers."""
        with self._lock:
            result = {}
            for wid in self._workers:
                stats = self._worker_stats.get(wid, {})
                ops = stats.get('operations', 0)
                result[wid] = {
                    **stats,
                    'avg_latency_ms': (stats.get('total_latency_ms', 0) / ops
                                       if ops > 0 else 0.0),
                }
            return result

    def get_worker_count(self) -> int:
        """Return the number of active workers."""
        with self._lock:
            return len(self._workers)

    def shutdown(self) -> None:
        """Stop all worker threads after they drain queued work."""
        with self._lock:
            self._closed = True
            entries = list(self._threads.values())
            self._threads.clear()
            for t, q in entries:
                q.put(None)  # under the lock: no op can be enqueued after it
        for t, q in entries:
            if t is not threading.current_thread():
                t.join(timeout=5)

    # -- private -----------------------------------------------------------

    @staticmethod
    def _hash(key: str) -> int:
        """Compute a consistent hash for a key using MD5."""
        return int(hashlib.md5(key.encode()).hexdigest(), 16)

    def _get_queue_locked(self, worker_id: str) -> "queue.Queue":
        """Return the worker's task queue, starting its thread lazily.

        Caller holds ``self._lock`` and has verified the worker exists.
        """
        entry = self._threads.get(worker_id)
        if entry is None:
            q: "queue.Queue" = queue.Queue()
            t = threading.Thread(target=self._worker_loop, args=(q,),
                                 name=f"affinity-{worker_id}", daemon=True)
            entry = (t, q)
            self._threads[worker_id] = entry
            t.start()
        return entry[1]

    def _worker_loop(self, q: "queue.Queue") -> None:
        """Run queued operations until a None sentinel arrives."""
        while True:
            item = q.get()
            if item is None:
                return
            op, done, box, chain = item
            self._local.chain = chain
            try:
                box['result'] = op()
            except BaseException as e:  # re-raised in caller
                box['error'] = e
            finally:
                self._local.chain = ()
                done.set()
