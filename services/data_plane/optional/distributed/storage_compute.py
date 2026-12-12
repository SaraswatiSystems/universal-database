# Storage-Compute Separation
# Phase 23 — Priority 16b
#
# Decouples storage from compute, allowing independent scaling.
# Storage nodes hold data; compute workers fetch and process.

import threading
import time
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Optional, Set


@dataclass
class StorageNode:
    """A storage node holding table data."""
    node_id: str
    tables: Set[str] = field(default_factory=set)
    data: Dict[str, List[Dict[str, Any]]] = field(default_factory=dict)
    stats: Dict[str, int] = field(default_factory=lambda: {
        'reads': 0, 'writes': 0, 'bytes_served': 0,
    })


@dataclass
class ComputeWorker:
    """A compute worker that processes queries."""
    worker_id: str
    active: bool = True
    stats: Dict[str, Any] = field(default_factory=lambda: {
        'queries_processed': 0, 'total_latency_ms': 0.0,
    })


class StorageNodeRemovalError(RuntimeError):
    """Raised when removing a storage node would lose table data."""


class TableUnavailableError(LookupError):
    """Raised when a stored table has no readable replica left."""


class StorageLayer:
    """Manages storage nodes and data placement.

    Provides a unified interface for reading and writing data across
    multiple storage nodes with replication support.

    Args:
        replication_factor: Number of copies per table.
    """

    def __init__(self, replication_factor: int = 1):
        self._replication_factor = replication_factor
        self._nodes: Dict[str, StorageNode] = {}
        self._table_placement: Dict[str, List[str]] = {}
        self._lock = threading.RLock()

    def add_node(self, node_id: str) -> None:
        """Add a storage node."""
        with self._lock:
            if node_id not in self._nodes:
                self._nodes[node_id] = StorageNode(node_id=node_id)

    def remove_node(self, node_id: str, reachable: bool = True) -> bool:
        """Remove a storage node, re-replicating its tables first.

        Every table the node holds is copied onto remaining nodes until it
        is back at ``min(replication_factor, remaining node count)`` copies
        (and at least one). If that is impossible, the removal is refused
        and nothing changes.

        Args:
            node_id: Node to remove.
            reachable: False if the node's data cannot be read (e.g. it
                crashed); then only other replicas can serve as a source.

        Returns:
            True if removed, False if the node does not exist.

        Raises:
            StorageNodeRemovalError: if a table would lose its last copy
                (no other node to copy to, or the only copy is unreachable).
        """
        with self._lock:
            if node_id not in self._nodes:
                return False
            remaining = [n for n in self._nodes if n != node_id]
            target_rf = max(1, min(self._replication_factor, len(remaining)))

            # Plan everything before mutating so a refusal changes nothing.
            plan: Dict[str, List[str]] = {}
            sources: Dict[str, str] = {}
            for table, placement in self._table_placement.items():
                if node_id not in placement:
                    continue
                survivors = [n for n in placement
                             if n != node_id and n in self._nodes
                             and table in self._nodes[n].data]
                if survivors:
                    sources[table] = survivors[0]
                elif reachable and table in self._nodes[node_id].data:
                    sources[table] = node_id
                else:
                    raise StorageNodeRemovalError(
                        f"Cannot remove node '{node_id}': it holds the only "
                        f"copy of table '{table}' and is unreachable")
                candidates = [n for n in remaining if n not in survivors]
                needed = target_rf - len(survivors)
                if needed > len(candidates) or (not survivors and not remaining):
                    raise StorageNodeRemovalError(
                        f"Cannot remove node '{node_id}': not enough nodes "
                        f"to keep table '{table}' at its replication factor")
                plan[table] = survivors + candidates[:max(0, needed)]

            for table, new_placement in plan.items():
                rows = self._nodes[sources[table]].data[table]
                for nid in new_placement:
                    node = self._nodes[nid]
                    if table not in node.data:
                        node.data[table] = [dict(r) for r in rows]
                        node.tables.add(table)
                        node.stats['writes'] += 1
                self._table_placement[table] = new_placement
            del self._nodes[node_id]
            return True

    def store_table(self, table_name: str,
                    data: List[Dict[str, Any]]) -> List[str]:
        """Store a table's data across storage nodes.

        Args:
            table_name: Table name.
            data: Row data to store.

        Returns:
            List of node IDs where data was placed.
        """
        with self._lock:
            node_ids = list(self._nodes.keys())
            if not node_ids:
                raise ValueError("No storage nodes available")

            # Select nodes for placement
            count = min(self._replication_factor, len(node_ids))
            placement = node_ids[:count]

            for nid in placement:
                node = self._nodes[nid]
                node.data[table_name] = [dict(r) for r in data]
                node.tables.add(table_name)
                node.stats['writes'] += 1

            self._table_placement[table_name] = placement
            return placement

    def read_table(self, table_name: str) -> List[Dict[str, Any]]:
        """Read table data from a storage node.

        Reads from the first available node holding the table.

        Args:
            table_name: Table to read.

        Returns:
            List of row dicts (empty only if the table was never stored or
            was stored empty).

        Raises:
            TableUnavailableError: if the table was stored but no replica
                remains readable.
        """
        with self._lock:
            if table_name not in self._table_placement:
                return []
            nodes = self._table_placement[table_name]
            for nid in nodes:
                node = self._nodes.get(nid)
                if node and table_name in node.data:
                    node.stats['reads'] += 1
                    return [dict(r) for r in node.data[table_name]]
            raise TableUnavailableError(
                f"Table '{table_name}' has no readable replica "
                f"(placement: {nodes})")

    def get_placement(self, table_name: str) -> List[str]:
        """Get node IDs where a table is stored."""
        with self._lock:
            return list(self._table_placement.get(table_name, []))

    def get_node_stats(self) -> Dict[str, Dict[str, Any]]:
        """Get statistics for all storage nodes."""
        with self._lock:
            return {
                nid: {
                    'tables': list(node.tables),
                    'table_count': len(node.tables),
                    **node.stats,
                }
                for nid, node in self._nodes.items()
            }


class ComputePool:
    """Manages compute workers that process queries.

    Workers are stateless — they fetch data from StorageLayer on demand.

    Args:
        storage: The StorageLayer to fetch data from.
        num_workers: Number of compute workers.
    """

    def __init__(self, storage: StorageLayer, num_workers: int = 4):
        self._storage = storage
        self._workers: Dict[str, ComputeWorker] = {}
        self._lock = threading.Lock()
        self._round_robin = 0

        for i in range(num_workers):
            wid = f"compute_{i}"
            self._workers[wid] = ComputeWorker(worker_id=wid)

    def add_worker(self, worker_id: str) -> None:
        """Add a compute worker."""
        with self._lock:
            if worker_id not in self._workers:
                self._workers[worker_id] = ComputeWorker(worker_id=worker_id)

    def remove_worker(self, worker_id: str) -> bool:
        """Remove a compute worker."""
        with self._lock:
            if worker_id in self._workers:
                del self._workers[worker_id]
                return True
            return False

    def execute_query(self, table_name: str,
                      operation: Callable[[List[Dict[str, Any]]], List[Dict[str, Any]]],
                      ) -> Dict[str, Any]:
        """Execute a query on a compute worker.

        The worker fetches data from storage, applies the operation,
        and returns results.

        Args:
            table_name: Table to query.
            operation: Function that takes rows and returns processed rows.

        Returns:
            Dict with 'rows', 'row_count', 'worker_id', 'elapsed_ms'.
        """
        worker = self._select_worker()
        start = time.monotonic()

        # Fetch from storage
        data = self._storage.read_table(table_name)

        # Process
        result = operation(data)

        elapsed = (time.monotonic() - start) * 1000
        with self._lock:
            worker.stats['queries_processed'] += 1
            worker.stats['total_latency_ms'] += elapsed

        return {
            'rows': result,
            'row_count': len(result),
            'worker_id': worker.worker_id,
            'elapsed_ms': round(elapsed, 2),
        }

    def get_worker_stats(self) -> Dict[str, Dict[str, Any]]:
        """Get statistics for all compute workers."""
        with self._lock:
            result = {}
            for wid, w in self._workers.items():
                ops = w.stats['queries_processed']
                result[wid] = {
                    **w.stats,
                    'avg_latency_ms': (w.stats['total_latency_ms'] / ops
                                       if ops > 0 else 0.0),
                }
            return result

    def _select_worker(self) -> ComputeWorker:
        """Select next worker via round-robin."""
        with self._lock:
            workers = [w for w in self._workers.values() if w.active]
            if not workers:
                raise ValueError("No active compute workers")
            worker = workers[self._round_robin % len(workers)]
            self._round_robin += 1
            return worker


class StorageComputeCoordinator:
    """Coordinates storage and compute layers.

    Provides a unified interface for storing data and executing queries
    with independent scaling of storage and compute resources.

    Args:
        storage_nodes: Number of initial storage nodes.
        compute_workers: Number of initial compute workers.
        replication_factor: Number of data copies.
    """

    def __init__(self, storage_nodes: int = 2,
                 compute_workers: int = 4,
                 replication_factor: int = 1):
        self._storage = StorageLayer(replication_factor=replication_factor)
        for i in range(storage_nodes):
            self._storage.add_node(f"storage_{i}")

        self._compute = ComputePool(self._storage, num_workers=compute_workers)

    @property
    def storage(self) -> StorageLayer:
        return self._storage

    @property
    def compute(self) -> ComputePool:
        return self._compute

    def store(self, table_name: str,
              data: List[Dict[str, Any]]) -> List[str]:
        """Store table data."""
        return self._storage.store_table(table_name, data)

    def query(self, table_name: str,
              operation: Callable[[List[Dict[str, Any]]], List[Dict[str, Any]]],
              ) -> Dict[str, Any]:
        """Execute a query via the compute pool."""
        return self._compute.execute_query(table_name, operation)

    def scale_compute(self, count: int) -> None:
        """Scale compute workers to the desired count."""
        current = len(self._compute._workers)
        if count > current:
            for i in range(current, count):
                self._compute.add_worker(f"compute_{i}")
        elif count < current:
            workers = list(self._compute._workers.keys())
            for wid in workers[count:]:
                self._compute.remove_worker(wid)

    def scale_storage(self, count: int) -> None:
        """Scale storage nodes to the desired count."""
        current = len(self._storage._nodes)
        if count > current:
            for i in range(current, count):
                self._storage.add_node(f"storage_{i}")

    def get_stats(self) -> Dict[str, Any]:
        """Get combined storage and compute statistics."""
        return {
            'storage': self._storage.get_node_stats(),
            'compute': self._compute.get_worker_stats(),
        }
