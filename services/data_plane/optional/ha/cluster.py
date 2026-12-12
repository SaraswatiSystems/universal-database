"""
Cluster Management - Phase 18

Handles cluster membership, health monitoring, and failover coordination.
"""

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Callable, Set, Tuple
from datetime import datetime, timedelta
import threading
import time
import logging

from .interface import (
    IClusterManager,
    IFailoverManager,
    IHealthChecker,
    NodeInfo,
    NodeRole,
    NodeState,
    ClusterConfig,
    MembershipChangePhase,
    MembershipChange,
    Snapshot,
)

logger = logging.getLogger(__name__)

# AUD10-14: add_node input limits.
MAX_NODE_ID_LEN = 128
MAX_ADDRESS_LEN = 512
MAX_CLUSTER_NODES = 1000


@dataclass
class FailoverEvent:
    """Record of a failover event."""
    timestamp: datetime
    old_leader: Optional[str]
    new_leader: str
    reason: str
    duration_ms: float
    epoch: int = 0


class _DepthTrackedRLock:
    """RLock that tracks per-thread hold depth without CPython internals.

    HA-DEFER-F1: replaces ``RLock._is_owned()`` with a ``threading.local``
    depth counter updated around every acquire and release.
    """

    def __init__(self) -> None:
        self._rlock = threading.RLock()
        self._local = threading.local()
        # Called (outside the lock) when a thread's depth drops to 0, so
        # callbacks queued under an external ``with lock:`` still drain.
        self.on_fully_released: Any = None

    def _depth(self) -> int:
        return getattr(self._local, 'depth', 0)

    def acquire(self, blocking: bool = True, timeout: float = -1) -> bool:
        """Acquire the lock; increments this thread's depth on success."""
        ok = self._rlock.acquire(blocking, timeout)
        if ok:
            self._local.depth = self._depth() + 1
        return ok

    def release(self) -> None:
        """Release the lock; decrements this thread's depth."""
        if self._depth() <= 0:
            raise RuntimeError("cannot release un-acquired lock")
        self._rlock.release()
        self._local.depth = self._depth() - 1
        if self._local.depth == 0 and self.on_fully_released is not None:
            self.on_fully_released()

    def held_by_current_thread(self) -> bool:
        """True if the calling thread holds the lock at any depth."""
        return self._depth() > 0

    def __enter__(self) -> bool:
        return self.acquire()

    def __exit__(self, *exc: Any) -> None:
        self.release()


class ClusterManager(IClusterManager):
    """
    Manages cluster membership and node information.

    Tracks all nodes in the cluster and their health states.
    """

    def __init__(self, config: ClusterConfig):
        self._config = config
        self._nodes: Dict[str, NodeInfo] = dict(config.nodes)
        self._lock = _DepthTrackedRLock()
        # Leadership fencing epoch. Monotonic; may later be fed a Raft term.
        self._epoch: int = 0
        # AUD23-HA-3: (old members, new members) while a joint-consensus
        # membership change is in progress, else None.
        self._joint: Optional[Tuple[frozenset, frozenset]] = None

        # Membership change callbacks
        self._join_callbacks: List[Callable[[NodeInfo], None]] = []
        self._leave_callbacks: List[Callable[[str], None]] = []
        # Called (under self._lock) when the removed node was the leader.
        self._leader_removed_callbacks: List[Callable[[str], None]] = []
        # AUD10-17: join/leave/failover callbacks are queued under the lock
        # and run after the outermost holder releases it.
        self._deferred_lock = threading.Lock()
        # HA-DEFER-F1: entries are tagged with the queuing thread's ident so
        # a thread only ever runs its own callbacks.
        self._deferred: List[Tuple[int, Callable[..., Any], tuple, str]] = []
        self._lock.on_fully_released = self._run_deferred

    def _defer(self, callback: Callable[..., Any], args: tuple, kind: str) -> None:
        """Queue a callback to run once this thread releases the cluster lock."""
        with self._deferred_lock:
            self._deferred.append((threading.get_ident(), callback, args, kind))

    def _run_deferred(self) -> None:
        """Run this thread's queued callbacks if it no longer holds the lock."""
        if self._lock.held_by_current_thread():
            return
        me = threading.get_ident()
        while True:
            with self._deferred_lock:
                idx = next((i for i, e in enumerate(self._deferred)
                            if e[0] == me), None)
                if idx is None:
                    return
                _, callback, args, kind = self._deferred.pop(idx)
            try:
                callback(*args)
            except Exception as e:
                logger.error(f"{kind} callback error: {type(e).__name__}")

    @staticmethod
    def _validate_node_args(node_id: Any, address: Any, port: Any) -> None:
        """Validate add_node arguments; messages never echo the input."""
        if not isinstance(node_id, str) or not node_id:
            raise ValueError("node_id must be a non-empty str")
        if len(node_id) > MAX_NODE_ID_LEN:
            raise ValueError(
                f"node_id must be at most {MAX_NODE_ID_LEN} characters")
        if not node_id.isprintable():
            raise ValueError("node_id must contain only printable characters")
        if not isinstance(address, str):
            raise ValueError("address must be a str")
        if len(address) > MAX_ADDRESS_LEN:
            raise ValueError(
                f"address must be at most {MAX_ADDRESS_LEN} characters")
        if isinstance(port, bool) or not isinstance(port, int):
            raise ValueError("port must be an int")
        if not 1 <= port <= 65535:
            raise ValueError("port must be between 1 and 65535")

    @property
    def lock(self) -> "_DepthTrackedRLock":
        """The single membership lock; failover holds it for its whole step."""
        return self._lock

    def register_leader_removed_callback(
        self, callback: Callable[[str], None]
    ) -> None:
        """Register a callback run under the cluster lock when the leader is removed."""
        self._leader_removed_callbacks.append(callback)

    def add_node(self, node_id: str, address: str, port: int) -> bool:
        """Add a node to the cluster.

        Raises:
            ValueError: Invalid node_id/address/port, or the cluster already
                has MAX_CLUSTER_NODES nodes. Messages do not echo the input.
        """
        self._validate_node_args(node_id, address, port)
        try:
            return self._add_node_locked(node_id, address, port)
        finally:
            self._run_deferred()

    def _add_node_locked(self, node_id: str, address: str, port: int) -> bool:
        with self._lock:
            if node_id in self._nodes:
                return False
            if len(self._nodes) >= MAX_CLUSTER_NODES:
                raise ValueError(
                    f"cluster is full ({MAX_CLUSTER_NODES} nodes)")

            node = NodeInfo(
                node_id=node_id,
                address=address,
                port=port,
                role=NodeRole.FOLLOWER,
                state=NodeState.HEALTHY,
                last_heartbeat=datetime.now()
            )
            self._nodes[node_id] = node
            self._config.nodes[node_id] = node

            # Notify callbacks after the lock is released (AUD10-17)
            for callback in list(self._join_callbacks):
                self._defer(callback, (node,), "Join")

            return True

    def remove_node(self, node_id: str) -> bool:
        """Remove a node from the cluster."""
        try:
            return self._remove_node_locked(node_id)
        finally:
            self._run_deferred()

    def _remove_node_locked(self, node_id: str) -> bool:
        with self._lock:
            if node_id not in self._nodes:
                return False

            was_leader = self._nodes[node_id].role == NodeRole.LEADER
            del self._nodes[node_id]
            if node_id in self._config.nodes:
                del self._config.nodes[node_id]

            if was_leader:
                for callback in self._leader_removed_callbacks:
                    try:
                        callback(node_id)
                    except Exception as e:
                        logger.error(f"Leader-removed callback error: {e}")

            # Notify callbacks after the lock is released (AUD10-17)
            for callback in list(self._leave_callbacks):
                self._defer(callback, (node_id,), "Leave")

            return True

    def get_node(self, node_id: str) -> Optional[NodeInfo]:
        """Get node information."""
        with self._lock:
            return self._nodes.get(node_id)

    def get_all_nodes(self) -> List[NodeInfo]:
        """Get all nodes in cluster."""
        with self._lock:
            return list(self._nodes.values())

    def get_healthy_nodes(self) -> List[NodeInfo]:
        """Get only healthy nodes."""
        with self._lock:
            return [n for n in self._nodes.values()
                   if n.state == NodeState.HEALTHY]

    def update_node_state(self, node_id: str, state: NodeState) -> None:
        """Update a node's health state."""
        with self._lock:
            if node_id in self._nodes:
                self._nodes[node_id].state = state

    def update_node_role(
        self, node_id: str, role: NodeRole, epoch: Optional[int] = None
    ) -> bool:
        """Update a node's role.

        Args:
            epoch: Fencing epoch of the caller. If given and older than the
                current epoch, the update is rejected (stale leader/coordinator).

        Returns:
            True if applied, False if the node is unknown or epoch is stale.
        """
        with self._lock:
            if epoch is not None and epoch < self._epoch:
                logger.warning(
                    f"Rejected stale role update for {node_id}: "
                    f"epoch {epoch} < {self._epoch}"
                )
                return False
            if node_id not in self._nodes:
                return False
            self._nodes[node_id].role = role
            return True

    def get_epoch(self) -> int:
        """Return the current leadership fencing epoch."""
        with self._lock:
            return self._epoch

    def advance_epoch(self, new_epoch: Optional[int] = None) -> int:
        """Advance the fencing epoch.

        Args:
            new_epoch: Explicit epoch (e.g. a Raft term). Must be greater than
                the current epoch. If None, the epoch is incremented by one.

        Returns:
            The new epoch.

        Raises:
            ValueError: If new_epoch does not exceed the current epoch.
        """
        with self._lock:
            if new_epoch is None:
                new_epoch = self._epoch + 1
            elif new_epoch <= self._epoch:
                raise ValueError(
                    f"Epoch must increase: {new_epoch} <= {self._epoch}"
                )
            self._epoch = new_epoch
            return self._epoch

    def set_joint(self, old_members: Any, new_members: Any) -> None:
        """Enter a joint configuration (AUD23-HA-3).

        While joint, quorum needs a majority of the old AND of the new
        member sets.
        """
        with self._lock:
            self._joint = (frozenset(old_members), frozenset(new_members))

    def clear_joint(self) -> None:
        """Leave the joint configuration."""
        with self._lock:
            self._joint = None

    def get_joint(self) -> Optional[Tuple[frozenset, frozenset]]:
        """Return (old, new) member sets while joint, else None."""
        with self._lock:
            return self._joint

    def quorum_size(self) -> int:
        """Number of healthy nodes required for quorum.

        While joint, the larger of the two majorities (the full rule is in
        has_quorum).
        """
        with self._lock:
            if self._joint is not None:
                old, new = self._joint
                return max(len(old) // 2 + 1, len(new) // 2 + 1)
            if self._config.min_nodes_for_quorum is not None:
                return self._config.min_nodes_for_quorum
            return len(self._nodes) // 2 + 1

    def update_heartbeat(self, node_id: str) -> None:
        """Update last heartbeat time for a node."""
        with self._lock:
            if node_id in self._nodes:
                self._nodes[node_id].last_heartbeat = datetime.now()

    def has_quorum(self) -> bool:
        """Check if cluster has quorum."""
        with self._lock:
            healthy = self.get_healthy_nodes()
            if self._joint is not None:
                ids = {n.node_id for n in healthy}
                old, new = self._joint
                return (len(ids & old) >= len(old) // 2 + 1
                        and len(ids & new) >= len(new) // 2 + 1)
            return len(healthy) >= self.quorum_size()

    def get_leader(self) -> Optional[NodeInfo]:
        """Get current leader node."""
        with self._lock:
            for node in self._nodes.values():
                if node.role == NodeRole.LEADER:
                    return node
            return None

    def register_join_callback(self, callback: Callable[[NodeInfo], None]) -> None:
        """Register callback for node joins."""
        self._join_callbacks.append(callback)

    def register_leave_callback(self, callback: Callable[[str], None]) -> None:
        """Register callback for node leaves."""
        self._leave_callbacks.append(callback)

    def get_stats(self) -> Dict[str, Any]:
        """Get cluster statistics."""
        with self._lock:
            nodes_by_state = {}
            nodes_by_role = {}

            for node in self._nodes.values():
                state = node.state.value
                role = node.role.value
                nodes_by_state[state] = nodes_by_state.get(state, 0) + 1
                nodes_by_role[role] = nodes_by_role.get(role, 0) + 1

            return {
                'total_nodes': len(self._nodes),
                'healthy_nodes': len(self.get_healthy_nodes()),
                'has_quorum': self.has_quorum(),
                'nodes_by_state': nodes_by_state,
                'nodes_by_role': nodes_by_role,
                'leader': self.get_leader().node_id if self.get_leader() else None
            }


class HealthChecker(IHealthChecker):
    """
    Performs periodic health checks on cluster nodes.

    Uses heartbeat timeouts to detect failed nodes.
    """

    def __init__(
        self,
        cluster_manager: ClusterManager,
        check_interval_ms: int = 1000,
        failure_threshold_ms: int = 5000,
        suspect_threshold_ms: int = 2000,
        self_node_id: Optional[str] = None
    ):
        self._cluster = cluster_manager
        # AUD23-HA-1: the local node is alive while this checker runs; its
        # heartbeat is refreshed by the check loop (a stalled loop goes stale).
        self._self_node_id = self_node_id
        self._check_interval = check_interval_ms / 1000.0
        self._failure_threshold = timedelta(milliseconds=failure_threshold_ms)
        self._suspect_threshold = timedelta(milliseconds=suspect_threshold_ms)

        self._lock = threading.RLock()
        self._running = False
        self._check_thread: Optional[threading.Thread] = None

        # Callbacks
        self._state_change_callbacks: List[Callable[[str, NodeState, NodeState], None]] = []

    def check_node(self, node_id: str) -> NodeState:
        """Check health of a specific node."""
        node = self._cluster.get_node(node_id)
        if not node:
            return NodeState.FAILED

        if node.last_heartbeat is None:
            return NodeState.SUSPECT

        elapsed = datetime.now() - node.last_heartbeat

        if elapsed > self._failure_threshold:
            return NodeState.FAILED
        elif elapsed > self._suspect_threshold:
            return NodeState.SUSPECT
        else:
            return NodeState.HEALTHY

    def check_all_nodes(self) -> Dict[str, NodeState]:
        """Check health of all nodes."""
        results = {}
        for node in self._cluster.get_all_nodes():
            results[node.node_id] = self.check_node(node.node_id)
        return results

    def start(self) -> None:
        """Start periodic health checking."""
        with self._lock:
            if self._running:
                return

            self._running = True
            self._check_thread = threading.Thread(
                target=self._check_loop,
                daemon=True
            )
            self._check_thread.start()

    def stop(self) -> None:
        """Stop health checking."""
        with self._lock:
            self._running = False

        if self._check_thread:
            self._check_thread.join(timeout=2.0)

    def _check_loop(self) -> None:
        """Periodic health check loop."""
        while self._running:
            try:
                if self._self_node_id is not None:
                    self._cluster.update_heartbeat(self._self_node_id)
                states = self.check_all_nodes()

                for node_id, new_state in states.items():
                    node = self._cluster.get_node(node_id)
                    if node and node.state != new_state:
                        old_state = node.state
                        self._cluster.update_node_state(node_id, new_state)

                        # Notify callbacks
                        for callback in self._state_change_callbacks:
                            try:
                                callback(node_id, old_state, new_state)
                            except Exception as e:
                                logger.error(f"State change callback error: {e}")

            except Exception as e:
                logger.error(f"Health check error: {e}")

            time.sleep(self._check_interval)

    def register_state_change_callback(
        self,
        callback: Callable[[str, NodeState, NodeState], None]
    ) -> None:
        """Register callback for node state changes."""
        self._state_change_callbacks.append(callback)


class FailoverManager(IFailoverManager):
    """
    Manages automatic failover when leader fails.

    Monitors leader health and coordinates promotion of a new leader.
    """

    def __init__(
        self,
        cluster_manager: ClusterManager,
        health_checker: HealthChecker,
        failover_timeout_ms: int = 10000
    ):
        self._cluster = cluster_manager
        self._health_checker = health_checker
        self._failover_timeout = failover_timeout_ms / 1000.0

        # Share the cluster's lock so selection, promotion, epoch advance and
        # history write are one atomic step that remove_node also excludes.
        self._lock = cluster_manager.lock
        self._running = False
        self._monitor_thread: Optional[threading.Thread] = None

        # Failover history
        self._history: List[FailoverEvent] = []
        self._max_history = 100

        # Callbacks
        self._failover_callbacks: List[Callable[[str, str], None]] = []
        # Set while a failover callback runs on this thread (re-entrancy guard).
        self._cb_local = threading.local()

        # Register for state changes
        self._health_checker.register_state_change_callback(
            self._on_node_state_change
        )
        self._cluster.register_leader_removed_callback(self._on_leader_removed)

    def _guarded_callback(
        self, callback: Callable[[str, str], None], old: str, new: str
    ) -> None:
        """Run a failover callback; failovers it starts are refused."""
        self._cb_local.active = True
        try:
            callback(old, new)
        finally:
            self._cb_local.active = False

    def _on_leader_removed(self, node_id: str) -> None:
        """Fail over when the current leader is removed (runs under the lock)."""
        logger.warning(f"Leader {node_id} removed, triggering failover")
        self._do_failover(f"Leader {node_id} removed")

    def start_monitoring(self) -> None:
        """Start failover monitoring."""
        with self._lock:
            if self._running:
                return

            self._running = True
            self._health_checker.start()

    def stop_monitoring(self) -> None:
        """Stop failover monitoring."""
        with self._lock:
            self._running = False

        self._health_checker.stop()

    def trigger_failover(self, reason: str) -> bool:
        """Manually trigger a failover."""
        try:
            with self._lock:
                return self._do_failover(reason)
        finally:
            self._cluster._run_deferred()

    def elect_if_leaderless(self, reason: str) -> bool:
        """Elect a leader only if the cluster still has none and has quorum.

        The leaderless and quorum checks run under the failover lock, the
        same lock the HEALTHY-transition election takes, so at most one of
        them promotes and the epoch advances once (AUD23-HA-1-F1).
        """
        try:
            with self._lock:
                # Quorum first, leader last: nothing between the leader
                # check and the promotion can elect (the HEALTHY path
                # needs this same lock).
                if not self._cluster.has_quorum():
                    return False
                if self._cluster.get_leader() is not None:
                    return False
                return self._do_failover(reason)
        finally:
            self._cluster._run_deferred()

    def register_failover_callback(
        self,
        callback: Callable[[str, str], None]
    ) -> None:
        """Register callback for failover events."""
        self._failover_callbacks.append(callback)

    def get_failover_history(self) -> List[Dict[str, Any]]:
        """Get history of failover events."""
        with self._lock:
            return [
                {
                    'timestamp': e.timestamp.isoformat(),
                    'old_leader': e.old_leader,
                    'new_leader': e.new_leader,
                    'reason': e.reason,
                    'duration_ms': e.duration_ms,
                    'epoch': e.epoch,
                }
                for e in self._history
            ]

    def _on_node_state_change(
        self,
        node_id: str,
        old_state: NodeState,
        new_state: NodeState
    ) -> None:
        """Handle node state change.

        Serialized under self._lock (RLock) so concurrent failure
        notifications for the same leader produce exactly one failover: the
        second caller sees the leader has already been replaced.
        """
        if new_state == NodeState.HEALTHY:
            # AUD23-HA-1: a leaderless cluster elects once it regains quorum.
            try:
                with self._lock:
                    if (self._running and self._cluster.get_leader() is None
                            and self._cluster.has_quorum()):
                        self._do_failover(
                            f"Leaderless; {node_id} became healthy")
            finally:
                self._cluster._run_deferred()
            return
        if new_state != NodeState.FAILED:
            return
        try:
            with self._lock:
                leader = self._cluster.get_leader()
                if leader and leader.node_id == node_id:
                    logger.warning(
                        f"Leader {node_id} failed, triggering failover")
                    self._do_failover(f"Leader {node_id} failed")
        finally:
            self._cluster._run_deferred()

    def get_leader_epoch(self) -> int:
        """Return the current leadership fencing epoch."""
        return self._cluster.get_epoch()

    def _do_failover(self, reason: str, epoch: Optional[int] = None) -> bool:
        """Execute failover to new leader.

        Runs entirely under the shared cluster lock. The epoch is advanced
        only after a promotion has actually been applied.
        """
        try:
            with self._lock:
                if (getattr(self, '_in_failover', False)
                        or getattr(self._cb_local, 'active', False)):
                    logger.error("Refusing nested failover (re-entrant call)")
                    return False
                self._in_failover = True
                try:
                    return self._do_failover_locked(reason, epoch)
                finally:
                    self._in_failover = False
        finally:
            self._cluster._run_deferred()

    def _do_failover_locked(
        self, reason: str, epoch: Optional[int] = None
    ) -> bool:
        start_time = datetime.now()

        old_leader = self._cluster.get_leader()
        old_leader_id = old_leader.node_id if old_leader else None

        candidates = [n for n in self._cluster.get_healthy_nodes()
                      if n.role != NodeRole.LEADER]
        if not candidates:
            logger.error("No healthy candidates for failover")
            return False

        if not self._cluster.has_quorum():
            logger.error("Refusing failover: cluster has no quorum")
            return False

        current_epoch = self._cluster.get_epoch()
        if epoch is not None and epoch <= current_epoch:
            logger.error(
                f"Refusing failover: epoch must increase: "
                f"{epoch} <= {current_epoch}")
            return False

        # Most up-to-date log wins (Raft ordering: term, then index).
        candidates.sort(
            key=lambda n: (n.last_log_term, n.last_log_index), reverse=True)

        if old_leader:
            self._cluster.update_node_role(
                old_leader.node_id, NodeRole.FOLLOWER)

        new_leader = None
        for cand in candidates:
            if self._cluster.update_node_role(cand.node_id, NodeRole.LEADER):
                new_leader = cand
                break
            logger.warning(f"Promotion of {cand.node_id} failed; trying next")

        if new_leader is None:
            # Leave the cluster leaderless; epoch unchanged.
            logger.error("Failover failed: no candidate could be promoted")
            return False

        new_epoch = self._cluster.advance_epoch(epoch)

        # Calculate duration
        duration_ms = (datetime.now() - start_time).total_seconds() * 1000

        # Record event
        event = FailoverEvent(
            timestamp=datetime.now(),
            old_leader=old_leader_id,
            new_leader=new_leader.node_id,
            reason=reason,
            duration_ms=duration_ms,
            epoch=new_epoch,
        )
        self._history.append(event)
        if len(self._history) > self._max_history:
            self._history.pop(0)

        # Notify callbacks once the cluster lock is released (AUD10-17)
        for callback in list(self._failover_callbacks):
            self._cluster._defer(
                self._guarded_callback,
                (callback, old_leader_id or "", new_leader.node_id),
                "Failover")

        logger.info(
            f"Failover complete: {old_leader_id} -> {new_leader.node_id} "
            f"({duration_ms:.2f}ms)"
        )

        return True

    def get_stats(self) -> Dict[str, Any]:
        """Get failover manager statistics."""
        with self._lock:
            return {
                'monitoring': self._running,
                'total_failovers': len(self._history),
                'last_failover': (
                    self._history[-1].timestamp.isoformat()
                    if self._history else None
                )
            }


class HACoordinator:
    """
    High-level coordinator for high availability features.

    Combines cluster management, health checking, and failover into
    a single interface.
    """

    def __init__(
        self,
        cluster_id: str,
        node_id: str,
        address: str,
        port: int,
        heartbeat_interval_ms: int = 150,
        election_timeout_min_ms: int = 300,
        election_timeout_max_ms: int = 500
    ):
        # Create cluster config
        self._config = ClusterConfig(
            cluster_id=cluster_id,
            heartbeat_interval_ms=heartbeat_interval_ms,
            election_timeout_min_ms=election_timeout_min_ms,
            election_timeout_max_ms=election_timeout_max_ms
        )

        # Add self as initial node
        self._node_id = node_id
        self._config.nodes[node_id] = NodeInfo(
            node_id=node_id,
            address=address,
            port=port,
            role=NodeRole.FOLLOWER,
            state=NodeState.HEALTHY,
            last_heartbeat=datetime.now()
        )

        # Create components
        self._cluster_manager = ClusterManager(self._config)
        self._health_checker = HealthChecker(
            self._cluster_manager, self_node_id=node_id)
        self._failover_manager = FailoverManager(
            self._cluster_manager,
            self._health_checker
        )

        self._lock = threading.RLock()
        self._running = False

    def start(self) -> None:
        """Start HA coordinator."""
        with self._lock:
            if self._running:
                return

            self._running = True
            self._failover_manager.start_monitoring()
            # AUD23-HA-1: initial election.
            # Checked again under the failover lock, so a concurrent
            # HEALTHY-transition election is never demoted (AUD23-HA-1-F1).
            self._failover_manager.elect_if_leaderless("initial election")

    def stop(self) -> None:
        """Stop HA coordinator."""
        with self._lock:
            self._running = False

        self._failover_manager.stop_monitoring()

    def add_node(self, node_id: str, address: str, port: int) -> bool:
        """Add a node to the cluster."""
        return self._cluster_manager.add_node(node_id, address, port)

    def remove_node(self, node_id: str) -> bool:
        """Remove a node from the cluster."""
        return self._cluster_manager.remove_node(node_id)

    def get_leader(self) -> Optional[NodeInfo]:
        """Get current leader."""
        return self._cluster_manager.get_leader()

    def is_leader(self) -> bool:
        """Check if this node is the leader."""
        leader = self._cluster_manager.get_leader()
        return leader is not None and leader.node_id == self._node_id

    def trigger_failover(self, reason: str = "Manual failover") -> bool:
        """Manually trigger failover."""
        return self._failover_manager.trigger_failover(reason)

    def record_heartbeat(self, node_id: str) -> None:
        """Record heartbeat from a node."""
        self._cluster_manager.update_heartbeat(node_id)

    def get_cluster_status(self) -> Dict[str, Any]:
        """Get comprehensive cluster status."""
        return {
            'cluster_id': self._config.cluster_id,
            'this_node': self._node_id,
            'is_leader': self.is_leader(),
            'cluster': self._cluster_manager.get_stats(),
            'failover': self._failover_manager.get_stats(),
            'config': {
                'heartbeat_interval_ms': self._config.heartbeat_interval_ms,
                'election_timeout_min_ms': self._config.election_timeout_min_ms,
                'election_timeout_max_ms': self._config.election_timeout_max_ms,
            }
        }

    @property
    def cluster_manager(self) -> ClusterManager:
        """Get cluster manager."""
        return self._cluster_manager

    @property
    def health_checker(self) -> HealthChecker:
        """Get health checker."""
        return self._health_checker

    @property
    def failover_manager(self) -> FailoverManager:
        """Get failover manager."""
        return self._failover_manager


class DynamicMembershipManager:
    """
    Metadata-only coordinator for two-phase (joint) membership changes.

    It does not replicate a configuration entry or talk to peers. Between
    begin_* and commit_*/abort_change the ClusterManager is put in a joint
    configuration, so has_quorum() needs a majority of the old AND of the
    new member set (AUD23-HA-3). After commit only the new set counts.
    """

    def __init__(self, cluster_manager: ClusterManager):
        self._cluster = cluster_manager
        self._lock = threading.RLock()

        # Track in-progress membership changes
        self._current_change: Optional[MembershipChange] = None
        self._change_history: List[Dict[str, Any]] = []
        self._max_history = 100

    @property
    def is_change_in_progress(self) -> bool:
        """Check if a membership change is currently in progress."""
        with self._lock:
            return (
                self._current_change is not None and
                self._current_change.phase != MembershipChangePhase.NONE
            )

    def begin_add_member(
        self,
        node_id: str,
        address: str,
        port: int
    ) -> bool:
        """
        Begin adding a member via joint consensus (Phase 1).

        The node is added to the cluster config but marked as
        part of a joint configuration until committed.

        Args:
            node_id: New member node ID.
            address: Network address.
            port: Network port.

        Returns:
            True if Phase 1 was initiated successfully.
        """
        with self._lock:
            if self.is_change_in_progress:
                logger.warning("Cannot start membership change: another is in progress")
                return False

            if self._cluster.get_node(node_id) is not None:
                logger.warning(f"Node '{node_id}' is already a member")
                return False

            # Capture old member set
            old_members = {
                n.node_id: f"{n.address}:{n.port}"
                for n in self._cluster.get_all_nodes()
            }

            # Build new member set
            new_members = dict(old_members)
            new_members[node_id] = f"{address}:{port}"

            # Add node to cluster immediately (joint phase). The change is
            # recorded only after add_node succeeds, so a failing add leaves
            # no half-started change behind.
            with self._cluster.lock:
                self._cluster.add_node(node_id, address, port)
                self._cluster.set_joint(old_members, new_members)

            self._current_change = MembershipChange(
                phase=MembershipChangePhase.JOINT,
                old_members=old_members,
                new_members=new_members,
            )

            logger.info(
                f"Membership change Phase 1 (JOINT): adding '{node_id}', "
                f"old={list(old_members.keys())}, new={list(new_members.keys())}"
            )

            return True

    def commit_add_member(self, node_id: str) -> bool:
        """
        Commit the add-member change (Phase 2).

        Transitions from joint config to new config.

        Args:
            node_id: The node being added.

        Returns:
            True if Phase 2 committed successfully.
        """
        with self._lock:
            if not self._current_change or self._current_change.phase != MembershipChangePhase.JOINT:
                return False

            chg = self._current_change
            pending = set(chg.new_members) - set(chg.old_members)
            # AUD10-TESTS-2: only the node the pending add was begun for.
            if node_id not in pending:
                return False

            self._current_change.phase = MembershipChangePhase.COMMITTED

            self._change_history.append({
                'action': 'add',
                'node_id': node_id,
                'timestamp': datetime.now().isoformat(),
                'old_members': list(self._current_change.old_members.keys()),
                'new_members': list(self._current_change.new_members.keys()),
            })
            if len(self._change_history) > self._max_history:
                self._change_history.pop(0)

            logger.info(
                f"Membership change Phase 2 (COMMITTED): node '{node_id}' added"
            )
            self._cluster.clear_joint()

            # Reset change state
            self._current_change = MembershipChange()
            return True

    def begin_remove_member(self, node_id: str) -> bool:
        """
        Begin removing a member via joint consensus (Phase 1).

        Args:
            node_id: Member to remove.

        Returns:
            True if Phase 1 was initiated successfully.
        """
        with self._lock:
            if self.is_change_in_progress:
                logger.warning("Cannot start membership change: another is in progress")
                return False

            if self._cluster.get_node(node_id) is None:
                logger.warning(f"Node '{node_id}' is not a member")
                return False

            # Capture old member set
            old_members = {
                n.node_id: f"{n.address}:{n.port}"
                for n in self._cluster.get_all_nodes()
            }

            # Build new member set without the removed node
            new_members = {
                k: v for k, v in old_members.items()
                if k != node_id
            }

            self._current_change = MembershipChange(
                phase=MembershipChangePhase.JOINT,
                old_members=old_members,
                new_members=new_members,
            )
            self._cluster.set_joint(old_members, new_members)

            logger.info(
                f"Membership change Phase 1 (JOINT): removing '{node_id}', "
                f"old={list(old_members.keys())}, new={list(new_members.keys())}"
            )

            return True

    def commit_remove_member(self, node_id: str) -> bool:
        """
        Commit the remove-member change (Phase 2).

        Transitions from joint config to new config and removes the node.

        Args:
            node_id: The node being removed.

        Returns:
            True if Phase 2 committed successfully.
        """
        with self._lock:
            if not self._current_change or self._current_change.phase != MembershipChangePhase.JOINT:
                return False

            chg = self._current_change
            pending = set(chg.old_members) - set(chg.new_members)
            # AUD10-TESTS-3: only the node the pending remove was begun for;
            # any other id is refused and the pending change is untouched.
            if node_id not in pending:
                return False

            # Actually remove the node
            with self._cluster.lock:
                self._cluster.clear_joint()
                self._cluster.remove_node(node_id)

            self._current_change.phase = MembershipChangePhase.COMMITTED

            self._change_history.append({
                'action': 'remove',
                'node_id': node_id,
                'timestamp': datetime.now().isoformat(),
                'old_members': list(self._current_change.old_members.keys()),
                'new_members': list(self._current_change.new_members.keys()),
            })
            if len(self._change_history) > self._max_history:
                self._change_history.pop(0)

            logger.info(
                f"Membership change Phase 2 (COMMITTED): node '{node_id}' removed"
            )

            # Reset change state
            self._current_change = MembershipChange()
            return True

    def abort_change(self) -> bool:
        """
        Abort an in-progress membership change.

        Returns:
            True if a change was aborted.
        """
        with self._lock:
            if not self.is_change_in_progress:
                return False

            change = self._current_change

            # If adding, remove the node that was provisionally added
            if change and change.phase == MembershipChangePhase.JOINT:
                added_nodes = set(change.new_members.keys()) - set(change.old_members.keys())
                with self._cluster.lock:
                    self._cluster.clear_joint()
                    for nid in added_nodes:
                        self._cluster.remove_node(nid)

            self._cluster.clear_joint()
            logger.info("Membership change aborted")
            self._current_change = MembershipChange()
            return True

    def get_change_history(self) -> List[Dict[str, Any]]:
        """Get history of membership changes."""
        with self._lock:
            return list(self._change_history)

    def get_current_change(self) -> Optional[Dict[str, Any]]:
        """Get details of the current in-progress change, if any."""
        with self._lock:
            if not self._current_change or self._current_change.phase == MembershipChangePhase.NONE:
                return None

            return {
                'phase': self._current_change.phase.value,
                'old_members': list(self._current_change.old_members.keys()),
                'new_members': list(self._current_change.new_members.keys()),
                'change_index': self._current_change.change_index,
            }
