"""Replication service interface definitions for the data plane."""

from abc import ABC, abstractmethod
from enum import Enum
from typing import Any, Callable, Dict, List, Optional


class ReplicaRole(Enum):
    """Role of a replica in the replication topology."""
    LEADER = "leader"
    FOLLOWER = "follower"
    MULTI_LEADER = "multi_leader"


class ReplicationMode(Enum):
    """Replication synchronization mode."""
    SYNC = "sync"
    ASYNC = "async"
    SEMI_SYNC = "semi_sync"


class FollowerState(Enum):
    """State of a follower replica."""
    STREAMING = "streaming"
    CATCHING_UP = "catching_up"
    DISCONNECTED = "disconnected"
    STOPPED = "stopped"


class IReplicationService(ABC):
    """Interface for data plane replication service.

    Provides single-leader replication with LSN-based log tracking,
    configurable sync/async modes, follower catch-up, and monitoring.
    """

    @abstractmethod
    def set_role(self, role: ReplicaRole) -> None:
        """Set this node's replica role.

        Args:
            role: The role to assign (LEADER or FOLLOWER).
        """
        pass

    @abstractmethod
    def get_role(self) -> ReplicaRole:
        """Get this node's current replica role.

        Returns:
            The current ReplicaRole.
        """
        pass

    @abstractmethod
    def set_replication_mode(self, mode: ReplicationMode) -> None:
        """Set the replication synchronization mode.

        Args:
            mode: The replication mode (SYNC, ASYNC, or SEMI_SYNC).
        """
        pass

    @abstractmethod
    def get_replication_mode(self) -> ReplicationMode:
        """Get the current replication synchronization mode.

        Returns:
            The current ReplicationMode.
        """
        pass

    @abstractmethod
    def add_follower(self, follower_id: str, endpoint: str) -> None:
        """Register a follower replica.

        Args:
            follower_id: Unique identifier for the follower.
            endpoint: Network endpoint of the follower.
        """
        pass

    @abstractmethod
    def remove_follower(self, follower_id: str) -> bool:
        """Remove a follower replica.

        Args:
            follower_id: Identifier of the follower to remove.

        Returns:
            True if the follower was found and removed, False otherwise.
        """
        pass

    @abstractmethod
    def get_follower_state(self, follower_id: str) -> Optional[Dict[str, Any]]:
        """Get the current state of a specific follower.

        Args:
            follower_id: Identifier of the follower.

        Returns:
            Dictionary with follower state info, or None if not found.
        """
        pass

    @abstractmethod
    def replicate_operation(self, operation: str, table: str, data: Any) -> int:
        """Replicate a write operation to followers.

        Only the leader may call this. Each operation is assigned an LSN
        and appended to the replication log before being sent to followers.

        Args:
            operation: Operation type (INSERT, UPDATE, DELETE).
            table: Target table name.
            data: Operation payload.

        Returns:
            Number of followers that acknowledged the operation.
        """
        pass

    @abstractmethod
    def get_current_lsn(self) -> int:
        """Get the current log sequence number (tip of the replication log).

        Returns:
            The latest LSN.
        """
        pass

    @abstractmethod
    def get_log_entries(self, from_lsn: int, to_lsn: Optional[int] = None) -> List[Dict[str, Any]]:
        """Retrieve replication log entries in an LSN range.

        Used by followers to catch up from a known position.

        Args:
            from_lsn: Starting LSN (inclusive).
            to_lsn: Ending LSN (inclusive). If None, returns up to current tip.

        Returns:
            List of log entry dictionaries.
        """
        pass

    @abstractmethod
    def catch_up_follower(self, follower_id: str) -> int:
        """Trigger a catch-up for a lagging follower.

        Sends all log entries from the follower's last acknowledged LSN
        up to the current tip.

        Args:
            follower_id: Identifier of the follower to catch up.

        Returns:
            Number of entries sent to the follower.

        Raises:
            ValueError: If the follower is not registered.
        """
        pass

    @abstractmethod
    def acknowledge(self, follower_id: str, lsn: int) -> None:
        """Record that a follower has acknowledged up to a given LSN.

        Args:
            follower_id: Identifier of the acknowledging follower.
            lsn: The LSN the follower has applied through.

        Raises:
            ValueError: If the follower is not registered.
        """
        pass

    @abstractmethod
    def get_replication_lag(self) -> Dict[str, float]:
        """Get replication lag for each follower.

        Returns:
            Dictionary mapping follower_id to lag in seconds.
        """
        pass

    @abstractmethod
    def get_stats(self) -> Dict[str, Any]:
        """Get comprehensive replication statistics.

        Returns:
            Dictionary with role, mode, follower count, LSN info,
            operation counts, and per-follower details.
        """
        pass

    @abstractmethod
    def get_follower_count(self) -> int:
        """Get the number of registered followers.

        Returns:
            Count of followers.
        """
        pass

    # ------------------------------------------------------------------
    # Async replication with configurable lag
    # ------------------------------------------------------------------

    @abstractmethod
    def set_max_lag(self, seconds: float) -> None:
        """Set the maximum allowed replication lag in seconds.

        When any follower's lag exceeds this threshold, alerts are
        triggered and writes may be paused.

        Args:
            seconds: Maximum replication lag in seconds.
        """
        pass

    @abstractmethod
    def get_lag_config(self) -> Dict[str, Any]:
        """Get the current lag configuration.

        Returns:
            Dictionary with max_lag_seconds, alerts, and related info.
        """
        pass

    # ------------------------------------------------------------------
    # Multi-leader replication
    # ------------------------------------------------------------------

    @abstractmethod
    def add_peer(self, peer_id: str, endpoint: str) -> None:
        """Add a peer node for multi-leader replication.

        The bundled ``ReplicationService`` raises ``NotImplementedError``
        (no peer transport; AUD23-REPL-3).

        Args:
            peer_id: Unique identifier for the peer.
            endpoint: Network endpoint of the peer.
        """
        pass

    @abstractmethod
    def remove_peer(self, peer_id: str) -> bool:
        """Remove a peer node.

        Args:
            peer_id: Identifier of the peer to remove.

        Returns:
            True if the peer was found and removed, False otherwise.
        """
        pass

    @abstractmethod
    def get_peers(self) -> Dict[str, str]:
        """Get all registered peers.

        Returns:
            Dictionary mapping peer_id to endpoint.
        """
        pass

    @abstractmethod
    def sync_with_peer(self, peer_id: str) -> int:
        """Synchronize log entries with a peer.

        Exchanges replication log entries with the specified peer.  The
        bundled ``ReplicationService`` raises ``NotImplementedError``.

        Args:
            peer_id: Identifier of the peer to sync with.

        Returns:
            Number of entries exchanged.

        Raises:
            ValueError: If the peer is not registered.
        """
        pass

    # ------------------------------------------------------------------
    # Conflict resolution
    # ------------------------------------------------------------------

    @abstractmethod
    def set_conflict_resolution(self, strategy: str, resolver: Optional[Callable] = None) -> None:
        """Set the conflict resolution strategy.

        Args:
            strategy: One of 'last-write-wins', 'first-write-wins', or 'custom'.
            resolver: A callable for custom resolution. Required when
                      strategy is 'custom'. The callable receives two log
                      entries and returns the winning entry.

        Raises:
            ValueError: If strategy is 'custom' and no resolver is provided.
        """
        pass

    @abstractmethod
    def resolve_conflict(self, local_entry: Dict[str, Any], remote_entry: Dict[str, Any]) -> Dict[str, Any]:
        """Resolve a conflict between a local and remote log entry.

        Uses the currently configured conflict resolution strategy.

        Args:
            local_entry: The local replication log entry.
            remote_entry: The remote replication log entry.

        Returns:
            The winning log entry.
        """
        pass

    # ------------------------------------------------------------------
    # Read-your-writes consistency
    # ------------------------------------------------------------------

    @abstractmethod
    def register_write(self, session_id: str, lsn: int) -> None:
        """Record that a session has performed a write at the given LSN.

        Args:
            session_id: Unique identifier for the client session.
            lsn: The LSN of the write operation.
        """
        pass

    @abstractmethod
    def read_after_write(self, session_id: str, min_lsn: int) -> bool:
        """Check if this replica has caught up to at least min_lsn for a session.

        Args:
            session_id: Unique identifier for the client session.
            min_lsn: The minimum LSN that must be applied.

        Returns:
            True if the current LSN is >= min_lsn, False otherwise.
        """
        pass

    @abstractmethod
    def can_read(self, session_id: str) -> bool:
        """Check if reads on this node are safe for the given session.

        Compares with this node's own tip; on a leader it is always True
        and does not reflect follower lag (use ``can_read_on``).

        Args:
            session_id: Unique identifier for the client session.

        Returns:
            True if reads will see all of the session's own writes.
        """
        pass

    # ------------------------------------------------------------------
    # Cascading replication
    # ------------------------------------------------------------------

    @abstractmethod
    def set_cascade_target(self, follower_id: str, target_follower_id: str) -> None:
        """Configure cascading replication from one follower to another.

        Instead of replicating directly from the leader, the target
        follower will receive entries forwarded by the source follower.

        Args:
            follower_id: The follower that will forward entries.
            target_follower_id: The follower that will receive forwarded entries.

        Raises:
            ValueError: If either follower is not registered.
        """
        pass

    @abstractmethod
    def get_cascade_topology(self) -> Dict[str, List[str]]:
        """Get the current cascading replication topology.

        Returns:
            Dictionary mapping follower_id to list of target follower IDs.
        """
        pass

    # ------------------------------------------------------------------
    # Maintenance
    # ------------------------------------------------------------------

    @abstractmethod
    def clear_log(self) -> None:
        """Clear the replication log and reset LSN counters."""
        pass
