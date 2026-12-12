"""
High Availability Interfaces - Phase 18

Defines interfaces for Raft consensus, cluster management, and failover.
"""

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Callable, Tuple
from enum import Enum
from datetime import datetime


class NodeRole(Enum):
    """Raft node roles."""
    FOLLOWER = "follower"
    CANDIDATE = "candidate"
    LEADER = "leader"


class NodeState(Enum):
    """Node health states."""
    HEALTHY = "healthy"
    SUSPECT = "suspect"
    FAILED = "failed"
    RECOVERING = "recovering"


@dataclass
class LogEntry:
    """
    A log entry in the Raft log.

    Contains a command and metadata for replication.
    """
    term: int
    index: int
    command: Any
    timestamp: datetime = field(default_factory=datetime.now)
    committed: bool = False
    # True for the leader's per-term no-op entry (Raft section 8); never
    # passed to the state machine.
    noop: bool = False


@dataclass
class NodeInfo:
    """Information about a cluster node."""
    node_id: str
    address: str
    port: int
    role: NodeRole = NodeRole.FOLLOWER
    state: NodeState = NodeState.HEALTHY
    last_heartbeat: Optional[datetime] = None
    current_term: int = 0
    voted_for: Optional[str] = None
    match_index: int = 0  # For leader: highest log index replicated to follower
    next_index: int = 1   # For leader: next log index to send to follower
    last_log_index: int = 0  # Last log index this node holds (failover ranking)
    last_log_term: int = 0   # Term of that last log entry (failover ranking)


@dataclass
class ClusterConfig:
    """Cluster configuration."""
    cluster_id: str
    nodes: Dict[str, NodeInfo] = field(default_factory=dict)
    # None => strict majority of current membership (len(nodes)//2 + 1)
    min_nodes_for_quorum: Optional[int] = None
    heartbeat_interval_ms: int = 150
    election_timeout_min_ms: int = 300
    election_timeout_max_ms: int = 500
    snapshot_threshold: int = 1000  # Log entries before snapshot


@dataclass
class VoteRequest:
    """Raft RequestVote RPC."""
    term: int
    candidate_id: str
    last_log_index: int
    last_log_term: int


@dataclass
class VoteResponse:
    """Raft RequestVote response."""
    term: int
    vote_granted: bool
    voter_id: str


@dataclass
class AppendEntriesRequest:
    """Raft AppendEntries RPC."""
    term: int
    leader_id: str
    prev_log_index: int
    prev_log_term: int
    entries: List[LogEntry]
    leader_commit: int


@dataclass
class AppendEntriesResponse:
    """Raft AppendEntries response."""
    term: int
    success: bool
    follower_id: str
    match_index: int = 0


class IRaftNode(ABC):
    """
    Interface for a Raft consensus node.

    Implements the Raft consensus algorithm for leader election
    and log replication.
    """

    @abstractmethod
    def start(self) -> None:
        """Start the Raft node."""
        pass

    @abstractmethod
    def stop(self) -> None:
        """Stop the Raft node."""
        pass

    @abstractmethod
    def submit_command(self, command: Any) -> Tuple[int, int]:
        """
        Submit a command to be replicated.

        Returns (term, index) if successful, (-1, -1) if not leader.
        """
        pass

    @abstractmethod
    def handle_vote_request(self, request: VoteRequest) -> VoteResponse:
        """Handle incoming RequestVote RPC."""
        pass

    @abstractmethod
    def handle_append_entries(self, request: AppendEntriesRequest) -> AppendEntriesResponse:
        """Handle incoming AppendEntries RPC."""
        pass

    @abstractmethod
    def get_state(self) -> Dict[str, Any]:
        """Get current node state."""
        pass

    @property
    @abstractmethod
    def is_leader(self) -> bool:
        """Check if this node is the leader."""
        pass

    @property
    @abstractmethod
    def leader_id(self) -> Optional[str]:
        """Get current leader ID."""
        pass


class IClusterManager(ABC):
    """
    Interface for cluster membership management.

    Handles node discovery, health monitoring, and membership changes.
    """

    @abstractmethod
    def add_node(self, node_id: str, address: str, port: int) -> bool:
        """Add a node to the cluster."""
        pass

    @abstractmethod
    def remove_node(self, node_id: str) -> bool:
        """Remove a node from the cluster."""
        pass

    @abstractmethod
    def get_node(self, node_id: str) -> Optional[NodeInfo]:
        """Get node information."""
        pass

    @abstractmethod
    def get_all_nodes(self) -> List[NodeInfo]:
        """Get all nodes in cluster."""
        pass

    @abstractmethod
    def get_healthy_nodes(self) -> List[NodeInfo]:
        """Get only healthy nodes."""
        pass

    @abstractmethod
    def update_node_state(self, node_id: str, state: NodeState) -> None:
        """Update a node's health state."""
        pass

    @abstractmethod
    def has_quorum(self) -> bool:
        """Check if cluster has quorum."""
        pass


class IFailoverManager(ABC):
    """
    Interface for automatic failover handling.

    Monitors leader health and triggers failover when needed.
    """

    @abstractmethod
    def start_monitoring(self) -> None:
        """Start failover monitoring."""
        pass

    @abstractmethod
    def stop_monitoring(self) -> None:
        """Stop failover monitoring."""
        pass

    @abstractmethod
    def trigger_failover(self, reason: str) -> bool:
        """Manually trigger a failover."""
        pass

    @abstractmethod
    def register_failover_callback(
        self,
        callback: Callable[[str, str], None]
    ) -> None:
        """
        Register callback for failover events.

        Callback receives (old_leader_id, new_leader_id).
        """
        pass

    @abstractmethod
    def get_failover_history(self) -> List[Dict[str, Any]]:
        """Get history of failover events."""
        pass


class IHealthChecker(ABC):
    """
    Interface for node health checking.

    Performs periodic health checks on cluster nodes.
    """

    @abstractmethod
    def check_node(self, node_id: str) -> NodeState:
        """Check health of a specific node."""
        pass

    @abstractmethod
    def check_all_nodes(self) -> Dict[str, NodeState]:
        """Check health of all nodes."""
        pass

    @abstractmethod
    def start(self) -> None:
        """Start periodic health checking."""
        pass

    @abstractmethod
    def stop(self) -> None:
        """Stop health checking."""
        pass


# --- Multi-Raft and Snapshot Data Classes ---


class MembershipChangePhase(Enum):
    """Phases of a joint-consensus membership change."""
    NONE = "none"
    JOINT = "joint"         # C_old,new - both old and new configs active
    COMMITTED = "committed" # C_new - new config committed


@dataclass
class MembershipChange:
    """
    Tracks an in-progress membership change.

    Uses joint consensus (two-phase) for safety:
    Phase 1: Enter joint config (C_old,new) - both old and new must agree.
    Phase 2: Commit new config (C_new) - only new config required.
    """
    phase: MembershipChangePhase = MembershipChangePhase.NONE
    old_members: Dict[str, str] = field(default_factory=dict)  # node_id -> endpoint
    new_members: Dict[str, str] = field(default_factory=dict)  # node_id -> endpoint
    change_index: int = 0  # Log index of the config change entry


@dataclass
class SnapshotMetadata:
    """Metadata for a Raft log snapshot."""
    last_included_index: int
    last_included_term: int
    timestamp: datetime = field(default_factory=datetime.now)
    member_config: Dict[str, str] = field(default_factory=dict)  # node_id -> endpoint
    # AUD23-HA-2: C_new half of a joint config as of the snapshot, else None
    member_config_new: Optional[Dict[str, str]] = None


@dataclass
class Snapshot:
    """
    A full snapshot of state machine data with metadata.

    Used for log compaction - entries up to last_included_index
    can be discarded after creating a snapshot.
    """
    metadata: SnapshotMetadata
    data: Any = None  # Serialized state machine state


@dataclass
class InstallSnapshotRequest:
    """Raft InstallSnapshot RPC."""
    term: int
    leader_id: str
    snapshot: Snapshot


@dataclass
class InstallSnapshotResponse:
    """Raft InstallSnapshot response."""
    term: int
    success: bool
    follower_id: str


class IMultiRaftManager(ABC):
    """
    Interface for managing multiple independent Raft groups.

    Each group operates independently with its own log and leader,
    typically one per shard or partition.
    """

    @abstractmethod
    def create_group(
        self,
        group_id: str,
        node_ids: List[str],
        state_machine_apply: Optional[Callable[[Any], Any]] = None
    ) -> bool:
        """
        Create a new Raft group.

        Args:
            group_id: Unique identifier for the group.
            node_ids: Initial member node IDs.
            state_machine_apply: Callback to apply committed commands.

        Returns:
            True if the group was created successfully.
        """
        pass

    @abstractmethod
    def remove_group(self, group_id: str) -> bool:
        """
        Remove a Raft group and stop its nodes.

        Args:
            group_id: The group to remove.

        Returns:
            True if the group was removed.
        """
        pass

    @abstractmethod
    def submit_command(self, group_id: str, command: Any) -> Tuple[int, int]:
        """
        Submit a command to the specified group.

        Args:
            group_id: Target Raft group.
            command: The command to replicate.

        Returns:
            (term, index) if leader, (-1, -1) otherwise.
        """
        pass

    @abstractmethod
    def get_group_leader(self, group_id: str) -> Optional[str]:
        """
        Get the current leader of a group.

        Args:
            group_id: The group to query.

        Returns:
            Leader node ID, or None.
        """
        pass

    @abstractmethod
    def get_all_leaders(self) -> Dict[str, Optional[str]]:
        """
        Get leaders of all groups.

        Returns:
            Mapping of group_id to leader node_id (or None).
        """
        pass

    @abstractmethod
    def add_member(self, group_id: str, node_id: str, endpoint: str) -> bool:
        """
        Add a member to a Raft group via joint consensus.

        Args:
            group_id: Target group.
            node_id: New member node ID.
            endpoint: Network endpoint for the new member.

        Returns:
            True if the membership change was initiated.
        """
        pass

    @abstractmethod
    def remove_member(self, group_id: str, node_id: str) -> bool:
        """
        Remove a member from a Raft group via joint consensus.

        Args:
            group_id: Target group.
            node_id: Member to remove.

        Returns:
            True if the membership change was initiated.
        """
        pass

    @abstractmethod
    def create_snapshot(self, group_id: str) -> Optional[Snapshot]:
        """
        Create a snapshot for a group, compacting the log.

        Args:
            group_id: Target group.

        Returns:
            The created Snapshot, or None on failure.
        """
        pass

    @abstractmethod
    def install_snapshot(self, group_id: str, snapshot: Snapshot) -> bool:
        """
        Install a snapshot on this node for a group.

        Args:
            group_id: Target group.
            snapshot: The snapshot to install.

        Returns:
            True if successfully installed.
        """
        pass

    @abstractmethod
    def get_group_ids(self) -> List[str]:
        """Get all managed group IDs."""
        pass

    @abstractmethod
    def get_group_state(self, group_id: str) -> Optional[Dict[str, Any]]:
        """
        Get the state of a Raft group.

        Args:
            group_id: Target group.

        Returns:
            State dict, or None if group not found.
        """
        pass
