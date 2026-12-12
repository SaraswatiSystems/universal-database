"""
High Availability Module - Phase 18

Provides Raft consensus, cluster management, and automatic failover.
"""

from .interface import (
    NodeRole,
    NodeState,
    LogEntry,
    NodeInfo,
    ClusterConfig,
    VoteRequest,
    VoteResponse,
    AppendEntriesRequest,
    AppendEntriesResponse,
    IRaftNode,
    IClusterManager,
    IFailoverManager,
    IHealthChecker,
)

from .raft import (
    RaftNode,
    RaftLog,
)

from .cluster import (
    ClusterManager,
    HealthChecker,
    FailoverManager,
    FailoverEvent,
    HACoordinator,
)

__all__ = [
    # Enums
    'NodeRole',
    'NodeState',

    # Data types
    'LogEntry',
    'NodeInfo',
    'ClusterConfig',
    'VoteRequest',
    'VoteResponse',
    'AppendEntriesRequest',
    'AppendEntriesResponse',
    'FailoverEvent',

    # Interfaces
    'IRaftNode',
    'IClusterManager',
    'IFailoverManager',
    'IHealthChecker',

    # Raft
    'RaftNode',
    'RaftLog',

    # Cluster
    'ClusterManager',
    'HealthChecker',
    'FailoverManager',
    'HACoordinator',
]
