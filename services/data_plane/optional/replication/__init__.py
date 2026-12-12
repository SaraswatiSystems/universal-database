"""
Replication Module - Phase 4 (Data Plane)

Provides leader-follower replication with sync/async/semi-sync modes
and replica state tracking.
"""

from .interfaces import ReplicaRole, ReplicationMode, FollowerState, IReplicationService
from .service import (DataPlaneReplicationService, ReplicationError,
                      ReplicationUnavailableError, replication_error_for)

__all__ = [
    # Enums
    'ReplicaRole',
    'ReplicationMode',
    'FollowerState',
    # Interface
    'IReplicationService',
    # Implementation
    'DataPlaneReplicationService',
    'ReplicationError',
    'ReplicationUnavailableError',
    'replication_error_for',
]
