# Single-Leader Replication Service Implementation

import time
from typing import Any, Dict, List, Optional
from collections import defaultdict
from services.control_plane.replication.interface import ReplicationService, ReplicaRole


class SingleLeaderReplicationService(ReplicationService):
    """Single-leader replication implementation (synchronous)."""

    def __init__(self):
        """Initialize replication service."""
        self._role = ReplicaRole.LEADER  # Default to leader
        self._followers = {}  # follower_id -> {'endpoint': str, 'last_ack': timestamp}
        self._replication_log = []  # List of operations to replicate
        self._stats = {
            'operations_replicated': 0,
            'replication_failures': 0,
        }

    def set_role(self, role: ReplicaRole) -> None:
        """Set replica role.

        Args:
            role: Replica role (leader or follower)
        """
        self._role = role

    def get_role(self) -> ReplicaRole:
        """Get current replica role.

        Returns:
            Current role
        """
        return self._role

    def add_follower(self, follower_id: str, endpoint: str) -> None:
        """Add a follower replica.

        Args:
            follower_id: Follower identifier
            endpoint: Follower endpoint
        """
        self._followers[follower_id] = {
            'endpoint': endpoint,
            'last_ack': time.time(),
            'operations_sent': 0,
            'operations_acked': 0,
        }

    def remove_follower(self, follower_id: str) -> bool:
        """Remove a follower replica.

        Args:
            follower_id: Follower identifier

        Returns:
            True if follower was removed
        """
        if follower_id in self._followers:
            del self._followers[follower_id]
            return True
        return False

    def replicate_operation(self, operation: str, table: str, data: Any) -> int:
        """Replicate an operation to followers.

        Args:
            operation: Operation type (INSERT/UPDATE/DELETE)
            table: Table name
            data: Operation data

        Returns:
            Number of followers that acknowledged
        """
        if self._role != ReplicaRole.LEADER:
            # Only leaders can replicate
            return 0

        # Create replication entry
        entry = {
            'timestamp': time.time(),
            'operation': operation,
            'table': table,
            'data': data,
        }

        self._replication_log.append(entry)

        # Keep log bounded (last 10000 entries)
        if len(self._replication_log) > 10000:
            self._replication_log = self._replication_log[-10000:]

        # In a real system, this would send the operation to followers
        # For this implementation, we simulate synchronous replication
        acks = 0

        for follower_id, follower_info in self._followers.items():
            try:
                # Simulate sending operation to follower
                # In real system: send HTTP request, RPC call, etc.

                # For simulation, assume all followers acknowledge
                follower_info['last_ack'] = time.time()
                follower_info['operations_sent'] += 1
                follower_info['operations_acked'] += 1
                acks += 1

            except Exception as e:
                # Replication failed for this follower
                self._stats['replication_failures'] += 1

        self._stats['operations_replicated'] += 1
        return acks

    def get_replication_lag(self) -> Dict[str, float]:
        """Get replication lag for each follower.

        Returns:
            Dictionary of follower_id -> lag in seconds
        """
        now = time.time()
        lag = {}

        for follower_id, follower_info in self._followers.items():
            # Lag is time since last acknowledgment
            lag[follower_id] = now - follower_info['last_ack']

        return lag

    def get_stats(self) -> Dict[str, Any]:
        """Get replication statistics.

        Returns:
            Replication statistics
        """
        return {
            'role': self._role.value,
            'followers': len(self._followers),
            'operations_replicated': self._stats['operations_replicated'],
            'replication_failures': self._stats['replication_failures'],
            'replication_log_size': len(self._replication_log),
            'follower_details': {
                fid: {
                    'endpoint': finfo['endpoint'],
                    'operations_sent': finfo['operations_sent'],
                    'operations_acked': finfo['operations_acked'],
                    'lag_seconds': time.time() - finfo['last_ack'],
                }
                for fid, finfo in self._followers.items()
            }
        }

    def get_follower_count(self) -> int:
        """Get number of followers.

        Returns:
            Number of followers
        """
        return len(self._followers)

    def clear_log(self) -> None:
        """Clear replication log."""
        self._replication_log.clear()
