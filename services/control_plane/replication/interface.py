# Replication Service Interface

from abc import ABC, abstractmethod
from typing import Any, Dict, List, Optional
from enum import Enum


class ReplicaRole(Enum):
    """Role of a replica."""
    LEADER = "leader"
    FOLLOWER = "follower"


class ReplicationService(ABC):
    """Interface for database replication."""

    @abstractmethod
    def set_role(self, role: ReplicaRole) -> None:
        """Set replica role.

        Args:
            role: Replica role (leader or follower)
        """
        pass

    @abstractmethod
    def get_role(self) -> ReplicaRole:
        """Get current replica role.

        Returns:
            Current role
        """
        pass

    @abstractmethod
    def add_follower(self, follower_id: str, endpoint: str) -> None:
        """Add a follower replica.

        Args:
            follower_id: Follower identifier
            endpoint: Follower endpoint
        """
        pass

    @abstractmethod
    def remove_follower(self, follower_id: str) -> bool:
        """Remove a follower replica.

        Args:
            follower_id: Follower identifier

        Returns:
            True if follower was removed
        """
        pass

    @abstractmethod
    def replicate_operation(self, operation: str, table: str, data: Any) -> int:
        """Replicate an operation to followers.

        Args:
            operation: Operation type (INSERT/UPDATE/DELETE)
            table: Table name
            data: Operation data

        Returns:
            Number of followers that acknowledged
        """
        pass

    @abstractmethod
    def get_replication_lag(self) -> Dict[str, float]:
        """Get replication lag for each follower.

        Returns:
            Dictionary of follower_id -> lag in seconds
        """
        pass

    @abstractmethod
    def get_stats(self) -> Dict[str, Any]:
        """Get replication statistics.

        Returns:
            Replication statistics
        """
        pass
