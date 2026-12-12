"""Data plane sharding service interfaces."""

from abc import ABC, abstractmethod
from enum import Enum
from typing import Any, Dict, List, Optional, Tuple


class ShardingStrategy(Enum):
    """Sharding strategy types."""
    HASH = "hash"
    RANGE = "range"
    CONSISTENT_HASH = "consistent_hash"


class ShardStatus(Enum):
    """Status of a shard."""
    ACTIVE = "active"
    DRAINING = "draining"
    INACTIVE = "inactive"
    REBALANCING = "rebalancing"


class IShardingService(ABC):
    """Interface for data plane sharding service.

    Provides shard management, key routing, rebalancing,
    and monitoring capabilities for both hash-based and
    range-based partitioning strategies.
    """

    @abstractmethod
    def add_shard(self, shard_id: str, endpoint: str,
                  range_start: Optional[Any] = None,
                  range_end: Optional[Any] = None) -> None:
        """Add a new shard to the cluster.

        Args:
            shard_id: Unique shard identifier.
            endpoint: Network endpoint for the shard.
            range_start: Start of key range (for range sharding).
            range_end: End of key range (for range sharding).

        Raises:
            ValueError: If shard_id already exists or parameters are invalid.
        """
        pass

    @abstractmethod
    def remove_shard(self, shard_id: str) -> bool:
        """Remove a shard from the cluster.

        Args:
            shard_id: Shard identifier to remove.

        Returns:
            True if shard was removed, False if not found.
        """
        pass

    @abstractmethod
    def get_shard(self, key: Any) -> Optional[str]:
        """Route a key to the appropriate shard.

        Args:
            key: The key to route.

        Returns:
            Shard ID the key maps to, or None if no shard found.
        """
        pass

    @abstractmethod
    def get_all_shards(self) -> List[str]:
        """Get all shard IDs in the cluster.

        Returns:
            List of shard IDs.
        """
        pass

    @abstractmethod
    def get_shard_info(self, shard_id: str) -> Optional[Dict[str, Any]]:
        """Get detailed metadata for a shard.

        Args:
            shard_id: Shard identifier.

        Returns:
            Dictionary with shard metadata, or None if not found.
        """
        pass

    @abstractmethod
    def set_shard_status(self, shard_id: str, status: ShardStatus) -> bool:
        """Update the status of a shard.

        Args:
            shard_id: Shard identifier.
            status: New status value.

        Returns:
            True if status was updated, False if shard not found.
        """
        pass

    @abstractmethod
    def rebalance(self) -> Dict[str, Any]:
        """Rebalance data across shards.

        Returns:
            Dictionary with rebalancing statistics.
        """
        pass

    @abstractmethod
    def get_stats(self) -> Dict[str, Any]:
        """Get sharding statistics and monitoring data.

        Returns:
            Dictionary with sharding statistics.
        """
        pass

    @abstractmethod
    def route_operation(self, operation: str, key: Any,
                        data: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        """Route a database operation to the correct shard.

        Args:
            operation: Operation type (e.g., 'read', 'write', 'delete').
            key: The key for routing.
            data: Optional data payload for the operation.

        Returns:
            Dictionary with routing information including shard_id and endpoint.
        """
        pass
