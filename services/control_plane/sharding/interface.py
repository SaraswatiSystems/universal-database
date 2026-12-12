# Sharding Service Interface

from abc import ABC, abstractmethod
from typing import Any, Dict, List, Optional
from enum import Enum


class ShardingStrategy(Enum):
    """Sharding strategies."""
    HASH = "hash"
    RANGE = "range"
    CONSISTENT_HASH = "consistent_hash"


class ShardingService(ABC):
    """Interface for database sharding."""

    @abstractmethod
    def add_shard(self, shard_id: str, endpoint: str, range_start: Optional[Any] = None,
                  range_end: Optional[Any] = None) -> None:
        """Add a shard.

        Args:
            shard_id: Shard identifier
            endpoint: Shard endpoint
            range_start: Start of range (for range sharding)
            range_end: End of range (for range sharding)
        """
        pass

    @abstractmethod
    def remove_shard(self, shard_id: str) -> bool:
        """Remove a shard.

        Args:
            shard_id: Shard identifier

        Returns:
            True if shard was removed
        """
        pass

    @abstractmethod
    def get_shard(self, key: Any) -> Optional[str]:
        """Get shard ID for a given key.

        Args:
            key: Shard key value

        Returns:
            Shard ID or None
        """
        pass

    @abstractmethod
    def get_all_shards(self) -> List[str]:
        """Get list of all shard IDs.

        Returns:
            List of shard IDs
        """
        pass

    @abstractmethod
    def rebalance(self) -> Dict[str, Any]:
        """Rebalance data across shards.

        Returns:
            Rebalancing statistics
        """
        pass

    @abstractmethod
    def get_stats(self) -> Dict[str, Any]:
        """Get sharding statistics.

        Returns:
            Sharding statistics
        """
        pass
