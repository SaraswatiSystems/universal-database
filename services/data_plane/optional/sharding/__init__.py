"""
Sharding Module - Phase 4

Provides hash and range-based horizontal partitioning with
consistent hashing, shard routing, and rebalancing.
"""

from .interfaces import ShardingStrategy, ShardStatus, IShardingService
from .service import (
    DataPlaneShardingService,
    HashShardingService,
    RangeShardingService,
    ConsistentHashShardingService,
)

__all__ = [
    # Enums & interfaces
    'ShardingStrategy',
    'ShardStatus',
    'IShardingService',
    # Implementations
    'DataPlaneShardingService',
    'HashShardingService',
    'RangeShardingService',
    'ConsistentHashShardingService',
]
