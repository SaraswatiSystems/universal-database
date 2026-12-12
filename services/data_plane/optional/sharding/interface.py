"""Sharding service interface aliases.

Provides backward-compatible names for sharding enums and interfaces.
The canonical definitions live in interfaces.py; this module re-exports
them under alternative names used by some callers.
"""

from services.data_plane.optional.sharding.interfaces import (
    IShardingService,
    ShardingStrategy as ShardStrategy,
    ShardStatus,
)

__all__ = [
    "IShardingService",
    "ShardStrategy",
    "ShardStatus",
]
