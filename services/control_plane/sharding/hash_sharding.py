# Hash-based Sharding Service Implementation

import hashlib
from typing import Any, Dict, List, Optional
from services.control_plane.sharding.interface import ShardingService, ShardingStrategy


class HashShardingService(ShardingService):
    """Hash-based sharding implementation."""

    def __init__(self):
        """Initialize hash sharding service."""
        self._shards = {}  # shard_id -> {'endpoint': str, 'hash_range': (start, end)}
        self._shard_list = []  # Ordered list of shard IDs for consistent routing
        self._strategy = ShardingStrategy.HASH
        self._stats = {
            'total_lookups': 0,
            'shard_distribution': {},
        }

    def add_shard(self, shard_id: str, endpoint: str, range_start: Optional[Any] = None,
                  range_end: Optional[Any] = None) -> None:
        """Add a shard.

        Args:
            shard_id: Shard identifier
            endpoint: Shard endpoint
            range_start: Not used for hash sharding
            range_end: Not used for hash sharding
        """
        if shard_id in self._shards:
            raise ValueError(f"Shard {shard_id} already exists")

        self._shards[shard_id] = {
            'endpoint': endpoint,
            'records': 0,
        }
        self._shard_list.append(shard_id)
        self._stats['shard_distribution'][shard_id] = 0

    def remove_shard(self, shard_id: str) -> bool:
        """Remove a shard.

        Args:
            shard_id: Shard identifier

        Returns:
            True if shard was removed
        """
        if shard_id not in self._shards:
            return False

        del self._shards[shard_id]
        self._shard_list.remove(shard_id)

        if shard_id in self._stats['shard_distribution']:
            del self._stats['shard_distribution'][shard_id]

        return True

    def get_shard(self, key: Any) -> Optional[str]:
        """Get shard ID for a given key using hash function.

        Args:
            key: Shard key value

        Returns:
            Shard ID or None
        """
        # AUD33-18: same key rules as the data-plane router: NaN/unhashable
        # refused, equal keys (1/True/1.0) hash alike. Validate before the
        # empty-ring check (AUD33-18-F1).
        from services.data_plane.optional.sharding.service import (
            _validate_key, canonical_key_text)
        _validate_key(key)
        if not self._shard_list:
            return None

        key_str = canonical_key_text(key)
        hash_value = int(hashlib.md5(key_str.encode()).hexdigest(), 16)

        # Map to shard using modulo
        shard_index = hash_value % len(self._shard_list)
        shard_id = self._shard_list[shard_index]

        # Update stats
        self._stats['total_lookups'] += 1
        self._stats['shard_distribution'][shard_id] = \
            self._stats['shard_distribution'].get(shard_id, 0) + 1

        return shard_id

    def get_all_shards(self) -> List[str]:
        """Get list of all shard IDs.

        Returns:
            List of shard IDs
        """
        return list(self._shard_list)

    def rebalance(self) -> Dict[str, Any]:
        """Rebalance data across shards.

        For hash sharding, rebalancing requires rehashing all keys.
        Not implemented here.

        Raises:
            NotImplementedError: always; see data_plane/optional/sharding.
        """
        raise NotImplementedError(
            "control-plane hash sharding rebalance is not implemented; this "
            "control-plane copy is standalone and unused by the engine. Use "
            "services/data_plane/optional/sharding (DatabaseEngine.rebalance / "
            "split_shard) instead")

    def get_stats(self) -> Dict[str, Any]:
        """Get sharding statistics.

        Returns:
            Sharding statistics
        """
        return {
            'strategy': self._strategy.value,
            'total_shards': len(self._shards),
            'total_lookups': self._stats['total_lookups'],
            'shard_distribution': dict(self._stats['shard_distribution']),
            'shards': {
                sid: {
                    'endpoint': sinfo['endpoint'],
                    'records': sinfo['records'],
                }
                for sid, sinfo in self._shards.items()
            }
        }


class RangeShardingService(ShardingService):
    """Range-based sharding implementation."""

    def __init__(self):
        """Initialize range sharding service."""
        self._shards = {}  # shard_id -> {'endpoint': str, 'range': (start, end)}
        self._strategy = ShardingStrategy.RANGE
        self._stats = {
            'total_lookups': 0,
            'shard_distribution': {},
        }

    def add_shard(self, shard_id: str, endpoint: str, range_start: Optional[Any] = None,
                  range_end: Optional[Any] = None) -> None:
        """Add a shard with a range.

        Args:
            shard_id: Shard identifier
            endpoint: Shard endpoint
            range_start: Start of range (inclusive)
            range_end: End of range (exclusive)
        """
        if shard_id in self._shards:
            raise ValueError(f"Shard {shard_id} already exists")

        if range_start is None or range_end is None:
            raise ValueError("Range sharding requires range_start and range_end")

        self._shards[shard_id] = {
            'endpoint': endpoint,
            'range': (range_start, range_end),
            'records': 0,
        }
        self._stats['shard_distribution'][shard_id] = 0

    def remove_shard(self, shard_id: str) -> bool:
        """Remove a shard.

        Args:
            shard_id: Shard identifier

        Returns:
            True if shard was removed
        """
        if shard_id not in self._shards:
            return False

        del self._shards[shard_id]

        if shard_id in self._stats['shard_distribution']:
            del self._stats['shard_distribution'][shard_id]

        return True

    def get_shard(self, key: Any) -> Optional[str]:
        """Get shard ID for a given key based on range.

        Args:
            key: Shard key value

        Returns:
            Shard ID or None
        """
        # AUD33-18-F2: NaN/unhashable keys refused; bool is not a range key.
        from services.data_plane.optional.sharding.service import _validate_key
        _validate_key(key)
        if isinstance(key, bool):
            raise ValueError("Range sharding key must not be a bool")
        # Find shard whose range contains the key
        for shard_id, shard_info in self._shards.items():
            range_start, range_end = shard_info['range']

            try:
                inside = range_start <= key < range_end
            except TypeError:
                # AUD33-18-F3: a key that cannot be ordered against the
                # ranges (None, str vs int, ...) is a caller error.
                raise ValueError(
                    f"Range sharding key of type {type(key).__name__} cannot be "
                    f"compared with the shard ranges") from None
            if inside:
                # Update stats
                self._stats['total_lookups'] += 1
                self._stats['shard_distribution'][shard_id] = \
                    self._stats['shard_distribution'].get(shard_id, 0) + 1
                return shard_id

        # Key doesn't fall in any range
        return None

    def get_all_shards(self) -> List[str]:
        """Get list of all shard IDs.

        Returns:
            List of shard IDs
        """
        return list(self._shards.keys())

    def rebalance(self) -> Dict[str, Any]:
        """Rebalance data across shards.

        Not implemented here.

        Raises:
            NotImplementedError: always; see data_plane/optional/sharding.
        """
        raise NotImplementedError(
            "control-plane range sharding rebalance is not implemented; this "
            "control-plane copy is standalone and unused by the engine. Use "
            "services/data_plane/optional/sharding (DatabaseEngine.rebalance / "
            "split_shard) instead")

    def get_stats(self) -> Dict[str, Any]:
        """Get sharding statistics.

        Returns:
            Sharding statistics
        """
        return {
            'strategy': self._strategy.value,
            'total_shards': len(self._shards),
            'total_lookups': self._stats['total_lookups'],
            'shard_distribution': dict(self._stats['shard_distribution']),
            'shards': {
                sid: {
                    'endpoint': sinfo['endpoint'],
                    'range': sinfo['range'],
                    'records': sinfo['records'],
                }
                for sid, sinfo in self._shards.items()
            }
        }
