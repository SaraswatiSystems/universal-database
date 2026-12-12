"""
Concurrent Dictionary Implementation

Thread-safe dictionary with read-write lock for concurrent access.
"""

from typing import Any, Callable, Dict, Iterator, List, Optional, Tuple, TypeVar

from .rw_lock import ReadWriteLock, ReadLockContext, WriteLockContext

K = TypeVar('K')
V = TypeVar('V')


class ConcurrentDict:
    """
    Thread-safe dictionary with read-write lock.

    Provides concurrent read access while serializing writes.
    All operations return copies of data to prevent external modification
    of internal state.

    Usage:
        d = ConcurrentDict()
        d.put("key", "value")
        value = d.get("key")
    """

    def __init__(self, initial_data: Optional[Dict[K, V]] = None):
        """
        Initialize concurrent dictionary.

        Args:
            initial_data: Optional initial data to populate
        """
        self._data: Dict[K, V] = {}
        if initial_data:
            self._data.update(initial_data)
        self._lock = ReadWriteLock()

    def get(self, key: K, default: Optional[V] = None) -> Optional[V]:
        """
        Get value for key.

        Args:
            key: Dictionary key
            default: Default value if key not found

        Returns:
            Value for key, or default if not found
        """
        with ReadLockContext(self._lock):
            value = self._data.get(key, default)
            # Return copy if value is mutable
            if isinstance(value, (dict, list)):
                import copy
                return copy.deepcopy(value)
            return value

    def put(self, key: K, value: V) -> Optional[V]:
        """
        Put key-value pair.

        Args:
            key: Dictionary key
            value: Value to store

        Returns:
            Previous value if key existed, None otherwise
        """
        with WriteLockContext(self._lock):
            old_value = self._data.get(key)
            # Store copy if value is mutable
            if isinstance(value, (dict, list)):
                import copy
                self._data[key] = copy.deepcopy(value)
            else:
                self._data[key] = value
            return old_value

    def delete(self, key: K) -> bool:
        """
        Delete key from dictionary.

        Args:
            key: Key to delete

        Returns:
            True if key was deleted, False if not found
        """
        with WriteLockContext(self._lock):
            if key in self._data:
                del self._data[key]
                return True
            return False

    def contains(self, key: K) -> bool:
        """
        Check if key exists.

        Args:
            key: Key to check

        Returns:
            True if key exists
        """
        with ReadLockContext(self._lock):
            return key in self._data

    def keys(self) -> List[K]:
        """
        Get list of all keys.

        Returns:
            List of keys (snapshot)
        """
        with ReadLockContext(self._lock):
            return list(self._data.keys())

    def values(self) -> List[V]:
        """
        Get list of all values.

        Returns:
            List of values (deep copied if mutable)
        """
        import copy
        with ReadLockContext(self._lock):
            return [
                copy.deepcopy(v) if isinstance(v, (dict, list)) else v
                for v in self._data.values()
            ]

    def items(self) -> List[Tuple[K, V]]:
        """
        Get list of all key-value pairs.

        Returns:
            List of (key, value) tuples (snapshot)
        """
        import copy
        with ReadLockContext(self._lock):
            return [
                (k, copy.deepcopy(v) if isinstance(v, (dict, list)) else v)
                for k, v in self._data.items()
            ]

    def size(self) -> int:
        """
        Get number of items.

        Returns:
            Number of key-value pairs
        """
        with ReadLockContext(self._lock):
            return len(self._data)

    def is_empty(self) -> bool:
        """
        Check if dictionary is empty.

        Returns:
            True if empty
        """
        with ReadLockContext(self._lock):
            return len(self._data) == 0

    def clear(self) -> int:
        """
        Clear all items.

        Returns:
            Number of items cleared
        """
        with WriteLockContext(self._lock):
            count = len(self._data)
            self._data.clear()
            return count

    def update(self, data: Dict[K, V]) -> None:
        """
        Update with multiple key-value pairs.

        Args:
            data: Dictionary of items to add/update
        """
        import copy
        with WriteLockContext(self._lock):
            for key, value in data.items():
                if isinstance(value, (dict, list)):
                    self._data[key] = copy.deepcopy(value)
                else:
                    self._data[key] = value

    def get_or_default(self, key: K, default_factory: Callable[[], V]) -> V:
        """
        Get value or create default if not exists.

        Args:
            key: Dictionary key
            default_factory: Factory function to create default value

        Returns:
            Existing value or newly created default
        """
        # First try read-only check
        with ReadLockContext(self._lock):
            if key in self._data:
                value = self._data[key]
                if isinstance(value, (dict, list)):
                    import copy
                    return copy.deepcopy(value)
                return value

        # Need to create default - upgrade to write lock
        with WriteLockContext(self._lock):
            # Double-check after acquiring write lock
            if key in self._data:
                value = self._data[key]
                if isinstance(value, (dict, list)):
                    import copy
                    return copy.deepcopy(value)
                return value

            # Create and store default
            value = default_factory()
            if isinstance(value, (dict, list)):
                import copy
                self._data[key] = copy.deepcopy(value)
            else:
                self._data[key] = value
            return value

    def compute_if_present(
        self,
        key: K,
        compute_fn: Callable[[V], V]
    ) -> Optional[V]:
        """
        Atomically compute new value if key exists.

        Args:
            key: Dictionary key
            compute_fn: Function to compute new value from old

        Returns:
            New value if key existed, None otherwise
        """
        with WriteLockContext(self._lock):
            if key not in self._data:
                return None

            old_value = self._data[key]
            new_value = compute_fn(old_value)

            if isinstance(new_value, (dict, list)):
                import copy
                self._data[key] = copy.deepcopy(new_value)
            else:
                self._data[key] = new_value

            return new_value

    def compute_if_absent(
        self,
        key: K,
        compute_fn: Callable[[K], V]
    ) -> V:
        """
        Atomically compute value if key doesn't exist.

        Args:
            key: Dictionary key
            compute_fn: Function to compute value from key

        Returns:
            Existing or newly computed value
        """
        with WriteLockContext(self._lock):
            if key in self._data:
                value = self._data[key]
                if isinstance(value, (dict, list)):
                    import copy
                    return copy.deepcopy(value)
                return value

            value = compute_fn(key)
            if isinstance(value, (dict, list)):
                import copy
                self._data[key] = copy.deepcopy(value)
            else:
                self._data[key] = value

            return value

    def put_if_absent(self, key: K, value: V) -> Optional[V]:
        """
        Put value only if key doesn't exist.

        Args:
            key: Dictionary key
            value: Value to store

        Returns:
            Existing value if key existed, None if value was stored
        """
        with WriteLockContext(self._lock):
            if key in self._data:
                existing = self._data[key]
                if isinstance(existing, (dict, list)):
                    import copy
                    return copy.deepcopy(existing)
                return existing

            if isinstance(value, (dict, list)):
                import copy
                self._data[key] = copy.deepcopy(value)
            else:
                self._data[key] = value
            return None

    def snapshot(self) -> Dict[K, V]:
        """
        Get a snapshot copy of all data.

        Returns:
            Deep copy of internal dictionary
        """
        import copy
        with ReadLockContext(self._lock):
            return copy.deepcopy(self._data)

    def __len__(self) -> int:
        return self.size()

    def __contains__(self, key: K) -> bool:
        return self.contains(key)

    def __getitem__(self, key: K) -> V:
        value = self.get(key)
        if value is None and not self.contains(key):
            raise KeyError(key)
        return value

    def __setitem__(self, key: K, value: V) -> None:
        self.put(key, value)

    def __delitem__(self, key: K) -> None:
        if not self.delete(key):
            raise KeyError(key)
