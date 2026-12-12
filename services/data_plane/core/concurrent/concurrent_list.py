"""
Concurrent List Implementation

Thread-safe list with read-write lock for concurrent access.
"""

import copy
from typing import Any, Callable, Iterator, List, Optional, TypeVar

from .rw_lock import ReadWriteLock, ReadLockContext, WriteLockContext

T = TypeVar('T')


class ConcurrentList:
    """
    Thread-safe list with read-write lock.

    Provides concurrent read access while serializing writes.
    All operations return copies of data to prevent external modification
    of internal state.

    Usage:
        lst = ConcurrentList()
        lst.append("item")
        items = lst.to_list()
    """

    def __init__(self, initial_data: Optional[List[T]] = None):
        """
        Initialize concurrent list.

        Args:
            initial_data: Optional initial data to populate
        """
        self._data: List[T] = []
        if initial_data:
            self._data = copy.deepcopy(initial_data)
        self._lock = ReadWriteLock()

    def append(self, item: T) -> None:
        """
        Append item to end of list.

        Args:
            item: Item to append
        """
        with WriteLockContext(self._lock):
            if isinstance(item, (dict, list)):
                self._data.append(copy.deepcopy(item))
            else:
                self._data.append(item)

    def extend(self, items: List[T]) -> None:
        """
        Extend list with multiple items.

        Args:
            items: Items to add
        """
        with WriteLockContext(self._lock):
            for item in items:
                if isinstance(item, (dict, list)):
                    self._data.append(copy.deepcopy(item))
                else:
                    self._data.append(item)

    def insert(self, index: int, item: T) -> None:
        """
        Insert item at index.

        Args:
            index: Position to insert at
            item: Item to insert
        """
        with WriteLockContext(self._lock):
            if isinstance(item, (dict, list)):
                self._data.insert(index, copy.deepcopy(item))
            else:
                self._data.insert(index, item)

    def get(self, index: int) -> Optional[T]:
        """
        Get item at index.

        Args:
            index: Index to retrieve

        Returns:
            Item at index, or None if index out of bounds
        """
        with ReadLockContext(self._lock):
            if 0 <= index < len(self._data):
                item = self._data[index]
                if isinstance(item, (dict, list)):
                    return copy.deepcopy(item)
                return item
            return None

    def set(self, index: int, item: T) -> bool:
        """
        Set item at index.

        Args:
            index: Index to set
            item: New item value

        Returns:
            True if set successfully, False if index out of bounds
        """
        with WriteLockContext(self._lock):
            if 0 <= index < len(self._data):
                if isinstance(item, (dict, list)):
                    self._data[index] = copy.deepcopy(item)
                else:
                    self._data[index] = item
                return True
            return False

    def remove(self, item: T) -> bool:
        """
        Remove first occurrence of item.

        Args:
            item: Item to remove

        Returns:
            True if item was removed
        """
        with WriteLockContext(self._lock):
            try:
                self._data.remove(item)
                return True
            except ValueError:
                return False

    def remove_at(self, index: int) -> Optional[T]:
        """
        Remove and return item at index.

        Args:
            index: Index to remove

        Returns:
            Removed item, or None if index out of bounds
        """
        with WriteLockContext(self._lock):
            if 0 <= index < len(self._data):
                item = self._data.pop(index)
                if isinstance(item, (dict, list)):
                    return copy.deepcopy(item)
                return item
            return None

    def pop(self) -> Optional[T]:
        """
        Remove and return last item.

        Returns:
            Last item, or None if list is empty
        """
        with WriteLockContext(self._lock):
            if self._data:
                item = self._data.pop()
                if isinstance(item, (dict, list)):
                    return copy.deepcopy(item)
                return item
            return None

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

    def size(self) -> int:
        """
        Get number of items.

        Returns:
            Number of items
        """
        with ReadLockContext(self._lock):
            return len(self._data)

    def is_empty(self) -> bool:
        """
        Check if list is empty.

        Returns:
            True if empty
        """
        with ReadLockContext(self._lock):
            return len(self._data) == 0

    def contains(self, item: T) -> bool:
        """
        Check if item exists in list.

        Args:
            item: Item to check

        Returns:
            True if item exists
        """
        with ReadLockContext(self._lock):
            return item in self._data

    def index_of(self, item: T) -> int:
        """
        Get index of first occurrence of item.

        Args:
            item: Item to find

        Returns:
            Index of item, or -1 if not found
        """
        with ReadLockContext(self._lock):
            try:
                return self._data.index(item)
            except ValueError:
                return -1

    def to_list(self) -> List[T]:
        """
        Get a snapshot copy of all items.

        Returns:
            Deep copy of internal list
        """
        with ReadLockContext(self._lock):
            return copy.deepcopy(self._data)

    def filter(self, predicate: Callable[[T], bool]) -> List[T]:
        """
        Get filtered list of items matching predicate.

        Args:
            predicate: Function returning True for items to include

        Returns:
            List of matching items (copies)
        """
        with ReadLockContext(self._lock):
            result = []
            for item in self._data:
                if predicate(item):
                    if isinstance(item, (dict, list)):
                        result.append(copy.deepcopy(item))
                    else:
                        result.append(item)
            return result

    def find(self, predicate: Callable[[T], bool]) -> Optional[T]:
        """
        Find first item matching predicate.

        Args:
            predicate: Function returning True for match

        Returns:
            First matching item, or None if not found
        """
        with ReadLockContext(self._lock):
            for item in self._data:
                if predicate(item):
                    if isinstance(item, (dict, list)):
                        return copy.deepcopy(item)
                    return item
            return None

    def remove_if(self, predicate: Callable[[T], bool]) -> int:
        """
        Remove all items matching predicate.

        Args:
            predicate: Function returning True for items to remove

        Returns:
            Number of items removed
        """
        with WriteLockContext(self._lock):
            original_len = len(self._data)
            self._data = [item for item in self._data if not predicate(item)]
            return original_len - len(self._data)

    def sort(self, key: Optional[Callable[[T], Any]] = None, reverse: bool = False) -> None:
        """
        Sort list in place.

        Args:
            key: Optional key function for sorting
            reverse: If True, sort in descending order
        """
        with WriteLockContext(self._lock):
            self._data.sort(key=key, reverse=reverse)

    def reverse(self) -> None:
        """Reverse list in place."""
        with WriteLockContext(self._lock):
            self._data.reverse()

    def slice(self, start: int = 0, end: Optional[int] = None) -> List[T]:
        """
        Get a slice of the list.

        Args:
            start: Start index (inclusive)
            end: End index (exclusive), None for end of list

        Returns:
            List slice (copies)
        """
        with ReadLockContext(self._lock):
            if end is None:
                end = len(self._data)
            return copy.deepcopy(self._data[start:end])

    def __len__(self) -> int:
        return self.size()

    def __contains__(self, item: T) -> bool:
        return self.contains(item)

    def __getitem__(self, index: int) -> T:
        item = self.get(index)
        if item is None:
            with ReadLockContext(self._lock):
                if not (0 <= index < len(self._data)):
                    raise IndexError(f"Index {index} out of range")
        return item

    def __setitem__(self, index: int, item: T) -> None:
        if not self.set(index, item):
            raise IndexError(f"Index {index} out of range")

    def __iter__(self) -> Iterator[T]:
        """
        Iterate over a snapshot of the list.

        Note: This iterates over a copy, so modifications during
        iteration won't be reflected.
        """
        return iter(self.to_list())


class BoundedConcurrentList(ConcurrentList):
    """
    Concurrent list with maximum size limit.

    When the list reaches max size, oldest items are automatically
    removed (FIFO behavior).
    """

    def __init__(self, max_size: int, initial_data: Optional[List[T]] = None):
        """
        Initialize bounded concurrent list.

        Args:
            max_size: Maximum number of items
            initial_data: Optional initial data
        """
        super().__init__(initial_data)
        self._max_size = max_size
        # Trim if initial data exceeds max size
        if len(self._data) > max_size:
            self._data = self._data[-max_size:]

    def append(self, item: T) -> Optional[T]:
        """
        Append item, removing oldest if at capacity.

        Args:
            item: Item to append

        Returns:
            Removed item if list was at capacity, None otherwise
        """
        with WriteLockContext(self._lock):
            removed = None
            if len(self._data) >= self._max_size:
                removed = self._data.pop(0)
                if isinstance(removed, (dict, list)):
                    removed = copy.deepcopy(removed)

            if isinstance(item, (dict, list)):
                self._data.append(copy.deepcopy(item))
            else:
                self._data.append(item)

            return removed

    def get_max_size(self) -> int:
        """Get maximum size limit."""
        return self._max_size

    def is_full(self) -> bool:
        """Check if list is at capacity."""
        with ReadLockContext(self._lock):
            return len(self._data) >= self._max_size
