"""Row-Store Engine - B+tree page-based storage for OLTP workloads.

Provides a complete B+tree implementation with:
- Configurable order (fanout) for internal and leaf nodes
- Efficient point lookups via search()
- Range scans via range_search() using leaf-level linked list
- Insert with node splitting
- Delete with node merging/redistribution
"""

from typing import Any, Dict, List, Optional, Tuple


class _BPlusNode:
    """Internal node or leaf node in a B+tree.

    Leaf nodes store (key, value) pairs and are linked together via
    *next_leaf* pointers to support efficient range scans.

    Internal nodes store keys as separator values and maintain a list of
    child pointers (one more child than keys).

    Attributes:
        keys: Sorted list of keys held in this node.
        values: (Leaf only) List of values corresponding to each key.
        children: (Internal only) List of child _BPlusNode references.
        is_leaf: True if this is a leaf node.
        next_leaf: (Leaf only) Pointer to the next leaf in key order.
        parent: Pointer to parent node (None for root).
    """

    __slots__ = ('keys', 'values', 'children', 'is_leaf', 'next_leaf', 'parent')

    def __init__(self, is_leaf: bool = True):
        self.keys: List[Any] = []
        self.values: List[Any] = []       # leaf only
        self.children: List['_BPlusNode'] = []  # internal only
        self.is_leaf: bool = is_leaf
        self.next_leaf: Optional['_BPlusNode'] = None  # leaf only
        self.parent: Optional['_BPlusNode'] = None

    def __repr__(self) -> str:
        kind = "Leaf" if self.is_leaf else "Internal"
        return f"_BPlusNode({kind}, keys={self.keys})"


class BPlusTree:
    """B+tree with configurable order for page-based row storage.

    The *order* (also called the branching factor or fanout) determines
    the maximum number of children an internal node may have.  A node
    can hold at most ``order - 1`` keys.  Leaf nodes hold at most
    ``order - 1`` key/value pairs.

    The minimum number of keys in a non-root node is
    ``ceil(order / 2) - 1``.

    Args:
        order: Maximum number of children per internal node.
               Must be >= 3 to allow meaningful splits.
    """

    def __init__(self, order: int = 50):
        if order < 3:
            raise ValueError("B+tree order must be >= 3")
        self._order: int = order
        self._root: _BPlusNode = _BPlusNode(is_leaf=True)
        self._size: int = 0
        self._height: int = 1

        # Derived limits
        self._max_keys: int = order - 1          # max keys per node
        self._min_keys: int = (order + 1) // 2 - 1  # min keys for non-root

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    @property
    def order(self) -> int:
        """Return the configured order of the tree."""
        return self._order

    @property
    def height(self) -> int:
        """Return the current height of the tree."""
        return self._height

    def __len__(self) -> int:
        return self._size

    def __contains__(self, key: Any) -> bool:
        return self.search(key) is not None

    # ------------------------------------------------------------------
    # Search
    # ------------------------------------------------------------------

    def search(self, key: Any) -> Optional[Any]:
        """Find the value associated with *key*.

        Args:
            key: The key to look up.

        Returns:
            The associated value, or None if the key is not found.
        """
        leaf = self._find_leaf(key)
        for i, k in enumerate(leaf.keys):
            if k == key:
                return leaf.values[i]
        return None

    def range_search(self, start_key: Any, end_key: Any) -> List[Tuple[Any, Any]]:
        """Return all (key, value) pairs where start_key <= key <= end_key.

        Uses the leaf-level linked list for an efficient sequential scan
        once the starting leaf is located.

        Args:
            start_key: Lower bound (inclusive).
            end_key: Upper bound (inclusive).

        Returns:
            List of (key, value) tuples in ascending key order.
        """
        if start_key > end_key:
            return []

        results: List[Tuple[Any, Any]] = []
        leaf = self._find_leaf(start_key)

        while leaf is not None:
            for i, k in enumerate(leaf.keys):
                if k > end_key:
                    return results
                if k >= start_key:
                    results.append((k, leaf.values[i]))
            leaf = leaf.next_leaf

        return results

    # ------------------------------------------------------------------
    # Insert
    # ------------------------------------------------------------------

    def insert(self, key: Any, value: Any) -> None:
        """Insert a key-value pair into the B+tree.

        If the key already exists, its value is updated in place.

        Args:
            key: The key to insert.
            value: The value to associate with the key.
        """
        leaf = self._find_leaf(key)

        # Check for duplicate key -- update in place
        for i, k in enumerate(leaf.keys):
            if k == key:
                leaf.values[i] = value
                return

        # Insert into the leaf in sorted order
        idx = self._bisect_left(leaf.keys, key)
        leaf.keys.insert(idx, key)
        leaf.values.insert(idx, value)
        self._size += 1

        # Split if overflow
        if len(leaf.keys) > self._max_keys:
            self._split_leaf(leaf)

    # ------------------------------------------------------------------
    # Delete
    # ------------------------------------------------------------------

    def delete(self, key: Any) -> bool:
        """Remove *key* from the tree.

        Args:
            key: The key to remove.

        Returns:
            True if the key was found and removed, False otherwise.
        """
        leaf = self._find_leaf(key)

        # Find the key in the leaf
        key_idx = None
        for i, k in enumerate(leaf.keys):
            if k == key:
                key_idx = i
                break

        if key_idx is None:
            return False

        # Remove from leaf
        leaf.keys.pop(key_idx)
        leaf.values.pop(key_idx)
        self._size -= 1

        # If this is the root leaf, nothing more to do (root can underflow)
        if leaf is self._root:
            return True

        # Check for underflow
        if len(leaf.keys) < self._min_keys:
            self._fix_leaf_underflow(leaf)

        return True

    # ------------------------------------------------------------------
    # Bulk / convenience
    # ------------------------------------------------------------------

    def items(self) -> List[Tuple[Any, Any]]:
        """Return all (key, value) pairs in ascending key order."""
        result: List[Tuple[Any, Any]] = []
        node = self._root
        # Descend to leftmost leaf
        while not node.is_leaf:
            node = node.children[0]
        while node is not None:
            for i, k in enumerate(node.keys):
                result.append((k, node.values[i]))
            node = node.next_leaf
        return result

    def keys(self) -> List[Any]:
        """Return all keys in ascending order."""
        return [k for k, _ in self.items()]

    def values(self) -> List[Any]:
        """Return all values in key order."""
        return [v for _, v in self.items()]

    def get_stats(self) -> Dict[str, Any]:
        """Return tree statistics.

        Returns:
            Dict with keys: order, height, size, internal_nodes, leaf_nodes.
        """
        internal_count = 0
        leaf_count = 0

        def _count(node: _BPlusNode) -> None:
            nonlocal internal_count, leaf_count
            if node.is_leaf:
                leaf_count += 1
            else:
                internal_count += 1
                for child in node.children:
                    _count(child)

        _count(self._root)
        return {
            'order': self._order,
            'height': self._height,
            'size': self._size,
            'internal_nodes': internal_count,
            'leaf_nodes': leaf_count,
        }

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    @staticmethod
    def _bisect_left(sorted_list: List[Any], key: Any) -> int:
        """Binary search for the leftmost insertion index of *key*."""
        lo, hi = 0, len(sorted_list)
        while lo < hi:
            mid = (lo + hi) // 2
            if sorted_list[mid] < key:
                lo = mid + 1
            else:
                hi = mid
        return lo

    def _find_leaf(self, key: Any) -> _BPlusNode:
        """Descend from the root to the leaf that should contain *key*."""
        node = self._root
        while not node.is_leaf:
            # Find the child to descend into
            idx = self._bisect_left(node.keys, key)
            # If key matches a separator exactly, go right
            if idx < len(node.keys) and node.keys[idx] == key:
                idx += 1
            node = node.children[idx]
        return node

    # ------------------------------------------------------------------
    # Splitting
    # ------------------------------------------------------------------

    def _split_leaf(self, leaf: _BPlusNode) -> None:
        """Split an overflowing leaf node.

        The right half of keys/values moves to a new leaf.  The first
        key of the new leaf is pushed up into the parent as a separator.
        """
        mid = len(leaf.keys) // 2

        new_leaf = _BPlusNode(is_leaf=True)
        new_leaf.keys = leaf.keys[mid:]
        new_leaf.values = leaf.values[mid:]
        leaf.keys = leaf.keys[:mid]
        leaf.values = leaf.values[:mid]

        # Maintain linked list
        new_leaf.next_leaf = leaf.next_leaf
        leaf.next_leaf = new_leaf

        # Push the first key of new_leaf up as separator
        separator = new_leaf.keys[0]
        self._insert_into_parent(leaf, separator, new_leaf)

    def _split_internal(self, node: _BPlusNode) -> None:
        """Split an overflowing internal node.

        The middle key is *promoted* (not copied) into the parent.
        """
        mid = len(node.keys) // 2
        promote_key = node.keys[mid]

        new_node = _BPlusNode(is_leaf=False)
        new_node.keys = node.keys[mid + 1:]
        new_node.children = node.children[mid + 1:]
        for child in new_node.children:
            child.parent = new_node

        node.keys = node.keys[:mid]
        node.children = node.children[:mid + 1]

        self._insert_into_parent(node, promote_key, new_node)

    def _insert_into_parent(
        self, left: _BPlusNode, key: Any, right: _BPlusNode
    ) -> None:
        """Insert *key* as a separator between *left* and *right* in the parent.

        If *left* is the current root, a new root is created.
        """
        if left is self._root:
            new_root = _BPlusNode(is_leaf=False)
            new_root.keys = [key]
            new_root.children = [left, right]
            left.parent = new_root
            right.parent = new_root
            self._root = new_root
            self._height += 1
            return

        parent = left.parent
        # Locate left child pointer in parent
        idx = parent.children.index(left)
        parent.keys.insert(idx, key)
        parent.children.insert(idx + 1, right)
        right.parent = parent

        # Split parent if overflow
        if len(parent.keys) > self._max_keys:
            self._split_internal(parent)

    # ------------------------------------------------------------------
    # Underflow handling (delete)
    # ------------------------------------------------------------------

    def _fix_leaf_underflow(self, leaf: _BPlusNode) -> None:
        """Rebalance after a leaf underflows.

        Strategy:
        1. Try to borrow from left sibling.
        2. Try to borrow from right sibling.
        3. Merge with a sibling.
        """
        parent = leaf.parent
        if parent is None:
            return  # root -- nothing to fix

        idx = parent.children.index(leaf)

        # Try borrowing from left sibling
        if idx > 0:
            left_sib = parent.children[idx - 1]
            if len(left_sib.keys) > self._min_keys:
                # Borrow the last key/value from left sibling
                borrow_key = left_sib.keys.pop()
                borrow_val = left_sib.values.pop()
                leaf.keys.insert(0, borrow_key)
                leaf.values.insert(0, borrow_val)
                # Update parent separator
                parent.keys[idx - 1] = leaf.keys[0]
                return

        # Try borrowing from right sibling
        if idx < len(parent.children) - 1:
            right_sib = parent.children[idx + 1]
            if len(right_sib.keys) > self._min_keys:
                # Borrow the first key/value from right sibling
                borrow_key = right_sib.keys.pop(0)
                borrow_val = right_sib.values.pop(0)
                leaf.keys.append(borrow_key)
                leaf.values.append(borrow_val)
                # Update parent separator
                parent.keys[idx] = right_sib.keys[0]
                return

        # Merge: prefer merging with left sibling
        if idx > 0:
            left_sib = parent.children[idx - 1]
            # Merge leaf into left sibling
            left_sib.keys.extend(leaf.keys)
            left_sib.values.extend(leaf.values)
            left_sib.next_leaf = leaf.next_leaf
            # Remove separator and leaf pointer from parent
            parent.keys.pop(idx - 1)
            parent.children.pop(idx)
        else:
            # Merge right sibling into leaf
            right_sib = parent.children[idx + 1]
            leaf.keys.extend(right_sib.keys)
            leaf.values.extend(right_sib.values)
            leaf.next_leaf = right_sib.next_leaf
            # Remove separator and right sibling from parent
            parent.keys.pop(idx)
            parent.children.pop(idx + 1)

        # Fix parent underflow (or collapse root)
        if parent is self._root:
            if len(parent.keys) == 0:
                # Root has become empty -- promote sole child
                self._root = parent.children[0]
                self._root.parent = None
                self._height -= 1
        elif len(parent.keys) < self._min_keys:
            self._fix_internal_underflow(parent)

    def _fix_internal_underflow(self, node: _BPlusNode) -> None:
        """Rebalance an internal node that has underflowed after a merge."""
        parent = node.parent
        if parent is None:
            return

        idx = parent.children.index(node)

        # Try borrowing from left sibling
        if idx > 0:
            left_sib = parent.children[idx - 1]
            if len(left_sib.keys) > self._min_keys:
                # Pull separator down from parent
                node.keys.insert(0, parent.keys[idx - 1])
                # Move last child of left sibling to node
                borrowed_child = left_sib.children.pop()
                borrowed_child.parent = node
                node.children.insert(0, borrowed_child)
                # Push last key of left sibling up
                parent.keys[idx - 1] = left_sib.keys.pop()
                return

        # Try borrowing from right sibling
        if idx < len(parent.children) - 1:
            right_sib = parent.children[idx + 1]
            if len(right_sib.keys) > self._min_keys:
                # Pull separator down from parent
                node.keys.append(parent.keys[idx])
                # Move first child of right sibling to node
                borrowed_child = right_sib.children.pop(0)
                borrowed_child.parent = node
                node.children.append(borrowed_child)
                # Push first key of right sibling up
                parent.keys[idx] = right_sib.keys.pop(0)
                return

        # Merge with sibling
        if idx > 0:
            left_sib = parent.children[idx - 1]
            # Pull separator down
            left_sib.keys.append(parent.keys[idx - 1])
            # Merge node into left sibling
            left_sib.keys.extend(node.keys)
            left_sib.children.extend(node.children)
            for child in node.children:
                child.parent = left_sib
            parent.keys.pop(idx - 1)
            parent.children.pop(idx)
        else:
            right_sib = parent.children[idx + 1]
            # Pull separator down
            node.keys.append(parent.keys[idx])
            # Merge right sibling into node
            node.keys.extend(right_sib.keys)
            node.children.extend(right_sib.children)
            for child in right_sib.children:
                child.parent = node
            parent.keys.pop(idx)
            parent.children.pop(idx + 1)

        # Check parent
        if parent is self._root:
            if len(parent.keys) == 0:
                self._root = parent.children[0]
                self._root.parent = None
                self._height -= 1
        elif len(parent.keys) < self._min_keys:
            self._fix_internal_underflow(parent)
