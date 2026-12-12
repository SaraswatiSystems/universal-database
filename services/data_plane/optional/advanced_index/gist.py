"""
GiST (Generalized Search Tree) Index - Phase 17

A balanced tree structure for indexing spatial and range data.
Supports bounding box queries, range queries, and nearest neighbor search.
"""

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Set, Tuple
import threading
import math

from .interface import IGiSTIndex, BoundingBox, Range
from . import snapshot as _snap


@dataclass
class GiSTEntry:
    """An entry in a GiST node."""
    bbox: BoundingBox  # Bounding box for this entry
    doc_id: Optional[str] = None  # For leaf nodes
    child: Optional['GiSTNode'] = None  # For internal nodes


class GiSTNode:
    """A node in the GiST tree."""

    def __init__(self, is_leaf: bool = True, max_entries: int = 50):
        self.is_leaf = is_leaf
        self.max_entries = max_entries
        self.entries: List[GiSTEntry] = []
        self.parent: Optional['GiSTNode'] = None

    def is_full(self) -> bool:
        return len(self.entries) >= self.max_entries

    def get_bbox(self) -> Optional[BoundingBox]:
        """Get bounding box that contains all entries."""
        if not self.entries:
            return None
        bbox = self.entries[0].bbox
        for entry in self.entries[1:]:
            bbox = bbox.union(entry.bbox)
        return bbox


class GiSTIndex(IGiSTIndex):
    """
    GiST implementation for spatial and range indexing.

    Supports:
    - N-dimensional bounding box queries (contains, overlaps)
    - K-nearest neighbor search
    - Range queries for scalar values
    """

    def __init__(
        self,
        dimensions: int = 2,
        max_entries: int = 50,
        min_entries: int = 20
    ):
        self._dimensions = dimensions
        self._max_entries = max_entries
        self._min_entries = min_entries
        self._root: GiSTNode = GiSTNode(is_leaf=True, max_entries=max_entries)
        self._size = 0
        self._lock = threading.RLock()

        # doc_id -> number of live entries. Entries are located for deletion by
        # searching the tree with their key, so no slot positions are cached
        # (cached (node, idx) slots went stale on every split).
        self._doc_index: Dict[str, int] = {}

    def insert(self, key: Any, doc_id: str) -> None:
        """
        Insert a key-document pair.

        Args:
            key: Either a BoundingBox, List[float] (point), or Range
            doc_id: Document identifier
        """
        with self._lock:
            bbox = self._key_to_bbox(key)
            entry = GiSTEntry(bbox=bbox, doc_id=doc_id)

            # Find best leaf node
            leaf = self._choose_subtree(self._root, bbox)

            # Insert entry
            leaf.entries.append(entry)
            self._size += 1

            self._doc_index[doc_id] = self._doc_index.get(doc_id, 0) + 1

            # Enlarge ancestor bounding boxes to cover the new entry
            self._adjust_up(leaf)

            # Handle overflow
            if leaf.is_full():
                self._split(leaf)

    def delete(self, key: Any, doc_id: str) -> bool:
        """Delete one key-document pair. Returns False if not present."""
        with self._lock:
            if doc_id not in self._doc_index:
                return False
            bbox = self._key_to_bbox(key)
            found = self._find_leaf(self._root, bbox, doc_id)
            if found is None:
                return False
            leaf, idx = found
            leaf.entries.pop(idx)
            self._size -= 1
            remaining = self._doc_index[doc_id] - 1
            if remaining:
                self._doc_index[doc_id] = remaining
            else:
                del self._doc_index[doc_id]
            self._condense(leaf)
            return True

    def _find_leaf(
        self, node: GiSTNode, bbox: BoundingBox, doc_id: str
    ) -> Optional[Tuple[GiSTNode, int]]:
        """Locate the leaf entry (node, index) matching bbox and doc_id."""
        if node.is_leaf:
            for i, entry in enumerate(node.entries):
                if entry.doc_id == doc_id and \
                   entry.bbox.min_values == bbox.min_values and \
                   entry.bbox.max_values == bbox.max_values:
                    return node, i
            return None
        for entry in node.entries:
            if entry.child and self._bbox_contains(entry.bbox, bbox):
                found = self._find_leaf(entry.child, bbox, doc_id)
                if found:
                    return found
        return None

    def _adjust_up(self, node: GiSTNode) -> None:
        """Recompute parent-entry bounding boxes from node up to the root."""
        while node.parent is not None:
            parent = node.parent
            for entry in parent.entries:
                if entry.child is node:
                    entry.bbox = node.get_bbox()
                    break
            node = parent

    def _condense(self, node: GiSTNode) -> None:
        """After a delete: drop empty nodes, shrink ancestor boxes, collapse root."""
        while node.parent is not None:
            parent = node.parent
            for i, entry in enumerate(parent.entries):
                if entry.child is node:
                    if node.entries:
                        entry.bbox = node.get_bbox()
                    else:
                        parent.entries.pop(i)
                        node.parent = None
                    break
            node = parent
        # Collapse a root that is empty or has a single child
        while not self._root.is_leaf:
            if not self._root.entries:
                self._root = GiSTNode(is_leaf=True, max_entries=self._max_entries)
            elif len(self._root.entries) == 1:
                child = self._root.entries[0].child
                child.parent = None
                self._root = child
            else:
                break

    def search_contains(self, query: BoundingBox) -> Set[str]:
        """Find documents whose keys are contained in query box."""
        with self._lock:
            results = set()
            self._search_contains_recursive(self._root, query, results)
            return results

    def _search_contains_recursive(
        self,
        node: GiSTNode,
        query: BoundingBox,
        results: Set[str]
    ) -> None:
        """Recursive contains search."""
        for entry in node.entries:
            if node.is_leaf:
                # Check if entry is contained in query
                if self._bbox_contains(query, entry.bbox) and entry.doc_id:
                    results.add(entry.doc_id)
            else:
                # Check if child could contain matching entries
                if entry.child and query.intersects(entry.bbox):
                    self._search_contains_recursive(entry.child, query, results)

    def search_overlaps(self, query: BoundingBox) -> Set[str]:
        """Find documents whose keys overlap with query box."""
        with self._lock:
            results = set()
            self._search_overlaps_recursive(self._root, query, results)
            return results

    def _search_overlaps_recursive(
        self,
        node: GiSTNode,
        query: BoundingBox,
        results: Set[str]
    ) -> None:
        """Recursive overlaps search."""
        for entry in node.entries:
            if query.intersects(entry.bbox):
                if node.is_leaf:
                    if entry.doc_id:
                        results.add(entry.doc_id)
                else:
                    if entry.child:
                        self._search_overlaps_recursive(entry.child, query, results)

    def search_nearest(
        self,
        point: List[float],
        k: int = 1
    ) -> List[Tuple[str, float]]:
        """
        Find k nearest neighbors to point.

        Uses priority queue search for efficiency.

        Args:
            point: Query point coordinates
            k: Number of neighbors to return

        Returns:
            List of (doc_id, distance) sorted by distance

        Raises:
            ValueError: k is not an int in 1..MAX_SEARCH_LIMIT, or the point
                is empty or has non-finite coordinates.
        """
        from .validation import validate_limit, _point
        validate_limit(k, "k")
        point = _point(point, "nearest point")
        with self._lock:
            if self._size == 0:
                return []

            # Priority queue: (min_distance, node_or_entry)
            import heapq
            heap: List[Tuple[float, int, Any, bool]] = []  # (dist, tiebreaker, item, is_entry)
            counter = 0

            # Start with root
            if self._root.entries:
                root_dist = self._min_dist_to_bbox(point, self._root.get_bbox())
                heapq.heappush(heap, (root_dist, counter, self._root, False))
                counter += 1

            results: List[Tuple[str, float]] = []

            while heap and len(results) < k:
                dist, _, item, is_entry = heapq.heappop(heap)

                if is_entry:
                    # This is a leaf entry
                    entry: GiSTEntry = item
                    if entry.doc_id:
                        actual_dist = self._point_to_bbox_distance(point, entry.bbox)
                        results.append((entry.doc_id, actual_dist))
                else:
                    # This is a node
                    node: GiSTNode = item
                    for entry in node.entries:
                        entry_dist = self._min_dist_to_bbox(point, entry.bbox)
                        if node.is_leaf:
                            heapq.heappush(heap, (entry_dist, counter, entry, True))
                        else:
                            if entry.child:
                                heapq.heappush(heap, (entry_dist, counter, entry.child, False))
                        counter += 1

            return results

    def search_range(self, range_query: Range) -> Set[str]:
        """Find documents within range (for 1D scalar data).

        Raises:
            ValueError: a bound is not a finite number, or min > max.
        """
        from .validation import _finite
        lo = _finite(range_query.min_value, "range bound")
        hi = _finite(range_query.max_value, "range bound")
        if lo > hi:
            raise ValueError("range lo must be <= hi")
        with self._lock:
            # Convert range to 1D bounding box
            bbox = BoundingBox(
                min_values=[float(range_query.min_value)],
                max_values=[float(range_query.max_value)]
            )
            return self.search_overlaps(bbox)

    def _key_to_bbox(self, key: Any) -> BoundingBox:
        """Convert various key types to bounding box."""
        if isinstance(key, BoundingBox):
            return key
        elif isinstance(key, Range):
            return BoundingBox(
                min_values=[float(key.min_value)],
                max_values=[float(key.max_value)]
            )
        elif isinstance(key, (list, tuple)):
            # Point - create zero-volume box
            values = [float(v) for v in key]
            return BoundingBox(min_values=values, max_values=values.copy())
        elif isinstance(key, (int, float)):
            # Scalar - create 1D point
            return BoundingBox(min_values=[float(key)], max_values=[float(key)])
        else:
            raise ValueError(f"Unsupported key type: {type(key)}")

    def _choose_subtree(self, node: GiSTNode, bbox: BoundingBox) -> GiSTNode:
        """Choose best subtree for insertion."""
        if node.is_leaf:
            return node

        # Find entry with minimum enlargement
        best_entry = None
        best_enlargement = float('inf')
        best_area = float('inf')

        for entry in node.entries:
            if entry.child:
                enlargement = entry.bbox.enlargement(bbox)
                area = entry.bbox.area()

                if enlargement < best_enlargement or \
                   (enlargement == best_enlargement and area < best_area):
                    best_entry = entry
                    best_enlargement = enlargement
                    best_area = area

        if best_entry and best_entry.child:
            return self._choose_subtree(best_entry.child, bbox)
        return node

    def _split(self, node: GiSTNode) -> None:
        """Split an overflow node."""
        if len(node.entries) <= self._max_entries:
            return

        # Quadratic split: pick two seeds that waste most space
        entries = node.entries
        seed1_idx, seed2_idx = self._pick_seeds(entries)

        # Create new node
        new_node = GiSTNode(is_leaf=node.is_leaf, max_entries=self._max_entries)

        # Distribute entries
        group1 = [entries[seed1_idx]]
        group2 = [entries[seed2_idx]]
        bbox1 = entries[seed1_idx].bbox
        bbox2 = entries[seed2_idx].bbox

        remaining = [e for i, e in enumerate(entries) if i not in (seed1_idx, seed2_idx)]

        for entry in remaining:
            # Assign to group with minimum enlargement
            enlarge1 = bbox1.enlargement(entry.bbox)
            enlarge2 = bbox2.enlargement(entry.bbox)

            if len(group1) >= self._max_entries - self._min_entries:
                group2.append(entry)
                bbox2 = bbox2.union(entry.bbox)
            elif len(group2) >= self._max_entries - self._min_entries:
                group1.append(entry)
                bbox1 = bbox1.union(entry.bbox)
            elif enlarge1 < enlarge2:
                group1.append(entry)
                bbox1 = bbox1.union(entry.bbox)
            else:
                group2.append(entry)
                bbox2 = bbox2.union(entry.bbox)

        # Update nodes
        node.entries = group1
        new_node.entries = group2

        # Children moved to the new internal node must point back to it
        if not new_node.is_leaf:
            for entry in group2:
                if entry.child:
                    entry.child.parent = new_node

        # Update parent
        if node.parent is None:
            # Create new root
            new_root = GiSTNode(is_leaf=False, max_entries=self._max_entries)
            new_root.entries = [
                GiSTEntry(bbox=bbox1, child=node),
                GiSTEntry(bbox=bbox2, child=new_node)
            ]
            node.parent = new_root
            new_node.parent = new_root
            self._root = new_root
        else:
            # Add new node to parent
            parent = node.parent
            new_node.parent = parent

            # Update existing entry bbox
            for entry in parent.entries:
                if entry.child is node:
                    entry.bbox = bbox1
                    break

            # Add new entry
            parent.entries.append(GiSTEntry(bbox=bbox2, child=new_node))

            self._adjust_up(parent)
            if parent.is_full():
                self._split(parent)

    def _pick_seeds(self, entries: List[GiSTEntry]) -> Tuple[int, int]:
        """Pick two seeds for quadratic split."""
        max_waste = float('-inf')
        seed1, seed2 = 0, 1

        for i in range(len(entries)):
            for j in range(i + 1, len(entries)):
                union_area = entries[i].bbox.union(entries[j].bbox).area()
                waste = union_area - entries[i].bbox.area() - entries[j].bbox.area()
                if waste > max_waste:
                    max_waste = waste
                    seed1, seed2 = i, j

        return seed1, seed2

    def _bbox_contains(self, outer: BoundingBox, inner: BoundingBox) -> bool:
        """Check if outer contains inner."""
        for i in range(outer.dimensions):
            if inner.min_values[i] < outer.min_values[i] or \
               inner.max_values[i] > outer.max_values[i]:
                return False
        return True

    def _min_dist_to_bbox(self, point: List[float], bbox: Optional[BoundingBox]) -> float:
        """Calculate minimum distance from point to bbox."""
        try:
            return self._min_dist_to_bbox_raw(point, bbox)
        except OverflowError:  # AUD4-7 r2: never leak a raw OverflowError
            raise ValueError("nearest point coordinate must be finite") from None

    def _min_dist_to_bbox_raw(self, point: List[float], bbox: Optional[BoundingBox]) -> float:
        if bbox is None:
            return float('inf')

        dist_sq = 0.0
        for i in range(min(len(point), bbox.dimensions)):
            if point[i] < bbox.min_values[i]:
                dist_sq += (bbox.min_values[i] - point[i]) ** 2
            elif point[i] > bbox.max_values[i]:
                dist_sq += (point[i] - bbox.max_values[i]) ** 2
        return math.sqrt(dist_sq)

    def _point_to_bbox_distance(self, point: List[float], bbox: BoundingBox) -> float:
        """Calculate distance from point to bbox center (for leaf entries as points)."""
        try:
            return self._point_to_bbox_distance_raw(point, bbox)
        except OverflowError:  # AUD4-7 r2
            raise ValueError("nearest point coordinate must be finite") from None

    def _point_to_bbox_distance_raw(self, point: List[float], bbox: BoundingBox) -> float:
        center = [(bbox.min_values[i] + bbox.max_values[i]) / 2
                  for i in range(bbox.dimensions)]
        dist_sq = sum((point[i] - center[i]) ** 2
                     for i in range(min(len(point), len(center))))
        return math.sqrt(dist_sq)

    @property
    def size(self) -> int:
        """Number of indexed entries."""
        return self._size

    def get_stats(self) -> Dict[str, Any]:
        """Get index statistics."""
        with self._lock:
            depth = self._get_depth(self._root)
            return {
                'type': 'GiST',
                'size': self._size,
                'dimensions': self._dimensions,
                'max_entries_per_node': self._max_entries,
                'depth': depth,
                'unique_documents': len(self._doc_index)
            }

    def _get_depth(self, node: GiSTNode) -> int:
        """Get tree depth."""
        if node.is_leaf or not node.entries:
            return 1
        max_child_depth = 0
        for entry in node.entries:
            if entry.child:
                max_child_depth = max(max_child_depth, self._get_depth(entry.child))
        return 1 + max_child_depth

    def clear(self) -> None:
        """Clear the index."""
        with self._lock:
            self._root = GiSTNode(is_leaf=True, max_entries=self._max_entries)
            self._doc_index.clear()
            self._size = 0

    # ---- snapshot / restore -------------------------------------------

    def to_dict(self) -> Dict[str, Any]:
        """Return a versioned snapshot of the whole tree (structure kept)."""
        def enc_nodes(root: GiSTNode) -> List[Dict[str, Any]]:
            # Flat, breadth-first node list; internal entries reference a
            # child by index. Iterative and nesting-free, so json and the
            # checksum never recurse no matter how deep the tree is.
            nodes: List[Dict[str, Any]] = []
            queue = [root]
            i = 0
            while i < len(queue):
                node = queue[i]
                i += 1
                entries = []
                for e in node.entries:
                    item = {"lo": [_snap.encode_value(v) for v in e.bbox.min_values],
                            "hi": [_snap.encode_value(v) for v in e.bbox.max_values]}
                    if node.is_leaf:
                        item["doc"] = _snap.encode_value(e.doc_id)
                    else:
                        item["child"] = len(queue)
                        queue.append(e.child)
                    entries.append(item)
                nodes.append({"leaf": node.is_leaf, "entries": entries})
            return nodes

        with self._lock:
            body = {"dimensions": self._dimensions,
                    "max_entries": self._max_entries,
                    "min_entries": self._min_entries,
                    "size": self._size,
                    "nodes": enc_nodes(self._root)}
            return _snap.wrap("gist", body)

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "GiSTIndex":
        """Restore an index from :meth:`to_dict` output.

        Raises:
            SnapshotError: corrupt, inconsistent or old-version snapshot.
        """
        body = _snap.unwrap(data, ("gist",))
        idx = cls(dimensions=int(body["dimensions"]),
                  max_entries=int(body["max_entries"]),
                  min_entries=int(body["min_entries"]))
        counts: Dict[str, int] = {}

        def new_entry(item: Dict[str, Any]) -> BoundingBox:
            return BoundingBox(
                min_values=[_snap.decode_value(v) for v in item["lo"]],
                max_values=[_snap.decode_value(v) for v in item["hi"]])

        def dec_nodes(nodes: List[Any]) -> GiSTNode:
            # Flat format (current). Each node index must be referenced
            # exactly once, by an earlier node, so cycles are impossible.
            if not isinstance(nodes, list) or not nodes:
                raise _snap.SnapshotError("GiST snapshot has no nodes")
            built: List[Optional[GiSTNode]] = [None] * len(nodes)
            built[0] = GiSTNode(is_leaf=bool(nodes[0]["leaf"]),
                                max_entries=idx._max_entries)
            for i, nd in enumerate(nodes):
                node = built[i]
                if node is None:
                    raise _snap.SnapshotError("GiST snapshot node unreachable")
                for item in nd["entries"]:
                    bbox = new_entry(item)
                    if node.is_leaf:
                        doc_id = _snap.decode_value(item["doc"])
                        counts[doc_id] = counts.get(doc_id, 0) + 1
                        node.entries.append(GiSTEntry(bbox=bbox, doc_id=doc_id))
                        continue
                    c = item["child"]
                    if (not isinstance(c, int) or isinstance(c, bool)
                            or not i < c < len(nodes) or built[c] is not None):
                        raise _snap.SnapshotError("GiST snapshot bad child ref")
                    child = GiSTNode(is_leaf=bool(nodes[c]["leaf"]),
                                     max_entries=idx._max_entries)
                    child.parent = node
                    built[c] = child
                    node.entries.append(GiSTEntry(bbox=bbox, child=child))
            if any(n is None for n in built):
                raise _snap.SnapshotError("GiST snapshot has orphan nodes")
            return built[0]

        def dec_nested(root_d: Dict[str, Any]) -> GiSTNode:
            # Legacy nested format; decoded with an explicit stack.
            root = GiSTNode(is_leaf=bool(root_d["leaf"]), max_entries=idx._max_entries)
            stack = [(root_d, root)]
            while stack:
                d, node = stack.pop()
                for item in d["entries"]:
                    bbox = new_entry(item)
                    if node.is_leaf:
                        doc_id = _snap.decode_value(item["doc"])
                        counts[doc_id] = counts.get(doc_id, 0) + 1
                        node.entries.append(GiSTEntry(bbox=bbox, doc_id=doc_id))
                    else:
                        cd = item["child"]
                        child = GiSTNode(is_leaf=bool(cd["leaf"]),
                                         max_entries=idx._max_entries)
                        child.parent = node
                        node.entries.append(GiSTEntry(bbox=bbox, child=child))
                        stack.append((cd, child))
            return root

        if "nodes" in body:
            idx._root = dec_nodes(body["nodes"])
        else:
            idx._root = dec_nested(body["root"])
        idx._doc_index = counts
        idx._size = sum(counts.values())
        if idx._size != int(body["size"]):
            raise _snap.SnapshotError("GiST snapshot size mismatch")
        return idx

    def save(self, path: str) -> None:
        """Write a snapshot to ``path`` atomically."""
        _snap.write_atomic(path, self.to_dict())

    @classmethod
    def load(cls, path: str, rebuild: Any = None) -> Optional["GiSTIndex"]:
        """Load from ``path``; on a bad snapshot return ``rebuild()`` (or None)."""
        return _snap.load_or_rebuild(cls.from_dict, path,
                                     rebuild or (lambda: None))
