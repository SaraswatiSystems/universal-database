"""
GIN (Generalized Inverted Index) - Phase 17

Optimized for indexing composite values like arrays, JSON documents,
or any multi-element keys. Maps each element to documents containing it.
"""

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Set, Tuple, FrozenSet
from collections import defaultdict
import threading
import json

from . import snapshot as _snap


@dataclass
class GINPosting:
    """A posting entry for an element."""
    doc_id: str
    positions: List[int] = field(default_factory=list)  # Optional positional info


class GINPostingList:
    """List of postings for an element."""

    def __init__(self):
        self._postings: Dict[str, GINPosting] = {}

    def add(self, doc_id: str, position: Optional[int] = None) -> None:
        """Add a posting."""
        if doc_id not in self._postings:
            self._postings[doc_id] = GINPosting(doc_id=doc_id)
        if position is not None:
            self._postings[doc_id].positions.append(position)

    def remove(self, doc_id: str) -> bool:
        """Remove a posting."""
        if doc_id in self._postings:
            del self._postings[doc_id]
            return True
        return False

    def contains(self, doc_id: str) -> bool:
        """Check if document is in list."""
        return doc_id in self._postings

    def get_doc_ids(self) -> Set[str]:
        """Get all document IDs."""
        return set(self._postings.keys())

    def get_posting(self, doc_id: str) -> Optional[GINPosting]:
        """Get posting for document."""
        return self._postings.get(doc_id)

    @property
    def doc_frequency(self) -> int:
        """Number of documents with this element."""
        return len(self._postings)

    def __len__(self) -> int:
        return len(self._postings)


class GINIndex:
    """
    Generalized Inverted Index implementation.

    Optimized for composite values where each document contains
    multiple elements (array entries, JSON keys/values, text tokens).

    Supports:
    - Contains all (AND) queries
    - Contains any (OR) queries
    - Exact match queries
    - Element frequency statistics
    """

    def __init__(self, case_sensitive: bool = True):
        self._case_sensitive = case_sensitive
        self._index: Dict[Any, GINPostingList] = defaultdict(GINPostingList)
        self._doc_elements: Dict[str, Set[Any]] = {}  # doc_id -> elements
        self._lock = threading.RLock()
        self._total_elements = 0

    def insert(self, elements: List[Any], doc_id: str) -> None:
        """
        Insert elements for a document.

        Args:
            elements: List of elements to index
            doc_id: Document identifier
        """
        with self._lock:
            # Remove existing entries for this doc
            if doc_id in self._doc_elements:
                self.delete(doc_id)

            # Normalize elements
            normalized = self._normalize_elements(elements)
            self._doc_elements[doc_id] = set(normalized)

            # Add to inverted index
            for position, element in enumerate(normalized):
                self._index[element].add(doc_id, position)
                self._total_elements += 1

    def delete(self, doc_id: str) -> bool:
        """Delete all entries for a document."""
        with self._lock:
            if doc_id not in self._doc_elements:
                return False

            elements = self._doc_elements[doc_id]
            for element in elements:
                if element in self._index:
                    self._index[element].remove(doc_id)
                    self._total_elements -= 1
                    if self._index[element].doc_frequency == 0:
                        del self._index[element]

            del self._doc_elements[doc_id]
            return True

    def search_contains_all(self, elements: List[Any]) -> Set[str]:
        """
        Find documents containing ALL elements.

        Args:
            elements: Elements that must all be present

        Returns:
            Set of matching document IDs
        """
        with self._lock:
            if not elements:
                return set()

            normalized = self._normalize_elements(elements)

            # Start with docs containing first element
            result: Optional[Set[str]] = None

            for element in normalized:
                posting_list = self._index.get(element)
                if posting_list is None:
                    return set()  # Element not in index

                doc_ids = posting_list.get_doc_ids()
                if result is None:
                    result = doc_ids.copy()
                else:
                    result &= doc_ids

                if not result:
                    return set()  # Early termination

            return result or set()

    def search_contains_any(self, elements: List[Any]) -> Set[str]:
        """
        Find documents containing ANY element.

        Args:
            elements: Elements where at least one must be present

        Returns:
            Set of matching document IDs
        """
        with self._lock:
            result = set()
            normalized = self._normalize_elements(elements)

            for element in normalized:
                posting_list = self._index.get(element)
                if posting_list:
                    result |= posting_list.get_doc_ids()

            return result

    def search_exact(self, elements: List[Any]) -> Set[str]:
        """
        Find documents with exactly these elements.

        Args:
            elements: Exact set of elements to match

        Returns:
            Set of matching document IDs
        """
        with self._lock:
            normalized = set(self._normalize_elements(elements))

            # First find docs containing all elements
            candidates = self.search_contains_all(list(normalized))

            # Filter to exact matches
            result = set()
            for doc_id in candidates:
                if self._doc_elements.get(doc_id) == normalized:
                    result.add(doc_id)

            return result

    def search_prefix(self, prefix: str) -> Set[str]:
        """
        Find documents containing elements starting with prefix.

        Only works for string elements.

        Args:
            prefix: Prefix to match

        Returns:
            Set of matching document IDs
        """
        with self._lock:
            if not self._case_sensitive:
                prefix = prefix.lower()

            result = set()
            for element, posting_list in self._index.items():
                if isinstance(element, str) and element.startswith(prefix):
                    result |= posting_list.get_doc_ids()

            return result

    def get_element_frequency(self, element: Any) -> int:
        """Get number of documents containing element."""
        with self._lock:
            normalized = self._normalize_element(element)
            posting_list = self._index.get(normalized)
            return posting_list.doc_frequency if posting_list else 0

    def get_elements_for_doc(self, doc_id: str) -> Set[Any]:
        """Get all elements for a document."""
        with self._lock:
            return self._doc_elements.get(doc_id, set()).copy()

    def get_all_elements(self) -> Set[Any]:
        """Get all unique elements in the index."""
        with self._lock:
            return set(self._index.keys())

    def _normalize_element(self, element: Any) -> Any:
        """Normalize a single element."""
        if isinstance(element, str) and not self._case_sensitive:
            return element.lower()
        # Make hashable
        if isinstance(element, (list, dict)):
            return json.dumps(element, sort_keys=True)
        return element

    def _normalize_elements(self, elements: List[Any]) -> List[Any]:
        """Normalize elements for indexing."""
        return [self._normalize_element(e) for e in elements]

    @property
    def doc_count(self) -> int:
        """Number of indexed documents."""
        return len(self._doc_elements)

    @property
    def element_count(self) -> int:
        """Number of unique elements."""
        return len(self._index)

    def get_stats(self) -> Dict[str, Any]:
        """Get index statistics."""
        with self._lock:
            if self._index:
                avg_posting_size = self._total_elements / len(self._index)
            else:
                avg_posting_size = 0

            return {
                'type': 'GIN',
                'doc_count': self.doc_count,
                'unique_elements': self.element_count,
                'total_postings': self._total_elements,
                'avg_posting_list_size': avg_posting_size,
                'case_sensitive': self._case_sensitive
            }

    def clear(self) -> None:
        """Clear the index."""
        with self._lock:
            self._index.clear()
            self._doc_elements.clear()
            self._total_elements = 0

    # ---- snapshot / restore -------------------------------------------

    _SNAPSHOT_KIND = "gin"

    def _snapshot_options(self) -> Dict[str, Any]:
        return {"case_sensitive": self._case_sensitive}

    def to_dict(self) -> Dict[str, Any]:
        """Return a versioned snapshot (postings with positions, doc elements)."""
        enc = _snap.encode_value
        with self._lock:
            postings = [
                [enc(element),
                 [[enc(p.doc_id), list(p.positions)]
                  for p in plist._postings.values()]]
                for element, plist in self._index.items()
            ]
            docs = [[enc(doc_id), [enc(e) for e in elements]]
                    for doc_id, elements in self._doc_elements.items()]
            body = {"options": self._snapshot_options(),
                    "total_elements": self._total_elements,
                    "postings": postings, "docs": docs}
            return _snap.wrap(self._SNAPSHOT_KIND, body)

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "GINIndex":
        """Restore from :meth:`to_dict` output.

        Raises:
            SnapshotError: corrupt, inconsistent or old-version snapshot.
        """
        body = _snap.unwrap(data, (cls._SNAPSHOT_KIND,))
        dec = _snap.decode_value
        idx = cls(**body["options"])
        for element_enc, plist in body["postings"]:
            element = dec(element_enc)
            target = idx._index[element]
            for doc_enc, positions in plist:
                doc_id = dec(doc_enc)
                target.add(doc_id)
                target.get_posting(doc_id).positions = [int(x) for x in positions]
        for doc_enc, elements in body["docs"]:
            idx._doc_elements[dec(doc_enc)] = {dec(e) for e in elements}
        idx._total_elements = int(body["total_elements"])
        # Cross-check: every doc element must have a posting for that doc.
        for doc_id, elements in idx._doc_elements.items():
            for e in elements:
                if e not in idx._index or not idx._index[e].contains(doc_id):
                    raise _snap.SnapshotError("GIN snapshot postings inconsistent")
        return idx

    def save(self, path: str) -> None:
        """Write a snapshot to ``path`` atomically."""
        _snap.write_atomic(path, self.to_dict())

    @classmethod
    def load(cls, path: str, rebuild: Any = None) -> Optional["GINIndex"]:
        """Load from ``path``; on a bad snapshot return ``rebuild()`` (or None)."""
        return _snap.load_or_rebuild(cls.from_dict, path,
                                     rebuild or (lambda: None))


class GINArrayIndex(GINIndex):
    """
    Specialized GIN index for array columns.

    Provides array-specific operations like overlap and containment.
    """

    def __init__(self, case_sensitive: bool = True):
        super().__init__(case_sensitive)

    _SNAPSHOT_KIND = "gin_array"

    def search_array_overlap(self, array: List[Any]) -> Set[str]:
        """
        Find documents whose arrays overlap with given array.

        Overlap means at least one common element.

        Args:
            array: Array to check overlap with

        Returns:
            Set of matching document IDs
        """
        return self.search_contains_any(array)

    def search_array_contains(self, array: List[Any]) -> Set[str]:
        """
        Find documents whose arrays contain all elements of given array.

        Args:
            array: Elements that must all be present

        Returns:
            Set of matching document IDs
        """
        return self.search_contains_all(array)

    def search_array_contained_by(self, array: List[Any]) -> Set[str]:
        """
        Find documents whose arrays are contained by given array.

        Args:
            array: Superset array

        Returns:
            Set of matching document IDs
        """
        with self._lock:
            superset = set(self._normalize_elements(array))
            result = set()

            for doc_id, elements in self._doc_elements.items():
                if elements <= superset:
                    result.add(doc_id)

            return result


class GINJsonIndex(GINIndex):
    """
    Specialized GIN index for JSON/document columns.

    Indexes JSON paths and values for efficient querying.
    """

    def __init__(self, case_sensitive: bool = True, index_arrays: bool = True):
        super().__init__(case_sensitive)
        self._index_arrays = index_arrays

    _SNAPSHOT_KIND = "gin_json"

    def _snapshot_options(self) -> Dict[str, Any]:
        return {"case_sensitive": self._case_sensitive,
                "index_arrays": self._index_arrays}

    def insert_json(self, doc: Dict[str, Any], doc_id: str) -> None:
        """
        Insert a JSON document.

        Extracts and indexes all paths and values.

        Args:
            doc: JSON document (dict)
            doc_id: Document identifier
        """
        elements = self._extract_json_elements(doc)
        self.insert(elements, doc_id)

    def _extract_json_elements(
        self,
        obj: Any,
        path: str = ""
    ) -> List[str]:
        """Extract indexable elements from JSON."""
        elements = []

        if isinstance(obj, dict):
            for key, value in obj.items():
                current_path = f"{path}.{key}" if path else key
                elements.append(f"key:{current_path}")  # Index path

                if isinstance(value, (str, int, float, bool)):
                    # Index path=value
                    elements.append(f"val:{current_path}={value}")

                # Recurse
                elements.extend(self._extract_json_elements(value, current_path))

        elif isinstance(obj, list) and self._index_arrays:
            for i, item in enumerate(obj):
                current_path = f"{path}[{i}]"
                if isinstance(item, (str, int, float, bool)):
                    elements.append(f"arr:{path}={item}")
                elements.extend(self._extract_json_elements(item, current_path))

        return elements

    def search_json_path(self, path: str) -> Set[str]:
        """
        Find documents containing a JSON path.

        Args:
            path: JSON path (e.g., "user.address.city")

        Returns:
            Set of matching document IDs
        """
        return self.search_contains_all([f"key:{path}"])

    def search_json_value(self, path: str, value: Any) -> Set[str]:
        """
        Find documents with specific value at path.

        Args:
            path: JSON path
            value: Value to match

        Returns:
            Set of matching document IDs
        """
        return self.search_contains_all([f"val:{path}={value}"])

    def search_json_any_value(self, value: Any) -> Set[str]:
        """
        Find documents containing value anywhere.

        Args:
            value: Value to find

        Returns:
            Set of matching document IDs
        """
        with self._lock:
            result = set()
            search_suffix = f"={value}"

            for element in self._index.keys():
                if isinstance(element, str):
                    if element.startswith("val:") and element.endswith(search_suffix):
                        result |= self._index[element].get_doc_ids()
                    elif element.startswith("arr:") and element.endswith(search_suffix):
                        result |= self._index[element].get_doc_ids()

            return result
