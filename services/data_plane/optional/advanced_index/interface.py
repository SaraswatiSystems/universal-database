"""
Advanced Index Interfaces - Phase 17

Defines interfaces for GiST, GIN, and BRIN index types.
"""

from abc import ABC, abstractmethod
from typing import Any, Dict, List, Optional, Set, Tuple, Callable
from dataclasses import dataclass, field
from enum import Enum


class IndexType(Enum):
    """Advanced index types."""
    GIST = "gist"      # Generalized Search Tree
    GIN = "gin"        # Generalized Inverted Index
    BRIN = "brin"      # Block Range Index


@dataclass
class BoundingBox:
    """
    N-dimensional bounding box for spatial data.

    Used by GiST for geometric/spatial indexing.
    """
    min_values: List[float]  # Minimum value for each dimension
    max_values: List[float]  # Maximum value for each dimension

    @property
    def dimensions(self) -> int:
        return len(self.min_values)

    def contains(self, point: List[float]) -> bool:
        """Check if point is within bounding box."""
        if len(point) != self.dimensions:
            return False
        for i in range(self.dimensions):
            if point[i] < self.min_values[i] or point[i] > self.max_values[i]:
                return False
        return True

    def intersects(self, other: 'BoundingBox') -> bool:
        """Check if two bounding boxes intersect."""
        if self.dimensions != other.dimensions:
            return False
        for i in range(self.dimensions):
            if self.max_values[i] < other.min_values[i] or \
               self.min_values[i] > other.max_values[i]:
                return False
        return True

    def union(self, other: 'BoundingBox') -> 'BoundingBox':
        """Create bounding box that contains both."""
        return BoundingBox(
            min_values=[min(self.min_values[i], other.min_values[i])
                       for i in range(self.dimensions)],
            max_values=[max(self.max_values[i], other.max_values[i])
                       for i in range(self.dimensions)]
        )

    def area(self) -> float:
        """Calculate area/volume of bounding box."""
        result = 1.0
        for i in range(self.dimensions):
            result *= (self.max_values[i] - self.min_values[i])
        return result

    def enlargement(self, other: 'BoundingBox') -> float:
        """Calculate area increase if we add other to this box."""
        union_box = self.union(other)
        return union_box.area() - self.area()


@dataclass
class Range:
    """
    A range of values for range queries.

    Used by GiST for range type indexing and BRIN for block summaries.
    """
    min_value: Any
    max_value: Any
    min_inclusive: bool = True
    max_inclusive: bool = True

    def contains_value(self, value: Any) -> bool:
        """Check if value is within range."""
        if self.min_inclusive:
            if value < self.min_value:
                return False
        else:
            if value <= self.min_value:
                return False

        if self.max_inclusive:
            if value > self.max_value:
                return False
        else:
            if value >= self.max_value:
                return False

        return True

    def overlaps(self, other: 'Range') -> bool:
        """Check if two ranges overlap."""
        # Check if either range is completely before the other
        if self.max_value < other.min_value:
            return False
        if other.max_value < self.min_value:
            return False
        # Handle edge cases with inclusivity
        if self.max_value == other.min_value:
            return self.max_inclusive and other.min_inclusive
        if other.max_value == self.min_value:
            return other.max_inclusive and self.min_inclusive
        return True

    def union(self, other: 'Range') -> 'Range':
        """Create range that contains both."""
        if self.min_value < other.min_value:
            new_min = self.min_value
            new_min_inc = self.min_inclusive
        elif self.min_value > other.min_value:
            new_min = other.min_value
            new_min_inc = other.min_inclusive
        else:
            new_min = self.min_value
            new_min_inc = self.min_inclusive or other.min_inclusive

        if self.max_value > other.max_value:
            new_max = self.max_value
            new_max_inc = self.max_inclusive
        elif self.max_value < other.max_value:
            new_max = other.max_value
            new_max_inc = other.max_inclusive
        else:
            new_max = self.max_value
            new_max_inc = self.max_inclusive or other.max_inclusive

        return Range(new_min, new_max, new_min_inc, new_max_inc)


class IGiSTIndex(ABC):
    """
    Interface for Generalized Search Tree index.

    GiST is a balanced tree structure that supports various data types
    with customizable key comparison and splitting strategies.
    """

    @abstractmethod
    def insert(self, key: Any, doc_id: str) -> None:
        """Insert a key-document pair."""
        pass

    @abstractmethod
    def delete(self, key: Any, doc_id: str) -> bool:
        """Delete a key-document pair."""
        pass

    @abstractmethod
    def search_contains(self, query: BoundingBox) -> Set[str]:
        """Find documents whose keys are contained in query box."""
        pass

    @abstractmethod
    def search_overlaps(self, query: BoundingBox) -> Set[str]:
        """Find documents whose keys overlap with query box."""
        pass

    @abstractmethod
    def search_nearest(self, point: List[float], k: int = 1) -> List[Tuple[str, float]]:
        """Find k nearest neighbors to point."""
        pass

    @abstractmethod
    def search_range(self, range_query: Range) -> Set[str]:
        """Find documents within range."""
        pass


class IGINIndex(ABC):
    """
    Interface for Generalized Inverted Index.

    GIN is optimized for values that are composite items like arrays,
    JSON documents, or full-text tokens.
    """

    @abstractmethod
    def insert(self, elements: List[Any], doc_id: str) -> None:
        """Insert elements for a document."""
        pass

    @abstractmethod
    def delete(self, doc_id: str) -> bool:
        """Delete all entries for a document."""
        pass

    @abstractmethod
    def search_contains_all(self, elements: List[Any]) -> Set[str]:
        """Find documents containing ALL elements."""
        pass

    @abstractmethod
    def search_contains_any(self, elements: List[Any]) -> Set[str]:
        """Find documents containing ANY element."""
        pass

    @abstractmethod
    def search_exact(self, elements: List[Any]) -> Set[str]:
        """Find documents with exactly these elements."""
        pass

    @abstractmethod
    def get_element_frequency(self, element: Any) -> int:
        """Get number of documents containing element."""
        pass


class IBRINIndex(ABC):
    """
    Interface for Block Range Index.

    BRIN stores summary information about ranges of physical table blocks,
    making it very compact but only useful for naturally ordered data.
    """

    @abstractmethod
    def add_block(self, block_id: int, min_value: Any, max_value: Any) -> None:
        """Add or update summary for a block."""
        pass

    @abstractmethod
    def remove_block(self, block_id: int) -> bool:
        """Remove summary for a block."""
        pass

    @abstractmethod
    def search_equals(self, value: Any) -> Set[int]:
        """Find blocks that might contain value."""
        pass

    @abstractmethod
    def search_range(self, min_value: Any, max_value: Any) -> Set[int]:
        """Find blocks that might contain values in range."""
        pass

    @abstractmethod
    def search_less_than(self, value: Any) -> Set[int]:
        """Find blocks that might contain values less than value."""
        pass

    @abstractmethod
    def search_greater_than(self, value: Any) -> Set[int]:
        """Find blocks that might contain values greater than value."""
        pass

    @abstractmethod
    def get_block_summary(self, block_id: int) -> Optional[Tuple[Any, Any]]:
        """Get (min, max) summary for a block."""
        pass
