# Data Model Service Interface

from abc import ABC, abstractmethod
from typing import Any, Dict, List, Optional



class NotNullViolationError(ValueError):
    """A required field is missing or a NOT NULL column got NULL.

    Subclasses ValueError so existing ``except ValueError`` callers keep
    working; the network layer maps it to an INTEGRITY error by class."""


class DataModelService(ABC):
    """Abstract base class for data model services."""

    @abstractmethod
    def register_model(self, name: str, config: Dict[str, Any]) -> None:
        """Register a new data model with the given configuration.

        Args:
            name: Model name (e.g., 'users_row', 'products_doc')
            config: Model configuration including type and schema
        """
        raise NotImplementedError

    @abstractmethod
    def validate_record(self, model: str, record: Dict[str, Any]) -> bool:
        """Validate a record against the registered model.

        Args:
            model: Model name
            record: Record to validate

        Returns:
            True if valid, raises exception if invalid
        """
        raise NotImplementedError

    def accepts_extra_fields(self, model: str) -> bool:
        """True if records of ``model`` may carry fields outside its schema
        (the rule ``validate_record`` applies; update uses it too).

        Raises:
            KeyError: unknown model.
        """
        raise NotImplementedError

    @abstractmethod
    def normalize_record(self, model: str, record: Dict[str, Any]) -> Dict[str, Any]:
        """Normalize a record according to model rules.

        Args:
            model: Model name
            record: Record to normalize

        Returns:
            Normalized record
        """
        raise NotImplementedError

    @abstractmethod
    def get_model(self, name: str) -> Dict[str, Any]:
        """Get registered model configuration.

        Args:
            name: Model name

        Returns:
            Model configuration
        """
        raise NotImplementedError

    @abstractmethod
    def next_auto_increment(self, model: str, field: str) -> int:
        """Get the next auto-increment value for a field.

        Args:
            model: Model name
            field: Field name configured with auto_increment

        Returns:
            Next integer value in the auto-increment sequence
        """
        raise NotImplementedError

    @abstractmethod
    def reset_auto_increment(self, model: str, field: str, value: int) -> None:
        """Reset the auto-increment counter for a field.

        Args:
            model: Model name
            field: Field name configured with auto_increment
            value: Value to reset the counter to (next call returns this value)
        """
        raise NotImplementedError

    # --- Graph model operations ---

    @abstractmethod
    def create_graph_model(self, model_name: str, vertex_schema: Dict[str, type],
                           edge_schema: Dict[str, type]) -> None:
        """Create a graph model with vertex and edge type definitions.

        Args:
            model_name: Name for the graph model
            vertex_schema: Schema dict for vertex properties (e.g. {'name': str, 'age': int})
            edge_schema: Schema dict for edge properties (e.g. {'weight': float})

        Raises:
            ValueError: If model_name already exists
        """
        raise NotImplementedError

    @abstractmethod
    def add_vertex(self, model_name: str, vertex_id: str,
                   properties: Dict[str, Any]) -> None:
        """Add a vertex to a graph model.

        Args:
            model_name: Graph model name
            vertex_id: Unique identifier for the vertex
            properties: Vertex properties (validated against vertex_schema)

        Raises:
            KeyError: If model_name does not exist
            ValueError: If vertex_id already exists in the graph
        """
        raise NotImplementedError

    @abstractmethod
    def add_edge(self, model_name: str, from_vertex: str, to_vertex: str,
                 edge_type: str, properties: Optional[Dict[str, Any]] = None) -> None:
        """Add a directed edge between two vertices.

        Args:
            model_name: Graph model name
            from_vertex: Source vertex ID
            to_vertex: Target vertex ID
            edge_type: Label/type for the edge
            properties: Edge properties (validated against edge_schema)

        Raises:
            KeyError: If model_name, from_vertex, or to_vertex does not exist
        """
        raise NotImplementedError

    @abstractmethod
    def get_neighbors(self, model_name: str, vertex_id: str,
                      direction: str = 'out') -> List[Dict[str, Any]]:
        """Get neighboring vertices for a given vertex.

        Args:
            model_name: Graph model name
            vertex_id: Vertex to find neighbors for
            direction: 'out' for outgoing edges, 'in' for incoming, 'both' for all

        Returns:
            List of dicts with keys 'vertex_id', 'edge_type', 'properties',
            and 'direction'.

        Raises:
            KeyError: If model_name or vertex_id does not exist
            ValueError: If direction is invalid
        """
        raise NotImplementedError

    @abstractmethod
    def traverse_bfs(self, model_name: str, start_vertex: str,
                     max_depth: int) -> List[Dict[str, Any]]:
        """Perform breadth-first traversal from a starting vertex.

        Args:
            model_name: Graph model name
            start_vertex: Vertex to start traversal from
            max_depth: Maximum traversal depth (0 returns only start vertex)

        Returns:
            List of dicts with keys 'vertex_id', 'depth', and 'properties',
            ordered by discovery order.

        Raises:
            KeyError: If model_name or start_vertex does not exist
        """
        raise NotImplementedError

    # --- Composite type operations ---

    @abstractmethod
    def register_composite_type(self, type_name: str,
                                fields: Dict[str, type]) -> None:
        """Register a named composite (nested struct) type.

        Args:
            type_name: Name for the composite type (e.g. 'address')
            fields: Dict mapping field names to Python types

        Raises:
            ValueError: If type_name already exists
        """
        raise NotImplementedError

    @abstractmethod
    def validate_composite(self, type_name: str,
                           value: Dict[str, Any]) -> bool:
        """Validate a dict value against a registered composite type.

        Args:
            type_name: Registered composite type name
            value: Dict to validate

        Returns:
            True if valid

        Raises:
            KeyError: If type_name is not registered
            TypeError: If a field has wrong type
            ValueError: If required field is missing
        """
        raise NotImplementedError
