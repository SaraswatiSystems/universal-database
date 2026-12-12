"""Schema Service Interface Definitions."""

from abc import ABC, abstractmethod
from typing import Dict, List, Optional, Any
from dataclasses import dataclass, field
from datetime import datetime


@dataclass
class SchemaVersion:
    """Schema version information."""
    version_id: str
    schema_name: str
    schema_definition: Dict[str, Any]
    created_at: datetime = None
    metadata: Dict[str, Any] = field(default_factory=dict)

    def __post_init__(self):
        if self.created_at is None:
            self.created_at = datetime.utcnow()


@dataclass
class SchemaValidationResult:
    """Schema validation result."""
    is_valid: bool
    errors: List[str] = field(default_factory=list)
    warnings: List[str] = field(default_factory=list)


class ISchemaService(ABC):
    """Interface for schema management."""

    @abstractmethod
    def register_schema(self, schema_name: str, schema_definition: Dict[str, Any]) -> SchemaVersion:
        """Register a new schema."""
        pass

    @abstractmethod
    def get_schema(self, schema_name: str, version: Optional[str] = None) -> Optional[SchemaVersion]:
        """Get schema by name and optionally version."""
        pass

    @abstractmethod
    def list_schemas(self) -> List[SchemaVersion]:
        """List all schemas."""
        pass

    @abstractmethod
    def validate_data(self, schema_name: str, data: Dict[str, Any],
                      strict: bool = True) -> SchemaValidationResult:
        """Validate data against schema (unknown fields are errors unless strict=False)."""
        pass

    @abstractmethod
    def update_schema(self, schema_name: str, schema_definition: Dict[str, Any],
                      compatibility: str = "backward") -> SchemaVersion:
        """Create a new version of an existing schema (KeyError if missing,
        ValueError if incompatible)."""
        pass

    @abstractmethod
    def delete_schema(self, schema_name: str) -> bool:
        """Delete a schema."""
        pass
