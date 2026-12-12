# Query Service Interface

from abc import ABC, abstractmethod
from typing import Any, Dict, List


class QueryService(ABC):
    """Abstract base class for query services."""

    @abstractmethod
    def execute(self, query: str) -> Any:
        """Execute a query string and return results.

        Args:
            query: Query string (SQL, JSON DSL, etc.)

        Returns:
            Query results (format depends on query type)
        """
        raise NotImplementedError

    @abstractmethod
    def parse(self, query: str) -> Dict[str, Any]:
        """Parse a query string into an execution plan.

        Args:
            query: Query string

        Returns:
            Parsed query plan
        """
        raise NotImplementedError

    @abstractmethod
    def validate(self, query: str) -> bool:
        """Validate a query string.

        Args:
            query: Query string

        Returns:
            True if valid

        Raises:
            ValueError: If query is invalid
        """
        raise NotImplementedError
