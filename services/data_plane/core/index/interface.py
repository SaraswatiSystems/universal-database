# Index Service Interface

from abc import ABC, abstractmethod
from typing import Any, Dict, List, Optional


class IndexService(ABC):
    """Abstract base class for index services."""

    @abstractmethod
    def create_index(self, table: str, index_name: str, keys: List[str],
                     index_type: str = 'hash') -> None:
        """Create a new index on the specified keys.

        Args:
            table: Table name
            index_name: Index name
            keys: List of field names to index
            index_type: Type of index ('hash', 'btree', 'composite', 'bitmap')
        """
        raise NotImplementedError

    @abstractmethod
    def drop_index(self, table: str, index_name: str) -> None:
        """Drop an index.

        Args:
            table: Table name
            index_name: Index name
        """
        raise NotImplementedError

    @abstractmethod
    def insert(self, table: str, record: Dict[str, Any]) -> None:
        """Update indexes after record insertion.

        Args:
            table: Table name
            record: Inserted record
        """
        raise NotImplementedError

    @abstractmethod
    def delete(self, table: str, record: Dict[str, Any]) -> None:
        """Update indexes after record deletion.

        Args:
            table: Table name
            record: Deleted record
        """
        raise NotImplementedError

    @abstractmethod
    def find(self, table: str, index_name: str, key_value: Any) -> List[Dict[str, Any]]:
        """Find records using an index.

        Args:
            table: Table name
            index_name: Index name
            key_value: Key value to search for

        Returns:
            List of matching records
        """
        raise NotImplementedError

    @abstractmethod
    def list_indexes(self, table: str) -> List[Dict[str, Any]]:
        """List all indexes for a table.

        Args:
            table: Table name

        Returns:
            List of index metadata
        """
        raise NotImplementedError

    @abstractmethod
    def bitmap_and(self, table: str, index_name: str, values: List[Any]) -> List[Dict[str, Any]]:
        """AND multiple value bitsets together for multi-predicate queries.

        Args:
            table: Table name
            index_name: Bitmap index name
            values: List of values whose bitsets will be ANDed

        Returns:
            List of records where ALL values match
        """
        raise NotImplementedError

    @abstractmethod
    def bitmap_or(self, table: str, index_name: str, values: List[Any]) -> List[Dict[str, Any]]:
        """OR multiple value bitsets together for OR queries.

        Args:
            table: Table name
            index_name: Bitmap index name
            values: List of values whose bitsets will be ORed

        Returns:
            List of records where ANY value matches
        """
        raise NotImplementedError

    @abstractmethod
    def bitmap_count(self, table: str, index_name: str, value: Any) -> int:
        """Return the popcount of a bitmap value's bitset.

        Counts matching rows without materializing records.

        Args:
            table: Table name
            index_name: Bitmap index name
            value: The value to count occurrences of

        Returns:
            Number of matching rows
        """
        raise NotImplementedError
