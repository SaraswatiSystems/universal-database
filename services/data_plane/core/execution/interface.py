# Execution Service Interface

from abc import ABC, abstractmethod
from typing import Any, Dict, List, Optional


class ExecutionService(ABC):
    @abstractmethod
    def insert(self, table_name, data):
        raise NotImplementedError

    @abstractmethod
    def select(self, table_name, query):
        raise NotImplementedError

    @abstractmethod
    def update(self, table_name, query, data):
        raise NotImplementedError

    @abstractmethod
    def delete(self, table_name, query):
        raise NotImplementedError

    @abstractmethod
    def hash_join(
        self,
        left_table: str,
        right_table: str,
        left_key: str,
        right_key: str,
        join_type: str = 'inner'
    ) -> List[Dict[str, Any]]:
        """Join two tables using a hash join algorithm.

        Builds a hash table on the smaller relation and probes with
        the larger relation for efficient equi-join execution.

        Args:
            left_table: Name of the left table.
            right_table: Name of the right table.
            left_key: Join key column in the left table.
            right_key: Join key column in the right table.
            join_type: One of 'inner', 'left', 'right', 'full'.

        Returns:
            List of merged record dicts. Conflicting keys are prefixed
            with the table name (e.g., 'left_table.col').

        Raises:
            ValueError: If join_type is not recognized.
        """
        raise NotImplementedError

    @abstractmethod
    def merge_join(
        self,
        left_table: str,
        right_table: str,
        left_key: str,
        right_key: str,
        join_type: str = 'inner'
    ) -> List[Dict[str, Any]]:
        """Join two tables using a sort-merge join algorithm.

        Sorts both relations on their join keys and performs a linear
        merge pass to find matching records.

        Args:
            left_table: Name of the left table.
            right_table: Name of the right table.
            left_key: Join key column in the left table.
            right_key: Join key column in the right table.
            join_type: One of 'inner', 'left', 'right', 'full'.

        Returns:
            List of merged record dicts. Conflicting keys are prefixed
            with the table name (e.g., 'left_table.col').

        Raises:
            ValueError: If join_type is not recognized.
        """
        raise NotImplementedError

    @abstractmethod
    def aggregate(
        self,
        table_name: str,
        aggregations: List[Dict[str, str]],
        group_by: Optional[List[str]] = None,
        where: Optional[Dict[str, Any]] = None,
    ) -> List[Dict[str, Any]]:
        """Compute aggregations over a table, optionally grouped and filtered.

        Pushes aggregation computation down to the execution layer so that
        storage engines (especially column stores) can be leveraged efficiently.

        Args:
            table_name: Name of the table to aggregate over.
            aggregations: List of aggregation specs, each a dict with keys:
                - 'function': One of SUM, AVG, MIN, MAX, COUNT, COUNT_DISTINCT.
                - 'column': Column name to aggregate.
                - 'alias': Output key name for the result.
            group_by: Optional list of column names to group by.
            where: Optional predicate dict for row filtering.

        Returns:
            List of result dicts. One dict per group (or a single dict if
            no group_by is specified). Each dict contains the group key
            columns (if any) and one entry per aggregation alias.

        Raises:
            ValueError: If an unsupported aggregation function is specified.
        """
        raise NotImplementedError
