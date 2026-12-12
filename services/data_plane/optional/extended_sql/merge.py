"""
MERGE/UPSERT Operations - Phase 20

SQL MERGE statement for atomic insert-or-update operations.
"""

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Callable, Tuple
from enum import Enum


class MergeActionType(Enum):
    """Types of MERGE actions."""
    INSERT = "insert"
    UPDATE = "update"
    DELETE = "delete"


@dataclass
class MergeMatch:
    """
    A WHEN clause in a MERGE statement.

    Specifies conditions and actions for matched/not matched rows.
    """
    matched: bool  # WHEN MATCHED vs WHEN NOT MATCHED
    condition: Optional[Dict[str, Any]] = None  # AND condition
    action: MergeActionType = MergeActionType.UPDATE
    set_values: Dict[str, Any] = field(default_factory=dict)  # For UPDATE
    insert_columns: List[str] = field(default_factory=list)  # For INSERT
    insert_values: List[Any] = field(default_factory=list)  # For INSERT


@dataclass
class MergeAction:
    """Result of a merge action on a single row."""
    action_type: MergeActionType
    row: Dict[str, Any]
    old_row: Optional[Dict[str, Any]] = None  # For UPDATE/DELETE


class MergeExecutor:
    """
    Executes MERGE/UPSERT operations.

    MERGE INTO target_table USING source_table
    ON join_condition
    WHEN MATCHED [AND condition] THEN UPDATE/DELETE
    WHEN NOT MATCHED [AND condition] THEN INSERT
    """

    def __init__(
        self,
        storage_provider: Callable[[str], List[Dict[str, Any]]],
        update_fn: Callable[[str, Dict[str, Any], Dict[str, Any]], bool],
        insert_fn: Callable[[str, Dict[str, Any]], bool],
        delete_fn: Callable[[str, Dict[str, Any]], bool]
    ):
        """
        Initialize merge executor.

        Args:
            storage_provider: Function to get table rows
            update_fn: Function to update a row (table, pk_values, new_values)
            insert_fn: Function to insert a row
            delete_fn: Function to delete a row
        """
        self._get_rows = storage_provider
        self._update = update_fn
        self._insert = insert_fn
        self._delete = delete_fn

    def execute(
        self,
        target_table: str,
        source_rows: List[Dict[str, Any]],
        join_columns: List[str],
        when_clauses: List[MergeMatch]
    ) -> Dict[str, int]:
        """
        Execute a MERGE operation.

        Args:
            target_table: Target table name
            source_rows: Source rows to merge
            join_columns: Columns to match on
            when_clauses: WHEN MATCHED/NOT MATCHED clauses

        Returns:
            Dict with counts: {'inserted': n, 'updated': n, 'deleted': n}
        """
        stats = {'inserted': 0, 'updated': 0, 'deleted': 0}

        # Get target rows
        target_rows = self._get_rows(target_table)

        # Build index for fast lookup
        target_index = self._build_index(target_rows, join_columns)

        # Process each source row
        for source_row in source_rows:
            join_key = tuple(source_row.get(col) for col in join_columns)
            # SQL semantics: a NULL join key never matches
            if any(v is None for v in join_key):
                target_row = None
            else:
                target_row = target_index.get(join_key)

            matched = target_row is not None

            # Find applicable WHEN clause
            for when_clause in when_clauses:
                if when_clause.matched != matched:
                    continue

                # Check additional condition
                if when_clause.condition:
                    if not self._evaluate_condition(
                        when_clause.condition, source_row, target_row
                    ):
                        continue

                # Execute action
                action = self._execute_action(
                    target_table,
                    when_clause,
                    source_row,
                    target_row,
                    join_columns
                )

                if action:
                    self._refresh_index(target_index, action, join_columns)
                    if action.action_type == MergeActionType.INSERT:
                        stats['inserted'] += 1
                    elif action.action_type == MergeActionType.UPDATE:
                        stats['updated'] += 1
                    elif action.action_type == MergeActionType.DELETE:
                        stats['deleted'] += 1

                break  # Only execute first matching WHEN clause

        return stats

    def _build_index(
        self,
        rows: List[Dict[str, Any]],
        key_columns: List[str]
    ) -> Dict[Tuple, Dict[str, Any]]:
        """Build lookup index from rows."""
        index = {}
        for row in rows:
            key = tuple(row.get(col) for col in key_columns)
            if any(v is None for v in key):
                continue  # NULL keys never match
            index[key] = row
        return index

    @staticmethod
    def _refresh_index(
        index: Dict[Tuple, Dict[str, Any]],
        action: 'MergeAction',
        key_columns: List[str]
    ) -> None:
        """Keep the target index in step with an executed action."""
        if action.action_type == MergeActionType.DELETE:
            key = tuple(action.row.get(c) for c in key_columns)
            index.pop(key, None)
            return
        if action.old_row is not None:
            old_key = tuple(action.old_row.get(c) for c in key_columns)
            index.pop(old_key, None)
        key = tuple(action.row.get(c) for c in key_columns)
        if not any(v is None for v in key):
            index[key] = action.row

    def _evaluate_condition(
        self,
        condition: Dict[str, Any],
        source_row: Dict[str, Any],
        target_row: Optional[Dict[str, Any]]
    ) -> bool:
        """Evaluate a WHEN condition."""
        # Simplified condition evaluation
        if 'column' in condition:
            col = condition['column']
            op = condition.get('operator', '=')
            value = condition.get('value')

            # Try source row first, then target
            actual = source_row.get(col)
            if actual is None and target_row:
                actual = target_row.get(col)

            if op == '=':
                return actual == value
            elif op == '!=':
                return actual != value
            elif op == '>':
                return actual > value
            elif op == '<':
                return actual < value
            elif op == 'IS NULL':
                return actual is None
            elif op == 'IS NOT NULL':
                return actual is not None

        # Compound conditions
        if 'operator' in condition and 'conditions' in condition:
            op = condition['operator']
            results = [
                self._evaluate_condition(c, source_row, target_row)
                for c in condition['conditions']
            ]
            if op == 'AND':
                return all(results)
            elif op == 'OR':
                return any(results)

        return True  # Default to true

    def _execute_action(
        self,
        table: str,
        when_clause: MergeMatch,
        source_row: Dict[str, Any],
        target_row: Optional[Dict[str, Any]],
        join_columns: List[str]
    ) -> Optional[MergeAction]:
        """Execute a WHEN clause action."""
        action_type = when_clause.action

        if action_type == MergeActionType.INSERT:
            # Build insert row
            new_row = {}
            if when_clause.insert_columns:
                for i, col in enumerate(when_clause.insert_columns):
                    if i < len(when_clause.insert_values):
                        val = when_clause.insert_values[i]
                        # Handle column references
                        if isinstance(val, str) and val.startswith('source.'):
                            val = source_row.get(val[7:])
                        new_row[col] = val
            else:
                # Use source row
                new_row = dict(source_row)

            self._insert(table, new_row)
            return MergeAction(
                action_type=MergeActionType.INSERT,
                row=new_row
            )

        elif action_type == MergeActionType.UPDATE:
            if not target_row:
                return None

            # Build update values
            updates = {}
            for col, val in when_clause.set_values.items():
                # Handle column references
                if isinstance(val, str):
                    if val.startswith('source.'):
                        val = source_row.get(val[7:])
                    elif val.startswith('target.'):
                        val = target_row.get(val[7:])
                updates[col] = val

            # Build primary key for update
            pk_values = {col: target_row.get(col) for col in join_columns}

            self._update(table, pk_values, updates)
            return MergeAction(
                action_type=MergeActionType.UPDATE,
                row={**target_row, **updates},
                old_row=target_row
            )

        elif action_type == MergeActionType.DELETE:
            if not target_row:
                return None

            pk_values = {col: target_row.get(col) for col in join_columns}
            self._delete(table, pk_values)
            return MergeAction(
                action_type=MergeActionType.DELETE,
                row=target_row,
                old_row=target_row
            )

        return None

    def upsert(
        self,
        table: str,
        row: Any,
        key_columns: List[str],
        update_columns: Optional[List[str]] = None
    ) -> Any:
        """
        Simplified UPSERT operation.

        Insert row if not exists, update if exists.

        Args:
            table: Target table
            row: Row to upsert, or a list of rows (processed in order; a
                later row with the same key updates the earlier one)
            key_columns: Columns to match on (a NULL key never matches)
            update_columns: Columns to update (None = all non-key columns)

        Returns:
            MergeAction for a single row, or a list of MergeActions
        """
        target_index = self._build_index(self._get_rows(table), key_columns)
        if isinstance(row, (list, tuple)):
            return [self._upsert_one(table, r, key_columns, update_columns, target_index)
                    for r in row]
        return self._upsert_one(table, row, key_columns, update_columns, target_index)

    def _upsert_one(
        self,
        table: str,
        row: Dict[str, Any],
        key_columns: List[str],
        update_columns: Optional[List[str]],
        target_index: Dict[Tuple, Dict[str, Any]]
    ) -> MergeAction:
        """Upsert one row against (and maintain) target_index."""
        if not isinstance(row, dict):
            raise TypeError(f"upsert row must be a dict, got {type(row).__name__}")
        key = tuple(row.get(col) for col in key_columns)
        existing = None
        if not any(v is None for v in key):
            existing = target_index.get(key)

        if existing is not None:
            pk_values = {col: row.get(col) for col in key_columns}
            if update_columns:
                updates = {col: row.get(col) for col in update_columns}
            else:
                updates = {k: v for k, v in row.items() if k not in key_columns}
            self._update(table, pk_values, updates)
            action = MergeAction(
                action_type=MergeActionType.UPDATE,
                row={**existing, **updates},
                old_row=existing
            )
        else:
            self._insert(table, row)
            action = MergeAction(action_type=MergeActionType.INSERT, row=dict(row))
        self._refresh_index(target_index, action, key_columns)
        return action
