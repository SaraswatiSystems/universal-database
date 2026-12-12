"""
Triggers & Stored Procedures Interfaces - Phase 14

Defines abstract interfaces for triggers, procedures, and functions.
"""

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Dict, List, Optional, Callable, Tuple


class TriggerTiming(Enum):
    """When the trigger fires relative to the event."""
    BEFORE = "before"
    AFTER = "after"
    INSTEAD_OF = "instead_of"  # not supported: create_trigger raises NotImplementedError


class TriggerEvent(Enum):
    """What event causes the trigger to fire."""
    INSERT = "insert"
    UPDATE = "update"
    DELETE = "delete"


class TriggerLevel(Enum):
    """Granularity of trigger execution."""
    ROW = "row"           # Fire for each affected row
    STATEMENT = "statement"  # Fire once per statement


class ParameterMode(Enum):
    """Parameter passing mode for procedures."""
    IN = "in"          # Input only
    OUT = "out"        # Output only
    INOUT = "inout"    # Both input and output


@dataclass
class TriggerInfo:
    """Information about a trigger."""
    name: str
    table_name: str
    timing: TriggerTiming
    events: List[TriggerEvent]
    level: TriggerLevel
    enabled: bool = True
    ordering: int = 0  # Execution order for multiple triggers


@dataclass
class ProcedureInfo:
    """Information about a stored procedure."""
    name: str
    parameters: List[Tuple[str, str, ParameterMode]]  # (name, type, mode)
    body: str
    language: str = "plsql"


@dataclass
class FunctionInfo:
    """Information about a user-defined function."""
    name: str
    parameters: List[Tuple[str, str]]  # (name, type)
    return_type: str
    body: str
    is_deterministic: bool = True
    language: str = "plsql"


class ITriggerManager(ABC):
    """Interface for trigger management."""

    @abstractmethod
    def create_trigger(
        self,
        name: str,
        table_name: str,
        timing: TriggerTiming,
        events: List[TriggerEvent],
        level: TriggerLevel,
        body: str,
        **kwargs
    ) -> bool:
        """
        Create a new trigger.

        Args:
            name: Unique trigger name
            table_name: Table to attach trigger to
            timing: BEFORE, AFTER, or INSTEAD_OF
            events: List of events (INSERT, UPDATE, DELETE)
            level: ROW or STATEMENT level
            body: Trigger body (procedural code)

        Returns:
            True if created successfully
        """
        pass

    @abstractmethod
    def drop_trigger(self, name: str) -> bool:
        """Drop a trigger by name."""
        pass

    @abstractmethod
    def enable_trigger(self, name: str) -> bool:
        """Enable a disabled trigger."""
        pass

    @abstractmethod
    def disable_trigger(self, name: str) -> bool:
        """Disable a trigger."""
        pass

    @abstractmethod
    def get_triggers(self, table_name: Optional[str] = None) -> List[TriggerInfo]:
        """Get all triggers, optionally filtered by table."""
        pass

    @abstractmethod
    def fire_triggers(
        self,
        table_name: str,
        event: TriggerEvent,
        timing: TriggerTiming,
        old_row: Optional[Dict[str, Any]],
        new_row: Optional[Dict[str, Any]],
    ) -> Tuple[Optional[Dict[str, Any]], bool]:
        """
        Fire triggers for an event.

        Args:
            table_name: Table where event occurred
            event: INSERT, UPDATE, or DELETE
            timing: BEFORE or AFTER
            old_row: Previous row data (for UPDATE/DELETE)
            new_row: New row data (for INSERT/UPDATE)

        Returns:
            (potentially modified new_row, should_proceed)
        """
        pass


class IProcedureManager(ABC):
    """Interface for stored procedure management."""

    @abstractmethod
    def create_procedure(
        self,
        name: str,
        parameters: List[Tuple[str, str, ParameterMode]],
        body: str,
        **kwargs
    ) -> bool:
        """
        Create a stored procedure.

        Args:
            name: Procedure name
            parameters: List of (name, type, mode) tuples
            body: Procedure body

        Returns:
            True if created successfully
        """
        pass

    @abstractmethod
    def drop_procedure(self, name: str) -> bool:
        """Drop a procedure by name."""
        pass

    @abstractmethod
    def call_procedure(
        self,
        name: str,
        args: Dict[str, Any],
        txn_id: Optional[str] = None,
        txn_hooks: Optional[Any] = None,
    ) -> Dict[str, Any]:
        """
        Execute a stored procedure.

        Args:
            name: Procedure name
            args: Input parameter values
            txn_id: Existing transaction to join (never committed here)
            txn_hooks: ``ProcedureTxnHooks``; when given the body is atomic

        Returns:
            Dict of output parameter values
        """
        pass

    @abstractmethod
    def get_procedures(self) -> List[ProcedureInfo]:
        """Get all stored procedures."""
        pass


class IFunctionManager(ABC):
    """Interface for user-defined function management."""

    @abstractmethod
    def create_function(
        self,
        name: str,
        parameters: List[Tuple[str, str]],
        return_type: str,
        body: str,
        is_deterministic: bool = True,
        **kwargs
    ) -> bool:
        """
        Create a user-defined function.

        Args:
            name: Function name
            parameters: List of (name, type) tuples
            return_type: Return type
            body: Function body
            is_deterministic: Whether function is deterministic

        Returns:
            True if created successfully
        """
        pass

    @abstractmethod
    def drop_function(self, name: str) -> bool:
        """Drop a function by name."""
        pass

    @abstractmethod
    def call_function(
        self,
        name: str,
        args: List[Any]
    ) -> Any:
        """
        Execute a user-defined function.

        Args:
            name: Function name
            args: Positional arguments

        Returns:
            Function result
        """
        pass

    @abstractmethod
    def get_functions(self) -> List[FunctionInfo]:
        """Get all user-defined functions."""
        pass
