"""
Triggers & Stored Procedures Module - Phase 14

Provides triggers, stored procedures, and user-defined functions.
"""

from .interface import (
    ITriggerManager,
    IProcedureManager,
    IFunctionManager,
    TriggerTiming,
    TriggerEvent,
    TriggerLevel,
    ParameterMode,
)
from .trigger import (
    TriggerDefinition,
    TriggerExecutor,
    TriggerContext,
    TriggerManager,
)
from .procedure import (
    StoredProcedure,
    ProcedureParameter,
    ProcedureExecutor,
    ProcedureManager,
    ProcedureTxnHooks,
)
from .udf import (
    UserDefinedFunction,
    FunctionParameter,
    FunctionManager,
)
from .plsql_parser import (
    PLSQLParser,
    PLSQLStatement,
    PLSQLBlock,
)
from .plsql_executor import (
    PLSQLExecutor,
    ExecutionContext,
)

__all__ = [
    # Interfaces
    'ITriggerManager',
    'IProcedureManager',
    'IFunctionManager',
    'TriggerTiming',
    'TriggerEvent',
    'TriggerLevel',
    'ParameterMode',
    # Triggers
    'TriggerDefinition',
    'TriggerExecutor',
    'TriggerContext',
    'TriggerManager',
    # Procedures
    'StoredProcedure',
    'ProcedureParameter',
    'ProcedureExecutor',
    'ProcedureManager',
    'ProcedureTxnHooks',
    # UDFs
    'UserDefinedFunction',
    'FunctionParameter',
    'FunctionManager',
    # Parser/Executor
    'PLSQLParser',
    'PLSQLStatement',
    'PLSQLBlock',
    'PLSQLExecutor',
    'ExecutionContext',
]
