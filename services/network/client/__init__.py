"""
Database Client Module - Phase 15

DB-API 2.0 compatible client driver.
"""

from .driver import (
    connect,
    Connection,
    apilevel,
    threadsafety,
    paramstyle
)
from .cursor import Cursor

# DB-API 2.0 exceptions
from .exceptions import (
    Warning,
    Error,
    InterfaceError,
    DatabaseError,
    DataError,
    OperationalError,
    IntegrityError,
    InternalError,
    ProgrammingError,
    NotSupportedError,
    TriggerAbortError,
    AuthenticationError,
    QueryTimeoutError,
    PermissionDeniedError,
)

__all__ = [
    # Connection
    'connect',
    'Connection',
    'Cursor',

    # DB-API 2.0 globals
    'apilevel',
    'threadsafety',
    'paramstyle',

    # Exceptions
    'Warning',
    'Error',
    'InterfaceError',
    'DatabaseError',
    'DataError',
    'OperationalError',
    'IntegrityError',
    'InternalError',
    'ProgrammingError',
    'NotSupportedError',
    'TriggerAbortError',
    'AuthenticationError',
    'QueryTimeoutError',
    'PermissionDeniedError',
]
