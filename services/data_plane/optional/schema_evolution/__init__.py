"""
Schema Evolution Module - Phase 9

Provides online DDL operations: column add/drop/rename/alter,
index creation without table locks, and schema version tracking.
"""

from .online_ddl import (
    OnlineDDLService,
    DDLOperationStatus,
    DDLOperationType,
    DDLOperation,
    BackgroundIndexBuilder,
)

__all__ = [
    'OnlineDDLService',
    'DDLOperationStatus',
    'DDLOperationType',
    'DDLOperation',
    'BackgroundIndexBuilder',
]
