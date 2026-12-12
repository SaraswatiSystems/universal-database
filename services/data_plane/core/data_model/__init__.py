"""
Data Model Service Module - Phase 8

Provides schema registration, record validation, normalization,
graph models, and composite types for row/document/KV workloads.
"""

from .interface import DataModelService
from .local import InProcessDataModelService

__all__ = [
    'DataModelService',
    'InProcessDataModelService',
]
