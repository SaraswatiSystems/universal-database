"""
Record Codec Service Module

Provides JSON, binary, and pickle encoding/decoding for stored records.
"""

from .interface import CodecError, RecordCodecService
from .local import InProcessRecordCodecService

__all__ = [
    'CodecError',
    'RecordCodecService',
    'InProcessRecordCodecService',
]
