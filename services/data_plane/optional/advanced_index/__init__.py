"""
Advanced Indexing Module - Phase 17

Provides GiST, GIN, and BRIN index implementations for specialized use cases.

- GiST (Generalized Search Tree): Spatial/geometric data, range types
- GIN (Generalized Inverted Index): Arrays, JSON, composite values
- BRIN (Block Range Index): Large sorted/clustered datasets
"""

from .interface import (
    IndexType,
    BoundingBox,
    Range,
    IGiSTIndex,
    IGINIndex,
    IBRINIndex,
)

from .gist import (
    GiSTIndex,
    GiSTNode,
    GiSTEntry,
)

from .gin import (
    GINIndex,
    GINArrayIndex,
    GINJsonIndex,
    GINPosting,
    GINPostingList,
)

from .brin import (
    BRINIndex,
    BRINMultiColumnIndex,
    BlockSummary,
)

from .snapshot import SnapshotError, SNAPSHOT_VERSION
from .validation import validate_search, validate_limit, MAX_SEARCH_LIMIT

__all__ = [
    'SnapshotError',
    'SNAPSHOT_VERSION',
    'validate_search',
    'validate_limit',
    'MAX_SEARCH_LIMIT',
    # Enums and data types
    'IndexType',
    'BoundingBox',
    'Range',

    # Interfaces
    'IGiSTIndex',
    'IGINIndex',
    'IBRINIndex',

    # GiST
    'GiSTIndex',
    'GiSTNode',
    'GiSTEntry',

    # GIN
    'GINIndex',
    'GINArrayIndex',
    'GINJsonIndex',
    'GINPosting',
    'GINPostingList',

    # BRIN
    'BRINIndex',
    'BRINMultiColumnIndex',
    'BlockSummary',
]
