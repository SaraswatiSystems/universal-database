"""
Extended SQL Features Module - Phase 20

Provides advanced SQL capabilities:
- Window functions (ROW_NUMBER, RANK, LAG, LEAD, SUM OVER, etc.)
- Common Table Expressions (CTEs / WITH clause)
- MERGE/UPSERT statements
- Array operations
- JSON path queries
- Regular expression functions
"""

from .window_functions import (
    WindowFunction,
    WindowSpec,
    WindowExecutor,
    RowNumber,
    Rank,
    DenseRank,
    NTile,
    Lag,
    Lead,
    FirstValue,
    LastValue,
    SumOver,
    AvgOver,
    CountOver,
    MinOver,
    MaxOver,
)

from .cte import (
    CTEDefinition,
    CTEExecutor,
    RecursiveCTE,
)

from .merge import (
    MergeExecutor,
    MergeAction,
    MergeMatch,
    MergeActionType,
)

from .array_ops import (
    ArrayFunctions,
    array_contains,
    array_length,
    array_append,
    array_concat,
    array_slice,
    array_distinct,
    array_sort,
    unnest,
)

from .json_ops import (
    JsonFunctions,
    json_extract,
    json_extract_path,
    json_array_length,
    json_keys,
    json_typeof,
    json_set,
    json_remove,
    json_merge,
)

from .regex_ops import (
    RegexFunctions,
    regex_match,
    regex_replace,
    regex_split,
    regex_extract,
    regex_like,
)

__all__ = [
    # Window functions
    'WindowFunction',
    'WindowSpec',
    'WindowExecutor',
    'RowNumber',
    'Rank',
    'DenseRank',
    'NTile',
    'Lag',
    'Lead',
    'FirstValue',
    'LastValue',
    'SumOver',
    'AvgOver',
    'CountOver',
    'MinOver',
    'MaxOver',

    # CTEs
    'CTEDefinition',
    'CTEExecutor',
    'RecursiveCTE',

    # Merge
    'MergeExecutor',
    'MergeAction',
    'MergeMatch',
    'MergeActionType',

    # Array functions
    'ArrayFunctions',
    'array_contains',
    'array_length',
    'array_append',
    'array_concat',
    'array_slice',
    'array_distinct',
    'array_sort',
    'unnest',

    # JSON functions
    'JsonFunctions',
    'json_extract',
    'json_extract_path',
    'json_array_length',
    'json_keys',
    'json_typeof',
    'json_set',
    'json_remove',
    'json_merge',

    # Regex functions
    'RegexFunctions',
    'regex_match',
    'regex_replace',
    'regex_split',
    'regex_extract',
    'regex_like',
]
