"""
Array Operations - Phase 20

SQL array functions and operations.
"""

from typing import Any, Dict, List, Optional, Callable, Generator


def array_contains(arr: List[Any], element: Any) -> bool:
    """
    Check if array contains an element.

    SQL: element = ANY(arr)
    """
    if arr is None:
        return False
    return element in arr


def array_length(arr: List[Any], dimension: int = 1) -> Optional[int]:
    """
    Get length of array.

    SQL: array_length(arr, dimension)
    """
    if arr is None:
        return None
    if dimension != 1:
        # Multi-dimensional arrays not fully supported
        return None
    return len(arr)


def array_append(arr: List[Any], element: Any) -> List[Any]:
    """
    Append element to array.

    SQL: array_append(arr, element)
    """
    if arr is None:
        return [element]
    return list(arr) + [element]


def array_prepend(element: Any, arr: List[Any]) -> List[Any]:
    """
    Prepend element to array.

    SQL: array_prepend(element, arr)
    """
    if arr is None:
        return [element]
    return [element] + list(arr)


def array_concat(arr1: List[Any], arr2: List[Any]) -> List[Any]:
    """
    Concatenate two arrays.

    SQL: arr1 || arr2
    """
    result = []
    if arr1:
        result.extend(arr1)
    if arr2:
        result.extend(arr2)
    return result


def array_slice(
    arr: List[Any],
    start: Optional[int] = None,
    end: Optional[int] = None
) -> List[Any]:
    """
    Get array slice.

    SQL: arr[start:end]
    Note: Uses 1-based indexing for SQL compatibility
    """
    if arr is None:
        return []

    # Convert to 0-based
    if start is not None:
        start = start - 1 if start > 0 else start
    if end is not None:
        end = end if end > 0 else end

    return arr[start:end]


def array_distinct(arr: List[Any]) -> List[Any]:
    """
    Remove duplicates from array while preserving order.

    SQL: SELECT DISTINCT unnest(arr)
    """
    if arr is None:
        return []
    seen = set()
    result = []
    for item in arr:
        key = item if isinstance(item, (str, int, float, bool, type(None))) else id(item)
        if key not in seen:
            seen.add(key)
            result.append(item)
    return result


def array_sort(arr: List[Any], reverse: bool = False) -> List[Any]:
    """
    Sort array elements.

    SQL: SELECT * FROM unnest(arr) ORDER BY 1
    """
    if arr is None:
        return []
    try:
        return sorted(arr, reverse=reverse)
    except TypeError:
        # Mixed types that can't be compared
        return list(arr)


def array_position(arr: List[Any], element: Any) -> Optional[int]:
    """
    Find position of element in array.

    SQL: array_position(arr, element)
    Returns 1-based index, or None if not found.
    """
    if arr is None:
        return None
    try:
        return arr.index(element) + 1
    except ValueError:
        return None


def array_positions(arr: List[Any], element: Any) -> List[int]:
    """
    Find all positions of element in array.

    SQL: array_positions(arr, element)
    Returns 1-based indices.
    """
    if arr is None:
        return []
    return [i + 1 for i, v in enumerate(arr) if v == element]


def array_remove(arr: List[Any], element: Any) -> List[Any]:
    """
    Remove all occurrences of element from array.

    SQL: array_remove(arr, element)
    """
    if arr is None:
        return []
    return [v for v in arr if v != element]


def array_replace(arr: List[Any], old: Any, new: Any) -> List[Any]:
    """
    Replace all occurrences of old with new.

    SQL: array_replace(arr, old, new)
    """
    if arr is None:
        return []
    return [new if v == old else v for v in arr]


def array_reverse(arr: List[Any]) -> List[Any]:
    """
    Reverse array elements.
    """
    if arr is None:
        return []
    return list(reversed(arr))


def array_fill(element: Any, count: int) -> List[Any]:
    """
    Create array filled with element.

    SQL: array_fill(element, ARRAY[count])
    """
    return [element] * count


def array_agg(values: List[Any]) -> List[Any]:
    """
    Aggregate function to collect values into array.

    SQL: array_agg(column)
    """
    return list(values)


def unnest(arr: List[Any]) -> Generator[Dict[str, Any], None, None]:
    """
    Expand array into rows.

    SQL: SELECT * FROM unnest(arr)

    Returns generator of single-column rows.
    """
    if arr is None:
        return

    for i, value in enumerate(arr):
        yield {'unnest': value, 'ordinality': i + 1}


def array_to_string(
    arr: List[Any],
    delimiter: str,
    null_string: str = ''
) -> str:
    """
    Convert array to string with delimiter.

    SQL: array_to_string(arr, delimiter, null_string)
    """
    if arr is None:
        return ''

    parts = []
    for item in arr:
        if item is None:
            if null_string:
                parts.append(null_string)
        else:
            parts.append(str(item))

    return delimiter.join(parts)


def string_to_array(
    string: str,
    delimiter: str,
    null_string: Optional[str] = None
) -> List[Any]:
    """
    Convert string to array by splitting.

    SQL: string_to_array(string, delimiter, null_string)
    """
    if string is None:
        return []

    parts = string.split(delimiter)

    if null_string is not None:
        parts = [None if p == null_string else p for p in parts]

    return parts


def array_overlap(arr1: List[Any], arr2: List[Any]) -> bool:
    """
    Check if arrays have any common elements.

    SQL: arr1 && arr2
    """
    if arr1 is None or arr2 is None:
        return False
    return bool(set(arr1) & set(arr2))


def array_contained_by(arr1: List[Any], arr2: List[Any]) -> bool:
    """
    Check if arr1 is contained by arr2.

    SQL: arr1 <@ arr2
    """
    if arr1 is None:
        return True
    if arr2 is None:
        return False
    return set(arr1) <= set(arr2)


def array_contains_array(arr1: List[Any], arr2: List[Any]) -> bool:
    """
    Check if arr1 contains all elements of arr2.

    SQL: arr1 @> arr2
    """
    if arr2 is None:
        return True
    if arr1 is None:
        return False
    return set(arr2) <= set(arr1)


class ArrayFunctions:
    """
    Collection of array functions for SQL execution.
    """

    functions = {
        'array_length': array_length,
        'array_append': array_append,
        'array_prepend': array_prepend,
        'array_concat': array_concat,
        'array_slice': array_slice,
        'array_distinct': array_distinct,
        'array_sort': array_sort,
        'array_position': array_position,
        'array_positions': array_positions,
        'array_remove': array_remove,
        'array_replace': array_replace,
        'array_reverse': array_reverse,
        'array_fill': array_fill,
        'array_agg': array_agg,
        'unnest': unnest,
        'array_to_string': array_to_string,
        'string_to_array': string_to_array,
        'array_contains': array_contains,
        'array_overlap': array_overlap,
        'array_contained_by': array_contained_by,
        'array_contains_array': array_contains_array,
    }

    @classmethod
    def get(cls, name: str) -> Optional[Callable]:
        """Get function by name."""
        return cls.functions.get(name.lower())

    @classmethod
    def execute(cls, name: str, *args, **kwargs) -> Any:
        """Execute function by name."""
        func = cls.get(name)
        if func is None:
            raise ValueError(f"Unknown array function: {name}")
        return func(*args, **kwargs)
