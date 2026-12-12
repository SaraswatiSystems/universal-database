"""
JSON Operations - Phase 20

SQL JSON functions and path queries.
"""

from typing import Any, Dict, List, Optional, Callable, Union
import json
import re


def json_extract(doc: Union[Dict, str], path: str) -> Any:
    """
    Extract value from JSON using simple path.

    SQL: json_extract(doc, '$.key.subkey')
    Path syntax: $.key.subkey[0].name

    Args:
        doc: JSON document (dict or JSON string)
        path: JSON path starting with $

    Returns:
        Extracted value or None
    """
    if doc is None:
        return None

    if isinstance(doc, str):
        try:
            doc = json.loads(doc)
        except json.JSONDecodeError:
            return None

    if not path.startswith('$'):
        path = '$.' + path

    # Parse path
    parts = _parse_json_path(path[1:])  # Skip $
    return _traverse_path(doc, parts)


def _parse_json_path(path: str) -> List[Union[str, int]]:
    """Parse JSON path into parts."""
    parts = []
    current = ''
    i = 0

    while i < len(path):
        c = path[i]

        if c == '.':
            if current:
                parts.append(current)
                current = ''
        elif c == '[':
            if current:
                parts.append(current)
                current = ''
            # Find closing bracket
            j = path.index(']', i)
            index_str = path[i+1:j]
            if index_str.isdigit():
                parts.append(int(index_str))
            else:
                # Could be string key in quotes
                parts.append(index_str.strip('"\''))
            i = j
        else:
            current += c

        i += 1

    if current:
        parts.append(current)

    return parts


def _traverse_path(obj: Any, parts: List[Union[str, int]]) -> Any:
    """Traverse JSON path to extract value."""
    for part in parts:
        if obj is None:
            return None

        if isinstance(part, int):
            if isinstance(obj, list) and -len(obj) <= part < len(obj):
                obj = obj[part]
            else:
                return None
        elif isinstance(obj, dict):
            obj = obj.get(part)
        else:
            return None

    return obj


def json_extract_path(doc: Union[Dict, str], *path_elements: str) -> Any:
    """
    Extract value using path elements.

    SQL: json_extract_path(doc, 'key', 'subkey')
    """
    if doc is None:
        return None

    if isinstance(doc, str):
        try:
            doc = json.loads(doc)
        except json.JSONDecodeError:
            return None

    return _traverse_path(doc, list(path_elements))


def json_array_length(doc: Union[Dict, List, str], path: Optional[str] = None) -> Optional[int]:
    """
    Get length of JSON array.

    SQL: json_array_length(doc, '$.items')
    """
    if doc is None:
        return None

    if isinstance(doc, str):
        try:
            doc = json.loads(doc)
        except json.JSONDecodeError:
            return None

    if path:
        doc = json_extract(doc, path)

    if isinstance(doc, list):
        return len(doc)
    return None


def json_keys(doc: Union[Dict, str], path: Optional[str] = None) -> Optional[List[str]]:
    """
    Get keys of JSON object.

    SQL: json_object_keys(doc)
    """
    if doc is None:
        return None

    if isinstance(doc, str):
        try:
            doc = json.loads(doc)
        except json.JSONDecodeError:
            return None

    if path:
        doc = json_extract(doc, path)

    if isinstance(doc, dict):
        return list(doc.keys())
    return None


def json_typeof(value: Any) -> str:
    """
    Get JSON type of value.

    SQL: json_typeof(value)
    """
    if value is None:
        return 'null'
    if isinstance(value, bool):
        return 'boolean'
    if isinstance(value, (int, float)):
        return 'number'
    if isinstance(value, str):
        return 'string'
    if isinstance(value, list):
        return 'array'
    if isinstance(value, dict):
        return 'object'
    return 'unknown'


def json_set(
    doc: Union[Dict, str],
    path: str,
    value: Any,
    create_missing: bool = True
) -> Dict:
    """
    Set value at JSON path.

    SQL: json_set(doc, '$.key.subkey', value)
    """
    if doc is None:
        doc = {}

    if isinstance(doc, str):
        try:
            doc = json.loads(doc)
        except json.JSONDecodeError:
            doc = {}

    doc = dict(doc)  # Copy

    if not path.startswith('$'):
        path = '$.' + path

    parts = _parse_json_path(path[1:])

    if not parts:
        return doc

    _set_at_path(doc, parts, value, create_missing)
    return doc


def _set_at_path(
    obj: Any,
    parts: List[Union[str, int]],
    value: Any,
    create_missing: bool
) -> bool:
    """Set value at path in object."""
    for i, part in enumerate(parts[:-1]):
        if isinstance(part, int):
            if not isinstance(obj, list):
                return False
            if part >= len(obj):
                if create_missing:
                    obj.extend([None] * (part + 1 - len(obj)))
                else:
                    return False
            if obj[part] is None and create_missing:
                # Decide type based on next part
                next_part = parts[i + 1]
                obj[part] = [] if isinstance(next_part, int) else {}
            obj = obj[part]
        else:
            if not isinstance(obj, dict):
                return False
            if part not in obj:
                if create_missing:
                    next_part = parts[i + 1]
                    obj[part] = [] if isinstance(next_part, int) else {}
                else:
                    return False
            obj = obj[part]

    # Set final value
    final_part = parts[-1]
    if isinstance(final_part, int):
        if isinstance(obj, list):
            if final_part >= len(obj):
                obj.extend([None] * (final_part + 1 - len(obj)))
            obj[final_part] = value
            return True
    elif isinstance(obj, dict):
        obj[final_part] = value
        return True

    return False


def json_remove(doc: Union[Dict, str], path: str) -> Dict:
    """
    Remove value at JSON path.

    SQL: json_remove(doc, '$.key')
    """
    if doc is None:
        return {}

    if isinstance(doc, str):
        try:
            doc = json.loads(doc)
        except json.JSONDecodeError:
            return {}

    doc = dict(doc)  # Copy

    if not path.startswith('$'):
        path = '$.' + path

    parts = _parse_json_path(path[1:])

    if not parts:
        return doc

    _remove_at_path(doc, parts)
    return doc


def _remove_at_path(obj: Any, parts: List[Union[str, int]]) -> bool:
    """Remove value at path in object."""
    for part in parts[:-1]:
        if isinstance(part, int):
            if not isinstance(obj, list) or part >= len(obj):
                return False
            obj = obj[part]
        elif isinstance(obj, dict):
            if part not in obj:
                return False
            obj = obj[part]
        else:
            return False

    final_part = parts[-1]
    if isinstance(final_part, int):
        if isinstance(obj, list) and final_part < len(obj):
            obj.pop(final_part)
            return True
    elif isinstance(obj, dict) and final_part in obj:
        del obj[final_part]
        return True

    return False


def json_contains(doc: Union[Dict, str], search: Union[Dict, str]) -> bool:
    """
    Check if doc contains search at top level.

    SQL: doc @> search
    """
    if doc is None or search is None:
        return False

    if isinstance(doc, str):
        try:
            doc = json.loads(doc)
        except json.JSONDecodeError:
            return False

    if isinstance(search, str):
        try:
            search = json.loads(search)
        except json.JSONDecodeError:
            return False

    return _json_contains_recursive(doc, search)


def _json_contains_recursive(container: Any, search: Any) -> bool:
    """Recursively check JSON containment."""
    if search is None:
        return True

    if isinstance(search, dict):
        if not isinstance(container, dict):
            return False
        for key, value in search.items():
            if key not in container:
                return False
            if not _json_contains_recursive(container[key], value):
                return False
        return True

    if isinstance(search, list):
        if not isinstance(container, list):
            return False
        for item in search:
            if not any(_json_contains_recursive(c, item) for c in container):
                return False
        return True

    return container == search


def json_merge(doc1: Union[Dict, str], doc2: Union[Dict, str]) -> Dict:
    """
    Merge two JSON objects.

    SQL: doc1 || doc2
    """
    result = {}

    if doc1:
        if isinstance(doc1, str):
            try:
                doc1 = json.loads(doc1)
            except json.JSONDecodeError:
                doc1 = {}
        if isinstance(doc1, dict):
            result.update(doc1)

    if doc2:
        if isinstance(doc2, str):
            try:
                doc2 = json.loads(doc2)
            except json.JSONDecodeError:
                doc2 = {}
        if isinstance(doc2, dict):
            result.update(doc2)

    return result


def json_build_object(*pairs) -> Dict:
    """
    Build JSON object from key-value pairs.

    SQL: json_build_object('key1', value1, 'key2', value2)
    """
    result = {}
    it = iter(pairs)
    for key in it:
        try:
            value = next(it)
            result[str(key)] = value
        except StopIteration:
            break
    return result


def json_build_array(*elements) -> List:
    """
    Build JSON array from elements.

    SQL: json_build_array(e1, e2, e3)
    """
    return list(elements)


class JsonFunctions:
    """
    Collection of JSON functions for SQL execution.
    """

    functions = {
        'json_extract': json_extract,
        'json_extract_path': json_extract_path,
        'json_array_length': json_array_length,
        'json_keys': json_keys,
        'json_object_keys': json_keys,
        'json_typeof': json_typeof,
        'json_set': json_set,
        'json_remove': json_remove,
        'json_contains': json_contains,
        'json_merge': json_merge,
        'json_build_object': json_build_object,
        'json_build_array': json_build_array,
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
            raise ValueError(f"Unknown JSON function: {name}")
        return func(*args, **kwargs)
