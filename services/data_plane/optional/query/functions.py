# SQL Functions Registry
# Phase 8.7: Advanced SQL Functions

from typing import Any, Callable, Dict, List, Optional, Union
from datetime import datetime, date, time
import math

from services.data_plane.optional.query.fn_limits import (
    MAX_DECIMALS, MAX_INT_BITS, MAX_JSON_ARRAY_INDEX, MAX_RESULT_CHARS, check_range, check_result, like_matcher,
)


class FunctionRegistry:
    """Registry of SQL scalar functions.

    Supports:
    - String functions: UPPER, LOWER, LENGTH, SUBSTRING, CONCAT, TRIM, REPLACE
    - Numeric functions: ROUND, FLOOR, CEIL, ABS, MOD, POWER, SQRT
    - Date/Time functions: NOW, DATE, TIME, YEAR, MONTH, DAY
    - Conditional functions: COALESCE, NULLIF, IIF
    - Type conversion: CAST
    """

    _functions: Dict[str, Callable] = {}

    @classmethod
    def register(cls, name: str, func: Callable):
        """Register a function.

        Args:
            name: Function name (case-insensitive)
            func: Callable function
        """
        cls._functions[name.upper()] = func

    @classmethod
    def evaluate(cls, name: str, *args) -> Any:
        """Evaluate a function with arguments.

        Args:
            name: Function name
            *args: Function arguments

        Returns:
            Function result

        Raises:
            ValueError: If function not found
        """
        name = name.upper()
        if name not in cls._functions:
            raise ValueError(f"Unknown function: {name}")
        return check_result(cls._functions[name](*args))

    @classmethod
    def exists(cls, name: str) -> bool:
        """Check if a function is registered.

        Args:
            name: Function name

        Returns:
            True if function exists
        """
        return name.upper() in cls._functions

    @classmethod
    def list_functions(cls) -> List[str]:
        """List all registered function names.

        Returns:
            List of function names
        """
        return list(cls._functions.keys())


# String Functions

def _upper(s: Any) -> Optional[str]:
    """Convert to uppercase."""
    if s is None:
        return None
    return str(s).upper()


def _lower(s: Any) -> Optional[str]:
    """Convert to lowercase."""
    if s is None:
        return None
    return str(s).lower()


def _length(s: Any) -> Optional[int]:
    """Get string length."""
    if s is None:
        return None
    return len(str(s))


def _substring(s: Any, start: int, length: Optional[int] = None) -> Optional[str]:
    """Extract substring.

    Args:
        s: Source string
        start: Start position (1-based, SQL convention)
        length: Optional substring length

    Returns:
        Substring
    """
    if s is None:
        return None
    s = str(s)
    # SQL uses 1-based indexing
    start = max(0, start - 1)
    if length is None:
        return s[start:]
    return s[start:start + length]


def _concat(*args) -> Optional[str]:
    """Concatenate strings."""
    if any(a is None for a in args):
        return None
    return ''.join(str(a) for a in args)


def _trim(s: Any, chars: str = None) -> Optional[str]:
    """Trim whitespace or specified characters."""
    if s is None:
        return None
    s = str(s)
    if chars:
        return s.strip(chars)
    return s.strip()


def _ltrim(s: Any, chars: str = None) -> Optional[str]:
    """Left trim."""
    if s is None:
        return None
    s = str(s)
    if chars:
        return s.lstrip(chars)
    return s.lstrip()


def _rtrim(s: Any, chars: str = None) -> Optional[str]:
    """Right trim."""
    if s is None:
        return None
    s = str(s)
    if chars:
        return s.rstrip(chars)
    return s.rstrip()


def _replace(s: Any, old: str, new: str) -> Optional[str]:
    """Replace substring."""
    if s is None:
        return None
    s = str(s)
    if old is None or new is None:
        return s.replace(old, new)  # preserves the old TypeError
    old, new = str(old), str(new)
    if old and len(new) > len(old):
        size = len(s) + s.count(old) * (len(new) - len(old))
    elif not old:
        size = len(s) + (len(s) + 1) * len(new)
    else:
        size = len(s)
    if size > MAX_RESULT_CHARS:
        raise ValueError("REPLACE: result too large")
    return s.replace(old, new)


def _left(s: Any, n: int) -> Optional[str]:
    """Get leftmost N characters."""
    if s is None:
        return None
    return str(s)[:n]


def _right(s: Any, n: int) -> Optional[str]:
    """Get rightmost N characters."""
    if s is None:
        return None
    return str(s)[-n:] if n > 0 else ''


def _reverse(s: Any) -> Optional[str]:
    """Reverse a string."""
    if s is None:
        return None
    return str(s)[::-1]


def _like(s: Any, pattern: str) -> bool:
    """SQL LIKE pattern matching.

    Supports:
    - % matches any sequence of characters
    - _ matches any single character

    Args:
        s: String to match
        pattern: LIKE pattern

    Returns:
        True if pattern matches
    """
    if s is None:
        return False
    # Non-backtracking; same semantics as the old '^...$' IGNORECASE regex.
    return like_matcher(pattern, legacy_functions=True).fullmatch(str(s)) is not None


# Numeric Functions

def _round(n: Any, decimals: int = 0) -> Optional[float]:
    """Round to specified decimal places."""
    if n is None:
        return None
    check_range("ROUND", int(decimals), -MAX_DECIMALS, MAX_DECIMALS)
    return round(float(n), decimals)


def _floor(n: Any) -> Optional[int]:
    """Round down to nearest integer."""
    if n is None:
        return None
    return math.floor(float(n))


def _ceil(n: Any) -> Optional[int]:
    """Round up to nearest integer."""
    if n is None:
        return None
    return math.ceil(float(n))


def _abs(n: Any) -> Optional[Union[int, float]]:
    """Absolute value."""
    if n is None:
        return None
    return abs(n)


def _mod(n: Any, m: Any) -> Optional[Union[int, float]]:
    """Modulo (remainder)."""
    if n is None or m is None or m == 0:
        return None
    return n % m


def _power(base: Any, exp: Any) -> Any:
    """Power function (exact int for int base and non-negative int exponent)."""
    if base is None or exp is None:
        return None
    if isinstance(base, int) and isinstance(exp, int) \
            and not isinstance(base, bool) and not isinstance(exp, bool) and exp >= 0:
        if exp * (abs(base).bit_length() - 1) > MAX_INT_BITS:
            raise ValueError("POWER: result too large")
        return check_result(base ** exp)
    try:
        return math.pow(float(base), float(exp))
    except OverflowError:
        raise ValueError("POWER: result too large")


def _sqrt(n: Any) -> Optional[float]:
    """Square root."""
    if n is None or n < 0:
        return None
    return math.sqrt(float(n))


def _sign(n: Any) -> Optional[int]:
    """Sign of number (-1, 0, or 1)."""
    if n is None:
        return None
    if n > 0:
        return 1
    elif n < 0:
        return -1
    return 0


def _truncate(n: Any, decimals: int = 0) -> Optional[float]:
    """Truncate to specified decimal places."""
    if n is None:
        return None
    check_range("TRUNCATE", decimals, -MAX_DECIMALS, MAX_DECIMALS)
    factor = 10 ** decimals
    return math.trunc(float(n) * factor) / factor


# Date/Time Functions

def _now() -> datetime:
    """Current datetime."""
    return datetime.now()


def _current_date() -> date:
    """Current date."""
    return date.today()


def _current_time() -> time:
    """Current time."""
    return datetime.now().time()


def _year(d: Any) -> Optional[int]:
    """Extract year from date."""
    if d is None:
        return None
    if isinstance(d, (datetime, date)):
        return d.year
    return None


def _month(d: Any) -> Optional[int]:
    """Extract month from date."""
    if d is None:
        return None
    if isinstance(d, (datetime, date)):
        return d.month
    return None


def _day(d: Any) -> Optional[int]:
    """Extract day from date."""
    if d is None:
        return None
    if isinstance(d, (datetime, date)):
        return d.day
    return None


def _hour(t: Any) -> Optional[int]:
    """Extract hour from time/datetime."""
    if t is None:
        return None
    if isinstance(t, datetime):
        return t.hour
    if isinstance(t, time):
        return t.hour
    return None


def _minute(t: Any) -> Optional[int]:
    """Extract minute from time/datetime."""
    if t is None:
        return None
    if isinstance(t, (datetime, time)):
        return t.minute
    return None


def _second(t: Any) -> Optional[int]:
    """Extract second from time/datetime."""
    if t is None:
        return None
    if isinstance(t, (datetime, time)):
        return t.second
    return None


# Conditional Functions

def _coalesce(*args) -> Any:
    """Return first non-null argument."""
    for arg in args:
        if arg is not None:
            return arg
    return None


def _nullif(a: Any, b: Any) -> Optional[Any]:
    """Return NULL if a equals b, otherwise return a."""
    if a == b:
        return None
    return a


def _iif(condition: bool, true_val: Any, false_val: Any) -> Any:
    """If-then-else expression."""
    return true_val if condition else false_val


def _ifnull(val: Any, default: Any) -> Any:
    """Return default if val is NULL."""
    return val if val is not None else default


def _greatest(*args) -> Optional[Any]:
    """Return the greatest value."""
    non_null = [a for a in args if a is not None]
    if not non_null:
        return None
    return max(non_null)


def _least(*args) -> Optional[Any]:
    """Return the least value."""
    non_null = [a for a in args if a is not None]
    if not non_null:
        return None
    return min(non_null)


# Type Conversion

def _cast(value: Any, target_type: str) -> Any:
    """Cast value to target type.

    Supported types: INT, INTEGER, FLOAT, REAL, TEXT, VARCHAR, BOOL, BOOLEAN

    Args:
        value: Value to cast
        target_type: Target type name

    Returns:
        Casted value
    """
    if value is None:
        return None

    target_type = target_type.upper()

    if target_type in ('INT', 'INTEGER'):
        if isinstance(value, str):
            if len(value) > MAX_RESULT_CHARS:
                raise ValueError("CAST: value too long")
            try:
                return check_result(int(value.strip()))
            except ValueError as e:
                if "too large" in str(e):
                    raise
        try:
            return check_result(int(float(value)))
        except OverflowError:
            raise ValueError("CAST: value out of range for INTEGER")
    elif target_type in ('FLOAT', 'REAL', 'DOUBLE'):
        return float(value)
    elif target_type in ('TEXT', 'VARCHAR', 'STRING', 'CHAR'):
        return str(value)
    elif target_type in ('BOOL', 'BOOLEAN'):
        if isinstance(value, str):
            return value.lower() in ('true', '1', 'yes')
        return bool(value)
    else:
        raise ValueError(f"Unknown type for CAST: {target_type}")


# Register all built-in functions

# String functions
FunctionRegistry.register('UPPER', _upper)
FunctionRegistry.register('LOWER', _lower)
FunctionRegistry.register('LENGTH', _length)
FunctionRegistry.register('LEN', _length)  # Alias
FunctionRegistry.register('SUBSTRING', _substring)
FunctionRegistry.register('SUBSTR', _substring)  # Alias
FunctionRegistry.register('CONCAT', _concat)
FunctionRegistry.register('TRIM', _trim)
FunctionRegistry.register('LTRIM', _ltrim)
FunctionRegistry.register('RTRIM', _rtrim)
FunctionRegistry.register('REPLACE', _replace)
FunctionRegistry.register('LEFT', _left)
FunctionRegistry.register('RIGHT', _right)
FunctionRegistry.register('REVERSE', _reverse)
FunctionRegistry.register('LIKE', _like)

# Numeric functions
FunctionRegistry.register('ROUND', _round)
FunctionRegistry.register('FLOOR', _floor)
FunctionRegistry.register('CEIL', _ceil)
FunctionRegistry.register('CEILING', _ceil)  # Alias
FunctionRegistry.register('ABS', _abs)
FunctionRegistry.register('MOD', _mod)
FunctionRegistry.register('POWER', _power)
FunctionRegistry.register('POW', _power)  # Alias
FunctionRegistry.register('SQRT', _sqrt)
FunctionRegistry.register('SIGN', _sign)
FunctionRegistry.register('TRUNCATE', _truncate)
FunctionRegistry.register('TRUNC', _truncate)  # Alias

# Date/Time functions
FunctionRegistry.register('NOW', _now)
FunctionRegistry.register('CURRENT_TIMESTAMP', _now)  # Alias
FunctionRegistry.register('CURRENT_DATE', _current_date)
FunctionRegistry.register('CURRENT_TIME', _current_time)
FunctionRegistry.register('YEAR', _year)
FunctionRegistry.register('MONTH', _month)
FunctionRegistry.register('DAY', _day)
FunctionRegistry.register('DAYOFMONTH', _day)  # Alias
FunctionRegistry.register('HOUR', _hour)
FunctionRegistry.register('MINUTE', _minute)
FunctionRegistry.register('SECOND', _second)

# Conditional functions
FunctionRegistry.register('COALESCE', _coalesce)
FunctionRegistry.register('NULLIF', _nullif)
FunctionRegistry.register('IIF', _iif)
FunctionRegistry.register('IF', _iif)  # Alias
FunctionRegistry.register('IFNULL', _ifnull)
FunctionRegistry.register('NVL', _ifnull)  # Oracle-style alias
FunctionRegistry.register('GREATEST', _greatest)
FunctionRegistry.register('LEAST', _least)

# Type conversion
FunctionRegistry.register('CAST', _cast)


# JSON functions (F10): backed by extended_sql.json_ops
def _register_json_functions() -> None:
    from services.data_plane.optional.extended_sql import json_ops as j
    import json as _json

    def _json_text(v: Any) -> Optional[str]:
        if v is None:
            return None
        return v if isinstance(v, str) else _json.dumps(v, sort_keys=True)

    FunctionRegistry.register('JSON_EXTRACT', j.json_extract)
    FunctionRegistry.register('JSON_VALUE', lambda doc, path: _scalar_text(j.json_extract(doc, path)))
    FunctionRegistry.register('JSON_ARRAY_LENGTH', j.json_array_length)
    FunctionRegistry.register('JSON_KEYS', j.json_keys)
    FunctionRegistry.register('JSON_TYPE', lambda v: j.json_typeof(v))
    def _json_set(doc: Any, path: str, value: Any, *rest: Any) -> Any:
        # json_ops pads arrays with None up to the index: bound it.
        p = path if str(path).startswith('$') else '$.' + str(path)
        for part in j._parse_json_path(str(p)[1:]):
            if isinstance(part, int):
                check_range("JSON_SET", part, 0, MAX_JSON_ARRAY_INDEX)
        return j.json_set(doc, path, value, *rest)

    FunctionRegistry.register('JSON_SET', _json_set)
    FunctionRegistry.register('JSON_REMOVE', j.json_remove)
    FunctionRegistry.register('JSON_CONTAINS', j.json_contains)
    FunctionRegistry.register('JSON_OBJECT', j.json_build_object)
    FunctionRegistry.register('JSON_ARRAY', j.json_build_array)
    FunctionRegistry.register('JSON_TEXT', _json_text)


def _scalar_text(v: Any) -> Any:
    """``->>`` semantics: scalars as-is (strings unquoted), containers as JSON text."""
    import json as _json
    if isinstance(v, (dict, list)):
        return _json.dumps(v, sort_keys=True)
    return v


def json_arrow(doc: Any, key: Any, as_text: bool) -> Any:
    """Implement ``doc -> key`` / ``doc ->> key`` (key: '$.path', 'name', or int index)."""
    from services.data_plane.optional.extended_sql import json_ops as j
    if doc is None or key is None:
        return None
    if isinstance(key, int) and not isinstance(key, bool):
        if isinstance(doc, str):
            try:
                import json as _json
                doc = _json.loads(doc)
            except ValueError:
                return None
        value = doc[key] if isinstance(doc, list) and -len(doc) <= key < len(doc) else None
    else:
        key = str(key)
        value = j.json_extract(doc, key if key.startswith('$') else '$.' + key)
    return _scalar_text(value) if as_text else value


_register_json_functions()
