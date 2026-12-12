"""
Search-argument validation for advanced indexes (AUD4-7).

``validate_search(kind, op, value, limit)`` checks the value shape for each
index kind and op and returns a normalized ``(value, limit)`` pair, raising
``ValueError`` with a fixed message (no user input echoed) on a bad shape.
Callers (the engine facade) should call it before touching an index, so a
malformed request never surfaces as a raw IndexError/TypeError or a silent [].

Shapes:
    gist  'overlaps' / 'contains': (min_point, max_point), equal-length
          non-empty sequences of finite numbers with min <= max per dim
    gist  'range': (lo, hi) finite numbers, lo <= hi
    gist  'nearest': a finite number or a non-empty sequence of them
    gin   'contains_all' / 'contains_any' / 'exact': a list/tuple/set of
          hashable elements (a scalar is wrapped), at most MAX_GIN_ELEMENTS
    brin  '=': any value (None finds NULL-holding blocks)
    brin  '<' '<=' '>' '>=': a non-None, non-NaN value
    brin  'between': (lo, hi), both non-None, comparable, lo <= hi, no NaN

``limit`` (also the k of gist 'nearest') must be None or an int in
1..MAX_SEARCH_LIMIT; bool is refused.
"""

import math
from typing import Any, Optional, Tuple

MAX_SEARCH_LIMIT = 100_000
MAX_DIMENSIONS = 64
MAX_GIN_ELEMENTS = 10_000

GIST_OPS = ('overlaps', 'contains', 'range', 'nearest')
GIN_OPS = ('contains_all', 'contains_any', 'exact')
BRIN_OPS = ('=', '<', '<=', '>', '>=', 'between')
_OPS = {'gist': GIST_OPS, 'gin': GIN_OPS, 'brin': BRIN_OPS}


def validate_limit(limit: Any, name: str = "limit") -> Optional[int]:
    """Return ``limit`` if None or an int in 1..MAX_SEARCH_LIMIT, else raise ValueError."""
    if limit is None:
        return None
    if isinstance(limit, bool) or not isinstance(limit, int):
        raise ValueError(f"{name} must be an integer")
    if limit <= 0:
        raise ValueError(f"{name} must be positive")
    if limit > MAX_SEARCH_LIMIT:
        raise ValueError(f"{name} exceeds the maximum of {MAX_SEARCH_LIMIT}")
    return limit


MAX_NEAREST_MAGNITUDE = 1e150  # AUD4-7 r2: squared sums of these cannot overflow


def _finite(x: Any, what: str, cap: Optional[float] = None) -> float:
    if isinstance(x, bool) or not isinstance(x, (int, float)):
        raise ValueError(f"{what} must be a number")
    try:
        f = float(x)  # AUD4-7 r2: huge ints raise OverflowError here
    except OverflowError:
        raise ValueError(f"{what} must be finite") from None
    if not math.isfinite(f) or (cap is not None and abs(f) > cap):
        raise ValueError(f"{what} must be finite")
    return f


def _point(p: Any, what: str, cap: Optional[float] = None) -> list:
    if isinstance(p, (str, bytes)) or not isinstance(p, (list, tuple)):
        raise ValueError(f"{what} must be a list or tuple of numbers")
    if not p:
        raise ValueError(f"{what} must not be empty")
    if len(p) > MAX_DIMENSIONS:
        raise ValueError(f"{what} exceeds {MAX_DIMENSIONS} dimensions")
    return [_finite(x, f"{what} coordinate", cap) for x in p]


def _pair(value: Any, what: str) -> Tuple[Any, Any]:
    if isinstance(value, (str, bytes)) or not isinstance(value, (list, tuple)) \
            or len(value) != 2:
        raise ValueError(f"{what} value must be a 2-element (lo, hi) tuple")
    return value[0], value[1]


def _is_nan(v: Any) -> bool:
    return isinstance(v, float) and math.isnan(v)


def validate_search(kind: str, op: str, value: Any,
                    limit: Any = None) -> Tuple[Any, Optional[int]]:
    """Validate an advanced-index search request.

    Args:
        kind: 'gist', 'gin' or 'brin'.
        op: the search operator (see module docstring).
        value: the search value.
        limit: optional result cap (k for gist 'nearest').

    Returns:
        ``(normalized_value, limit)``.

    Raises:
        ValueError: unknown kind/op or a malformed value/limit (fixed messages).
    """
    ops = _OPS.get(kind)
    if ops is None:
        raise ValueError("Unknown advanced index kind")
    if op not in ops:
        raise ValueError(f"Unknown {kind} op; expected one of {', '.join(ops)}")
    limit = validate_limit(limit)

    if kind == 'gist':
        if op in ('overlaps', 'contains'):
            lo, hi = _pair(value, f"gist {op}")
            lo, hi = _point(lo, "box min"), _point(hi, "box max")
            if len(lo) != len(hi):
                raise ValueError("box min and max must have the same dimensions")
            if any(a > b for a, b in zip(lo, hi)):
                raise ValueError("box min must be <= box max in every dimension")
            return (lo, hi), limit
        if op == 'range':
            lo, hi = _pair(value, "gist range")
            lo, hi = _finite(lo, "range bound"), _finite(hi, "range bound")
            if lo > hi:
                raise ValueError("range lo must be <= hi")
            return (lo, hi), limit
        # nearest
        if isinstance(value, (list, tuple)):
            return _point(value, "nearest point", MAX_NEAREST_MAGNITUDE), limit
        return [_finite(value, "nearest point", MAX_NEAREST_MAGNITUDE)], limit

    if kind == 'gin':
        if isinstance(value, (list, tuple, set, frozenset)):
            els = list(value)
        else:
            els = [value]
        if len(els) > MAX_GIN_ELEMENTS:
            raise ValueError(f"gin search exceeds {MAX_GIN_ELEMENTS} elements")
        for e in els:
            try:
                hash(e)
            except TypeError:
                raise ValueError("gin search elements must be hashable scalars") from None
        return els, limit

    # brin
    if op == 'between':
        lo, hi = _pair(value, "brin between")
        if lo is None or hi is None:
            raise ValueError("brin between bounds must not be None")
        if _is_nan(lo) or _is_nan(hi):
            raise ValueError("brin bounds must not be NaN")
        try:
            if lo > hi:
                raise ValueError("brin between lo must be <= hi")
        except TypeError:
            raise ValueError("brin between bounds are not comparable") from None
        return (lo, hi), limit
    if op == '=':
        if _is_nan(value):
            raise ValueError("brin value must not be NaN")
        return value, limit
    if value is None:
        raise ValueError("brin comparison value must not be None")
    if _is_nan(value):
        raise ValueError("brin value must not be NaN")
    return value, limit
