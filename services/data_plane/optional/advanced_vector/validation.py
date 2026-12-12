"""
Input caps for advanced_vector (AUD4-5, AUD4-6).

Fail closed: ``ValueError`` with a fixed message, never echoing the input.

Caps:
    MAX_K               100_000 for ``k`` / ``rerank_top`` of every search
    MAX_METADATA_BYTES  10 MiB estimated size of the metadata given to
                        ``HybridSearchEngine.add`` / ``update_metadata``
                        (for update, the merged result is measured)
"""

import math
from typing import Any, List, Optional

MAX_K = 100_000
MAX_METADATA_BYTES = 10 * 1024 * 1024
MAX_METADATA_DEPTH = 64


def validate_k(k: Any, name: str = "k") -> int:
    """Return ``k`` if it is an int (not bool) in 1..MAX_K, else raise ValueError."""
    if isinstance(k, bool) or not isinstance(k, int):
        raise ValueError(f"{name} must be an integer")
    if k <= 0:
        raise ValueError(f"{name} must be positive")
    if k > MAX_K:
        raise ValueError(f"{name} exceeds the maximum of {MAX_K}")
    return k


def validate_optional_k(k: Any, name: str) -> Optional[int]:
    """None, or ``validate_k``."""
    return None if k is None else validate_k(k, name)


def validate_metadata(metadata: Any) -> None:
    """None or a dict whose estimated size is at most MAX_METADATA_BYTES."""
    if metadata is None:
        return
    if not isinstance(metadata, dict):
        raise ValueError("metadata must be a dict")
    total = 0
    stack = [(metadata, 0)]
    cap = MAX_METADATA_BYTES
    while stack:
        v, d = stack.pop()
        if d > MAX_METADATA_DEPTH:
            raise ValueError("metadata is nested too deeply")
        if isinstance(v, str):
            total += len(v) if len(v) > cap else len(v.encode('utf-8', 'surrogatepass'))
        elif isinstance(v, (bytes, bytearray)):
            total += len(v)
        elif v is None or isinstance(v, bool):
            total += 1
        elif isinstance(v, (int, float)):
            total += 8
        elif isinstance(v, dict):
            total += 2
            for key, x in v.items():
                total += 2
                stack.append((key, d + 1))
                stack.append((x, d + 1))
                if total > cap:
                    break
        elif isinstance(v, (list, tuple, set, frozenset)):
            total += 2 * (len(v) + 1)
            if total <= cap:
                stack.extend((x, d + 1) for x in v)
        else:
            total += len(repr(v))
        if total > cap:
            raise ValueError(f"metadata exceeds the maximum of {cap} bytes")


# ---------------------------------------------------------------------------
# AUD24-VEC-2/9/10/11: shared vector / config validation.  Every helper raises
# ``ValueError`` with a fixed message (the offending values are not echoed).
# ---------------------------------------------------------------------------

def validate_int(value: Any, name: str, lo: int = 1,
                 hi: Optional[int] = None) -> int:
    """Return ``value`` if it is an int (not bool) in ``lo..hi``."""
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(f"{name} must be an integer")
    if value < lo:
        raise ValueError(f"{name} must be >= {lo}")
    if hi is not None and value > hi:
        raise ValueError(f"{name} must be <= {hi}")
    return value


def validate_finite_number(value: Any, name: str,
                           lo: Optional[float] = None,
                           hi: Optional[float] = None) -> float:
    """Return ``float(value)`` for a finite real number in ``lo..hi``."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{name} must be a number")
    try:
        f = float(value)
    except OverflowError:
        raise ValueError(f"{name} must be finite") from None
    if not math.isfinite(f):
        raise ValueError(f"{name} must be finite")
    if lo is not None and f < lo:
        raise ValueError(f"{name} must be >= {lo}")
    if hi is not None and f > hi:
        raise ValueError(f"{name} must be <= {hi}")
    return f


_FAST_TYPES = frozenset({float, int, bool})


def check_vector(vector: Any, what: str = "Vector",
                 dimension: Optional[int] = None) -> List[float]:
    """Validate one vector; return a float copy.

    Refuses non-sequences (str/bytes/dict/set), non-numeric components
    (bool is an int and counts as 0/1, for binary vectors), empty vectors,
    NaN/inf, and a length other than ``dimension`` when given.
    """
    if isinstance(vector, (str, bytes, bytearray, dict, set, frozenset)) or \
            not hasattr(vector, '__len__') or not hasattr(vector, '__iter__'):
        raise ValueError(f"{what} must be a list of numbers")
    # Fast path (AUD24-VEC-2 perf): C-level type scan, float conversion and
    # finiteness check; anything unusual falls through to the exact loop.
    if set(map(type, vector)) <= _FAST_TYPES:
        try:
            out = list(map(float, vector))
        except OverflowError:
            raise ValueError(f"{what} contains NaN or infinite values") from None
        if not all(map(math.isfinite, out)):
            raise ValueError(f"{what} contains NaN or infinite values")
        if not out:
            raise ValueError(f"{what} must not be empty")
        if dimension is not None and len(out) != dimension:
            raise ValueError(
                f"{what} dimension mismatch: expected {dimension}, got {len(out)}")
        return out
    out = []
    for x in vector:
        if not isinstance(x, (int, float)):
            raise ValueError(f"{what} must contain only numbers")
        try:
            f = float(x)
        except OverflowError:
            raise ValueError(f"{what} contains NaN or infinite values") from None
        if not math.isfinite(f):
            raise ValueError(f"{what} contains NaN or infinite values")
        out.append(f)
    if not out:
        raise ValueError(f"{what} must not be empty")
    if dimension is not None and len(out) != dimension:
        raise ValueError(
            f"{what} dimension mismatch: expected {dimension}, got {len(out)}")
    return out


def check_vectors(vectors: Any, what: str = "Vectors",
                  dimension: Optional[int] = None,
                  allow_empty: bool = False) -> List[List[float]]:
    """Validate a non-ragged list of vectors; return float copies."""
    if isinstance(vectors, (str, bytes, bytearray, dict)) or \
            not hasattr(vectors, '__iter__'):
        raise ValueError(f"{what} must be a list of vectors")
    out: List[List[float]] = []
    for v in vectors:
        out.append(check_vector(v, what[:-1] if what.endswith('s') else what,
                                dimension if dimension is not None
                                else (len(out[0]) if out else None)))
    if not out and not allow_empty:
        raise ValueError(f"{what} must not be empty")
    return out


def max_abs(vector: List[float]) -> float:
    """Largest absolute component (0.0 for an all-zero vector)."""
    m = 0.0
    for x in vector:
        a = -x if x < 0 else x
        if a > m:
            m = a
    return m
