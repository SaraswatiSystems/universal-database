"""Key/value/frame size caps for the storage engines (AUD8-8).

Decision (principal-engineer, 2026-11-15): fail closed on oversize.

* A length-prefixed frame whose declared length exceeds ``MAX_FRAME_BYTES``
  is corruption on read (each engine raises its own corruption error).
* Keys (engine keys and record field names) are capped at ``MAX_KEY_BYTES``.
* A write whose encoded value exceeds ``MAX_VALUE_BYTES`` raises
  ``ValueError`` before anything is written.

The write check uses a cheap upper bound first and only JSON-encodes a
record exactly when the bound is over the cap, so normal rows cost a short
walk, not a second encode.
"""

import base64
import json
from typing import Any, Dict, Optional

MAX_FRAME_BYTES = 64 * 1024 * 1024
MAX_VALUE_BYTES = MAX_FRAME_BYTES - 64 * 1024 - 256   # room for the key and frame envelope
MAX_KEY_BYTES = 64 * 1024


class _Over(Exception):
    pass


def _bound(obj: Any, budget: int) -> int:
    """Upper bound on the JSON size of ``obj``; raises _Over once past ``budget``."""
    stack = [obj]
    total = 0
    while stack:
        o = stack.pop()
        if isinstance(o, str):
            total += 12 * len(o) + 2   # astral chars escape to a 12-byte surrogate pair
        elif o is None or isinstance(o, (bool, float)):
            total += 32
        elif isinstance(o, int):
            total += o.bit_length() // 3 + 4
        elif isinstance(o, (bytes, bytearray, memoryview)):
            total += 2 * len(o) + 64
        elif isinstance(o, dict):
            total += 2 + 2 * len(o)
            for k, v in o.items():
                stack.append(k if isinstance(k, str) else str(k))
                stack.append(v)
        elif isinstance(o, (list, tuple, set, frozenset)):
            total += 2 + 2 * len(o)
            stack.extend(o)
        else:
            total += 64 + 12 * len(repr(o))
        if total > budget:
            raise _Over()
    return total


def _default(o: Any) -> Any:
    if isinstance(o, (bytes, bytearray, memoryview)):
        return base64.b64encode(bytes(o)).decode('ascii')
    if isinstance(o, (set, frozenset, tuple)):
        return list(o)
    return repr(o)


def encoded_size(obj: Any) -> int:
    """Exact compact-JSON size of ``obj`` in bytes (bytes as base64)."""
    return len(json.dumps(obj, separators=(',', ':'), default=_default).encode('utf-8'))


def check_key(key: Any, what: str = "key") -> None:
    """Raise ValueError when ``key`` encodes to more than MAX_KEY_BYTES."""
    if isinstance(key, str):
        if len(key) * 4 <= MAX_KEY_BYTES:
            return
        n = len(key.encode('utf-8', 'surrogatepass'))
    elif isinstance(key, (bytes, bytearray)):
        n = len(key)
    else:
        return
    if n > MAX_KEY_BYTES:
        raise ValueError(f"{what} is {n} bytes; the cap is {MAX_KEY_BYTES} (AUD8-8)")


def check_value(value: Any, extra: Optional[Dict[str, Any]] = None) -> None:
    """Raise ValueError when ``value`` (merged with ``extra``) is over the cap.

    Dict field names are checked against MAX_KEY_BYTES. ``extra`` is an
    update dict merged over ``value``; bound(value) + bound(extra) is an
    upper bound on the merged row, so the merge is built only when needed.
    """
    if extra is None and type(value) is dict:
        # Fast path: a flat dict of scalars with short str keys. Same upper
        # bound as _bound(); anything else (or a bound over the cap) falls
        # through to the full check below, so errors are unchanged.
        total = 2 + 2 * len(value)
        for k, v in value.items():
            if type(k) is not str or len(k) * 4 > MAX_KEY_BYTES:
                break
            total += 12 * len(k) + 2
            t = type(v)
            if t is str:
                total += 12 * len(v) + 2
            elif t is int:
                total += v.bit_length() // 3 + 4
            elif t is float or t is bool or v is None:
                total += 32
            elif t is bytes:
                total += 2 * len(v) + 64
            else:
                break
        else:
            if total <= MAX_VALUE_BYTES:
                return
    try:
        b = _bound(value, MAX_VALUE_BYTES)
        if extra is not None:
            _bound(extra, MAX_VALUE_BYTES - b)
        over = False
    except _Over:
        over = True
    if isinstance(value, dict):
        for k in value:
            check_key(k, "field name")
    if extra:
        for k in extra:
            check_key(k, "field name")
    if not over:
        return
    obj = value
    if extra is not None and isinstance(value, dict):
        obj = dict(value)
        obj.update(extra)
    n = encoded_size(obj)
    if n > MAX_VALUE_BYTES:
        raise ValueError(f"value is {n} bytes; the cap is {MAX_VALUE_BYTES} (AUD8-8)")
