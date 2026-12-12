"""Resource limits for SQL scalar functions and a non-backtracking LIKE matcher.

SQL-FN-DOS: user-controlled arguments must not let one statement burn
unbounded CPU or memory.  This module holds the shared bounds and
``like_matcher``, which replaces the regex translation of LIKE patterns
(``%`` -> ``.*``) whose backtracking is exponential-ish on patterns such as
``'%a%a%a%a%a%b'``.

LIKE semantics per call site (kept exactly; selected with flags):

* ``sql_expr._like_regex`` -- case-sensitive, ``_``/``%`` match any char
  including newline, ``ESCAPE`` supported (escape char followed by any char
  is that literal char; a trailing escape char is an ordinary pattern char).
* ``SQLService._like_regex`` -- case-sensitive, any char incl. newline, no
  ESCAPE.
* ``functions._like`` -- case-insensitive (Python ``re.IGNORECASE``
  folding), ``_``/``%`` do NOT match ``\\n`` (no DOTALL), no ESCAPE, and the
  ``'^...$'`` + ``re.match`` translation also accepted one trailing
  ``\\n`` after a full match.  ``legacy_functions=True`` reproduces this.
"""

import re
from typing import Any, List, Optional, Tuple

MAX_RESULT_CHARS = 10_000_000
MAX_DECIMALS = 400
MAX_JSON_ARRAY_INDEX = 100_000
MAX_INT_BITS = 65536


def value_size(v: Any) -> int:
    """Serialized-size estimate of ``v`` (str/bytes length; JSON-ish size for
    list/tuple/dict). Shared sub-structures are sized once via an ``id`` memo,
    so a value built by doubling references costs O(distinct nodes).
    """
    memo: dict = {}

    def size(x: Any) -> int:
        if isinstance(x, (str, bytes, bytearray)):
            return len(x) + 2
        if isinstance(x, (list, tuple, dict)):
            k = id(x)
            got = memo.get(k)
            if got is not None:
                return got
            if isinstance(x, dict):
                n = 2 + sum(size(kk) + size(vv) + 2 for kk, vv in x.items())
            else:
                n = 2 + sum(size(e) + 2 for e in x)
            memo[k] = n
            return n
        if isinstance(x, int) and not isinstance(x, bool):
            return x.bit_length() // 3 + 1
        return 8

    try:
        return size(v)
    except RecursionError:
        raise ValueError("value too deeply nested")


def check_result(v: Any) -> Any:
    """Return ``v`` unless it is oversized (bools ignored).

    Raises:
        ValueError: str longer than MAX_RESULT_CHARS, int wider than
            MAX_INT_BITS, or a list/dict whose serialized size estimate
            exceeds MAX_RESULT_CHARS.
    """
    if isinstance(v, str):
        if len(v) > MAX_RESULT_CHARS:
            raise ValueError("result string too long")
    elif isinstance(v, int) and not isinstance(v, bool):
        if v.bit_length() > MAX_INT_BITS:
            raise ValueError("integer result too large")
    elif isinstance(v, (list, tuple, dict)):
        if value_size(v) > MAX_RESULT_CHARS:
            raise ValueError("composite result too large")
    return v


def check_range(name: str, v: Any, lo: int, hi: int) -> Any:
    """Return ``v`` if ``lo <= v <= hi``.

    Raises:
        ValueError: ``"{name}: argument out of range"`` otherwise.
    """
    try:
        ok = lo <= v <= hi
    except TypeError:
        ok = False
    if not ok:
        raise ValueError(f"{name}: argument out of range")
    return v


# Token kinds
_LIT, _ANY1, _ANYN = 0, 1, 2


def _tokenize(pattern: str, escape: Optional[str]) -> List[Tuple[int, str]]:
    toks: List[Tuple[int, str]] = []
    i, n = 0, len(pattern)
    while i < n:
        c = pattern[i]
        if escape and c == escape and i + 1 < n:
            toks.append((_LIT, pattern[i + 1]))
            i += 2
            continue
        toks.append((_ANYN, c) if c == "%" else (_ANY1, c) if c == "_" else (_LIT, c))
        i += 1
    return toks


class _PieceMatcher:
    """DOTALL, case-sensitive matcher: fixed-length pieces separated by ``%``.

    Each piece compiles to a quantifier-free regex, so ``search`` is
    O(n * len(piece)); pieces are placed leftmost-first, which is optimal
    because the gaps (``%``) are unconstrained.  Worst case O(n * m).
    """

    def __init__(self, toks: List[Tuple[int, str]]) -> None:
        self._lead = bool(toks) and toks[0][0] == _ANYN
        self._trail = bool(toks) and toks[-1][0] == _ANYN
        pieces: List[List[Tuple[int, str]]] = [[]]
        for t in toks:
            if t[0] == _ANYN:
                pieces.append([])
            else:
                pieces[-1].append(t)
        self._has_pct = len(pieces) > 1
        self._pieces = [
            (len(p), re.compile("".join(re.escape(c) if k == _LIT else "." for k, c in p), re.DOTALL))
            for p in pieces if p
        ]

    def fullmatch(self, s: str) -> Optional[bool]:
        """``True`` if the whole of ``s`` matches, else ``None`` (re-like)."""
        return True if self._match(s) else None

    def _match(self, s: str) -> bool:
        pieces = self._pieces
        if not self._has_pct:
            if not pieces:
                return s == ""
            return pieces[0][0] == len(s) and pieces[0][1].fullmatch(s) is not None
        pos, end = 0, len(s)
        first, last = 0, len(pieces)
        if pieces and not self._lead:
            ln, rx = pieces[0]
            if ln > end or rx.match(s, 0) is None:
                return False
            pos, first = ln, 1
        if last > first and not self._trail:
            ln, rx = pieces[-1]
            if end - ln < pos or rx.match(s, end - ln) is None:
                return False
            end, last = end - ln, last - 1
        for idx in range(first, last):
            ln, rx = pieces[idx]
            m = rx.search(s, pos, end)
            if m is None:
                return False
            pos = m.end()
        return True


class _NfaMatcher:
    """State-set simulation for the legacy ``functions._like`` semantics.

    O(n * m), no backtracking.  Literal comparison uses ``re`` with
    IGNORECASE per char so case folding is identical to the old regex.
    """

    def __init__(self, toks: List[Tuple[int, str]]) -> None:
        self._toks = toks
        self._lit = [re.compile(re.escape(c), re.IGNORECASE) if k == _LIT else None for k, c in toks]
        self._cache: dict = {}

    def _eq(self, i: int, ch: str) -> bool:
        key = (i, ch)
        r = self._cache.get(key)
        if r is None:
            r = self._lit[i].fullmatch(ch) is not None
            if len(self._cache) < 4096:
                self._cache[key] = r
        return r

    def _closure(self, states: set) -> set:
        toks, out, stack = self._toks, set(states), list(states)
        while stack:
            i = stack.pop()
            if i < len(toks) and toks[i][0] == _ANYN and i + 1 not in out:
                out.add(i + 1)
                stack.append(i + 1)
        return out

    def _accepts(self, s: str) -> bool:
        toks, m = self._toks, len(self._toks)
        states = self._closure({0})
        for ch in s:
            nxt = set()
            for i in states:
                if i >= m:
                    continue
                k = toks[i][0]
                if ch == "\n" and k != _LIT:
                    continue
                if k == _ANYN:
                    nxt.add(i)
                elif k == _ANY1 or self._eq(i, ch):
                    nxt.add(i + 1)
            if not nxt:
                return False
            states = self._closure(nxt)
        return m in states

    def fullmatch(self, s: str) -> Optional[bool]:
        """``True`` if ``s`` matches (``'^...$'`` + ``re.match``), else ``None``."""
        if self._accepts(s) or (s.endswith("\n") and self._accepts(s[:-1])):
            return True
        return None


def like_matcher(pattern: str, escape: Optional[str] = None, legacy_functions: bool = False) -> Any:
    """Compile a LIKE pattern into an object whose ``.fullmatch(s)`` returns ``True`` or ``None``
    (drop-in for a compiled regex used as ``fullmatch(s) is not None``).

    Args:
        pattern: the LIKE pattern.
        escape: optional ESCAPE character (see module docstring).
        legacy_functions: reproduce ``functions._like`` semantics
            (case-insensitive, no newline for ``_``/``%``, trailing ``\\n``).
    """
    toks = _tokenize(str(pattern), escape)
    return _NfaMatcher(toks) if legacy_functions else _PieceMatcher(toks)
