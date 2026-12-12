"""
FTS Query Parser - Phase 16

Parses full-text search queries with boolean and phrase operators.
"""

import dataclasses
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Optional, Set, Tuple, Union
from enum import Enum
import math
import re
import time

from .analyzer import is_cjk_char, nfc, normalize_term, word_class


class QueryType(Enum):
    """Types of FTS queries."""
    TERM = "term"
    PHRASE = "phrase"
    AND = "and"
    OR = "or"
    NOT = "not"
    WILDCARD = "wildcard"
    FUZZY = "fuzzy"
    PROXIMITY = "proximity"
    FIELD = "field"


@dataclass
class FTSQuery:
    """
    Represents a parsed FTS query.

    Can be a simple term, phrase, or complex boolean expression.
    """
    query_type: QueryType
    value: Any = None  # Term string, phrase list, or child queries
    field_name: Optional[str] = None
    boost: float = 1.0
    slop: int = 0  # For proximity/phrase queries
    fuzziness: int = 0  # For fuzzy queries
    children: List['FTSQuery'] = field(default_factory=list)

    @property
    def field(self) -> Optional[str]:
        """Alias for field_name for compatibility."""
        return self.field_name

    @field.setter
    def field(self, value: Optional[str]) -> None:
        self.field_name = value

    def is_leaf(self) -> bool:
        """Check if query is a leaf node."""
        return self.query_type in (
            QueryType.TERM, QueryType.PHRASE,
            QueryType.WILDCARD, QueryType.FUZZY
        )

    def __repr__(self) -> str:
        if self.query_type == QueryType.TERM:
            return f"Term({self.value})"
        elif self.query_type == QueryType.PHRASE:
            return f"Phrase({self.value})"
        elif self.query_type == QueryType.AND:
            return f"AND({', '.join(repr(c) for c in self.children)})"
        elif self.query_type == QueryType.OR:
            return f"OR({', '.join(repr(c) for c in self.children)})"
        elif self.query_type == QueryType.NOT:
            return f"NOT({repr(self.children[0])})"
        return f"{self.query_type.value}({self.value})"


# Parser bounds (AUD4-4). Error messages are fixed and never echo the query.
MAX_QUERY_CHARS = 8192
MAX_QUERY_DEPTH = 64      # parentheses, NOT chains and field prefixes
MAX_QUERY_TERMS = 1024    # operand tokens (terms, phrases, wildcards, ...)

_ERR_TOO_LONG = "FTS query too long"
_ERR_TOO_DEEP = "FTS query nested too deeply"
_ERR_TOO_MANY_TERMS = "FTS query has too many terms"

# Expansion bounds (AUD25-FTS-2). Fuzziness above MAX_FUZZINESS raises
# (it is not clamped: "x~99" would otherwise match almost the whole
# vocabulary). At most MAX_EXPANSION_TERMS wildcard + fuzzy leaves per query.
# Each query's vocabulary scans share EXPANSION_BUDGET_S seconds and
# EXPANSION_MAX_STEPS term comparisons; past either the query raises.
MAX_FUZZINESS = 2
MAX_EXPANSION_TERMS = 16
EXPANSION_BUDGET_S = 2.0
EXPANSION_MAX_STEPS = 2_000_000
_ERR_FUZZINESS = "FTS fuzziness must be 0, 1 or 2"
_ERR_TOO_MANY_EXPANSIONS = "FTS query has too many wildcard or fuzzy terms"
_ERR_EXPANSION_BUDGET = "FTS query expansion budget exceeded"
_ERR_BOOST = "FTS boost must be a finite non-negative number"
_ERR_TRAILING = "FTS query has unexpected trailing tokens"
_ERR_UNCLOSED = "FTS query has an unclosed parenthesis"

_ERR_DANGLING_NOT = "FTS query ends with NOT"
_ERR_NOT_NO_OPERAND = "FTS NOT has no operand"
_ERR_FIELD_NO_OPERAND = "FTS field prefix has no operand"
_ERR_FIELD_NOT = "FTS field prefix cannot take NOT; use NOT field:term"
_ERR_HYPHEN_SUFFIX = "FTS hyphenated term cannot take a *, ~ or : suffix"
_OPERAND_TOKENS = frozenset(
    ('TERM', 'PHRASE', 'WILDCARD', 'FUZZY', 'PROXIMITY'))




class FTSQueryParser:
    """
    Parser for FTS query strings.

    Supports:
    - Simple terms: hello world
    - Phrases: "hello world"
    - Boolean: hello AND world, hello OR world, NOT hello
    - Field-specific: title:hello
    - Wildcard: hel*
    - Fuzzy: hello~2
    - Proximity: "hello world"~5
    - Grouping: (hello OR world) AND foo
    """

    # Token patterns - order matters! More specific patterns first
    @staticmethod
    def _patterns() -> Dict[str, str]:
        """Token patterns (built lazily: the word class is costly, AUD25-FTS-F3)."""
        _W = word_class()
        _WR = _W + '+'
        return {
        'PROXIMITY': r'"([^"]*)"~(\d+)',  # Must be before PHRASE
        'PHRASE': r'"([^"]*)"',
        # Intra-word hyphen ("e-mail"): the analyzer splits on \w+, so the
        # indexed form is the adjacent terms; emitted as a PHRASE token.
        # A hyphenated word with a wildcard/fuzzy/field suffix is ambiguous
        # ("a-b*", "foo-bar:baz"): refused rather than silently split.
        'HYPHEN_BAD': _WR + r'(?:-' + _WR + r')+[*~:]',
        'HYPHENATED': _WR + r'(?:-' + _WR + r')+(?!(?:' + _W + r'|[*~:]))',
        'FIELD': r'(' + _WR + r'):',
        'AND': r'\bAND\b',
        'OR': r'\bOR\b',
        'NOT': r'\bNOT\b|-',
        'LPAREN': r'\(',
        'RPAREN': r'\)',
        'WILDCARD': r'(' + _WR + r')\*',
        'FUZZY': r'(' + _WR + r')~(\d+)?',
        'BOOST': r'\^(\d+(?:\.\d+)?)',
        'BOOST_BAD': r'\^',
        'TERM': _WR,
        'WHITESPACE': r'\s+',
        }

    # The old tokenizer matched on a slice, so a leading \b always held at
    # the token start. Matching at ``pos`` would see the previous character
    # ("fuzz~2OR"), so the leading \b is dropped to keep slice semantics.
    _COMPILED_CACHE: Optional[List[Tuple[str, Any]]] = None

    @classmethod
    def _compiled(cls) -> List[Tuple[str, Any]]:
        """Compiled token patterns, built on first parse."""
        if cls._COMPILED_CACHE is None:
            cls._COMPILED_CACHE = [(name, re.compile(
                pat[2:] if pat.startswith(r'\b') else pat, re.IGNORECASE))
                for name, pat in cls._patterns().items() if name != 'WHITESPACE']
        return cls._COMPILED_CACHE
    _WS = re.compile(r'\s+')

    def __init__(self, default_operator: str = "AND"):
        self._default_op = default_operator.upper()
        self._tokens = []
        self._pos = 0
        self._depth = 0

    def _enter(self) -> None:
        """Increase nesting depth; raise ValueError past MAX_QUERY_DEPTH."""
        self._depth += 1
        if self._depth > MAX_QUERY_DEPTH:
            raise ValueError(_ERR_TOO_DEEP)

    def parse(self, query_string: str) -> FTSQuery:
        """
        Parse a query string into FTSQuery tree.

        Args:
            query_string: Query string to parse

        Returns:
            Parsed FTSQuery

        Raises:
            ValueError: the query exceeds MAX_QUERY_CHARS, MAX_QUERY_DEPTH
                or MAX_QUERY_TERMS (fixed message, query not echoed).
        """
        if not isinstance(query_string, str):
            raise ValueError("FTS query must be a string")
        if len(query_string) > MAX_QUERY_CHARS:
            raise ValueError(_ERR_TOO_LONG)
        # AUD25-FTS-3: same NFC form as the analyzer, so NFD input matches.
        self._tokens = self._tokenize(nfc(query_string))
        self._pos = 0
        self._depth = 0

        if not self._tokens:
            return FTSQuery(query_type=QueryType.TERM, value="")

        try:
            result = self._parse_or()
        except RecursionError:
            raise ValueError(_ERR_TOO_DEEP) from None
        if self._pos != len(self._tokens):
            # AUD25-FTS-GROUP-BOOST: never drop the tail silently ("a^2^3",
            # a stray ")", ...). Fixed text: the input is not echoed.
            raise ValueError(_ERR_TRAILING)
        return result

    def _tokenize(self, query_string: str) -> List[tuple]:
        """Tokenize the query string."""
        tokens = []
        pos = 0
        operands = 0
        expansions = 0
        n = len(query_string)

        while pos < n:
            match = None

            # Skip whitespace
            ws_match = self._WS.match(query_string, pos)
            if ws_match:
                pos = ws_match.end()
                continue

            # Try each pattern (anchored at pos; no slicing, so linear)
            for token_type, pattern in self._compiled():
                match = pattern.match(query_string, pos)
                if match:
                    if token_type == 'HYPHEN_BAD':
                        raise ValueError(_ERR_HYPHEN_SUFFIX)
                    if token_type == 'BOOST_BAD':
                        raise ValueError(_ERR_BOOST)
                    if token_type == 'BOOST' and not math.isfinite(
                            float(match.group(1))):
                        raise ValueError(_ERR_BOOST)
                    if token_type in ('WILDCARD', 'FUZZY'):
                        if token_type == 'FUZZY' and match.group(2) and \
                                (len(match.group(2)) > 1
                                 or int(match.group(2)) > MAX_FUZZINESS):
                            raise ValueError(_ERR_FUZZINESS)
                        expansions += 1
                        if expansions > MAX_EXPANSION_TERMS:
                            raise ValueError(_ERR_TOO_MANY_EXPANSIONS)
                    if token_type == 'HYPHENATED':
                        tokens.append(('PHRASE', match.group(),
                                       (match.group().replace('-', ' '),)))
                        pos = match.end()
                        operands += 1
                        if operands > MAX_QUERY_TERMS:
                            raise ValueError(_ERR_TOO_MANY_TERMS)
                        break
                    if (token_type == 'NOT' and match.group() == '-'
                            and pos > 0
                            and not query_string[pos - 1].isspace()
                            and query_string[pos - 1] not in '(:'):
                        # Lucene: '-' is NOT only at the start, after
                        # whitespace, '(' or ':'; elsewhere a separator.
                        pos += 1
                        break
                    tokens.append((token_type, match.group(), match.groups()))
                    pos = match.end()
                    if token_type in _OPERAND_TOKENS:
                        operands += 1
                        if operands > MAX_QUERY_TERMS:
                            raise ValueError(_ERR_TOO_MANY_TERMS)
                    break

            if not match:
                # Skip unknown character
                pos += 1

        return tokens

    # Token types that can begin a new operand, i.e. an implicit operator.
    _OPERAND_START = ('TERM', 'PHRASE', 'FIELD', 'LPAREN', 'WILDCARD', 'FUZZY', 'PROXIMITY')

    def _parse_or(self) -> FTSQuery:
        """Parse OR expression, including implicit OR between adjacent terms.

        With default_operator='OR', "worker join fleet" means worker OR join OR
        fleet. `_parse_and` deliberately stops at an implicit boundary in that
        mode, so the implicit case has to be handled here — otherwise every term
        after the first is silently dropped and a multi-word query degenerates
        into a single-term one.
        """
        left = self._parse_and()
        must_not = []

        while True:
            peek = self._peek_type()
            if peek == 'OR':
                self._advance()  # Consume the explicit operator
            elif self._default_op != 'AND' and peek == 'NOT':
                # OR mode, Lucene MUST_NOT: "a b -c" == (a OR b) AND NOT c.
                must_not.append(self._parse_not())
                continue
            elif self._default_op != 'AND' and peek in self._OPERAND_START:
                pass             # Implicit OR: the operand starts here
            else:
                break

            right = self._parse_and()

            # A boosted group "(...)^N" is its own node: never flatten
            # siblings into it (they would inherit the boost).
            if left.query_type == QueryType.OR and left.boost == 1.0:
                left.children.append(right)
            else:
                left = FTSQuery(
                    query_type=QueryType.OR,
                    children=[left, right]
                )

        if must_not:
            left = FTSQuery(query_type=QueryType.AND,
                            children=[left] + must_not)
        return left

    def _parse_and(self) -> FTSQuery:
        """Parse AND expression."""
        left = self._parse_not()

        while True:
            peek = self._peek_type()
            if peek == 'AND':
                self._advance()  # Consume AND
                right = self._parse_not()
            elif peek in ('TERM', 'PHRASE', 'FIELD', 'LPAREN', 'WILDCARD',
                          'FUZZY', 'PROXIMITY', 'NOT'):
                # Implicit AND. NOT (or '-') starts an operand too, so
                # "apple NOT w3" == "apple AND NOT w3" (FTS-IMPLICIT-NOT).
                if self._default_op == 'AND':
                    right = self._parse_not()
                else:
                    break
            else:
                break

            # A boosted group "(...)^N" is its own node: never flatten
            # siblings into it (they would inherit the boost).
            if left.query_type == QueryType.AND and left.boost == 1.0:
                left.children.append(right)
            else:
                left = FTSQuery(
                    query_type=QueryType.AND,
                    children=[left, right]
                )

        return left

    def _parse_not(self) -> FTSQuery:
        """Parse NOT expression."""
        if self._peek_type() == 'NOT':
            self._advance()  # Consume NOT
            nxt = self._peek_type()
            if nxt is None:
                raise ValueError(_ERR_DANGLING_NOT)
            if nxt != 'NOT' and nxt not in self._OPERAND_START:
                raise ValueError(_ERR_NOT_NO_OPERAND)
            self._enter()
            # A NOT chain ("NOT NOT x") nests; each level counts toward depth.
            child = (self._parse_not() if self._peek_type() == 'NOT'
                     else self._parse_primary())
            self._depth -= 1
            return FTSQuery(
                query_type=QueryType.NOT,
                children=[child]
            )

        return self._parse_primary()

    def _parse_primary(self) -> FTSQuery:
        """Parse primary expression (term, phrase, group)."""
        token_type = self._peek_type()

        if token_type == 'LPAREN':
            self._advance()  # Consume (
            self._enter()
            expr = self._parse_or()
            self._depth -= 1
            if self._peek_type() != 'RPAREN':
                raise ValueError(_ERR_UNCLOSED)
            self._advance()  # Consume )
            # AUD25-FTS-GROUP-BOOST: "(...)^N" multiplies into the group
            # (an inner "(a^3)^2" collapses to one node: boost 6).
            return self._take_boost(expr, multiply=True)

        elif token_type == 'FIELD':
            _, _, groups = self._advance()
            field_name = groups[0]
            if self._peek_type() == 'NOT':
                # "title:-x" / "title:NOT x": refused, never turned into an
                # inclusion. Write "NOT title:x" or "title:(NOT x)".
                raise ValueError(_ERR_FIELD_NOT)
            if self._peek_type() not in self._OPERAND_START:
                raise ValueError(_ERR_FIELD_NO_OPERAND)
            self._enter()
            child = self._parse_primary()
            self._depth -= 1
            child.field = field_name
            return child

        elif token_type == 'PROXIMITY':
            _, _, groups = self._advance()
            phrase = groups[0]
            slop = int(groups[1]) if groups[1] else 1
            terms = phrase.split()
            return self._take_boost(FTSQuery(
                query_type=QueryType.PHRASE,
                value=terms,
                slop=slop
            ))

        elif token_type == 'PHRASE':
            _, _, groups = self._advance()
            terms = groups[0].split()
            query = FTSQuery(
                query_type=QueryType.PHRASE,
                value=terms
            )
            # Check for boost
            return self._take_boost(query)

        elif token_type == 'WILDCARD':
            _, _, groups = self._advance()
            return self._take_boost(FTSQuery(
                query_type=QueryType.WILDCARD,
                value=groups[0]
            ))

        elif token_type == 'FUZZY':
            _, _, groups = self._advance()
            term = groups[0]
            fuzziness = int(groups[1]) if groups[1] else 1
            return self._take_boost(FTSQuery(
                query_type=QueryType.FUZZY,
                value=term,
                fuzziness=fuzziness
            ))

        elif token_type == 'TERM':
            _, term, _ = self._advance()
            query = FTSQuery(
                query_type=QueryType.TERM,
                value=term
            )
            # Check for boost
            return self._take_boost(query)

        # Empty or unknown
        return FTSQuery(query_type=QueryType.TERM, value="")

    def _take_boost(self, query: FTSQuery, multiply: bool = False) -> FTSQuery:
        """Attach a following ``^N`` (validated by the tokenizer) to *query*."""
        if self._peek_type() == 'BOOST':
            _, _, boost_groups = self._advance()
            b = float(boost_groups[0])
            query.boost = query.boost * b if multiply else b
            if not math.isfinite(query.boost):
                raise ValueError(_ERR_BOOST)
        return query

    def _peek_type(self) -> Optional[str]:
        """Peek at current token type."""
        if self._pos < len(self._tokens):
            return self._tokens[self._pos][0]
        return None

    def _advance(self) -> tuple:
        """Advance to next token and return current."""
        token = self._tokens[self._pos]
        self._pos += 1
        return token


def phrase_terms(analyzer: 'TextAnalyzer', words: List[str]) -> tuple:
    """Analysed terms of a phrase and their query positions (words in order)."""
    terms: List[str] = []
    positions: List[int] = []
    base = 0
    for word in words:
        t, p = analyzer.get_terms_with_positions(word)
        terms.extend(t)
        positions.extend(x + base for x in p)
        if p:
            base = positions[-1] + 1
    return terms, positions


def check_expanded_terms(query: 'FTSQuery', analyzer: 'TextAnalyzer') -> None:
    """Raise the term-limit error when analysis expands past MAX_QUERY_TERMS.

    Only analyzers that split tokens (``expands_terms``, the "code"
    analyzer) are checked, so standard queries behave exactly as before.
    """
    if not getattr(analyzer, "expands_terms", False):
        return
    count = 0
    stack = [query]
    while stack:
        q = stack.pop()
        if q.query_type == QueryType.TERM:
            count += len(analyzer.get_terms(q.value))
        elif q.query_type == QueryType.PHRASE:
            for w in q.value:
                count += len(analyzer.get_terms(w))
        elif q.query_type in (QueryType.WILDCARD, QueryType.FUZZY):
            count += 1
        stack.extend(q.children or ())
        if count > MAX_QUERY_TERMS:
            raise ValueError(_ERR_TOO_MANY_TERMS)


def bounded_edit_distance(a: str, b: str, k: int) -> int:
    """Levenshtein distance of ``a`` and ``b`` if it is <= ``k``, else ``k + 1``.

    Only the diagonal band of width ``2k + 1`` is computed and the scan stops
    as soon as a whole row exceeds ``k`` (AUD25-FTS-2).
    """
    if a == b:
        return 0
    la, lb = len(a), len(b)
    if abs(la - lb) > k:
        return k + 1
    if la < lb:
        a, b, la, lb = b, a, lb, la
    if lb == 0:
        return la if la <= k else k + 1
    big = k + 1
    prev = [j if j <= k else big for j in range(lb + 1)]
    for i in range(1, la + 1):
        lo = max(1, i - k)
        hi = min(lb, i + k)
        cur = [big] * (lb + 1)
        cur[0] = i if i <= k else big
        ca = a[i - 1]
        row_min = cur[0]
        for j in range(lo, hi + 1):
            v = prev[j - 1] + (ca != b[j - 1])
            x = prev[j] + 1
            if x < v:
                v = x
            x = cur[j - 1] + 1
            if x < v:
                v = x
            if v > big:
                v = big
            cur[j] = v
            if v < row_min:
                row_min = v
        if row_min > k:
            return big
        prev = cur
    return prev[lb] if prev[lb] <= k else big


class ExpansionBudget:
    """Per-query cache and budget for wildcard/fuzzy vocabulary scans.

    One instance per ``FTSIndex.search`` call: each (index, kind, value)
    expansion is computed once and reused by matching and ranking, and all
    scans share :data:`EXPANSION_BUDGET_S` seconds and
    :data:`EXPANSION_MAX_STEPS` comparisons (``ValueError`` past either).
    """

    def __init__(self, seconds: float = EXPANSION_BUDGET_S,
                 max_steps: int = EXPANSION_MAX_STEPS):
        self._deadline = time.monotonic() + seconds
        self._steps_left = max_steps
        self._cache: dict = {}

    def _charge(self, n: int) -> None:
        self._steps_left -= n
        if self._steps_left < 0 or time.monotonic() > self._deadline:
            raise ValueError(_ERR_EXPANSION_BUDGET)

    def cjk_char(self, index: 'InvertedIndex', ch: str) -> List[str]:
        """Indexed terms containing the single CJK character ``ch`` (AUD25-FTS-F3).

        The standard analyzer indexes CJK runs as bigrams, so a one-character
        query matches the unigram ``ch`` (a one-character run) or any
        two-character term containing it. Charged like a wildcard scan.
        """
        key = (id(index), 'c', ch)
        hit = self._cache.get(key)
        if hit is not None:
            return hit
        out: List[str] = []
        n = 0
        for term in index.get_all_terms():
            n += 1
            if n & 1023 == 0:
                self._charge(1024)
            if term == ch or (len(term) == 2 and ch in term):
                out.append(term)
        self._charge(n & 1023)
        self._cache[key] = out
        return out

    def wildcard(self, index: 'InvertedIndex', raw: str) -> List[str]:
        """Indexed terms matching ``raw*`` (see QueryExecutor.matching_wildcard_terms)."""
        key = (id(index), 'w', raw)
        hit = self._cache.get(key)
        if hit is not None:
            return hit
        prefix = normalize_term(raw)
        out: List[str] = []
        if prefix:
            n = 0
            for term in index.get_all_terms():
                n += 1
                if n & 1023 == 0:
                    self._charge(1024)
                if term.startswith(prefix) or any(
                        s.startswith(prefix) for s in index.get_surface_forms(term)):
                    out.append(term)
            self._charge(n & 1023)
        self._cache[key] = out
        return out

    def fuzzy(self, index: 'InvertedIndex', target: str, k: int) -> List[str]:
        """Indexed terms within edit distance ``k`` of the analysed ``target``."""
        key = (id(index), 'f', target, k)
        hit = self._cache.get(key)
        if hit is not None:
            return hit
        out: List[str] = []
        n = 0
        lt = len(target)
        for term in index.get_all_terms():
            n += 1
            if n & 1023 == 0:
                self._charge(1024)
            if abs(len(term) - lt) <= k and bounded_edit_distance(target, term, k) <= k:
                out.append(term)
        self._charge(n & 1023)
        self._cache[key] = out
        return out


def lone_cjk_char(analyzer: 'TextAnalyzer', value: Any) -> Optional[str]:
    """The character when ``value`` is one Han/Kana character and ``analyzer``
    splits CJK into bigrams (AUD25-FTS-F3), else None.

    The length filter drops a one-character term, so such a query analyses
    to nothing; it is matched against the bigrams containing it instead.
    """
    if not isinstance(value, str) or not getattr(
            getattr(analyzer, '_tokenizer', None), '_cjk', False):
        return None
    v = nfc(value).strip()
    return v if is_cjk_char(v) else None


class QueryExecutor:
    """
    Executes FTS queries against an inverted index.
    """

    _LEAF_TYPES = (QueryType.TERM, QueryType.PHRASE,
                   QueryType.WILDCARD, QueryType.FUZZY)

    def __init__(self, index: 'InvertedIndex', analyzer: 'TextAnalyzer',
                 field_index: Optional[Callable[[str], List[
                     Tuple['InvertedIndex', Optional[Callable[[str], bool]]]]]] = None,
                 budget: Optional[ExpansionBudget] = None):
        """
        Args:
            index: Index the query runs against.
            analyzer: Analyzer used for query terms.
            field_index: Optional resolver for field-qualified leaves
                (``title:x``). Given a field name it returns
                ``(index, doc_filter)`` pairs; the leaf runs unqualified on
                each index and the doc ids are kept where ``doc_filter`` is
                None or true. An empty list means the field is unknown and
                the leaf matches nothing (FTS-Q6).
        """
        self._index = index
        self._analyzer = analyzer
        self._field_index = field_index
        # Without a caller budget, each top-level execute() gets a fresh one.
        self._fixed_budget = budget
        self._budget = budget if budget is not None else ExpansionBudget()
        self._depth = 0

    def execute(self, query: FTSQuery) -> Set[str]:
        """
        Execute query and return matching document IDs.

        Args:
            query: Parsed FTSQuery

        Returns:
            Set of matching document IDs

        Raises:
            ValueError: wildcard/fuzzy expansion exceeded the query budget.
        """
        if self._depth == 0 and self._fixed_budget is None:
            self._budget = ExpansionBudget()
        self._depth += 1
        try:
            return self._execute(query)
        finally:
            self._depth -= 1

    def _execute(self, query: FTSQuery) -> Set[str]:
        if (self._field_index is not None and query.field
                and query.query_type in self._LEAF_TYPES):
            return self._execute_field_leaf(query)

        if query.query_type == QueryType.TERM:
            terms, positions = self._analyzer.get_terms_with_positions(query.value)
            ch = lone_cjk_char(self._analyzer, query.value) if len(terms) <= 1 else None
            if ch is not None:
                # AUD25-FTS-F3: a lone CJK character matches its bigrams.
                result: Set[str] = set()
                for t in self.matching_cjk_terms(ch):
                    result |= self._index.search_term(t, query.field).get_doc_ids()
                return result
            if not terms:
                return set()
            if len(terms) > 1:
                # One query word analysed to several terms (CJK bigrams,
                # AUD25-FTS-3): match them as a phrase.
                return self._index.search_phrase(terms, 0, query.field, positions)
            return self._index.search_term(terms[0], query.field).get_doc_ids()

        elif query.query_type == QueryType.PHRASE:
            analyzed_terms, positions = phrase_terms(self._analyzer, query.value)
            if not analyzed_terms:
                return set()
            return self._index.search_phrase(analyzed_terms, query.slop, query.field,
                                             positions)

        elif query.query_type == QueryType.AND:
            if not query.children:
                return set()
            result = self.execute(query.children[0])
            for child in query.children[1:]:
                result &= self.execute(child)
            return result

        elif query.query_type == QueryType.OR:
            result = set()
            for child in query.children:
                result |= self.execute(child)
            return result

        elif query.query_type == QueryType.NOT:
            if not query.children:
                return self._index.get_all_doc_ids()
            excluded = self.execute(query.children[0])
            return self._index.get_all_doc_ids() - excluded

        elif query.query_type == QueryType.WILDCARD:
            return self._execute_wildcard(query)

        elif query.query_type == QueryType.FUZZY:
            return self._execute_fuzzy(query)

        return set()

    def _execute_field_leaf(self, query: FTSQuery) -> Set[str]:
        """Run a field-qualified leaf on that field's own index (FTS-Q6)."""
        bare = dataclasses.replace(query, field_name=None)
        result: Set[str] = set()
        for idx, doc_filter in self._field_index(query.field):
            ids = QueryExecutor(idx, self._analyzer, budget=self._budget).execute(bare)
            if doc_filter is not None:
                ids = {d for d in ids if doc_filter(d)}
            result |= ids
        return result

    def matching_wildcard_terms(self, raw: str) -> List[str]:
        """Return indexed terms matched by the wildcard ``raw*``.

        The prefix is folded like the analyzer (casefold, accent strip,
        "ß" -> "ss") but NOT stemmed, since stemming a prefix can shorten
        it ("stras" -> "stra") and over-match. A term matches when the
        indexed term itself, or one of its folded unstemmed surface forms,
        starts with the folded prefix ("straß*" -> "strasse" matches the
        surface of stem "strass").
        """
        return self._budget.wildcard(self._index, raw)

    def matching_cjk_terms(self, ch: str) -> List[str]:
        """Indexed terms a one-character CJK query ``ch`` matches (unigram/bigrams)."""
        return self._budget.cjk_char(self._index, ch)

    def _execute_wildcard(self, query: FTSQuery) -> Set[str]:
        """Execute wildcard query."""
        result = set()

        for term in self.matching_wildcard_terms(query.value):
            result |= self._index.search_term(term, query.field).get_doc_ids()

        return result

    def _execute_fuzzy(self, query: FTSQuery) -> Set[str]:
        """Execute fuzzy query using edit distance."""
        target = self._analyzer.get_terms(query.value)
        if not target:
            return set()
        target = target[0]
        result = set()
        for term in self._budget.fuzzy(self._index, target, query.fuzziness):
            result |= self._index.search_term(term, query.field).get_doc_ids()

        return result

    def matching_fuzzy_terms(self, raw: str, fuzziness: int) -> List[str]:
        """Indexed terms within ``fuzziness`` edits of the analysed ``raw``."""
        target = self._analyzer.get_terms(raw)
        if not target:
            return []
        return self._budget.fuzzy(self._index, target[0], fuzziness)

    def _edit_distance(self, s1: str, s2: str) -> int:
        """Calculate Levenshtein edit distance."""
        if len(s1) < len(s2):
            return self._edit_distance(s2, s1)

        if len(s2) == 0:
            return len(s1)

        previous_row = range(len(s2) + 1)
        for i, c1 in enumerate(s1):
            current_row = [i + 1]
            for j, c2 in enumerate(s2):
                insertions = previous_row[j + 1] + 1
                deletions = current_row[j] + 1
                substitutions = previous_row[j] + (c1 != c2)
                current_row.append(min(insertions, deletions, substitutions))
            previous_row = current_row

        return previous_row[-1]
