"""SQL expression layer: tokenizer, Pratt parser, AST nodes, scoped evaluator.

Step 1 of the SQL expression-layer redesign (docs/TODO.md). Not wired into
sql_service yet. Expressions are parsed into a real AST (no regex rewriting);
names resolve through a ``Scope`` chain of frames, innermost first, so outer
references work at any depth and inside any expression (``o.id + 1``).

Subqueries are kept as raw SELECT text (``Subquery.sql``) plus an optional
``plan`` produced by a caller-supplied ``subquery_parser`` hook (the existing
``_parse_select``); evaluation delegates to ``EvalContext.run_subquery``.

The module has no imports from sql_service, so it cannot create an import
cycle; sql_service plugs in its own ``compare`` (``_compare3`` /
``_coerce_temporal``) through ``EvalContext``.
"""

import re
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple, Union

from services.data_plane.optional.query import fn_limits as _fl

# Numeric literal: ``1``, ``1.``, ``.5``, ``1.5e3``, ``2E-2``. Shared with the
# simple evaluator in sql_service (SQL-UPSERT-EXPLIT) so every SQL path lexes
# numbers identically.
NUMBER_PATTERN = r"(?:\d+\.?\d*|\.\d+)(?:[eE][+-]?\d+)?"
NUMBER_RE = re.compile(NUMBER_PATTERN)


def number_value(s: str) -> Any:
    """Return the int/float value of a NUMBER_PATTERN match."""
    return float(s) if any(ch in s for ch in ".eE") else int(s)


class SqlExprError(ValueError):
    """Raised for parse or evaluation errors in SQL expressions."""


# --------------------------------------------------------------------------
# Tokenizer
# --------------------------------------------------------------------------

@dataclass
class Token:
    """One lexical token. ``kind`` is NUM, STR, IDENT, KW, OP, PARAM or EOF."""
    kind: str
    value: Any
    start: int = 0
    end: int = 0
    text: str = ""


KEYWORDS = {
    "AND", "OR", "NOT", "IS", "NULL", "TRUE", "FALSE", "BETWEEN", "LIKE",
    "IN", "EXISTS", "CASE", "WHEN", "THEN", "ELSE", "END", "DISTINCT",
    "ANY", "ALL", "SOME", "SELECT", "WITH", "ESCAPE",
}

_OPS3: Tuple[str, ...] = ("->>",)
_OPS2 = ("<=", ">=", "<>", "!=", "||", "==", "->")
_OPS1 = "=<>+-*/%(),."


def tokenize(text: str) -> List[Token]:
    """Split SQL expression text into tokens.

    Raises:
        SqlExprError: on an unterminated string or an unknown character.
    """
    toks: List[Token] = []
    i, n = 0, len(text)
    while i < n:
        c = text[i]
        if c.isspace():
            i += 1
            continue
        if text.startswith("--", i):
            j = text.find("\n", i)
            i = n if j < 0 else j + 1
            continue
        start = i
        if c == "'":
            buf = []
            i += 1
            while True:
                if i >= n:
                    raise SqlExprError("Unterminated string literal")
                if text[i] == "'":
                    if i + 1 < n and text[i + 1] == "'":
                        buf.append("'")
                        i += 2
                        continue
                    i += 1
                    break
                buf.append(text[i])
                i += 1
            toks.append(Token("STR", "".join(buf), start, i, text[start:i]))
            continue
        if c in "\"`":
            j = text.find(c, i + 1)
            if j < 0:
                raise SqlExprError("Unterminated quoted identifier")
            toks.append(Token("IDENT", text[i + 1:j], start, j + 1, text[start:j + 1]))
            i = j + 1
            continue
        if c.isdigit() or (c == "." and i + 1 < n and text[i + 1].isdigit()):
            s = NUMBER_RE.match(text, i).group(0)
            val: Any = number_value(s)
            i += len(s)
            toks.append(Token("NUM", val, start, i, s))
            continue
        if c.isalpha() or c == "_":
            j = i
            while j < n and (text[j].isalnum() or text[j] in "_$"):
                j += 1
            word = text[i:j]
            if word.upper() in KEYWORDS:
                toks.append(Token("KW", word.upper(), start, j, word))
            else:
                toks.append(Token("IDENT", word, start, j, word))
            i = j
            continue
        if c == "?":
            toks.append(Token("PARAM", None, start, i + 1, "?"))
            i += 1
            continue
        if c == ":" and i + 1 < n and (text[i + 1].isalpha() or text[i + 1] == "_"):
            j = i + 1
            while j < n and (text[j].isalnum() or text[j] == "_"):
                j += 1
            toks.append(Token("PARAM", text[i + 1:j], start, j, text[i:j]))
            i = j
            continue
        three = text[i:i + 3]
        if three in _OPS3:
            toks.append(Token("OP", three, start, i + 3, three))
            i += 3
            continue
        two = text[i:i + 2]
        if two in _OPS2:
            toks.append(Token("OP", "=" if two == "==" else two, start, i + 2, two))
            i += 2
            continue
        if c in _OPS1:
            toks.append(Token("OP", c, start, i + 1, c))
            i += 1
            continue
        raise SqlExprError(f"Unexpected character {c!r} at {i}")
    toks.append(Token("EOF", None, n, n, ""))
    return toks


# --------------------------------------------------------------------------
# AST nodes
# --------------------------------------------------------------------------

class Node:
    """Base class for expression nodes."""


@dataclass
class Literal(Node):
    value: Any


@dataclass
class ColumnRef(Node):
    qual: Optional[str]
    name: str


@dataclass
class Star(Node):
    """``*`` inside COUNT(*)."""


@dataclass
class Param(Node):
    """``?`` (index set, name None) or ``:name`` (name set)."""
    index: Optional[int] = None
    name: Optional[str] = None


@dataclass
class BinOp(Node):
    op: str
    left: Node
    right: Node


@dataclass
class Unary(Node):
    op: str  # 'NOT' or '-' or '+'
    operand: Node


@dataclass
class Func(Node):
    name: str
    args: List[Node]
    distinct: bool = False


@dataclass
class Case(Node):
    operand: Optional[Node]
    whens: List[Tuple[Node, Node]]
    else_: Optional[Node] = None


@dataclass
class Between(Node):
    expr: Node
    low: Node
    high: Node
    negated: bool = False


@dataclass
class Like(Node):
    expr: Node
    pattern: Node
    negated: bool = False
    escape: Optional[Node] = None


@dataclass
class IsNull(Node):
    expr: Node
    negated: bool = False


@dataclass
class IsDistinct(Node):
    """``left IS [NOT] DISTINCT FROM right``: null-safe (in)equality, never UNKNOWN."""
    left: Node
    right: Node
    negated: bool = False


@dataclass
class InList(Node):
    expr: Node
    items: List[Node]
    negated: bool = False


@dataclass
class Subquery:
    """Raw SELECT text plus the plan produced by the parser hook (if any)."""
    sql: str
    plan: Any = None


@dataclass
class Exists(Node):
    subquery: Subquery
    negated: bool = False


@dataclass
class InSubquery(Node):
    expr: Node
    subquery: Subquery
    negated: bool = False


@dataclass
class ScalarSubquery(Node):
    subquery: Subquery


@dataclass
class QuantifiedCmp(Node):
    left: Node
    op: str
    quantifier: str  # 'ANY' or 'ALL'
    subquery: Subquery


AGGREGATES = {"COUNT", "SUM", "AVG", "MIN", "MAX"}

# --------------------------------------------------------------------------
# Parser
# --------------------------------------------------------------------------

_BP_OR, _BP_AND, _BP_NOT, _BP_CMP, _BP_ADD, _BP_MUL, _BP_UNARY = 1, 2, 3, 4, 5, 6, 7
_BP_ARROW = 8
_CMP_OPS = {"=", "!=", "<>", "<", ">", "<=", ">="}


class _Parser:
    def __init__(self, toks: List[Token], source: Optional[str],
                 subquery_parser: Optional[Callable[[str], Any]]) -> None:
        self.toks = toks
        self.pos = 0
        self.source = source
        self.subquery_parser = subquery_parser
        self.param_count = 0

    # helpers
    def peek(self, k: int = 0) -> Token:
        return self.toks[min(self.pos + k, len(self.toks) - 1)]

    def next(self) -> Token:
        t = self.peek()
        self.pos += 1
        return t

    def is_kw(self, kw: str, k: int = 0) -> bool:
        t = self.peek(k)
        return t.kind == "KW" and t.value == kw

    def is_op(self, op: str, k: int = 0) -> bool:
        t = self.peek(k)
        return t.kind == "OP" and t.value == op

    def expect_op(self, op: str) -> None:
        if not self.is_op(op):
            raise SqlExprError(f"Expected {op!r}, got {self.peek().text or 'end of input'!r}")
        self.pos += 1

    def expect_kw(self, kw: str) -> None:
        if not self.is_kw(kw):
            raise SqlExprError(f"Expected {kw}, got {self.peek().text or 'end of input'!r}")
        self.pos += 1

    # subqueries
    def at_subquery(self) -> bool:
        """True if positioned on '(' followed by SELECT/WITH."""
        return self.is_op("(") and (self.is_kw("SELECT", 1) or self.is_kw("WITH", 1))

    def read_subquery(self) -> Subquery:
        self.expect_op("(")
        first = self.pos
        depth = 1
        while True:
            t = self.peek()
            if t.kind == "EOF":
                raise SqlExprError("Unbalanced parentheses in subquery")
            if t.kind == "OP" and t.value == "(":
                depth += 1
            elif t.kind == "OP" and t.value == ")":
                depth -= 1
                if depth == 0:
                    break
            self.pos += 1
        last = self.pos
        self.pos += 1  # consume ')'
        if self.source is not None:
            sql = self.source[self.toks[first].start:self.toks[last].start].strip()
        else:
            sql = " ".join(t.text for t in self.toks[first:last])
        sq = Subquery(sql)
        if self.subquery_parser is not None:
            sq.plan = self.subquery_parser(sql)
        return sq

    # Pratt core
    def parse(self, min_bp: int = 0) -> Node:
        left = self.nud()
        while True:
            t = self.peek()
            negated = False
            if t.kind == "KW" and t.value == "NOT" and (
                    self.is_kw("BETWEEN", 1) or self.is_kw("LIKE", 1) or self.is_kw("IN", 1)):
                if _BP_CMP <= min_bp:
                    break
                self.pos += 1
                t = self.peek()
                negated = True
            if t.kind == "KW" and t.value == "OR":
                if _BP_OR <= min_bp:
                    break
                self.pos += 1
                left = BinOp("OR", left, self.parse(_BP_OR))
            elif t.kind == "KW" and t.value == "AND":
                if _BP_AND <= min_bp:
                    break
                self.pos += 1
                left = BinOp("AND", left, self.parse(_BP_AND))
            elif t.kind == "OP" and t.value in _CMP_OPS:
                if _BP_CMP <= min_bp:
                    break
                self.pos += 1
                op = "!=" if t.value == "<>" else t.value
                if (self.is_kw("ANY") or self.is_kw("ALL") or self.is_kw("SOME")) and self.at_subquery_after(1):
                    q = self.next().value
                    q = "ANY" if q == "SOME" else q
                    left = QuantifiedCmp(left, op, q, self.read_subquery())
                else:
                    left = BinOp(op, left, self.parse(_BP_CMP))
            elif t.kind == "KW" and t.value == "IS":
                if _BP_CMP <= min_bp:
                    break
                self.pos += 1
                neg = False
                if self.is_kw("NOT"):
                    self.pos += 1
                    neg = True
                if self.is_kw("DISTINCT"):
                    self.pos += 1
                    t2 = self.next()
                    if not (t2.kind == "IDENT" and (t2.text or "").upper() == "FROM"):
                        raise SqlExprError("Expected FROM after IS [NOT] DISTINCT")
                    left = IsDistinct(left, self.parse(_BP_CMP), neg)
                else:
                    self.expect_kw("NULL")
                    left = IsNull(left, neg)
            elif t.kind == "KW" and t.value == "BETWEEN":
                if _BP_CMP <= min_bp and not negated:
                    break
                self.pos += 1
                low = self.parse(_BP_CMP)
                self.expect_kw("AND")
                high = self.parse(_BP_CMP)
                left = Between(left, low, high, negated)
            elif t.kind == "KW" and t.value == "LIKE":
                if _BP_CMP <= min_bp and not negated:
                    break
                self.pos += 1
                pat = self.parse(_BP_CMP)
                esc = None
                if self.is_kw("ESCAPE"):
                    self.pos += 1
                    esc = self.parse(_BP_CMP)
                left = Like(left, pat, negated, esc)
            elif t.kind == "KW" and t.value == "IN":
                if _BP_CMP <= min_bp and not negated:
                    break
                self.pos += 1
                if self.at_subquery():
                    left = InSubquery(left, self.read_subquery(), negated)
                else:
                    self.expect_op("(")
                    items = [self.parse()]
                    while self.is_op(","):
                        self.pos += 1
                        items.append(self.parse())
                    self.expect_op(")")
                    left = InList(left, items, negated)
            elif t.kind == "OP" and t.value in ("+", "-", "||"):
                if _BP_ADD <= min_bp:
                    break
                self.pos += 1
                left = BinOp(t.value, left, self.parse(_BP_ADD))
            elif t.kind == "OP" and t.value in ("->", "->>"):
                if _BP_ARROW <= min_bp:
                    break
                self.pos += 1
                left = BinOp(t.value, left, self.parse(_BP_ARROW))
            elif t.kind == "OP" and t.value in ("*", "/", "%"):
                if _BP_MUL <= min_bp:
                    break
                self.pos += 1
                left = BinOp(t.value, left, self.parse(_BP_MUL))
            else:
                if negated:
                    raise SqlExprError("Dangling NOT")
                break
        return left

    def at_subquery_after(self, k: int) -> bool:
        return self.is_op("(", k) and (self.is_kw("SELECT", k + 1) or self.is_kw("WITH", k + 1))

    def nud(self) -> Node:
        t = self.next()
        if t.kind == "NUM":
            return Literal(t.value)
        if t.kind == "STR":
            return Literal(t.value)
        if t.kind == "PARAM":
            if t.value is None:
                p = Param(index=self.param_count)
                self.param_count += 1
                return p
            return Param(name=t.value)
        if t.kind == "KW":
            kw = t.value
            if kw == "NULL":
                return Literal(None)
            if kw == "TRUE":
                return Literal(True)
            if kw == "FALSE":
                return Literal(False)
            if kw == "NOT":
                if self.is_kw("EXISTS"):
                    self.pos += 1
                    return Exists(self.read_subquery(), negated=True)
                return Unary("NOT", self.parse(_BP_NOT))
            if kw == "EXISTS":
                return Exists(self.read_subquery())
            if kw == "CASE":
                return self.parse_case()
            raise SqlExprError(f"Unexpected keyword {t.text}")
        if t.kind == "OP":
            if t.value in ("-", "+"):
                operand = self.parse(_BP_UNARY)
                if isinstance(operand, Literal) and isinstance(operand.value, (int, float)) \
                        and not isinstance(operand.value, bool):
                    return Literal(-operand.value if t.value == "-" else operand.value)
                return Unary(t.value, operand)
            if t.value == "(":
                self.pos -= 1
                if self.at_subquery():
                    return ScalarSubquery(self.read_subquery())
                self.pos += 1
                e = self.parse()
                self.expect_op(")")
                return e
            if t.value == "*":
                return Star()
        if t.kind == "IDENT":
            if self.is_op("("):
                return self.parse_func(t.value)
            if self.is_op("."):
                self.pos += 1
                nt = self.next()
                if nt.kind == "IDENT" or nt.kind == "KW":
                    return ColumnRef(t.value, nt.text if nt.kind == "KW" else nt.value)
                if nt.kind == "OP" and nt.value == "*":
                    return ColumnRef(t.value, "*")
                raise SqlExprError(f"Expected column name after {t.value}.")
            return ColumnRef(None, t.value)
        raise SqlExprError(f"Unexpected token {t.text or 'end of input'!r}")

    def parse_func(self, name: str) -> Node:
        self.expect_op("(")
        uname = name.upper()
        distinct = False
        args: List[Node] = []
        if self.is_op(")"):
            self.pos += 1
            return Func(uname, args)
        if self.is_kw("DISTINCT"):
            self.pos += 1
            distinct = True
        if self.is_op("*") and self.is_op(")", 1):
            self.pos += 2
            if uname != "COUNT":
                raise SqlExprError(f"{name}(*) is not allowed")
            return Func(uname, [Star()], distinct)
        args.append(self.parse())
        while self.is_op(","):
            self.pos += 1
            args.append(self.parse())
        self.expect_op(")")
        return Func(uname, args, distinct)

    def parse_case(self) -> Node:
        operand = None
        if not self.is_kw("WHEN"):
            operand = self.parse()
        whens: List[Tuple[Node, Node]] = []
        while self.is_kw("WHEN"):
            self.pos += 1
            cond = self.parse()
            self.expect_kw("THEN")
            whens.append((cond, self.parse()))
        if not whens:
            raise SqlExprError("CASE requires at least one WHEN")
        else_ = None
        if self.is_kw("ELSE"):
            self.pos += 1
            else_ = self.parse()
        self.expect_kw("END")
        return Case(operand, whens, else_)


def parse_expr(text_or_tokens: Union[str, Sequence[Token]],
               subquery_parser: Optional[Callable[[str], Any]] = None) -> Node:
    """Parse a SQL expression into an AST.

    Args:
        text_or_tokens: expression text, or tokens from ``tokenize``.
        subquery_parser: optional hook called with each subquery's raw SELECT
            text; its return value is stored on ``Subquery.plan``.

    Raises:
        SqlExprError: on a syntax error or trailing input.
    """
    if isinstance(text_or_tokens, str):
        source: Optional[str] = text_or_tokens
        toks = tokenize(text_or_tokens)
    else:
        source = None
        toks = list(text_or_tokens)
        if not toks or toks[-1].kind != "EOF":
            toks.append(Token("EOF", None))
    p = _Parser(toks, source, subquery_parser)
    try:
        node = p.parse()
    except RecursionError:
        raise ValueError("expression too deeply nested") from None
    if p.peek().kind != "EOF":
        raise SqlExprError(f"Unexpected trailing input {p.peek().text!r}")
    return node


def split_implicit_alias(text: str) -> Tuple[str, Optional[str]]:
    """Split ``expr alias`` (alias without AS) into ``(expr, alias)``.

    Only when ``text`` does not parse as one expression, ends in a plain
    identifier, and the part before it does. Otherwise ``(text, None)``.
    """
    try:
        toks = [t for t in tokenize(text) if t.kind != "EOF"]
    except SqlExprError:
        return text, None
    if len(toks) < 2 or toks[-1].kind != "IDENT":
        return text, None
    prev = toks[-2]
    if not (prev.kind in ("NUM", "STR", "IDENT") or (prev.kind == "OP" and prev.value == ")")
            or (prev.kind == "KW" and prev.value in ("NULL", "TRUE", "FALSE", "END"))):
        return text, None
    try:
        parse_expr(text)
        return text, None
    except SqlExprError:
        pass
    head = text[:toks[-1].start].strip()
    try:
        parse_expr(head)
    except SqlExprError:
        return text, None
    return head, toks[-1].value


# --------------------------------------------------------------------------
# Scope
# --------------------------------------------------------------------------

@dataclass
class Frame:
    """One relation visible to expressions: alias, table name and current row.

    ``labels``: extra qualifiers this frame answers to (a joined row: every
    relation of the FROM/JOIN); a qualified ``q.col`` first tries the row key
    ``"q.col"`` (join-collision prefix), then ``col``.
    ``columns``: lower-cased column names the relation has; a listed column
    missing from the row reads as NULL instead of falling through to outer
    frames (sparse rows, LEFT JOIN padding).
    ``open``: the relation has no closed column list (document / lax table);
    a name no frame of any level resolves reads as NULL instead of raising
    (SQL-DOC-SPARSE / SQL-DOC-HIDDEN-KEY: a missing document key is NULL in
    every clause). A frozenset of lower-cased labels marks only those
    relations of a joined frame as open (``q.col`` is NULL only for an open
    ``q``; an unqualified miss is NULL when any relation is open).
    ``shadow``: see the field comment (JOIN ... USING).
    """
    alias: Optional[str]
    table: Optional[str]
    row: Dict[str, Any]
    labels: Tuple[str, ...] = ()
    columns: Optional[frozenset] = None
    open: Union[bool, frozenset] = False
    # Lower-cased names an unqualified reference does not see here: the
    # right side's copy of a ``JOIN ... USING`` column (``q.col`` still does).
    shadow: frozenset = frozenset()

    def open_for(self, lq: str) -> bool:
        """True when qualifier ``lq`` names an open (lax) relation of this frame."""
        o = self.open
        return o is True or (bool(o) and not isinstance(o, bool) and lq in o)

    def label(self) -> Optional[str]:
        return self.alias if self.alias else self.table

    def answers_to(self, lq: str) -> bool:
        if self.labels:
            return any(l.lower() == lq for l in self.labels)
        return (self.label() or "").lower() == lq

    def get(self, qual: Optional[str], name: str, lname: str) -> Tuple[bool, Any]:
        if qual is None and self.shadow and lname in self.shadow:
            return False, None
        if qual is not None and self.labels:
            found, val = _row_get(self.row, f"{qual}.{name}", f"{qual}.{name}".lower())
            if found:
                return True, val
        found, val = _row_get(self.row, name, lname)
        if not found and self.columns is not None and lname in self.columns:
            return True, None
        return found, val


FrameSpec = Union[Frame, Tuple[Optional[str], Optional[str], Dict[str, Any]]]


class Scope:
    """Chain of levels, innermost first. A level holds one or more frames
    (several frames model the relations of one FROM/JOIN)."""

    def __init__(self, levels: Optional[List[List[Frame]]] = None,
                 trackers: Tuple[Tuple[List[bool], int], ...] = ()) -> None:
        self.levels: List[List[Frame]] = levels or []
        # (hits, n): record into ``hits`` every lookup answered by one of the
        # n outermost levels (used to detect correlated subqueries).
        self.trackers = trackers

    def push(self, *frames: FrameSpec) -> "Scope":
        """Return a new scope with ``frames`` as the innermost level."""
        level = [f if isinstance(f, Frame) else Frame(*f) for f in frames]
        return Scope([level] + self.levels, self.trackers)

    def tracked(self) -> Tuple["Scope", List[bool]]:
        """Same scope plus a list that gets an entry whenever a lookup made
        through it (or a scope pushed onto it) resolves in one of its current
        levels. An empty list after evaluation means "not correlated"."""
        hits: List[bool] = []
        return Scope(self.levels, self.trackers + ((hits, len(self.levels)),)), hits

    def _hit(self, idx: int) -> None:
        for hits, n in self.trackers:
            if idx >= len(self.levels) - n:
                hits.append(True)

    def resolve(self, qual: Optional[str], name: str) -> Any:
        """Look up a column value.

        Raises:
            SqlExprError: unknown column, or ambiguous within one level.
        """
        lname = name.lower()
        for idx, level in enumerate(self.levels):
            if qual is not None:
                lq = qual.lower()
                hits = [f for f in level if f.answers_to(lq)]
                if len(hits) > 1:
                    raise SqlExprError(f"Ambiguous qualifier '{qual}'")
                if hits:
                    found, val = hits[0].get(qual, name, lname)
                    if not found and hits[0].open_for(lq):
                        found, val = True, None  # absent document key
                    if not found:
                        raise SqlExprError(f"Unknown column '{qual}.{name}'")
                    if self.trackers:
                        self._hit(idx)
                    return val
            else:
                hits_v = []
                for f in level:
                    found, val = f.get(None, name, lname)
                    if found:
                        hits_v.append(val)
                if len(hits_v) > 1:
                    raise SqlExprError(f"Ambiguous column '{name}'")
                if hits_v:
                    if self.trackers:
                        self._hit(idx)
                    return hits_v[0]
        # SQL-DOC-SPARSE: only after every level missed, so real columns
        # (incl. outer correlated ones) always win over an absent key.
        lq = qual.lower() if qual is not None else None
        for idx, level in enumerate(self.levels):
            if any(f.open if lq is None else
                   (not isinstance(f.open, bool) and f.open_for(lq)) for f in level):
                if self.trackers:
                    self._hit(idx)
                return None
        shown = f"{qual}.{name}" if qual else name
        raise SqlExprError(f"Unknown column '{shown}'")


def _row_get(row: Dict[str, Any], name: str, lname: str) -> Tuple[bool, Any]:
    if name in row:
        return True, row[name]
    for k, v in row.items():
        if isinstance(k, str) and k.lower() == lname:
            return True, v
    return False, None


# --------------------------------------------------------------------------
# Evaluation
# --------------------------------------------------------------------------

def default_compare(a: Any, op: str, b: Any) -> Optional[bool]:
    """Three-valued comparison: NULL operand gives None.

    Numeric strings are compared numerically against numbers; otherwise
    incompatible types raise SqlExprError.
    """
    if a is None or b is None:
        return None
    num = (int, float)
    if isinstance(a, num) and isinstance(b, str):
        try:
            b = float(b)
        except ValueError:
            a = str(a)
    elif isinstance(b, num) and isinstance(a, str):
        try:
            a = float(a)
        except ValueError:
            b = str(b)
    try:
        if op == "=":
            return a == b
        if op in ("!=", "<>"):
            return a != b
        if op == "<":
            return a < b
        if op == ">":
            return a > b
        if op == "<=":
            return a <= b
        if op == ">=":
            return a >= b
    except TypeError:
        raise SqlExprError(f"Cannot compare {type(a).__name__} and {type(b).__name__}")
    raise SqlExprError(f"Unknown comparison operator {op}")


def _nullfirst(fn: Callable[..., Any]) -> Callable[..., Any]:
    def wrapped(*args: Any) -> Any:
        if any(a is None for a in args):
            return None
        return fn(*args)
    return wrapped


def _coalesce(*args: Any) -> Any:
    for a in args:
        if a is not None:
            return a
    return None


DEFAULT_FUNCTIONS: Dict[str, Callable[..., Any]] = {
    "UPPER": _nullfirst(lambda s: str(s).upper()),
    "LOWER": _nullfirst(lambda s: str(s).lower()),
    "LENGTH": _nullfirst(lambda s: len(str(s))),
    "ABS": _nullfirst(abs),
    "ROUND": _nullfirst(lambda x, d=0: round(x, _fl.check_range("ROUND", int(d), -_fl.MAX_DECIMALS, _fl.MAX_DECIMALS))),
    "SUBSTR": _nullfirst(lambda s, start, ln=None: str(s)[int(start) - 1:]
                         if ln is None else str(s)[int(start) - 1:int(start) - 1 + int(ln)]),
    "COALESCE": _coalesce,
    "IFNULL": _coalesce,
    "NULLIF": lambda a, b: None if a is not None and a == b else a,
}


@dataclass
class EvalContext:
    """Injectable hooks for ``eval``.

    run_subquery(subquery, scope) -> list of rows (dicts or sequences).
    params: list for ``?`` or dict for ``:name``.
    functions: scalar function registry (upper-case names).
    aggregate_value(func_node, scope) -> value, for HAVING / CASE over aggregates.
    compare(a, op, b) -> True/False/None.
    """
    run_subquery: Optional[Callable[[Subquery, Scope], List[Any]]] = None
    params: Union[Sequence[Any], Dict[str, Any], None] = None
    functions: Dict[str, Callable[..., Any]] = field(
        default_factory=lambda: dict(DEFAULT_FUNCTIONS))
    aggregate_value: Optional[Callable[[Func, Scope], Any]] = None
    compare: Callable[[Any, str, Any], Optional[bool]] = default_compare
    json_arrow: Optional[Callable[[Any, Any, bool], Any]] = None


def _truth(v: Any) -> Optional[bool]:
    if v is None:
        return None
    return bool(v)


def _first_col(row: Any) -> Any:
    if isinstance(row, dict):
        if len(row) != 1:
            raise SqlExprError("Subquery must return exactly one column")
        return next(iter(row.values()))
    if isinstance(row, (list, tuple)):
        if len(row) != 1:
            raise SqlExprError("Subquery must return exactly one column")
        return row[0]
    return row


def _arith(op: str, a: Any, b: Any) -> Any:
    if a is None or b is None:
        return None
    if op == "||":
        if isinstance(a, (list, tuple, dict)) or isinstance(b, (list, tuple, dict)):
            if _fl.value_size(a) + _fl.value_size(b) > _fl.MAX_RESULT_CHARS:
                raise ValueError("result string too long")
        return _fl.check_result(f"{a}{b}")
    try:
        if op == "+":
            return _fl.check_result(a + b)
        if op == "-":
            return _fl.check_result(a - b)
        if op == "*":
            # Refuse str/list * int (memory DoS); sqlite would coerce to 0.
            if not (isinstance(a, (int, float)) and isinstance(b, (int, float))) \
                    or isinstance(a, bool) or isinstance(b, bool):
                raise SqlExprError(f"Bad operand types for *: {type(a).__name__}, {type(b).__name__}")
            if isinstance(a, int) and isinstance(b, int) \
                    and a.bit_length() + b.bit_length() > _fl.MAX_INT_BITS:
                raise ValueError("integer result too large")
            return _fl.check_result(a * b)
        if op in ("/", "%"):
            if b == 0:
                raise SqlExprError("Division by zero")
            if isinstance(a, int) and isinstance(b, int) and not isinstance(a, bool):
                q = abs(a) // abs(b) * (1 if (a >= 0) == (b >= 0) else -1)
                return q if op == "/" else a - b * q
            return a / b if op == "/" else a % b
    except TypeError:
        raise SqlExprError(f"Bad operand types for {op}: {type(a).__name__}, {type(b).__name__}")
    raise SqlExprError(f"Unknown operator {op}")


def _json_arrow(doc: Any, key: Any, as_text: bool) -> Any:
    """Default ``->`` / ``->>``: dict key or list index; NULL when absent."""
    if doc is None or key is None:
        return None
    try:
        v = doc[key] if not isinstance(doc, list) else doc[int(key)]
    except (KeyError, IndexError, TypeError, ValueError):
        return None
    if as_text and v is not None and not isinstance(v, str):
        import json
        return json.dumps(v) if isinstance(v, (dict, list)) else str(v)
    return v


def _like_regex(pattern: str, escape: Optional[str]) -> Any:
    """LIKE matcher (``.fullmatch(s)`` -> True/None); non-backtracking, case-sensitive."""
    return _fl.like_matcher(pattern, escape)


def _need_runner(ctx: EvalContext) -> Callable[[Subquery, Scope], List[Any]]:
    if ctx.run_subquery is None:
        raise SqlExprError("Subquery evaluation requires ctx.run_subquery")
    return ctx.run_subquery


def eval(node: Node, scope: Scope, ctx: Optional[EvalContext] = None) -> Any:  # noqa: A001
    """Evaluate ``node`` against ``scope`` with SQL three-valued logic.

    Returns the value; boolean predicates return True, False or None (unknown).

    Raises:
        SqlExprError: unknown/ambiguous column, bad types, a scalar subquery
            with more than one row, a missing param or hook.
    """
    if ctx is None:
        ctx = EvalContext()
    ev = lambda n: eval(n, scope, ctx)  # noqa: E731

    if isinstance(node, Literal):
        return node.value
    if isinstance(node, ColumnRef):
        return scope.resolve(node.qual, node.name)
    if isinstance(node, Param):
        p = ctx.params
        if node.name is not None:
            if not isinstance(p, dict) or node.name not in p:
                raise SqlExprError(f"Missing value for parameter :{node.name}")
            return p[node.name]
        if p is None or isinstance(p, dict) or node.index >= len(p):
            raise SqlExprError(f"Missing value for parameter #{node.index + 1}")
        return p[node.index]
    if isinstance(node, BinOp):
        op = node.op
        if op == "AND":
            l = _truth(ev(node.left))
            if l is False:
                return False
            r = _truth(ev(node.right))
            if r is False:
                return False
            return None if (l is None or r is None) else True
        if op == "OR":
            l = _truth(ev(node.left))
            if l is True:
                return True
            r = _truth(ev(node.right))
            if r is True:
                return True
            return None if (l is None or r is None) else False
        if op in _CMP_OPS:
            return ctx.compare(ev(node.left), op, ev(node.right))
        if op in ("->", "->>"):
            return (ctx.json_arrow or _json_arrow)(ev(node.left), ev(node.right), op == "->>")
        return _arith(op, ev(node.left), ev(node.right))
    if isinstance(node, Unary):
        v = ev(node.operand)
        if node.op == "NOT":
            t = _truth(v)
            return None if t is None else not t
        if v is None:
            return None
        if not isinstance(v, (int, float)):
            raise SqlExprError(f"Bad operand for unary {node.op}: {type(v).__name__}")
        return -v if node.op == "-" else v
    if isinstance(node, IsNull):
        v = ev(node.expr)
        return (v is not None) if node.negated else (v is None)
    if isinstance(node, IsDistinct):
        return is_distinct(ev(node.left), ev(node.right), node.negated, ctx)
    if isinstance(node, Between):
        v, lo, hi = ev(node.expr), ev(node.low), ev(node.high)
        a = ctx.compare(v, ">=", lo)
        b = ctx.compare(v, "<=", hi)
        if a is False or b is False:
            r: Optional[bool] = False
        elif a is None or b is None:
            r = None
        else:
            r = True
        return r if r is None or not node.negated else not r
    if isinstance(node, Like):
        v, pat = ev(node.expr), ev(node.pattern)
        esc = ev(node.escape) if node.escape is not None else None
        if v is None or pat is None:
            return None
        r = _like_regex(str(pat), esc).fullmatch(str(v)) is not None
        return not r if node.negated else r
    if isinstance(node, InList):
        return _in_values(ev(node.expr), [ev(i) for i in node.items], node.negated, ctx)
    if isinstance(node, InSubquery):
        v = ev(node.expr)
        rows = _need_runner(ctx)(node.subquery, scope)
        return _in_values(v, [_first_col(r) for r in rows], node.negated, ctx)
    if isinstance(node, Exists):
        rows = _need_runner(ctx)(node.subquery, scope)
        r = len(rows) > 0
        return not r if node.negated else r
    if isinstance(node, ScalarSubquery):
        rows = _need_runner(ctx)(node.subquery, scope)
        if len(rows) > 1:
            raise SqlExprError("Scalar subquery returned more than one row")
        return _first_col(rows[0]) if rows else None
    if isinstance(node, QuantifiedCmp):
        v = ev(node.left)
        rows = _need_runner(ctx)(node.subquery, scope)
        results = [ctx.compare(v, node.op, _first_col(r)) for r in rows]
        if node.quantifier == "ANY":
            if any(x is True for x in results):
                return True
            return None if any(x is None for x in results) else False
        if any(x is False for x in results):
            return False
        return None if any(x is None for x in results) else True
    if isinstance(node, Case):
        if node.operand is not None:
            base = ev(node.operand)
            for cond, res in node.whens:
                if ctx.compare(base, "=", ev(cond)) is True:
                    return ev(res)
        else:
            for cond, res in node.whens:
                if _truth(ev(cond)) is True:
                    return ev(res)
        return ev(node.else_) if node.else_ is not None else None
    if isinstance(node, Func):
        if node.name in AGGREGATES:
            if ctx.aggregate_value is None:
                raise SqlExprError(f"Aggregate {node.name} not allowed here")
            return ctx.aggregate_value(node, scope)
        fn = ctx.functions.get(node.name)
        if fn is None:
            raise SqlExprError(f"Unknown function {node.name}")
        return fn(*[ev(a) for a in node.args])
    if isinstance(node, Star):
        raise SqlExprError("'*' is not a value")
    raise SqlExprError(f"Cannot evaluate node {type(node).__name__}")


def is_distinct(a: Any, b: Any, negated: bool, ctx: EvalContext) -> bool:
    """``a IS DISTINCT FROM b`` (``negated``: IS NOT DISTINCT FROM); never None."""
    if a is None or b is None:
        d = not (a is None and b is None)
    else:
        d = ctx.compare(a, "=", b) is not True
    return not d if negated else d


def _in_values(v: Any, values: List[Any], negated: bool, ctx: EvalContext) -> Optional[bool]:
    """SQL IN: over an empty list/subquery IN is FALSE (NOT IN TRUE) even for
    a NULL v; else True if any equal; else None if v or any item is NULL;
    else False."""
    if not values:
        return negated
    if v is None:
        return None
    saw_null = False
    for x in values:
        c = ctx.compare(v, "=", x)
        if c is True:
            return False if negated else True
        if c is None:
            saw_null = True
    if saw_null:
        return None
    return True if negated else False


def evaluate(node: Node, scope: Scope, ctx: Optional[EvalContext] = None) -> Any:
    """``eval`` (alias that does not shadow the builtin at import sites);
    a too-deep AST raises ValueError instead of RecursionError."""
    try:
        return eval(node, scope, ctx)
    except RecursionError:
        raise ValueError("expression too deeply nested") from None
