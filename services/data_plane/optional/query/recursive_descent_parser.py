# Recursive Descent SQL Parser
# Replaces regex-based parser with a proper tokenizer + recursive descent approach.

from typing import Any, Dict, List, Optional, Tuple, Union
from dataclasses import dataclass, field
from enum import Enum, auto


# ---------------------------------------------------------------------------
# Token types
# ---------------------------------------------------------------------------

class TokenType(Enum):
    """Types of tokens produced by the lexer."""

    # Literals
    IDENTIFIER = auto()
    NUMBER = auto()
    STRING = auto()

    # Operators
    EQ = auto()         # =
    NEQ = auto()        # != or <>
    LT = auto()         # <
    GT = auto()         # >
    LTE = auto()        # <=
    GTE = auto()        # >=
    PLUS = auto()       # +
    MINUS = auto()       # -
    STAR = auto()       # *
    SLASH = auto()      # /
    DOT = auto()        # .
    COMMA = auto()      # ,
    SEMICOLON = auto()  # ;
    LPAREN = auto()     # (
    RPAREN = auto()     # )

    # Keywords
    SELECT = auto()
    DISTINCT = auto()
    FROM = auto()
    WHERE = auto()
    AND = auto()
    OR = auto()
    NOT = auto()
    IN = auto()
    BETWEEN = auto()
    LIKE = auto()
    IS = auto()
    NULL = auto()
    TRUE = auto()
    FALSE = auto()
    AS = auto()
    ON = auto()
    JOIN = auto()
    INNER = auto()
    LEFT = auto()
    RIGHT = auto()
    FULL = auto()
    OUTER = auto()
    CROSS = auto()
    GROUP = auto()
    BY = auto()
    HAVING = auto()
    ORDER = auto()
    ASC = auto()
    DESC = auto()
    LIMIT = auto()
    OFFSET = auto()
    INSERT = auto()
    INTO = auto()
    VALUES = auto()
    UPDATE = auto()
    SET = auto()
    DELETE = auto()
    EXISTS = auto()
    CASE = auto()
    WHEN = auto()
    THEN = auto()
    ELSE = auto()
    END = auto()
    OVER = auto()
    PARTITION = auto()
    ROWS = auto()
    RANGE = auto()
    WITH = auto()
    UNION = auto()
    ALL = auto()
    INTERSECT = auto()
    EXCEPT = auto()

    # Aggregate / window function names (treated as keywords for clarity)
    COUNT = auto()
    SUM = auto()
    AVG = auto()
    MIN = auto()
    MAX = auto()
    STDDEV = auto()
    VARIANCE = auto()
    ROW_NUMBER = auto()
    RANK = auto()
    DENSE_RANK = auto()
    NTILE = auto()
    LAG = auto()
    LEAD = auto()
    FIRST_VALUE = auto()
    LAST_VALUE = auto()

    # Special
    EOF = auto()


# Mapping from uppercase keyword text to TokenType
_KEYWORDS: Dict[str, TokenType] = {
    "SELECT": TokenType.SELECT,
    "DISTINCT": TokenType.DISTINCT,
    "FROM": TokenType.FROM,
    "WHERE": TokenType.WHERE,
    "AND": TokenType.AND,
    "OR": TokenType.OR,
    "NOT": TokenType.NOT,
    "IN": TokenType.IN,
    "BETWEEN": TokenType.BETWEEN,
    "LIKE": TokenType.LIKE,
    "IS": TokenType.IS,
    "NULL": TokenType.NULL,
    "TRUE": TokenType.TRUE,
    "FALSE": TokenType.FALSE,
    "AS": TokenType.AS,
    "ON": TokenType.ON,
    "JOIN": TokenType.JOIN,
    "INNER": TokenType.INNER,
    "LEFT": TokenType.LEFT,
    "RIGHT": TokenType.RIGHT,
    "FULL": TokenType.FULL,
    "OUTER": TokenType.OUTER,
    "CROSS": TokenType.CROSS,
    "GROUP": TokenType.GROUP,
    "BY": TokenType.BY,
    "HAVING": TokenType.HAVING,
    "ORDER": TokenType.ORDER,
    "ASC": TokenType.ASC,
    "DESC": TokenType.DESC,
    "LIMIT": TokenType.LIMIT,
    "OFFSET": TokenType.OFFSET,
    "INSERT": TokenType.INSERT,
    "INTO": TokenType.INTO,
    "VALUES": TokenType.VALUES,
    "UPDATE": TokenType.UPDATE,
    "SET": TokenType.SET,
    "DELETE": TokenType.DELETE,
    "EXISTS": TokenType.EXISTS,
    "CASE": TokenType.CASE,
    "WHEN": TokenType.WHEN,
    "THEN": TokenType.THEN,
    "ELSE": TokenType.ELSE,
    "END": TokenType.END,
    "OVER": TokenType.OVER,
    "PARTITION": TokenType.PARTITION,
    "ROWS": TokenType.ROWS,
    "RANGE": TokenType.RANGE,
    "WITH": TokenType.WITH,
    "UNION": TokenType.UNION,
    "ALL": TokenType.ALL,
    "INTERSECT": TokenType.INTERSECT,
    "EXCEPT": TokenType.EXCEPT,
    "COUNT": TokenType.COUNT,
    "SUM": TokenType.SUM,
    "AVG": TokenType.AVG,
    "MIN": TokenType.MIN,
    "MAX": TokenType.MAX,
    "STDDEV": TokenType.STDDEV,
    "VARIANCE": TokenType.VARIANCE,
    "ROW_NUMBER": TokenType.ROW_NUMBER,
    "RANK": TokenType.RANK,
    "DENSE_RANK": TokenType.DENSE_RANK,
    "NTILE": TokenType.NTILE,
    "LAG": TokenType.LAG,
    "LEAD": TokenType.LEAD,
    "FIRST_VALUE": TokenType.FIRST_VALUE,
    "LAST_VALUE": TokenType.LAST_VALUE,
}

_AGGREGATE_TOKENS = {
    TokenType.COUNT, TokenType.SUM, TokenType.AVG,
    TokenType.MIN, TokenType.MAX, TokenType.STDDEV, TokenType.VARIANCE,
}

_WINDOW_ONLY_TOKENS = {
    TokenType.ROW_NUMBER, TokenType.RANK, TokenType.DENSE_RANK,
    TokenType.NTILE, TokenType.LAG, TokenType.LEAD,
    TokenType.FIRST_VALUE, TokenType.LAST_VALUE,
}

_FUNCTION_TOKENS = _AGGREGATE_TOKENS | _WINDOW_ONLY_TOKENS


# ---------------------------------------------------------------------------
# Token
# ---------------------------------------------------------------------------

@dataclass
class Token:
    """A single lexical token."""

    type: TokenType
    value: str
    position: int  # character offset in source

    def __repr__(self) -> str:
        return f"Token({self.type.name}, {self.value!r}, pos={self.position})"


# ---------------------------------------------------------------------------
# AST node classes
# ---------------------------------------------------------------------------

@dataclass
class ASTNode:
    """Base class for all AST nodes."""
    pass


# -- Expressions ------------------------------------------------------------

@dataclass
class Literal(ASTNode):
    """A literal value: number, string, boolean, or NULL."""
    value: Any


@dataclass
class ColumnRef(ASTNode):
    """A column reference, optionally qualified by table name."""
    name: str
    table: Optional[str] = None


@dataclass
class Star(ASTNode):
    """The * wildcard in SELECT."""
    table: Optional[str] = None  # for table.*


@dataclass
class BinaryOp(ASTNode):
    """A binary operation: left op right."""
    left: ASTNode
    operator: str
    right: ASTNode


@dataclass
class UnaryOp(ASTNode):
    """A unary operation such as NOT or unary minus."""
    operator: str
    operand: ASTNode


@dataclass
class IsNullExpr(ASTNode):
    """IS NULL / IS NOT NULL expression."""
    expr: ASTNode
    negated: bool = False  # True for IS NOT NULL


@dataclass
class InExpr(ASTNode):
    """IN (value_list) or IN (subquery)."""
    expr: ASTNode
    values: Optional[List[ASTNode]] = None       # for IN (1,2,3)
    subquery: Optional['SelectStatement'] = None  # for IN (SELECT ...)
    negated: bool = False


@dataclass
class BetweenExpr(ASTNode):
    """BETWEEN low AND high."""
    expr: ASTNode
    low: ASTNode
    high: ASTNode
    negated: bool = False


@dataclass
class LikeExpr(ASTNode):
    """LIKE pattern."""
    expr: ASTNode
    pattern: ASTNode
    negated: bool = False


@dataclass
class ExistsExpr(ASTNode):
    """EXISTS (subquery)."""
    subquery: 'SelectStatement'
    negated: bool = False


@dataclass
class SubqueryExpr(ASTNode):
    """A parenthesized subquery used as a scalar expression."""
    query: 'SelectStatement'


@dataclass
class FunctionCall(ASTNode):
    """A function call: func_name(args...)."""
    name: str
    args: List[ASTNode] = field(default_factory=list)
    distinct: bool = False  # COUNT(DISTINCT col)


@dataclass
class WindowFunction(ASTNode):
    """A window function: func(...) OVER (...)."""
    function: FunctionCall
    partition_by: List[ASTNode] = field(default_factory=list)
    order_by: List['OrderByItem'] = field(default_factory=list)


@dataclass
class CaseExpr(ASTNode):
    """CASE WHEN ... THEN ... ELSE ... END."""
    conditions: List[Tuple[ASTNode, ASTNode]]  # (when_expr, then_expr) pairs
    else_expr: Optional[ASTNode] = None


@dataclass
class AliasedExpr(ASTNode):
    """An expression with an optional alias (used in SELECT list)."""
    expr: ASTNode
    alias: Optional[str] = None


# -- Clauses and statements -------------------------------------------------

@dataclass
class TableRef(ASTNode):
    """A table reference with optional alias."""
    name: str
    alias: Optional[str] = None


@dataclass
class JoinClause(ASTNode):
    """A JOIN clause."""
    join_type: str  # INNER, LEFT, RIGHT, FULL, CROSS
    table: TableRef
    condition: Optional[ASTNode] = None  # ON condition


@dataclass
class OrderByItem(ASTNode):
    """A single ORDER BY item."""
    expr: ASTNode
    direction: str = "ASC"  # ASC or DESC


@dataclass
class CTEDefinition(ASTNode):
    """A single CTE: name AS (query)."""
    name: str
    query: 'SelectStatement'


@dataclass
class SelectStatement(ASTNode):
    """A complete SELECT statement."""
    columns: List[AliasedExpr]
    from_table: Optional[TableRef] = None
    joins: List[JoinClause] = field(default_factory=list)
    where: Optional[ASTNode] = None
    group_by: List[ASTNode] = field(default_factory=list)
    having: Optional[ASTNode] = None
    order_by: List[OrderByItem] = field(default_factory=list)
    limit: Optional[int] = None
    offset: Optional[int] = None
    distinct: bool = False
    ctes: List[CTEDefinition] = field(default_factory=list)


@dataclass
class SetOperation(ASTNode):
    """UNION / UNION ALL / INTERSECT / EXCEPT between two queries."""
    op: str  # UNION, UNION ALL, INTERSECT, EXCEPT
    left: ASTNode   # SelectStatement or SetOperation
    right: ASTNode  # SelectStatement or SetOperation


@dataclass
class InsertStatement(ASTNode):
    """INSERT INTO table (...) VALUES (...)."""
    table: str
    columns: Optional[List[str]] = None
    values: List[List[ASTNode]] = field(default_factory=list)


@dataclass
class Assignment(ASTNode):
    """A single SET assignment: column = expr."""
    column: str
    value: ASTNode


@dataclass
class UpdateStatement(ASTNode):
    """UPDATE table SET ... WHERE ..."""
    table: str
    assignments: List[Assignment] = field(default_factory=list)
    where: Optional[ASTNode] = None


@dataclass
class DeleteStatement(ASTNode):
    """DELETE FROM table WHERE ..."""
    table: str
    where: Optional[ASTNode] = None


# ---------------------------------------------------------------------------
# Lexer / Tokenizer
# ---------------------------------------------------------------------------

class Lexer:
    """Tokenizer that converts SQL source text into a stream of tokens.

    Handles identifiers, keywords, numbers (int and float), single-quoted
    strings, comparison/arithmetic operators, and punctuation.
    """

    def __init__(self, source: str) -> None:
        self._source = source
        self._pos = 0
        self._length = len(source)

    # -- public API ---------------------------------------------------------

    def tokenize(self) -> List[Token]:
        """Produce the full token list from the source string.

        Returns:
            List of Token objects ending with an EOF token.
        """
        tokens: List[Token] = []
        while True:
            tok = self._next_token()
            tokens.append(tok)
            if tok.type is TokenType.EOF:
                break
        return tokens

    # -- internals ----------------------------------------------------------

    def _peek_char(self) -> Optional[str]:
        if self._pos < self._length:
            return self._source[self._pos]
        return None

    def _advance(self) -> str:
        ch = self._source[self._pos]
        self._pos += 1
        return ch

    def _skip_whitespace(self) -> None:
        while self._pos < self._length and self._source[self._pos] in (' ', '\t', '\r', '\n'):
            self._pos += 1

    def _skip_line_comment(self) -> None:
        """Skip -- style line comments."""
        while self._pos < self._length and self._source[self._pos] != '\n':
            self._pos += 1

    def _skip_block_comment(self) -> None:
        """Skip /* ... */ block comments."""
        self._pos += 2  # skip /*
        while self._pos < self._length - 1:
            if self._source[self._pos] == '*' and self._source[self._pos + 1] == '/':
                self._pos += 2
                return
            self._pos += 1
        # Reached end without closing
        self._pos = self._length

    def _next_token(self) -> Token:
        """Read the next token from the source."""
        # Skip whitespace and comments
        while self._pos < self._length:
            ch = self._source[self._pos]
            if ch in (' ', '\t', '\r', '\n'):
                self._skip_whitespace()
                continue
            if ch == '-' and self._pos + 1 < self._length and self._source[self._pos + 1] == '-':
                self._skip_line_comment()
                continue
            if ch == '/' and self._pos + 1 < self._length and self._source[self._pos + 1] == '*':
                self._skip_block_comment()
                continue
            break

        if self._pos >= self._length:
            return Token(TokenType.EOF, '', self._pos)

        start = self._pos
        ch = self._source[self._pos]

        # String literal (single-quoted)
        if ch == "'":
            return self._read_string(start)

        # String literal (double-quoted) – treated as string value
        if ch == '"':
            return self._read_string(start, quote='"')

        # Number
        if ch.isdigit():
            return self._read_number(start)

        # Identifier / keyword (including underscored names like ROW_NUMBER)
        if ch.isalpha() or ch == '_':
            return self._read_identifier(start)

        # Operators and punctuation
        return self._read_operator(start)

    def _read_string(self, start: int, quote: str = "'") -> Token:
        self._pos += 1  # skip opening quote
        buf: List[str] = []
        while self._pos < self._length:
            ch = self._source[self._pos]
            if ch == quote:
                # Check for escaped quote ('')
                if self._pos + 1 < self._length and self._source[self._pos + 1] == quote:
                    buf.append(quote)
                    self._pos += 2
                else:
                    self._pos += 1  # skip closing quote
                    return Token(TokenType.STRING, ''.join(buf), start)
            else:
                buf.append(ch)
                self._pos += 1
        raise SQLParseError(f"Unterminated string starting at position {start}", start)

    def _read_number(self, start: int) -> Token:
        has_dot = False
        while self._pos < self._length:
            ch = self._source[self._pos]
            if ch.isdigit():
                self._pos += 1
            elif ch == '.' and not has_dot:
                has_dot = True
                self._pos += 1
            else:
                break
        return Token(TokenType.NUMBER, self._source[start:self._pos], start)

    def _read_identifier(self, start: int) -> Token:
        while self._pos < self._length and (self._source[self._pos].isalnum() or self._source[self._pos] == '_'):
            self._pos += 1
        text = self._source[start:self._pos]
        upper = text.upper()
        token_type = _KEYWORDS.get(upper, TokenType.IDENTIFIER)
        return Token(token_type, text, start)

    def _read_operator(self, start: int) -> Token:
        ch = self._advance()
        next_ch = self._peek_char()

        if ch == '(' :
            return Token(TokenType.LPAREN, '(', start)
        if ch == ')':
            return Token(TokenType.RPAREN, ')', start)
        if ch == ',':
            return Token(TokenType.COMMA, ',', start)
        if ch == ';':
            return Token(TokenType.SEMICOLON, ';', start)
        if ch == '.':
            return Token(TokenType.DOT, '.', start)
        if ch == '*':
            return Token(TokenType.STAR, '*', start)
        if ch == '+':
            return Token(TokenType.PLUS, '+', start)
        if ch == '-':
            return Token(TokenType.MINUS, '-', start)
        if ch == '/':
            return Token(TokenType.SLASH, '/', start)

        if ch == '=':
            return Token(TokenType.EQ, '=', start)

        if ch == '!' and next_ch == '=':
            self._advance()
            return Token(TokenType.NEQ, '!=', start)

        if ch == '<':
            if next_ch == '=':
                self._advance()
                return Token(TokenType.LTE, '<=', start)
            if next_ch == '>':
                self._advance()
                return Token(TokenType.NEQ, '<>', start)
            return Token(TokenType.LT, '<', start)

        if ch == '>':
            if next_ch == '=':
                self._advance()
                return Token(TokenType.GTE, '>=', start)
            return Token(TokenType.GT, '>', start)

        raise SQLParseError(f"Unexpected character {ch!r} at position {start}", start)


# ---------------------------------------------------------------------------
# Errors
# ---------------------------------------------------------------------------

class SQLParseError(Exception):
    """Error raised when the SQL parser encounters invalid syntax."""

    def __init__(self, message: str, position: Optional[int] = None) -> None:
        self.position = position
        if position is not None:
            message = f"{message} (at position {position})"
        super().__init__(message)


# ---------------------------------------------------------------------------
# Recursive Descent Parser
# ---------------------------------------------------------------------------

class RecursiveDescentParser:
    """Recursive descent parser for SQL statements.

    Supports SELECT (with JOINs, WHERE, GROUP BY, HAVING, ORDER BY, LIMIT,
    OFFSET, DISTINCT, aggregates, window functions, CASE expressions,
    subqueries, CTEs, set operations), INSERT, UPDATE, and DELETE.

    Usage::

        parser = RecursiveDescentParser()
        ast = parser.parse("SELECT * FROM users WHERE id = 1")
    """

    def __init__(self) -> None:
        self._tokens: List[Token] = []
        self._pos: int = 0

    # -- public API ---------------------------------------------------------

    def parse(self, sql: str) -> ASTNode:
        """Parse a SQL string into an AST.

        Args:
            sql: The SQL source text.

        Returns:
            An AST node representing the parsed statement.

        Raises:
            SQLParseError: If the input is not valid SQL.
        """
        sql = sql.strip()
        if not sql:
            raise SQLParseError("Empty query")

        lexer = Lexer(sql)
        self._tokens = lexer.tokenize()
        self._pos = 0

        # Skip trailing semicolon if present
        stmt = self._parse_statement()

        if self._current().type is TokenType.SEMICOLON:
            self._advance()

        if self._current().type is not TokenType.EOF:
            tok = self._current()
            raise SQLParseError(
                f"Unexpected token {tok.value!r} after end of statement",
                tok.position,
            )

        return stmt

    # -- token helpers ------------------------------------------------------

    def _current(self) -> Token:
        """Return the current token without consuming it."""
        return self._tokens[self._pos]

    def _peek(self, offset: int = 1) -> Token:
        """Peek ahead by *offset* tokens."""
        idx = self._pos + offset
        if idx < len(self._tokens):
            return self._tokens[idx]
        return self._tokens[-1]  # EOF

    def _advance(self) -> Token:
        """Consume and return the current token."""
        tok = self._tokens[self._pos]
        if tok.type is not TokenType.EOF:
            self._pos += 1
        return tok

    def _expect(self, tt: TokenType) -> Token:
        """Consume the current token if it matches *tt*, else raise."""
        tok = self._current()
        if tok.type is not tt:
            raise SQLParseError(
                f"Expected {tt.name} but got {tok.type.name} ({tok.value!r})",
                tok.position,
            )
        return self._advance()

    def _match(self, *types: TokenType) -> Optional[Token]:
        """If the current token matches one of *types*, consume and return it."""
        if self._current().type in types:
            return self._advance()
        return None

    def _check(self, *types: TokenType) -> bool:
        """Return True if the current token is one of *types*."""
        return self._current().type in types

    # -- statement dispatch -------------------------------------------------

    def _parse_statement(self) -> ASTNode:
        """Parse a top-level statement."""
        tt = self._current().type

        if tt is TokenType.WITH:
            return self._parse_with()
        if tt is TokenType.SELECT:
            return self._parse_select_or_set_op()
        if tt is TokenType.INSERT:
            return self._parse_insert()
        if tt is TokenType.UPDATE:
            return self._parse_update()
        if tt is TokenType.DELETE:
            return self._parse_delete()

        raise SQLParseError(
            f"Expected statement, got {self._current().value!r}",
            self._current().position,
        )

    # -- WITH / CTE ---------------------------------------------------------

    def _parse_with(self) -> ASTNode:
        """Parse WITH cte_name AS (query) [, ...] select_stmt."""
        self._expect(TokenType.WITH)
        ctes: List[CTEDefinition] = []

        while True:
            name_tok = self._expect(TokenType.IDENTIFIER)
            self._expect(TokenType.AS)
            self._expect(TokenType.LPAREN)
            subquery = self._parse_select_or_set_op()
            self._expect(TokenType.RPAREN)
            ctes.append(CTEDefinition(name=name_tok.value, query=subquery))

            if not self._match(TokenType.COMMA):
                break

        main = self._parse_select_or_set_op()

        # Attach CTEs to the outermost select
        if isinstance(main, SelectStatement):
            main.ctes = ctes
        elif isinstance(main, SetOperation):
            # Attach to leftmost select
            node = main
            while isinstance(node.left, SetOperation):
                node = node.left
            if isinstance(node.left, SelectStatement):
                node.left.ctes = ctes
        return main

    # -- SELECT (with set operations) ---------------------------------------

    def _parse_select_or_set_op(self) -> ASTNode:
        """Parse a SELECT, possibly followed by UNION/INTERSECT/EXCEPT."""
        left = self._parse_select_core()

        while self._check(TokenType.UNION, TokenType.INTERSECT, TokenType.EXCEPT):
            op_tok = self._advance()
            op_name = op_tok.type.name  # UNION, INTERSECT, EXCEPT

            if op_name == "UNION" and self._match(TokenType.ALL):
                op_name = "UNION ALL"

            right = self._parse_select_core()
            left = SetOperation(op=op_name, left=left, right=right)

        return left

    def _parse_select_core(self) -> SelectStatement:
        """Parse a single SELECT (no set operations)."""
        self._expect(TokenType.SELECT)

        distinct = self._match(TokenType.DISTINCT) is not None

        # Columns
        columns = self._parse_select_list()

        # FROM
        from_table: Optional[TableRef] = None
        joins: List[JoinClause] = []

        if self._match(TokenType.FROM):
            from_table = self._parse_table_ref()
            joins = self._parse_joins()

        # WHERE
        where: Optional[ASTNode] = None
        if self._match(TokenType.WHERE):
            where = self._parse_expression()

        # GROUP BY
        group_by: List[ASTNode] = []
        if self._check(TokenType.GROUP):
            self._advance()  # GROUP
            self._expect(TokenType.BY)
            group_by = self._parse_expression_list()

        # HAVING
        having: Optional[ASTNode] = None
        if self._match(TokenType.HAVING):
            having = self._parse_expression()

        # ORDER BY
        order_by: List[OrderByItem] = []
        if self._check(TokenType.ORDER):
            self._advance()  # ORDER
            self._expect(TokenType.BY)
            order_by = self._parse_order_by_list()

        # LIMIT
        limit: Optional[int] = None
        if self._match(TokenType.LIMIT):
            limit_tok = self._expect(TokenType.NUMBER)
            limit = int(limit_tok.value)

        # OFFSET
        offset: Optional[int] = None
        if self._match(TokenType.OFFSET):
            offset_tok = self._expect(TokenType.NUMBER)
            offset = int(offset_tok.value)

        return SelectStatement(
            columns=columns,
            from_table=from_table,
            joins=joins,
            where=where,
            group_by=group_by,
            having=having,
            order_by=order_by,
            limit=limit,
            offset=offset,
            distinct=distinct,
        )

    # -- SELECT list --------------------------------------------------------

    def _parse_select_list(self) -> List[AliasedExpr]:
        """Parse the list of expressions after SELECT."""
        items: List[AliasedExpr] = []
        items.append(self._parse_select_item())
        while self._match(TokenType.COMMA):
            items.append(self._parse_select_item())
        return items

    def _parse_select_item(self) -> AliasedExpr:
        """Parse a single select-list item (expression [AS alias])."""
        # Check for table.* first
        if self._check(TokenType.IDENTIFIER) and self._peek().type is TokenType.DOT:
            if self._peek(2).type is TokenType.STAR:
                table_tok = self._advance()
                self._advance()  # dot
                self._advance()  # star
                alias = self._parse_optional_alias()
                return AliasedExpr(expr=Star(table=table_tok.value), alias=alias)

        # Plain *
        if self._check(TokenType.STAR):
            self._advance()
            return AliasedExpr(expr=Star())

        expr = self._parse_expression()

        # Check for window function OVER clause
        if self._check(TokenType.OVER) and isinstance(expr, FunctionCall):
            expr = self._parse_window_over(expr)

        alias = self._parse_optional_alias()
        return AliasedExpr(expr=expr, alias=alias)

    def _parse_optional_alias(self) -> Optional[str]:
        """Parse an optional alias: AS name or just name (identifier)."""
        if self._match(TokenType.AS):
            tok = self._expect(TokenType.IDENTIFIER)
            return tok.value

        # Implicit alias – only if current token is a plain identifier and
        # not a keyword that would start a new clause.
        _CLAUSE_STARTERS = {
            TokenType.FROM, TokenType.WHERE, TokenType.GROUP, TokenType.HAVING,
            TokenType.ORDER, TokenType.LIMIT, TokenType.OFFSET, TokenType.JOIN,
            TokenType.INNER, TokenType.LEFT, TokenType.RIGHT, TokenType.FULL,
            TokenType.CROSS, TokenType.ON, TokenType.UNION, TokenType.INTERSECT,
            TokenType.EXCEPT, TokenType.RPAREN, TokenType.COMMA, TokenType.EOF,
            TokenType.SEMICOLON, TokenType.SET, TokenType.VALUES,
            TokenType.WHEN, TokenType.THEN, TokenType.ELSE, TokenType.END,
            TokenType.AND, TokenType.OR,
        }
        if self._current().type is TokenType.IDENTIFIER and self._current().type not in _CLAUSE_STARTERS:
            return self._advance().value
        return None

    # -- FROM / JOIN --------------------------------------------------------

    def _parse_table_ref(self) -> TableRef:
        """Parse a table reference: name [AS alias]."""
        name_tok = self._expect(TokenType.IDENTIFIER)
        alias: Optional[str] = None

        if self._match(TokenType.AS):
            alias = self._expect(TokenType.IDENTIFIER).value
        elif self._current().type is TokenType.IDENTIFIER:
            # Implicit alias – make sure it isn't a keyword-like position
            alias = self._advance().value

        return TableRef(name=name_tok.value, alias=alias)

    def _parse_joins(self) -> List[JoinClause]:
        """Parse zero or more JOIN clauses."""
        joins: List[JoinClause] = []

        while True:
            join_type: Optional[str] = None

            if self._check(TokenType.JOIN):
                join_type = "INNER"
            elif self._check(TokenType.INNER):
                join_type = "INNER"
                self._advance()
                self._expect(TokenType.JOIN)
            elif self._check(TokenType.LEFT):
                join_type = "LEFT"
                self._advance()
                self._match(TokenType.OUTER)
                self._expect(TokenType.JOIN)
            elif self._check(TokenType.RIGHT):
                join_type = "RIGHT"
                self._advance()
                self._match(TokenType.OUTER)
                self._expect(TokenType.JOIN)
            elif self._check(TokenType.FULL):
                join_type = "FULL"
                self._advance()
                self._match(TokenType.OUTER)
                self._expect(TokenType.JOIN)
            elif self._check(TokenType.CROSS):
                join_type = "CROSS"
                self._advance()
                self._expect(TokenType.JOIN)
            else:
                break

            if join_type == "INNER" and self._tokens[self._pos - 1].type is not TokenType.JOIN:
                # bare JOIN keyword
                self._advance()  # consume JOIN

            table = self._parse_table_ref()

            condition: Optional[ASTNode] = None
            if self._match(TokenType.ON):
                condition = self._parse_expression()

            joins.append(JoinClause(join_type=join_type, table=table, condition=condition))

        return joins

    # -- ORDER BY list ------------------------------------------------------

    def _parse_order_by_list(self) -> List[OrderByItem]:
        """Parse ORDER BY col [ASC|DESC], ..."""
        items: List[OrderByItem] = []
        items.append(self._parse_order_by_item())
        while self._match(TokenType.COMMA):
            items.append(self._parse_order_by_item())
        return items

    def _parse_order_by_item(self) -> OrderByItem:
        expr = self._parse_expression()
        direction = "ASC"
        if self._match(TokenType.ASC):
            direction = "ASC"
        elif self._match(TokenType.DESC):
            direction = "DESC"
        return OrderByItem(expr=expr, direction=direction)

    # -- Expression parsing (precedence climbing) ---------------------------
    #
    # Precedence (lowest to highest):
    #   OR
    #   AND
    #   NOT (unary)
    #   comparison: =, !=, <, >, <=, >=, IN, BETWEEN, LIKE, IS NULL
    #   addition: +, -
    #   multiplication: *, /
    #   unary minus
    #   primary: literal, column, function call, (expr), CASE, EXISTS, subquery

    def _parse_expression(self) -> ASTNode:
        """Parse an expression (entry point)."""
        return self._parse_or()

    def _parse_or(self) -> ASTNode:
        left = self._parse_and()
        while self._match(TokenType.OR):
            right = self._parse_and()
            left = BinaryOp(left=left, operator="OR", right=right)
        return left

    def _parse_and(self) -> ASTNode:
        left = self._parse_not()
        while self._match(TokenType.AND):
            right = self._parse_not()
            left = BinaryOp(left=left, operator="AND", right=right)
        return left

    def _parse_not(self) -> ASTNode:
        if self._match(TokenType.NOT):
            # NOT EXISTS is handled here
            if self._check(TokenType.EXISTS):
                return self._parse_exists(negated=True)
            operand = self._parse_not()
            return UnaryOp(operator="NOT", operand=operand)
        return self._parse_comparison()

    def _parse_comparison(self) -> ASTNode:
        """Parse comparison and special predicates (IN, BETWEEN, LIKE, IS)."""
        left = self._parse_addition()

        # IS [NOT] NULL
        if self._check(TokenType.IS):
            self._advance()
            negated = self._match(TokenType.NOT) is not None
            self._expect(TokenType.NULL)
            return IsNullExpr(expr=left, negated=negated)

        # [NOT] IN
        not_prefix = False
        if self._check(TokenType.NOT):
            # Peek to see if followed by IN, BETWEEN, or LIKE
            nxt = self._peek()
            if nxt.type in (TokenType.IN, TokenType.BETWEEN, TokenType.LIKE):
                self._advance()  # consume NOT
                not_prefix = True

        if self._check(TokenType.IN):
            self._advance()
            self._expect(TokenType.LPAREN)
            if self._check(TokenType.SELECT):
                subquery = self._parse_select_or_set_op()
                self._expect(TokenType.RPAREN)
                return InExpr(expr=left, subquery=subquery, negated=not_prefix)
            else:
                values = self._parse_expression_list()
                self._expect(TokenType.RPAREN)
                return InExpr(expr=left, values=values, negated=not_prefix)

        if self._check(TokenType.BETWEEN):
            self._advance()
            low = self._parse_addition()
            self._expect(TokenType.AND)
            high = self._parse_addition()
            return BetweenExpr(expr=left, low=low, high=high, negated=not_prefix)

        if self._check(TokenType.LIKE):
            self._advance()
            pattern = self._parse_primary()
            return LikeExpr(expr=left, pattern=pattern, negated=not_prefix)

        # Standard comparisons
        _CMP_OPS = {
            TokenType.EQ: "=",
            TokenType.NEQ: "!=",
            TokenType.LT: "<",
            TokenType.GT: ">",
            TokenType.LTE: "<=",
            TokenType.GTE: ">=",
        }
        if self._current().type in _CMP_OPS:
            op_tok = self._advance()
            op = _CMP_OPS[op_tok.type]

            # Scalar subquery comparison: col = (SELECT ...)
            if self._check(TokenType.LPAREN) and self._peek().type is TokenType.SELECT:
                self._advance()  # (
                subquery = self._parse_select_or_set_op()
                self._expect(TokenType.RPAREN)
                return BinaryOp(left=left, operator=op, right=SubqueryExpr(query=subquery))

            right = self._parse_addition()
            return BinaryOp(left=left, operator=op, right=right)

        return left

    def _parse_addition(self) -> ASTNode:
        left = self._parse_multiplication()
        while self._check(TokenType.PLUS, TokenType.MINUS):
            op_tok = self._advance()
            right = self._parse_multiplication()
            left = BinaryOp(left=left, operator=op_tok.value, right=right)
        return left

    def _parse_multiplication(self) -> ASTNode:
        left = self._parse_unary()
        while self._check(TokenType.STAR, TokenType.SLASH):
            op_tok = self._advance()
            right = self._parse_unary()
            left = BinaryOp(left=left, operator=op_tok.value, right=right)
        return left

    def _parse_unary(self) -> ASTNode:
        if self._match(TokenType.MINUS):
            operand = self._parse_unary()
            return UnaryOp(operator="-", operand=operand)
        return self._parse_primary()

    # -- Primary expressions ------------------------------------------------

    def _parse_primary(self) -> ASTNode:
        """Parse a primary expression (literals, columns, function calls, etc.)."""
        tok = self._current()

        # EXISTS (subquery)
        if tok.type is TokenType.EXISTS:
            return self._parse_exists(negated=False)

        # CASE expression
        if tok.type is TokenType.CASE:
            return self._parse_case()

        # Parenthesized expression or subquery
        if tok.type is TokenType.LPAREN:
            self._advance()
            if self._check(TokenType.SELECT):
                subquery = self._parse_select_or_set_op()
                self._expect(TokenType.RPAREN)
                return SubqueryExpr(query=subquery)
            expr = self._parse_expression()
            self._expect(TokenType.RPAREN)
            return expr

        # Number literal
        if tok.type is TokenType.NUMBER:
            self._advance()
            if '.' in tok.value:
                return Literal(value=float(tok.value))
            return Literal(value=int(tok.value))

        # String literal
        if tok.type is TokenType.STRING:
            self._advance()
            return Literal(value=tok.value)

        # Boolean / NULL literals
        if tok.type is TokenType.TRUE:
            self._advance()
            return Literal(value=True)
        if tok.type is TokenType.FALSE:
            self._advance()
            return Literal(value=False)
        if tok.type is TokenType.NULL:
            self._advance()
            return Literal(value=None)

        # Star (used in multiplication context handled above; here it's a
        # wildcard appearing inside COUNT(*) etc.)
        if tok.type is TokenType.STAR:
            self._advance()
            return Star()

        # Aggregate / window function keyword followed by (
        if tok.type in _FUNCTION_TOKENS:
            return self._parse_known_function()

        # Identifier – could be column, table.column, or unknown function call
        if tok.type is TokenType.IDENTIFIER:
            return self._parse_identifier_expr()

        raise SQLParseError(
            f"Unexpected token {tok.value!r}",
            tok.position,
        )

    def _parse_exists(self, negated: bool) -> ExistsExpr:
        """Parse EXISTS (subquery)."""
        self._expect(TokenType.EXISTS)
        self._expect(TokenType.LPAREN)
        subquery = self._parse_select_or_set_op()
        self._expect(TokenType.RPAREN)
        return ExistsExpr(subquery=subquery, negated=negated)

    def _parse_case(self) -> CaseExpr:
        """Parse CASE WHEN cond THEN result [WHEN ...] [ELSE result] END."""
        self._expect(TokenType.CASE)
        conditions: List[Tuple[ASTNode, ASTNode]] = []
        else_expr: Optional[ASTNode] = None

        while self._match(TokenType.WHEN):
            cond = self._parse_expression()
            self._expect(TokenType.THEN)
            result = self._parse_expression()
            conditions.append((cond, result))

        if self._match(TokenType.ELSE):
            else_expr = self._parse_expression()

        self._expect(TokenType.END)
        return CaseExpr(conditions=conditions, else_expr=else_expr)

    def _parse_known_function(self) -> ASTNode:
        """Parse a known aggregate/window function: COUNT(expr), SUM(expr), etc."""
        func_tok = self._advance()
        func_name = func_tok.value.upper()

        self._expect(TokenType.LPAREN)

        distinct = False
        args: List[ASTNode] = []

        if self._check(TokenType.RPAREN):
            # No arguments, e.g. ROW_NUMBER()
            pass
        elif self._check(TokenType.STAR):
            self._advance()
            args.append(Star())
        else:
            if self._match(TokenType.DISTINCT):
                distinct = True
            args = self._parse_expression_list()

        self._expect(TokenType.RPAREN)

        func_call = FunctionCall(name=func_name, args=args, distinct=distinct)

        # Check for OVER clause (window function)
        if self._check(TokenType.OVER):
            return self._parse_window_over(func_call)

        return func_call

    def _parse_identifier_expr(self) -> ASTNode:
        """Parse identifier, which may be a column, table.column, or function call."""
        tok = self._advance()
        name = tok.value

        # table.column or table.*
        if self._check(TokenType.DOT):
            self._advance()  # consume dot
            if self._check(TokenType.STAR):
                self._advance()
                return Star(table=name)
            col_tok = self._expect(TokenType.IDENTIFIER)
            return ColumnRef(name=col_tok.value, table=name)

        # Function call: name(...)
        if self._check(TokenType.LPAREN):
            self._advance()  # consume (
            args: List[ASTNode] = []
            distinct = False
            if not self._check(TokenType.RPAREN):
                if self._check(TokenType.STAR):
                    self._advance()
                    args.append(Star())
                else:
                    if self._match(TokenType.DISTINCT):
                        distinct = True
                    args = self._parse_expression_list()
            self._expect(TokenType.RPAREN)

            func_call = FunctionCall(name=name.upper(), args=args, distinct=distinct)

            # Check for OVER
            if self._check(TokenType.OVER):
                return self._parse_window_over(func_call)
            return func_call

        return ColumnRef(name=name)

    def _parse_window_over(self, func: FunctionCall) -> WindowFunction:
        """Parse OVER (PARTITION BY ... ORDER BY ...)."""
        self._expect(TokenType.OVER)
        self._expect(TokenType.LPAREN)

        partition_by: List[ASTNode] = []
        order_by: List[OrderByItem] = []

        if self._check(TokenType.PARTITION):
            self._advance()
            self._expect(TokenType.BY)
            partition_by = self._parse_expression_list()

        if self._check(TokenType.ORDER):
            self._advance()
            self._expect(TokenType.BY)
            order_by = self._parse_order_by_list()

        self._expect(TokenType.RPAREN)

        return WindowFunction(
            function=func,
            partition_by=partition_by,
            order_by=order_by,
        )

    # -- Expression list helpers --------------------------------------------

    def _parse_expression_list(self) -> List[ASTNode]:
        """Parse a comma-separated list of expressions."""
        exprs: List[ASTNode] = [self._parse_expression()]
        while self._match(TokenType.COMMA):
            exprs.append(self._parse_expression())
        return exprs

    # -- INSERT -------------------------------------------------------------

    def _parse_insert(self) -> InsertStatement:
        """Parse INSERT INTO table [(cols)] VALUES (vals) [, (vals)]."""
        self._expect(TokenType.INSERT)
        self._expect(TokenType.INTO)
        table_tok = self._expect(TokenType.IDENTIFIER)

        columns: Optional[List[str]] = None
        if self._check(TokenType.LPAREN):
            self._advance()
            columns = []
            columns.append(self._expect(TokenType.IDENTIFIER).value)
            while self._match(TokenType.COMMA):
                columns.append(self._expect(TokenType.IDENTIFIER).value)
            self._expect(TokenType.RPAREN)

        self._expect(TokenType.VALUES)

        rows: List[List[ASTNode]] = []
        rows.append(self._parse_value_row())
        while self._match(TokenType.COMMA):
            rows.append(self._parse_value_row())

        return InsertStatement(table=table_tok.value, columns=columns, values=rows)

    def _parse_value_row(self) -> List[ASTNode]:
        """Parse a single (val, val, ...) row for INSERT."""
        self._expect(TokenType.LPAREN)
        values = self._parse_expression_list()
        self._expect(TokenType.RPAREN)
        return values

    # -- UPDATE -------------------------------------------------------------

    def _parse_update(self) -> UpdateStatement:
        """Parse UPDATE table SET col=val, ... [WHERE ...]."""
        self._expect(TokenType.UPDATE)
        table_tok = self._expect(TokenType.IDENTIFIER)

        self._expect(TokenType.SET)

        assignments: List[Assignment] = []
        assignments.append(self._parse_assignment())
        while self._match(TokenType.COMMA):
            assignments.append(self._parse_assignment())

        where: Optional[ASTNode] = None
        if self._match(TokenType.WHERE):
            where = self._parse_expression()

        return UpdateStatement(
            table=table_tok.value,
            assignments=assignments,
            where=where,
        )

    def _parse_assignment(self) -> Assignment:
        """Parse col = expr."""
        col_tok = self._expect(TokenType.IDENTIFIER)
        self._expect(TokenType.EQ)
        value = self._parse_expression()
        return Assignment(column=col_tok.value, value=value)

    # -- DELETE -------------------------------------------------------------

    def _parse_delete(self) -> DeleteStatement:
        """Parse DELETE FROM table [WHERE ...]."""
        self._expect(TokenType.DELETE)
        self._expect(TokenType.FROM)
        table_tok = self._expect(TokenType.IDENTIFIER)

        where: Optional[ASTNode] = None
        if self._match(TokenType.WHERE):
            where = self._parse_expression()

        return DeleteStatement(table=table_tok.value, where=where)
