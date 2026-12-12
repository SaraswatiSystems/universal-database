"""
PL/SQL Parser - Phase 14

Parses procedural SQL code for triggers, procedures, and functions.
"""

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Union
from enum import Enum
import re


DEPTH_ERROR_MESSAGE = "expression too deeply nested"


def depth_guarded(fn):
    """Map a RecursionError raised inside ``fn`` to ValueError (PLSQL-DEPTH).

    Applied to every public PL/SQL parse/execute entry so a deeply nested
    body fails with a clean ValueError instead of a raw RecursionError.
    """
    import functools

    @functools.wraps(fn)
    def wrapper(*args, **kwargs):
        try:
            return fn(*args, **kwargs)
        except RecursionError:
            raise ValueError(DEPTH_ERROR_MESSAGE) from None
    return wrapper


class StatementType(Enum):
    """Types of PL/SQL statements."""
    DECLARE = "declare"
    SET = "set"
    SELECT_INTO = "select_into"
    INSERT = "insert"
    DDL = "ddl"
    UPDATE = "update"
    DELETE = "delete"
    IF = "if"
    CASE = "case"
    LOOP = "loop"
    WHILE = "while"
    FOR = "for"
    RETURN = "return"
    RAISE = "raise"
    CALL = "call"
    BEGIN = "begin"
    END = "end"
    EXCEPTION = "exception"
    EXIT = "exit"
    CONTINUE = "continue"



class PLSQLSyntaxError(ValueError):
    """PL/SQL the parser does not support (raised instead of silently skipping it)."""

_DECL_RE = re.compile(
    r"^(?:DECLARE\s+)?(\w+)\s+(?:CONSTANT\s+)?(\w+(?:\s*\([^)]*\))?)"
    r"(?:\s+NOT\s+NULL)?(?:\s*(?::=|\bDEFAULT\b)\s*(.+))?$",
    re.IGNORECASE | re.DOTALL,
)


@dataclass
class PLSQLStatement:
    """Represents a single PL/SQL statement."""
    statement_type: StatementType
    raw: str
    # Parsed components
    target: Optional[str] = None  # Variable being assigned
    expression: Optional[str] = None  # Expression/value
    condition: Optional[str] = None  # For IF/WHILE
    body: List['PLSQLStatement'] = field(default_factory=list)
    else_body: List['PLSQLStatement'] = field(default_factory=list)
    # For DECLARE
    var_name: Optional[str] = None
    var_type: Optional[str] = None
    var_default: Any = None
    # For LOOP
    loop_var: Optional[str] = None
    loop_start: Any = None
    loop_end: Any = None
    # For EXCEPTION
    exception_handlers: Dict[str, List['PLSQLStatement']] = field(default_factory=dict)
    # For nested BEGIN..END / DECLARE..BEGIN..END blocks
    block: Optional['PLSQLBlock'] = None


@dataclass
class PLSQLBlock:
    """Represents a complete PL/SQL block."""
    declarations: List[PLSQLStatement] = field(default_factory=list)
    body: List[PLSQLStatement] = field(default_factory=list)
    exception_handlers: Dict[str, List[PLSQLStatement]] = field(default_factory=dict)


class PLSQLParser:
    """
    Parses PL/SQL procedural code.

    Supports:
    - DECLARE block with local variables
    - BEGIN/END block structure
    - SET assignment statements
    - SELECT INTO for query results
    - IF/ELSEIF/ELSE conditionals
    - CASE expressions
    - LOOP/WHILE/FOR loops
    - RETURN statements
    - RAISE for errors
    - CALL for procedure invocation
    - EXCEPTION handling
    """

    def __init__(self):
        # Regex patterns
        self._patterns = {
            'declare': re.compile(
                r'(?:DECLARE\s+)?(\w+)\s+(\w+)(?:\s*:=\s*(.+?))?;',
                re.IGNORECASE
            ),
            'set': re.compile(
                r'SET\s+(\w+)\s*=\s*(.+?);',
                re.IGNORECASE
            ),
            'select_into': re.compile(
                r'SELECT\s+(.+?)\s+INTO\s+(\w+)\s+FROM\s+(.+?);',
                re.IGNORECASE | re.DOTALL
            ),
            'return': re.compile(
                r'RETURN\s*(.+?)?;',
                re.IGNORECASE
            ),
            'raise': re.compile(
                r'RAISE\s+(\w+)(?:\s+(.+?))?;',
                re.IGNORECASE
            ),
            'call': re.compile(
                r'CALL\s+(\w+)\s*\((.+?)?\);',
                re.IGNORECASE
            ),
            'if_start': re.compile(
                r'IF\s+(.+?)\s+THEN',
                re.IGNORECASE
            ),
            'elseif': re.compile(
                r'ELSEIF\s+(.+?)\s+THEN',
                re.IGNORECASE
            ),
            'while': re.compile(
                r'WHILE\s+(.+?)\s+LOOP',
                re.IGNORECASE
            ),
            'for': re.compile(
                r'FOR\s+(\w+)\s+IN\s+(\d+)\.\.(\d+)\s+LOOP',
                re.IGNORECASE
            ),
        }

    @depth_guarded
    def parse(self, code: str) -> PLSQLBlock:
        """Parse a complete PL/SQL block and bound its expression depth.

        Raises:
            PLSQLSyntaxError: unsupported or malformed PL/SQL.
            ValueError: an expression is too deeply nested to evaluate.
        """
        block = self._parse_block(code)
        _check_block_depth(block)
        return block

    def _parse_block(self, code: str) -> PLSQLBlock:
        """
        Parse a complete PL/SQL block.

        Args:
            code: PL/SQL code string

        Returns:
            Parsed PLSQLBlock
        """
        code = code.strip()
        block = PLSQLBlock()
        unquoted = re.sub(r"'(?:[^']|'')*'", "''", code)
        attr = re.search(r'\w+%(NOTFOUND|FOUND|ISOPEN|ROWCOUNT)\b', unquoted, re.IGNORECASE)
        if attr:
            raise PLSQLSyntaxError(
                f"Unsupported cursor attribute {attr.group(0)!r} (cursors are not implemented)")

        # Handle DECLARE section
        if code.upper().startswith('DECLARE'):
            declare_end = self._find_keyword(code, 'BEGIN')
            if declare_end > 0:
                declare_section = code[7:declare_end].strip()
                block.declarations = self._parse_declarations(declare_section)
                code = code[declare_end:]

        # Handle BEGIN/END block
        if code.upper().startswith('BEGIN'):
            end_pos = self._find_matching_end(code)
            if end_pos > 0:
                body_code = code[5:end_pos].strip()

                # Check for EXCEPTION section
                exc_pos = self._find_keyword(body_code, 'EXCEPTION')
                if exc_pos > 0:
                    main_body = body_code[:exc_pos]
                    exc_section = body_code[exc_pos + 9:]
                    block.body = self._parse_statements(main_body)
                    block.exception_handlers = self._parse_exception_handlers(exc_section)
                else:
                    block.body = self._parse_statements(body_code)

        return block

    def _parse_declarations(self, code: str) -> List[PLSQLStatement]:
        """Parse DECLARE section."""
        declarations = []

        # Split on ';' outside string literals, then fully match
        # name [CONSTANT] TYPE[(..)] [NOT NULL] [:= | DEFAULT expr]
        for part in re.findall(r"(?:'[^']*'|[^;'])+", code):
            part = part.strip()
            if not part:
                continue
            match = _DECL_RE.match(part)
            if not match or re.match(r'(?:CURSOR|TYPE)\b', part, re.IGNORECASE) \
                    or re.search(r'\b(?:RECORD|%ROWTYPE|%TYPE)\b', part, re.IGNORECASE):
                raise PLSQLSyntaxError(
                    f"Unsupported PL/SQL declaration: {part!r} "
                    "(supported: name [CONSTANT] TYPE [NOT NULL] [:= expr | DEFAULT expr]; "
                    "cursors and RECORD/%ROWTYPE types are not implemented)")
            declarations.append(PLSQLStatement(
                statement_type=StatementType.DECLARE,
                raw=part + ';',
                var_name=match.group(1),
                var_type=match.group(2),
                var_default=match.group(3),
            ))

        return declarations

    def _parse_statements(self, code: str) -> List[PLSQLStatement]:
        """Parse a sequence of statements."""
        statements = []
        code = code.strip()
        i = 0

        while i < len(code):
            # Skip whitespace
            while i < len(code) and code[i].isspace():
                i += 1
            if i >= len(code):
                break

            # Get next statement
            stmt, consumed = self._parse_next_statement(code[i:])
            if stmt:
                statements.append(stmt)
            if consumed > 0:
                i += consumed
            else:
                i += 1  # Prevent infinite loop

        return statements

    def _parse_next_statement(self, code: str) -> tuple:
        """Parse the next statement from code."""
        code = code.strip()
        upper = code.upper()

        # Nested BEGIN..END or DECLARE..BEGIN..END block
        if re.match(r'(BEGIN|DECLARE)\b', code, re.IGNORECASE):
            start = self._find_keyword(code, 'BEGIN') if upper.startswith('DECLARE') else 0
            if start >= 0:
                end = self._find_matching_end(code[start:]) + start
                pos = end + 3
                if code[pos:].lstrip().startswith(';'):
                    pos = code.index(';', pos) + 1
                return (PLSQLStatement(
                    statement_type=StatementType.BEGIN,
                    raw=code[:pos],
                    block=self.parse(code[:pos]),
                ), pos)

        # SET statement
        if upper.startswith('SET '):
            match = self._patterns['set'].match(code)
            if match:
                return (PLSQLStatement(
                    statement_type=StatementType.SET,
                    raw=match.group(0),
                    target=match.group(1),
                    expression=match.group(2),
                ), match.end())

        # SELECT INTO
        if upper.startswith('SELECT '):
            match = self._patterns['select_into'].match(code)
            if match:
                return (PLSQLStatement(
                    statement_type=StatementType.SELECT_INTO,
                    raw=match.group(0),
                    expression=match.group(1),
                    target=match.group(2),
                    condition=match.group(3),  # FROM clause
                ), match.end())

        # INSERT/UPDATE/DELETE, and DDL (CREATE/ALTER/DROP) run through execute_sql
        m = re.match(r'(INSERT|UPDATE|DELETE|CREATE|ALTER|DROP)\b', upper)
        if m:
            end = self._find_statement_end(code)
            if end > 0:
                kind = m.group(1)
                stype = StatementType[kind] if kind in ('INSERT', 'UPDATE', 'DELETE') \
                    else StatementType.DDL
                return (PLSQLStatement(
                    statement_type=stype,
                    raw=code[:end+1],
                    expression=code[:end+1],
                ), end + 1)

        # RETURN
        if upper.startswith('RETURN'):
            match = self._patterns['return'].match(code)
            if match:
                return (PLSQLStatement(
                    statement_type=StatementType.RETURN,
                    raw=match.group(0),
                    expression=match.group(1),
                ), match.end())

        # RAISE_APPLICATION_ERROR(code, message);
        # Quote-aware: the statement ends at the first ';' outside a string,
        # so messages containing ')' or ';' parse correctly.
        if re.match(r'RAISE_APPLICATION_ERROR\s*\(', code, re.IGNORECASE):
            end = self._find_statement_end(code)
            m = re.match(r'RAISE_APPLICATION_ERROR\s*\((.*)\)\s*$',
                         code[:end] if end >= 0 else '', re.IGNORECASE | re.DOTALL)
            if m:
                return (PLSQLStatement(
                    statement_type=StatementType.RAISE,
                    raw=code[:end + 1],
                    target='RAISE_APPLICATION_ERROR',
                    expression=m.group(1),
                ), end + 1)

        # RAISE
        if upper.startswith('RAISE'):
            match = self._patterns['raise'].match(code)
            if match:
                return (PLSQLStatement(
                    statement_type=StatementType.RAISE,
                    raw=match.group(0),
                    target=match.group(1),  # Exception name
                    expression=match.group(2),  # Message
                ), match.end())

        # CALL
        if upper.startswith('CALL '):
            match = self._patterns['call'].match(code)
            if match:
                return (PLSQLStatement(
                    statement_type=StatementType.CALL,
                    raw=match.group(0),
                    target=match.group(1),  # Procedure name
                    expression=match.group(2),  # Arguments
                ), match.end())

        # IF statement
        if upper.startswith('IF '):
            return self._parse_if_statement(code)

        # WHILE loop
        if upper.startswith('WHILE '):
            return self._parse_while_loop(code)

        # FOR loop
        if upper.startswith('FOR '):
            return self._parse_for_loop(code)

        # Simple LOOP
        if upper.startswith('LOOP'):
            return self._parse_simple_loop(code)

        # NULL; (no-op), EXIT/CONTINUE [WHEN cond];, bare RAISE; (re-raise)
        if re.match(r'NULL\s*;', upper):
            return (None, code.index(';') + 1)
        m = re.match(r'(EXIT|CONTINUE)\b(?:\s+WHEN\s+(.+?))?\s*;', code,
                     re.IGNORECASE | re.DOTALL)
        if m:
            return (PLSQLStatement(statement_type=StatementType[m.group(1).upper()],
                                   raw=m.group(0), condition=m.group(2)), m.end())
        m = re.match(r'RAISE\s*;', upper)
        if m:
            return (PLSQLStatement(statement_type=StatementType.RAISE, raw=code[:m.end()],
                                   target=None), m.end())
        if re.match(r'(OPEN|FETCH|CLOSE)\b', upper):
            raise PLSQLSyntaxError(
                f"Unsupported PL/SQL statement: {code.split(';')[0]!r} "
                "(cursors -- OPEN/FETCH/CLOSE -- are not implemented)")

        # Assignment: x := expr;
        m = re.match(r'(\w+)\s*:=\s*(.+?);', code, re.DOTALL)
        if m:
            return (PLSQLStatement(statement_type=StatementType.SET, raw=m.group(0),
                                   target=m.group(1), expression=m.group(2)), m.end())

        # Anything else is unsupported: fail loudly instead of skipping it
        snippet = code.split(';')[0].strip()
        if snippet:
            raise PLSQLSyntaxError(f"Unsupported or malformed PL/SQL statement: {snippet[:80]!r}")
        return (None, code.find(';') + 1 if ';' in code else len(code))

    def _parse_if_statement(self, code: str) -> tuple:
        """Parse IF/ELSEIF/ELSE/END IF structure."""
        match = self._patterns['if_start'].match(code)
        if not match:
            return (None, 0)

        condition = match.group(1)
        pos = match.end()

        # Find the body until ELSEIF/ELSE/END IF
        body_end = self._find_if_section_end(code[pos:])
        body_code = code[pos:pos + body_end]
        body = self._parse_statements(body_code)
        pos += body_end

        else_body = []

        def skip_ws(p: int) -> int:
            while p < len(code) and code[p].isspace():
                p += 1
            return p

        pos = skip_ws(pos)
        m = re.match(r'ELS(?:E\s*)?IF\b', code[pos:], re.IGNORECASE)
        if m:
            # ELSEIF/ELSIF/ELSE IF: parse the rest as a nested IF that owns the END IF
            nested_if, consumed = self._parse_if_statement('IF ' + code[pos + m.end():])
            if nested_if:
                else_body = [nested_if]
                pos += m.end() + consumed - 3
        elif re.match(r'ELSE\b', code[pos:], re.IGNORECASE):
            pos += 4
            else_end = self._find_if_section_end(code[pos:])
            else_body = self._parse_statements(code[pos:pos + else_end])
            pos = skip_ws(pos + else_end)
            m = re.match(r'END\s+IF\s*;?', code[pos:], re.IGNORECASE)
            if m:
                pos += m.end()
        else:
            m = re.match(r'END\s+IF\s*;?', code[pos:], re.IGNORECASE)
            if m:
                pos += m.end()

        stmt = PLSQLStatement(
            statement_type=StatementType.IF,
            raw=code[:pos],
            condition=condition,
            body=body,
            else_body=else_body,
        )

        return (stmt, pos)

    def _parse_while_loop(self, code: str) -> tuple:
        """Parse WHILE loop."""
        match = self._patterns['while'].match(code)
        if not match:
            return (None, 0)

        condition = match.group(1)
        pos = match.end()

        # Find END LOOP
        end_pos = self._find_keyword(code[pos:], 'END LOOP')
        if end_pos < 0:
            return (None, 0)

        body_code = code[pos:pos + end_pos]
        body = self._parse_statements(body_code)
        pos += end_pos + 8  # len('END LOOP')

        if code[pos:].startswith(';'):
            pos += 1

        stmt = PLSQLStatement(
            statement_type=StatementType.WHILE,
            raw=code[:pos],
            condition=condition,
            body=body,
        )

        return (stmt, pos)

    def _parse_for_loop(self, code: str) -> tuple:
        """Parse FOR loop."""
        match = self._patterns['for'].match(code)
        if not match:
            head = code.split('LOOP', 1)[0] if 'LOOP' in code.upper() else code[:60]
            raise PLSQLSyntaxError(
                f"Unsupported FOR loop: {head.strip()!r} "
                "(only numeric ranges 'FOR i IN a..b LOOP' are supported; cursor loops are not)")

        loop_var = match.group(1)
        loop_start = int(match.group(2))
        loop_end = int(match.group(3))
        pos = match.end()

        # Find END LOOP
        end_pos = self._find_keyword(code[pos:], 'END LOOP')
        if end_pos < 0:
            return (None, 0)

        body_code = code[pos:pos + end_pos]
        body = self._parse_statements(body_code)
        pos += end_pos + 8

        if code[pos:].startswith(';'):
            pos += 1

        stmt = PLSQLStatement(
            statement_type=StatementType.FOR,
            raw=code[:pos],
            loop_var=loop_var,
            loop_start=loop_start,
            loop_end=loop_end,
            body=body,
        )

        return (stmt, pos)

    def _parse_simple_loop(self, code: str) -> tuple:
        """Parse simple LOOP."""
        if not code.upper().startswith('LOOP'):
            return (None, 0)

        pos = 4  # len('LOOP')

        # Find END LOOP
        end_pos = self._find_keyword(code[pos:], 'END LOOP')
        if end_pos < 0:
            return (None, 0)

        body_code = code[pos:pos + end_pos]
        body = self._parse_statements(body_code)
        pos += end_pos + 8

        if code[pos:].startswith(';'):
            pos += 1

        stmt = PLSQLStatement(
            statement_type=StatementType.LOOP,
            raw=code[:pos],
            body=body,
        )

        return (stmt, pos)

    def _parse_exception_handlers(self, code: str) -> Dict[str, List[PLSQLStatement]]:
        """Parse EXCEPTION section handlers."""
        handlers: Dict[str, List[PLSQLStatement]] = {}
        # AUD33-17-F1: a handler starts only at a top-level
        # ``WHEN <ident> THEN``: not inside a string literal, a nested
        # BEGIN..END / CASE..END, or a LOOP..END LOOP.
        starts = []  # (match_start, body_start, NAME)
        word_re = re.compile(r'[A-Za-z_][A-Za-z0-9_$#]*')
        ws_word_re = re.compile(r'\s+([A-Za-z_][A-Za-z0-9_$#]*)')
        handler_re = re.compile(r'\s+(\w+)\s+THEN\b\s*', re.IGNORECASE)
        stack: List[str] = []
        loop_depth = 0
        i, n = 0, len(code)
        while i < n:
            ch = code[i]
            if ch == "'":
                i += 1
                while i < n:
                    if code[i] == "'":
                        if i + 1 < n and code[i + 1] == "'":
                            i += 2
                            continue
                        break
                    i += 1
                i += 1
                continue
            if ch.isalpha() or ch == '_':
                if i > 0 and (code[i - 1].isalnum() or code[i - 1] in '_$#'):
                    i += 1
                    continue
                m = word_re.match(code, i)
                word = m.group(0).upper()
                j = m.end()
                if word in ('BEGIN', 'CASE'):
                    stack.append(word)
                elif word == 'LOOP':
                    loop_depth += 1
                elif word == 'END':
                    nxt = ws_word_re.match(code, j)
                    follow = nxt.group(1).upper() if nxt else ''
                    if follow == 'LOOP':
                        loop_depth = max(0, loop_depth - 1)
                        j = nxt.end()
                    elif follow in ('IF', 'WHILE'):
                        j = nxt.end()
                    else:
                        if follow == 'CASE':
                            j = nxt.end()
                        if stack:
                            stack.pop()
                elif word == 'WHEN' and not stack and loop_depth == 0:
                    h = handler_re.match(code, j)
                    if h:
                        starts.append((i, h.end(), h.group(1).upper()))
                        j = h.end()
                i = j
                continue
            i += 1

        for k, (_, body_start, name) in enumerate(starts):
            body_end = starts[k + 1][0] if k + 1 < len(starts) else n
            handlers[name] = self._parse_statements(code[body_start:body_end])

        return handlers

    @staticmethod
    def _find_statement_end(code: str) -> int:
        """Index of the first ';' outside single-quoted strings, or -1."""
        quote = False
        for i, ch in enumerate(code):
            if ch == "'":
                quote = not quote
            elif ch == ';' and not quote:
                return i
        return -1

    def _find_keyword(self, code: str, keyword: str) -> int:
        """Find a top-level keyword as a whole word.

        Skips quoted strings and nested BEGIN..END blocks, and ignores the
        ``EXCEPTION`` in ``RAISE EXCEPTION`` (it is not a handler section).
        """
        upper = code.upper()
        kw_upper = keyword.upper()
        depth = 0
        loop_depth = 0
        i = 0
        prev_word = ''

        def word_at(pos: int, word: str) -> bool:
            end = pos + len(word)
            return (upper[pos:end] == word
                    and (pos == 0 or not (upper[pos - 1].isalnum() or upper[pos - 1] == '_'))
                    and (end >= len(upper) or not (upper[end].isalnum() or upper[end] == '_')))

        while i < len(code):
            ch = code[i]
            if ch == "'":
                close = code.find("'", i + 1)
                i = len(code) if close == -1 else close + 1
                continue
            if ch.isalpha() or ch == '_':
                j = i
                while j < len(code) and (code[j].isalnum() or code[j] == '_'):
                    j += 1
                word = upper[i:j]
                # Match first (keywords may be multi-word, e.g. 'END LOOP', or
                # 'BEGIN' itself), then track BEGIN..END nesting.
                if (depth == 0 and loop_depth == 0 and word_at(i, kw_upper)
                        and not (kw_upper == 'EXCEPTION' and prev_word == 'RAISE')):
                    return i
                if word == 'BEGIN':
                    depth += 1
                elif (word == 'END' and depth > 0
                        and not re.match(r'END\s+(IF|LOOP|CASE|WHILE)\b', upper[i:])):
                    depth -= 1
                elif word == 'LOOP':
                    if prev_word == 'END':
                        loop_depth = max(0, loop_depth - 1)
                    else:
                        loop_depth += 1
                prev_word = word
                i = j
                continue
            i += 1

        return -1

    def _find_matching_end(self, code: str) -> int:
        """Find the END that closes the first BEGIN.

        Whole words only; skips quoted strings and END IF / END LOOP / END CASE.
        """
        depth = 0
        for m in re.finditer(r"'[^']*'|\b(BEGIN)\b|\b(END)\b(\s+(IF|LOOP|CASE|WHILE)\b)?",
                             code, re.IGNORECASE):
            word = m.group(1) or m.group(2)
            if not word or m.group(4):
                continue  # string literal, or END IF/LOOP/CASE/WHILE
            if word.upper() == 'BEGIN':
                depth += 1
            else:
                depth -= 1
                if depth == 0:
                    return m.start()
        return len(code)

    def _find_if_section_end(self, code: str) -> int:
        """Find end of IF body section (before ELSIF/ELSEIF/ELSE/END IF), quote-aware."""
        depth = 0
        for m in re.finditer(r"'(?:[^']|'')*'|\bEND\s+IF\b|\bELS(?:E\s*)?IF\b|\bELSE\b|\bIF\b",
                             code, re.IGNORECASE):
            tok = re.sub(r'\s+', ' ', m.group(0).upper())
            if tok.startswith("'"):
                continue
            if tok == 'IF':
                depth += 1
            elif tok == 'END IF':
                if depth == 0:
                    return m.start()
                depth -= 1
            elif depth == 0:
                return m.start()
        return len(code)


# Limits on one expression (PLSQL-DEPTH). The PL/SQL evaluator uses explicit
# stacks; trigger WHEN conditions use a recursive-descent compiler (~8 frames
# per nesting level), so MAX_EXPR_NESTING keeps both well under the
# interpreter recursion limit. MAX_EXPR_TERMS caps flat chain length (cost).
MAX_EXPR_NESTING = 64
MAX_EXPR_TERMS = 2000
_QUOTED_RE = re.compile(r"'(?:[^']|'')*'")
_TERM_RE = re.compile(r"\|\||[-+*/,]")


_NEST_TOKEN_RE = re.compile(r"\(|\)|\bNOT\b|[-+]|[\w.$#]+|\S", re.IGNORECASE)


def expression_nesting(text: Any) -> int:
    """Nesting depth of an expression: open parens plus runs of prefix
    unary operators (NOT, unary + / -), ignoring string literals.

    The single nesting counter shared by the PL/SQL evaluator and trigger
    WHEN conditions (PLSQL-DEPTH).
    """
    if not isinstance(text, str) or not text:
        return 0
    bare = _QUOTED_RE.sub("''", re.sub(r'"[^"]*"', "''", text))
    depth = deepest = run = 0
    operand_before = False
    for tok in _NEST_TOKEN_RE.findall(bare):
        up = tok.upper()
        if tok == '(':
            depth += 1
            run = 0
            operand_before = False
        elif tok == ')':
            depth -= 1
            run = 0
            operand_before = True
        elif up == 'NOT' or (tok in '+-' and not operand_before):
            run += 1
            operand_before = False
        else:
            run = 0
            operand_before = up not in ('AND', 'OR', 'IS') and tok not in \
                ('*', '/', '|', ',', '=', '<', '>', '!')
        deepest = max(deepest, depth + run)
    return deepest


def check_expression_nesting(text: Any) -> None:
    """Raise ValueError if ``text`` nests deeper than MAX_EXPR_NESTING."""
    if expression_nesting(text) > MAX_EXPR_NESTING:
        raise ValueError(DEPTH_ERROR_MESSAGE)


def expression_too_deep(text: Any) -> bool:
    """True if ``text`` exceeds the nesting or term limits (quotes ignored)."""
    if not isinstance(text, str) or not text:
        return False
    if expression_nesting(text) > MAX_EXPR_NESTING:
        return True
    return len(_TERM_RE.findall(_QUOTED_RE.sub("''", text))) > MAX_EXPR_TERMS


def check_plsql_body(code: str, strict: bool = True) -> None:
    """Shared register-time guard for procedure, trigger and UDF bodies.

    ``code`` must already be a BEGIN/DECLARE block. Raises ValueError
    ("expression too deeply nested") for a too-deep body. With
    ``strict=False`` syntax errors are ignored (the body stays lazily
    checked at run time) and only the depth bound is enforced.
    """
    try:
        PLSQLParser().parse(code)
    except PLSQLSyntaxError:
        if strict:
            raise


def _check_block_depth(block: 'PLSQLBlock') -> None:
    """Raise ValueError if any expression in ``block`` is too deeply nested.

    Iterative walk, so the check itself cannot hit the recursion limit.
    """
    stack: List[Any] = [block]
    while stack:
        node = stack.pop()
        if node is None:
            continue
        if isinstance(node, PLSQLBlock):
            stack.extend(node.declarations)
            stack.extend(node.body)
            for handler in node.exception_handlers.values():
                stack.extend(handler)
            continue
        for text in (node.expression, node.condition, node.var_default,
                     node.loop_start, node.loop_end):
            if expression_too_deep(text):
                raise ValueError(DEPTH_ERROR_MESSAGE)
        stack.extend(node.body)
        stack.extend(node.else_body)
        for handler in node.exception_handlers.values():
            stack.extend(handler)
        stack.append(node.block)
