"""
PL/SQL Executor - Phase 14

Executes parsed PL/SQL code with variable scoping and control flow.
"""

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Callable, Tuple
import contextvars
import math
import re
import threading
import time

from .plsql_parser import check_expression_nesting, depth_guarded, PLSQLSyntaxError
from .plsql_parser import (
    PLSQLParser,
    PLSQLBlock,
    PLSQLStatement,
    StatementType,
)


class PLSQLException(Exception):
    """Exception raised by RAISE statement."""
    def __init__(self, name: str, message: str = ""):
        self.name = name
        self.message = message
        super().__init__(f"{name}: {message}" if message else name)


class PLSQLApplicationError(PLSQLException):
    """User error from ``RAISE_APPLICATION_ERROR(code, message)``.

    Handled by ``WHEN APPLICATION_ERROR`` or ``WHEN OTHERS``; unhandled it
    surfaces with ``code`` and ``message`` attributes, e.g. ``ORA-20001: msg``.
    """
    def __init__(self, code: int, message: str = ""):
        self.code = code
        Exception.__init__(self, f"ORA{code:06d}: {message}" if code < 0 else f"ORA-{code}: {message}")
        self.name = 'APPLICATION_ERROR'
        self.message = message


# --- AUD6-1: value-size and total-work limits ---------------------------
#: Largest str / bytes / list / dict value (characters, bytes or items).
MAX_VALUE_SIZE = 1_000_000
#: Largest int magnitude, in bits (about 4300 decimal digits).
MAX_INT_BITS = 14_300
#: Statements + loop iterations allowed per top-level call, shared by every
#: nested block, loop, CALL, UDF and trigger run on the same thread.
MAX_TOTAL_STEPS = 1_000_000
#: Wall-clock limit per top-level call in seconds (None disables it).
DEFAULT_TIMEOUT_S: Optional[float] = 30.0

LIMIT_MSG_VALUE = "PL/SQL value size limit exceeded"
LIMIT_MSG_WORK = "PL/SQL work budget exceeded"
LIMIT_MSG_TIME = "PL/SQL execution time limit exceeded"


# AUD6-2: the transaction every embedded SQL statement of the running
# procedure joins. Set by ``ProcedureManager.call_procedure`` for the
# duration of one atomic call; nested CALLs on the same thread inherit it.
_PROC_TXN: "contextvars.ContextVar[Optional[str]]" = contextvars.ContextVar(
    'plsql_proc_txn', default=None)


def current_procedure_txn() -> Optional[str]:
    """Return the txn id the running procedure body writes into, or None."""
    return _PROC_TXN.get()


def _exec_sql(db_executor: Any, query: str) -> Any:
    """Call ``execute_sql`` joining the procedure txn when one is active."""
    tid = _PROC_TXN.get()
    if tid is None:
        return db_executor.execute_sql(query)
    return db_executor.execute_sql(query, txn_id=tid)


class PLSQLLimitError(RuntimeError):
    """A PL/SQL resource limit was hit (value size, total work, wall clock).

    Not a PLSQLException: EXCEPTION handlers (including WHEN OTHERS) never
    catch it, so the call always aborts.
    """


class _WorkBudget:
    """Total-work and wall-clock budget for one top-level call."""

    __slots__ = ('max_steps', 'steps', 'deadline')

    def __init__(self, max_steps: int, timeout_s: Optional[float]):
        self.max_steps = max_steps
        self.steps = 0
        self.deadline = None if timeout_s is None else time.monotonic() + timeout_s

    def tick(self) -> None:
        self.steps += 1
        if self.steps > self.max_steps:
            raise PLSQLLimitError(LIMIT_MSG_WORK)
        if self.deadline is not None and not (self.steps & 0xFF) \
                and time.monotonic() > self.deadline:
            raise PLSQLLimitError(LIMIT_MSG_TIME)


_active = threading.local()


def check_value(value: Any) -> Any:
    """Return ``value`` unchanged, or raise PLSQLLimitError if it is too big."""
    if isinstance(value, (str, bytes, bytearray, list, tuple, dict, set)):
        if len(value) > MAX_VALUE_SIZE:
            raise PLSQLLimitError(LIMIT_MSG_VALUE)
    elif isinstance(value, float) and not math.isfinite(value):
        # AUD33-5: inf/NaN would render as the identifier `inf`/`nan` in SQL;
        # a catchable error (not a resource limit), like Oracle ORA-01426.
        raise ValueError("PL/SQL numeric overflow: result is not a finite number")
    elif isinstance(value, int) and not isinstance(value, bool):
        if value.bit_length() > MAX_INT_BITS:
            raise PLSQLLimitError(LIMIT_MSG_VALUE)
    return value


def _sized(v: Any) -> int:
    return len(v) if isinstance(v, (str, bytes, bytearray, list, tuple)) else -1


def _precheck_binary(op: str, a: Any, b: Any) -> None:
    """Refuse an operation whose result would be too big BEFORE computing it."""
    if op == '*':
        if isinstance(a, int) and isinstance(b, int):
            if a.bit_length() + b.bit_length() > MAX_INT_BITS + 1:
                raise PLSQLLimitError(LIMIT_MSG_VALUE)
            return
        for seq, n in ((a, b), (b, a)):  # str * int repetition
            if _sized(seq) >= 0 and isinstance(n, int) and n > 0 \
                    and _sized(seq) * n > MAX_VALUE_SIZE:
                raise PLSQLLimitError(LIMIT_MSG_VALUE)
    elif op == '+':
        if _sized(a) >= 0 and _sized(b) >= 0 and _sized(a) + _sized(b) > MAX_VALUE_SIZE:
            raise PLSQLLimitError(LIMIT_MSG_VALUE)


_NUMERIC_FUNCS = frozenset({'ABS', 'ROUND', 'FLOOR', 'CEIL', 'CEILING', 'MOD', 'POWER',
                            'POW', 'SQRT', 'SIGN', 'TRUNC', 'TRUNCATE'})


# Builtins where bool is a legitimate argument (logical / null handling).
_BOOL_OK_FUNCS = frozenset({'COALESCE', 'NVL', 'IIF', 'IFNULL', 'ISNULL', 'NULLIF',
                            'GREATEST', 'LEAST'})


def _numeric_operand(v: Any) -> Any:
    """AUD33-8 r3: the one numeric-operand rule (int/float only; bool, str,
    dates refused). Used by binary + - * /, unary +/- and numeric functions.
    Message names the type only (AUD11)."""
    if type(v) in (int, float):
        return v
    raise PLSQLException('VALUE_ERROR', f"non-numeric operand {type(v).__name__}")


def _value_error(a: Any, b: Any) -> 'PLSQLException':
    return PLSQLException(
        'VALUE_ERROR', f"cannot compare {type(a).__name__} with {type(b).__name__}")


def _check_operand_types(op: str, a: Any, b: Any) -> None:
    """AUD33-8/-F1: bool is not a number, text is not comparable to non-text.

    Arithmetic refuses any bool operand; comparisons (ordering and equality)
    refuse bool against non-bool and str against non-str. Types only in the
    message, never values (AUD11)."""
    ab, bb = isinstance(a, bool), isinstance(b, bool)
    if op in ('+', '-', '*', '/'):
        _numeric_operand(a)
        _numeric_operand(b)
        return
    if ab != bb or isinstance(a, str) != isinstance(b, str):
        raise _value_error(a, b)


def _safe_power(x: Any, y: Any) -> Any:
    """POWER with the int size cap checked before computing."""
    if x is None:
        return None
    if isinstance(x, int) and isinstance(y, int) and y > 0 and abs(x) > 1 \
            and (x.bit_length() - 1) * y > MAX_INT_BITS:
        raise PLSQLLimitError(LIMIT_MSG_VALUE)
    return x ** y


class ReturnException(Exception):
    """Control flow exception for RETURN statement."""
    def __init__(self, value: Any = None):
        self.value = value
        super().__init__()


class BreakException(Exception):
    """Control flow exception for loop EXIT."""
    pass


class ContinueException(Exception):
    """Control flow exception for loop CONTINUE."""
    pass


@dataclass
class ExecutionContext:
    """
    Execution context for PL/SQL code.

    Maintains variable scopes and provides access to database operations.
    """
    # Variable scopes (stack of dicts)
    scopes: List[Dict[str, Any]] = field(default_factory=lambda: [{}])
    # Database executor for SQL operations
    db_executor: Any = None
    # Built-in functions
    functions: Dict[str, Callable] = field(default_factory=dict)
    # Maximum loop iterations (safety limit)
    max_iterations: int = 100000
    # Current iteration count
    iteration_count: int = 0
    # CALL target: fn(name, positional_args) -> Any; None means CALL is unavailable
    call_handler: Optional[Callable] = None
    # Exception being handled (for bare RAISE;)
    current_exception: Optional[BaseException] = None

    def push_scope(self) -> None:
        """Create a new variable scope."""
        self.scopes.append({})

    def pop_scope(self) -> None:
        """Remove current variable scope."""
        if len(self.scopes) > 1:
            self.scopes.pop()

    def get_variable(self, name: str) -> Any:
        """Get variable value from current or outer scope."""
        for scope in reversed(self.scopes):
            if name in scope:
                return scope[name]
        raise NameError(f"Variable '{name}' not defined")

    def set_variable(self, name: str, value: Any) -> None:
        """Assign the variable in the nearest scope that declares it.

        An undeclared name is created in the outermost scope (AUD33-9), so an
        assignment in a nested block stays visible after the block ends.
        Existing bodies rely on implicit declaration, so it is kept.
        """
        for scope in reversed(self.scopes):
            if name in scope:
                scope[name] = value
                return
        self.scopes[0][name] = value

    def declare_variable(self, name: str, value: Any = None) -> None:
        """Declare variable in current scope."""
        self.scopes[-1][name] = value

    def has_variable(self, name: str) -> bool:
        """Check if variable exists."""
        for scope in self.scopes:
            if name in scope:
                return True
        return False

    def check_iteration_limit(self) -> None:
        """Check the per-context iteration limit and the shared work budget."""
        budget = getattr(_active, 'budget', None)
        if budget is not None:
            budget.tick()
        self.iteration_count += 1
        if self.iteration_count > self.max_iterations:
            raise PLSQLLimitError(
                f"Maximum iteration limit ({self.max_iterations}) exceeded"
            )


_TOKEN_RE = re.compile(r"""
    \s*(?:
      (?P<str>'(?:[^']|'')*')
    | (?P<dstr>"[^"]*")
    | (?P<num>(?:\d+\.\d*|\.\d+|\d+)(?:[eE][+-]?\d+)?)
    | (?P<id>[A-Za-z_][\w$#]*(?:\.[A-Za-z_][\w$#]*)*)
    | (?P<op>\|\||<=|>=|<>|!=|==|[-+*/=<>(),])
    )""", re.VERBOSE)

_BINARY_PREC = {'OR': 1, 'AND': 2, '=': 4, '==': 4, '<>': 4, '!=': 4, '<': 4,
                '<=': 4, '>': 4, '>=': 4, '||': 5, '+': 6, '-': 6, '*': 7, '/': 7}
_UNARY_PREC = {'NOT': 3, '-': 8, '+': 8}
_POSTFIX_PREC = 4


def _apply_binary(op: str, a: Any, b: Any, concat_str: Callable[[Any], str]) -> Any:
    """Binary operator with SQL NULL / 3VL semantics."""
    if op == 'AND':
        if (a is not None and not a) or (b is not None and not b):
            return False
        return None if a is None or b is None else True
    if op == 'OR':
        if (a is not None and a) or (b is not None and b):
            return True
        return None if a is None or b is None else False
    if a is None or b is None:
        return None
    if op != '||':
        _check_operand_types(op, a, b)
    if op == '||':
        sa = concat_str(a)
        sb = concat_str(b)
        if len(sa) + len(sb) > MAX_VALUE_SIZE:
            raise PLSQLLimitError(LIMIT_MSG_VALUE)
        return sa + sb
    if op in ('+', '-', '*', '/'):
        _precheck_binary(op, a, b)
        if op == '+':
            return check_value(a + b)
        if op == '-':
            return check_value(a - b)
        if op == '*':
            return check_value(a * b)
        return check_value(a / b)
    try:
        if op in ('=', '=='):
            return a == b
        if op in ('<>', '!='):
            return a != b
        if op == '<':
            return a < b
        if op == '<=':
            return a <= b
        if op == '>':
            return a > b
        return a >= b
    except TypeError:
        # AUD33-8: incomparable types are a runtime data error, not FALSE
        # (FALSE made NOT(...) TRUE). Types only, never values (AUD11).
        raise PLSQLException(
            'VALUE_ERROR',
            f"cannot compare {type(a).__name__} with {type(b).__name__}") from None


def _tokenize_expression(expr: str) -> Optional[List[Tuple[str, Any]]]:
    """Tokens as (kind, value); None if ``expr`` has an unknown character."""
    out: List[Tuple[str, Any]] = []
    pos, n = 0, len(expr)
    while pos < n:
        if expr[pos:].strip() == '':
            break
        m = _TOKEN_RE.match(expr, pos)
        if not m:
            return None
        pos = m.end()
        if m.group('str') is not None:
            out.append(('lit', m.group('str')[1:-1].replace("''", "'")))
        elif m.group('dstr') is not None:
            out.append(('lit', m.group('dstr')[1:-1]))
        elif m.group('num') is not None:
            t = m.group('num')
            out.append(('lit', int(t) if t.isdigit() else float(t)))
        elif m.group('id') is not None:
            word = m.group('id')
            up = word.upper()
            if up == 'NULL':
                out.append(('lit', None))
            elif up == 'TRUE':
                out.append(('lit', True))
            elif up == 'FALSE':
                out.append(('lit', False))
            elif up in ('AND', 'OR', 'NOT', 'IS'):
                out.append(('kw', up))
            else:
                out.append(('id', word))
        else:
            out.append(('op', m.group('op')))
    return out


_LOOPS = {StatementType.LOOP, StatementType.WHILE, StatementType.FOR}


def _check_loop_control(block: PLSQLBlock) -> None:
    """AUD33-10: refuse EXIT/CONTINUE outside a loop (iterative walk).

    Raises:
        PLSQLSyntaxError: an EXIT or CONTINUE is not inside a loop.
    """
    stack: List[Tuple[Any, bool]] = [(block, False)]
    while stack:
        node, in_loop = stack.pop()
        if node is None:
            continue
        if isinstance(node, PLSQLBlock):
            kids = list(node.declarations) + list(node.body)
            for h in node.exception_handlers.values():
                kids.extend(h)
            stack.extend((k, in_loop) for k in kids)
            continue
        st = getattr(node, 'statement_type', None)
        if st is None:
            continue
        if st in (StatementType.EXIT, StatementType.CONTINUE) and not in_loop:
            raise PLSQLSyntaxError(f"{st.name} must appear inside a loop")
        inner = in_loop or st in _LOOPS
        stack.extend((k, inner) for k in (getattr(node, 'body', None) or []))
        stack.extend((k, in_loop) for k in (getattr(node, 'else_body', None) or []))
        for h in (getattr(node, 'exception_handlers', None) or {}).values():
            stack.extend((k, in_loop) for k in h)
        stack.append((getattr(node, 'block', None), in_loop))


def _compile_expression(expr: str) -> Optional[List[Tuple[str, Any]]]:
    """Shunting-yard to RPN; None if the expression is malformed."""
    toks = _tokenize_expression(expr)
    if not toks:
        return None
    out: List[Tuple[str, Any]] = []
    ops: List[Tuple[str, Any]] = []      # ('bin'|'un', op) or ('(', func|None)
    argc: List[List[int]] = []           # per open paren: [commas]
    expect_operand = True
    i = 0

    def emit(entry: Tuple[Any, ...]) -> None:
        """Append an operator; AND/OR patch their short-circuit jump."""
        out.append(entry[:2])
        if len(entry) == 3:
            out[entry[2]] = (out[entry[2]][0], len(out))

    def pop_while(prec: int) -> None:
        while ops and ops[-1][0] in ('bin', 'un'):
            top_kind, top = ops[-1][:2]
            top_prec = _BINARY_PREC[top] if top_kind == 'bin' else _UNARY_PREC[top]
            if top_prec < prec:
                break
            emit(ops.pop())

    while i < len(toks):
        kind, val = toks[i]
        if expect_operand:
            if kind == 'lit':
                out.append(('lit', val))
                expect_operand = False
            elif kind == 'id':
                if i + 1 < len(toks) and toks[i + 1] == ('op', '('):
                    ops.append(('(', val))
                    argc.append([0])
                    i += 1
                else:
                    out.append(('id', val))
                    expect_operand = False
            elif (kind == 'kw' and val == 'NOT') or (kind == 'op' and val in ('-', '+')):
                ops.append(('un', val))
            elif kind == 'op' and val == '(':
                ops.append(('(', None))
                argc.append([0])
            elif kind == 'op' and val == ')' and ops and ops[-1][0] == '(' \
                    and ops[-1][1] is not None and toks[i - 1] == ('op', '('):
                func = ops.pop()[1]           # zero-argument call f()
                argc.pop()
                out.append(('call', (func, 0)))
                expect_operand = False
            else:
                return None
        else:
            if kind == 'kw' and val == 'IS':
                negate = i + 1 < len(toks) and toks[i + 1] == ('kw', 'NOT')
                j = i + (2 if negate else 1)
                if j >= len(toks) or toks[j] != ('lit', None):
                    return None
                pop_while(_POSTFIX_PREC)
                out.append(('un', 'ISNOTNULL' if negate else 'ISNULL'))
                i = j
            elif (kind == 'kw' and val in ('AND', 'OR')) or \
                    (kind == 'op' and val in _BINARY_PREC):
                pop_while(_BINARY_PREC[val])
                if val in ('AND', 'OR'):
                    # Short-circuit: jump past the right operand when the
                    # left one decides (target patched by emit()).
                    out.append(('jf' if val == 'AND' else 'jt', None))
                    ops.append(('bin', val, len(out) - 1))
                else:
                    ops.append(('bin', val))
                expect_operand = True
            elif kind == 'op' and val in (',', ')'):
                while ops and ops[-1][0] != '(':
                    emit(ops.pop())
                if not ops:
                    return None
                if val == ',':
                    if ops[-1][1] is None:
                        return None
                    argc[-1][0] += 1
                    expect_operand = True
                else:
                    func = ops.pop()[1]
                    count = argc.pop()[0] + 1
                    if func is not None:
                        out.append(('call', (func, count)))
                    elif count != 1:
                        return None
            else:
                return None
        i += 1
    if expect_operand:
        return None
    while ops:
        if ops[-1][0] == '(':
            return None
        emit(ops.pop())
    return out



# AUD33-6: SQL-standard math builtins (Oracle/Postgres semantics).
def _plsql_finite(x: Any, fn: str) -> None:
    if isinstance(x, float) and not math.isfinite(x):
        raise PLSQLException('VALUE_ERROR', f"{fn}: non-finite argument")


def _plsql_floor(x: Any) -> Any:
    """FLOOR toward -inf; int in, int out."""
    if x is None:
        return None
    _plsql_finite(x, 'FLOOR')
    return math.floor(x)


def _plsql_ceil(x: Any) -> Any:
    """CEIL toward +inf; int in, int out."""
    if x is None:
        return None
    _plsql_finite(x, 'CEIL')
    return math.ceil(x)


def _plsql_round(x: Any, d: Any = 0) -> Any:
    """ROUND half away from zero (2.5 -> 3, -2.5 -> -3); negative d allowed."""
    if x is None or d is None:
        return None
    _plsql_finite(x, 'ROUND')
    if isinstance(d, bool) or not isinstance(d, int):
        raise PLSQLException('VALUE_ERROR', "ROUND: digits must be an integer")
    if d < -400 or d > 400:
        raise PLSQLException('VALUE_ERROR', "ROUND: digits out of range")
    from decimal import Decimal, ROUND_HALF_UP, Context
    dx = Decimal(repr(x) if isinstance(x, float) else x)
    # precision large enough for every digit of x plus the requested scale
    # (default 28 digits raised InvalidOperation for |x| >= 1e28)
    ctx = Context(prec=len(dx.as_tuple().digits) + abs(dx.as_tuple().exponent) + abs(d) + 10,
                  rounding=ROUND_HALF_UP)
    r = dx.quantize(Decimal(1).scaleb(-d, ctx), context=ctx)
    if isinstance(x, int) or d <= 0:
        return int(r)
    return float(r)


def _plsql_mod(x: Any, y: Any) -> Any:
    """MOD with the sign of the dividend; MOD(x, 0) raises ZERO_DIVIDE."""
    if x is None or y is None:
        return None
    if y == 0:
        raise PLSQLException('ZERO_DIVIDE', 'MOD by zero')
    _plsql_finite(x, 'MOD'); _plsql_finite(y, 'MOD')
    if isinstance(x, int) and isinstance(y, int):
        r = abs(x) % abs(y)
        return -r if x < 0 else r
    return math.fmod(x, y)


def _plsql_sqrt(x: Any) -> Any:
    """SQRT; negative or non-finite argument raises VALUE_ERROR."""
    if x is None:
        return None
    _plsql_finite(x, 'SQRT')
    if x < 0:
        raise PLSQLException('VALUE_ERROR', 'SQRT of a negative number')
    return math.sqrt(x)


def _plsql_length(x: Any) -> Any:
    """LENGTH: NULL -> NULL, numbers use their text form, '' -> 0."""
    if x is None:
        return None
    if isinstance(x, bool):
        raise PLSQLException('VALUE_ERROR', 'argument type mismatch')
    if isinstance(x, (int, float)):
        return len(str(x))
    if isinstance(x, str):
        return len(x)
    raise PLSQLException('VALUE_ERROR', 'argument type mismatch')


def _has_top_level_limit(sql: str) -> bool:
    """AUD33-11-F2: True if ``sql`` has a LIMIT keyword outside string
    literals, quoted identifiers and parentheses (a subquery's
    LIMIT does not bound the outer statement)."""
    i, n, depth = 0, len(sql), 0
    while i < n:
        c = sql[i]
        if c in ("'", '"'):
            j = i + 1
            while j < n:
                if sql[j] == c:
                    if j + 1 < n and sql[j + 1] == c:
                        j += 2
                        continue
                    break
                j += 1
            i = j + 1
            continue
        if c == '(':
            depth += 1
        elif c == ')':
            depth = max(0, depth - 1)
        elif depth == 0 and (c == 'L' or c == 'l') and sql[i:i + 5].upper() == 'LIMIT' \
                and (i == 0 or not (sql[i - 1].isalnum() or sql[i - 1] == '_')) \
                and (i + 5 >= n or not (sql[i + 5].isalnum() or sql[i + 5] == '_')):
            return True
        i += 1
    return False

class PLSQLExecutor:
    """
    Executes PL/SQL code.

    Features:
    - Variable declaration and assignment
    - Expression evaluation
    - Control flow (IF, LOOP, WHILE, FOR)
    - SQL statement execution
    - Exception handling
    - Return value handling
    """

    def __init__(self, db_executor: Any = None):
        self._parser = PLSQLParser()
        self._db_executor = db_executor
        self._setup_builtins()

    def _setup_builtins(self) -> None:
        """Set up built-in functions."""
        self._builtins = {
            'UPPER': lambda x: x.upper() if isinstance(x, str) else x,
            'LOWER': lambda x: x.lower() if isinstance(x, str) else x,
            'LENGTH': _plsql_length,
            'TRIM': lambda x: x.strip() if isinstance(x, str) else x,
            'CONCAT': self._concat,
            'COALESCE': self._coalesce,
            'ABS': lambda x: abs(x) if x is not None else None,
            'ROUND': _plsql_round,
            'FLOOR': _plsql_floor,
            'CEIL': _plsql_ceil,
            'MOD': _plsql_mod,
            'POWER': _safe_power,
            'SQRT': _plsql_sqrt,
            'NOW': lambda: __import__('datetime').datetime.now(),
            'CURRENT_DATE': lambda: __import__('datetime').date.today(),
        }

    @staticmethod
    def _concat(a="", b="", c="", d=""):
        result = str(a)
        if b != "":
            result = result + str(b)
        if c != "":
            result = result + str(c)
        if d != "":
            result = result + str(d)
        return result

    @staticmethod
    def _coalesce(a=None, b=None, c=None, d=None):
        if a is not None:
            return a
        if b is not None:
            return b
        if c is not None:
            return c
        return d

    @depth_guarded
    def execute(
        self,
        code: str,
        initial_vars: Optional[Dict[str, Any]] = None,
        context: Optional[ExecutionContext] = None,
    ) -> Any:
        """
        Execute PL/SQL code.

        Args:
            code: PL/SQL code to execute
            initial_vars: Initial variable values
            context: Execution context (created if not provided)

        Returns:
            Return value (if RETURN statement executed) or None
        """
        # Create context
        if context is None:
            context = ExecutionContext(
                db_executor=self._db_executor,
                functions=self._builtins.copy(),
            )

        # Initialize variables
        if initial_vars:
            for name, value in initial_vars.items():
                context.declare_variable(name, value)

        # Parse code
        block = self._parser.parse(code)
        _check_loop_control(block)

        # Initial values are construction sites too (CALL args, NEW/OLD rows).
        if initial_vars:
            for value in initial_vars.values():
                check_value(value)

        # One budget per top-level call on this thread; nested CALL / UDF /
        # trigger executions share it (AUD6-1).
        owner = getattr(_active, 'budget', None) is None
        if owner:
            _active.budget = _WorkBudget(MAX_TOTAL_STEPS, DEFAULT_TIMEOUT_S)
        try:
            return check_value(self._execute_block(block, context))
        except ReturnException as ret:
            return check_value(ret.value)
        finally:
            if owner:
                _active.budget = None

    def _execute_block(
        self,
        block: PLSQLBlock,
        context: ExecutionContext
    ) -> Any:
        """Execute a PL/SQL block."""
        context.push_scope()

        try:
            # Process declarations
            for decl in block.declarations:
                self._execute_declaration(decl, context)

            # Execute body
            try:
                for stmt in block.body:
                    self._execute_statement(stmt, context)
            except (ReturnException, BreakException, ContinueException,
                    PLSQLLimitError):
                raise  # control flow / resource limits, never handled
            except Exception as e:
                # Map runtime errors to PL/SQL exception names
                if isinstance(e, PLSQLException):
                    name = e.name
                elif isinstance(e, ZeroDivisionError):
                    name = 'ZERO_DIVIDE'
                else:
                    name = 'OTHERS'
                handler = block.exception_handlers.get(name)
                if handler is None:
                    handler = block.exception_handlers.get('OTHERS')
                if handler:
                    saved = context.current_exception
                    context.current_exception = e
                    try:
                        for stmt in handler:
                            self._execute_statement(stmt, context)
                    finally:
                        context.current_exception = saved
                else:
                    raise

        finally:
            context.pop_scope()

        return None

    def _execute_declaration(
        self,
        stmt: PLSQLStatement,
        context: ExecutionContext
    ) -> None:
        """Execute a DECLARE statement."""
        if stmt.statement_type != StatementType.DECLARE:
            return

        value = None
        if stmt.var_default:
            value = check_value(self._evaluate_expression(stmt.var_default, context))

        context.declare_variable(stmt.var_name, value)

    def _execute_statement(
        self,
        stmt: PLSQLStatement,
        context: ExecutionContext
    ) -> None:
        """Execute a single statement."""
        budget = getattr(_active, 'budget', None)
        if budget is not None:
            budget.tick()
        if stmt.statement_type == StatementType.BEGIN and stmt.block is not None:
            self._execute_block(stmt.block, context)
            return
        handlers = {
            StatementType.SET: self._execute_set,
            StatementType.SELECT_INTO: self._execute_select_into,
            StatementType.INSERT: self._execute_dml,
            StatementType.DDL: self._execute_dml,
            StatementType.UPDATE: self._execute_dml,
            StatementType.DELETE: self._execute_dml,
            StatementType.IF: self._execute_if,
            StatementType.WHILE: self._execute_while,
            StatementType.FOR: self._execute_for,
            StatementType.LOOP: self._execute_loop,
            StatementType.RETURN: self._execute_return,
            StatementType.RAISE: self._execute_raise,
            StatementType.CALL: self._execute_call,
            StatementType.EXIT: self._execute_exit,
            StatementType.CONTINUE: self._execute_exit,
        }

        handler = handlers.get(stmt.statement_type)
        if handler:
            handler(stmt, context)

    def _execute_set(
        self,
        stmt: PLSQLStatement,
        context: ExecutionContext
    ) -> None:
        """Execute SET assignment."""
        value = check_value(self._evaluate_expression(stmt.expression, context))
        context.set_variable(stmt.target, value)

    def _execute_select_into(
        self,
        stmt: PLSQLStatement,
        context: ExecutionContext
    ) -> None:
        """Execute SELECT INTO."""
        if context.db_executor:
            # Build and execute query
            # At most 2 rows are materialised (enough for TOO_MANY_ROWS);
            # an explicit LIMIT in the statement is left alone.
            source = (stmt.condition or '').strip().rstrip(';').rstrip()
            if not _has_top_level_limit(source):
                source += ' LIMIT 2'
            query = self._interpolate_variables(
                f"SELECT {stmt.expression} FROM {source}", context)
            # AUD30-UNSET-F3d-F1: a masked column must not reach a variable.
            from services.data_plane.optional.query.sql_service import (
                _SELECT_INTO_SOURCE)
            tok = _SELECT_INTO_SOURCE.set(True)
            try:
                result = self._run_sql_bounded(context, query)
            finally:
                _SELECT_INTO_SOURCE.reset(tok)
            # AUD33-11: exactly one row, else NO_DATA_FOUND / TOO_MANY_ROWS;
            # the target is left unchanged on either error.
            if isinstance(result, list):
                rows = result
            else:
                rows = [result] if result is not None else []
            if not rows:
                raise PLSQLException('NO_DATA_FOUND', 'SELECT INTO returned no rows')
            if len(rows) > 1:
                raise PLSQLException('TOO_MANY_ROWS',
                                     'SELECT INTO returned more than one row')
            first_row = rows[0]
            if isinstance(first_row, dict):
                value = list(first_row.values())[0]
            else:
                value = first_row
            context.set_variable(stmt.target, check_value(value))
        else:
            # No executor, set to None
            context.set_variable(stmt.target, None)

    @staticmethod
    def _run_sql_bounded(context: ExecutionContext, query: str) -> Any:
        """Run SQL under the call's wall-clock budget (AUD6-1).

        The remaining time becomes the SQL statement deadline (the SQL
        service's ``_DEADLINE`` context, inherited by ``execute_sql``), so a
        huge JOIN stops cooperatively; the deadline is checked again after.
        """
        budget = getattr(_active, 'budget', None)
        deadline = budget.deadline if budget is not None else None
        if deadline is None:
            return _exec_sql(context.db_executor, query)
        if time.monotonic() > deadline:
            raise PLSQLLimitError(LIMIT_MSG_TIME)
        try:
            from services.data_plane.optional.query import sql_service as _sq
        except ImportError:  # pragma: no cover - SQL service always present
            _sq = None
        tok = None
        if _sq is not None:
            cur = _sq._DEADLINE.get()
            tok = _sq._DEADLINE.set(deadline if cur is None else min(cur, deadline))
        try:
            result = _exec_sql(context.db_executor, query)
        except Exception as e:
            if _sq is not None and isinstance(e, _sq.SQLTimeoutError) \
                    and time.monotonic() >= deadline:
                raise PLSQLLimitError(LIMIT_MSG_TIME) from None
            raise
        finally:
            if tok is not None:
                _sq._DEADLINE.reset(tok)
        if time.monotonic() > deadline:
            raise PLSQLLimitError(LIMIT_MSG_TIME)
        return result

    def _execute_dml(
        self,
        stmt: PLSQLStatement,
        context: ExecutionContext
    ) -> None:
        """Execute INSERT/UPDATE/DELETE.

        AUD6-3: in an INSERT, bare names inside the VALUES tuples that match a
        declared variable are replaced by its value (a variable shadows a
        column only there, never in WHERE/SET/ON CONFLICT/RETURNING);
        ``:var`` keeps working everywhere.
        """
        if context.db_executor:
            sql = stmt.expression
            if stmt.statement_type == StatementType.INSERT:
                sql = self._bind_bare_values(sql, context)
            sql = self._interpolate_variables(sql, context)
            self._run_sql_bounded(context, sql)

    _VALUES_RE = re.compile(r"'(?:[^']|'')*'|\bVALUES\b", re.IGNORECASE)
    _BARE_RE = re.compile(
        r"(?P<str>'(?:[^']|'')*')|(?<![:\w.$#])(?P<id>[A-Za-z_]\w*)\b(?!\s*[.(])")

    def _bind_bare_values(self, sql: str, context: ExecutionContext) -> str:
        """Substitute declared variables named bare inside INSERT VALUES (...)."""
        start = None
        for m in self._VALUES_RE.finditer(sql):
            if not m.group(0).startswith("'"):
                start = m.end()
                break
        if start is None:
            return sql
        # Span of the tuple list: "( ... ) [, ( ... )]*" at depth 0.
        i, n, depth, end = start, len(sql), 0, start
        expect_tuple = True
        while i < n:
            ch = sql[i]
            if ch == "'":
                j = i + 1
                while j < n:
                    if sql[j] == "'":
                        if j + 1 < n and sql[j + 1] == "'":
                            j += 2
                            continue
                        break
                    j += 1
                i = j + 1
                continue
            if depth == 0:
                if ch.isspace():
                    i += 1
                    continue
                if ch == '(' and expect_tuple:
                    depth, expect_tuple = 1, False
                elif ch == ',' and not expect_tuple:
                    expect_tuple = True
                else:
                    break
            elif ch == '(':
                depth += 1
            elif ch == ')':
                depth -= 1
                if depth == 0:
                    end = i + 1
            i += 1
        if end == start:
            return sql

        def repl(m: 're.Match') -> str:
            if m.group('str') is not None:
                return m.group('str')
            name = m.group('id')
            if context.has_variable(name):
                return self._sql_literal(context.get_variable(name))
            return name

        return sql[:start] + self._BARE_RE.sub(repl, sql[start:end]) + sql[end:]

    @staticmethod
    def _sql_literal(value: Any) -> str:
        """Render a value as a SQL literal (strings escaped)."""
        if value is None:
            return 'NULL'
        if isinstance(value, bool):
            return 'TRUE' if value else 'FALSE'
        if isinstance(value, (int, float)):
            return repr(value)
        return "'" + str(value).replace("'", "''") + "'"

    def _execute_if(
        self,
        stmt: PLSQLStatement,
        context: ExecutionContext
    ) -> None:
        """Execute IF statement."""
        condition_result = self._evaluate_condition(stmt.condition, context)

        if condition_result:
            for body_stmt in stmt.body:
                self._execute_statement(body_stmt, context)
        elif stmt.else_body:
            for else_stmt in stmt.else_body:
                self._execute_statement(else_stmt, context)

    def _execute_while(
        self,
        stmt: PLSQLStatement,
        context: ExecutionContext
    ) -> None:
        """Execute WHILE loop."""
        while self._evaluate_condition(stmt.condition, context):
            context.check_iteration_limit()

            try:
                for body_stmt in stmt.body:
                    self._execute_statement(body_stmt, context)
            except BreakException:
                break
            except ContinueException:
                continue

    def _execute_for(
        self,
        stmt: PLSQLStatement,
        context: ExecutionContext
    ) -> None:
        """Execute FOR loop."""
        context.push_scope()
        try:
            for i in range(stmt.loop_start, stmt.loop_end + 1):
                context.check_iteration_limit()
                context.declare_variable(stmt.loop_var, i)  # AUD33-9: loop-scoped

                try:
                    for body_stmt in stmt.body:
                        self._execute_statement(body_stmt, context)
                except BreakException:
                    break
                except ContinueException:
                    continue
        finally:
            context.pop_scope()

    def _execute_loop(
        self,
        stmt: PLSQLStatement,
        context: ExecutionContext
    ) -> None:
        """Execute simple LOOP."""
        while True:
            context.check_iteration_limit()

            try:
                for body_stmt in stmt.body:
                    self._execute_statement(body_stmt, context)
            except BreakException:
                break
            except ContinueException:
                continue

    def _execute_return(
        self,
        stmt: PLSQLStatement,
        context: ExecutionContext
    ) -> None:
        """Execute RETURN statement."""
        value = None
        if stmt.expression:
            value = self._evaluate_expression(stmt.expression, context)
        raise ReturnException(value)

    def _execute_raise(
        self,
        stmt: PLSQLStatement,
        context: ExecutionContext
    ) -> None:
        """Execute RAISE statement (bare RAISE; re-raises the handled exception)."""
        if stmt.target == 'RAISE_APPLICATION_ERROR':
            args = [a for a in self._split_args(stmt.expression or '') if a.strip()]
            if len(args) not in (2, 3):
                raise PLSQLException(
                    'OTHERS', 'RAISE_APPLICATION_ERROR takes (code, message[, keep_errors])')
            code = self._evaluate_expression(args[0], context)
            if isinstance(code, bool) or not isinstance(code, int):
                raise PLSQLException('OTHERS', f"RAISE_APPLICATION_ERROR code must be an integer, got {code!r}")
            if not -20999 <= code <= -20000:
                raise PLSQLException(
                    'OTHERS', f"ORA-21000: error number argument to raise_application_error "
                              f"of {code} is out of range (must be -20000..-20999)")
            msg = self._evaluate_expression(args[1], context)
            raise PLSQLApplicationError(code, "" if msg is None else str(msg))
        if stmt.target is None:
            if context.current_exception is None:
                raise PLSQLException('OTHERS', 'RAISE; used outside an exception handler')
            raise context.current_exception
        message = ""
        if stmt.expression:
            message = self._evaluate_expression(stmt.expression, context)
        raise PLSQLException(stmt.target, str(message))

    def _execute_call(
        self,
        stmt: PLSQLStatement,
        context: ExecutionContext
    ) -> None:
        """Execute CALL statement through the context's call handler."""
        if context.call_handler is None:
            raise PLSQLException(
                'OTHERS', f"CALL {stmt.target}: procedure calls are not available here")
        texts = [a.strip() for a in self._split_args(stmt.expression or '') if a.strip()]
        args = [self._evaluate_expression(a, context) for a in texts]
        result = context.call_handler(stmt.target, args)
        # OUT / IN OUT parameters bound positionally come back as {index: value}.
        for idx, (value, out_only) in (getattr(result, 'positional_out', None) or {}).items():
            target = texts[idx]
            if not re.fullmatch(r'[A-Za-z_]\w*', target) or not context.has_variable(target):
                if not out_only:
                    continue  # IN OUT given an expression: value is not written back
                raise PLSQLException(
                    'OTHERS', f"CALL {stmt.target}: OUT argument {idx + 1} must be a variable, got {target!r}")
            context.set_variable(target, check_value(value))

    def _execute_exit(
        self,
        stmt: PLSQLStatement,
        context: ExecutionContext
    ) -> None:
        """Execute EXIT / CONTINUE [WHEN cond]."""
        if stmt.condition is None or self._evaluate_condition(stmt.condition, context):
            raise (BreakException() if stmt.statement_type == StatementType.EXIT
                   else ContinueException())

    def _evaluate_expression(
        self,
        expr: str,
        context: ExecutionContext
    ) -> Any:
        """Evaluate an expression (PLSQL-DEPTH / PLSQL-ARITH).

        Tokenizer plus shunting-yard parser and an RPN evaluator, both with
        explicit stacks: no Python recursion for any expression shape.
        Precedence (low to high): OR, AND, NOT, comparisons / IS [NOT] NULL,
        ``||``, ``+ -``, ``* /``, unary ``+ -``. Any NULL operand makes an
        arithmetic, ``||`` or comparison result NULL; AND/OR/NOT use 3VL.
        Nesting deeper than MAX_EXPR_NESTING raises ValueError; a malformed
        expression raises PLSQLSyntaxError (AUD33-7: it used to evaluate
        to NULL, so e.g. IF x BETWEEN ... silently took the ELSE branch).
        """
        if not expr or not expr.strip():
            return None
        check_expression_nesting(expr)
        rpn = _compile_expression(expr)
        if rpn is None:
            raise PLSQLSyntaxError(
                f"Unsupported or malformed PL/SQL expression: {expr[:80]!r}")
        return self._run_rpn(rpn, context)

    def _run_rpn(self, rpn: List[Tuple[str, Any]], context: ExecutionContext) -> Any:
        """Evaluate a compiled RPN program with a value stack."""
        stack: List[Any] = []
        pc, end = 0, len(rpn)
        while pc < end:
            kind, val = rpn[pc]
            pc += 1
            if kind in ('jf', 'jt'):
                # FALSE AND x -> FALSE, TRUE OR x -> TRUE without evaluating
                # x; a NULL left operand evaluates x (3VL).
                v = stack[-1]
                if v is not None and bool(v) == (kind == 'jt'):
                    stack[-1] = kind == 'jt'
                    pc = val
                continue
            if kind == 'lit':
                stack.append(val)
            elif kind == 'id':
                stack.append(self._lookup_identifier(val, context))
            elif kind == 'call':
                name, argc = val
                args = stack[len(stack) - argc:] if argc else []
                del stack[len(stack) - argc:]
                stack.append(self._call_function(name, args, context))
            elif kind == 'un':
                v = stack.pop()
                if val == 'NOT':
                    stack.append(None if v is None else not bool(v))
                elif val == 'ISNULL':
                    stack.append(v is None)
                elif val == 'ISNOTNULL':
                    stack.append(v is not None)
                else:
                    stack.append(None if v is None else (-_numeric_operand(v) if val == '-' else +_numeric_operand(v)))
            else:
                right = stack.pop()
                left = stack.pop()
                stack.append(_apply_binary(val, left, right, self._concat_str))
        return stack[-1] if stack else None

    @staticmethod
    def _lookup_identifier(name: str, context: ExecutionContext) -> Any:
        """Variable, NEW.col / OLD.col, else NULL."""
        if context.has_variable(name):
            return context.get_variable(name)
        upper = name.upper()
        if upper in ('SQLERRM', 'SQLCODE'):
            # AUD33-17: current handler's error; never echo non-PL/SQL text.
            e = context.current_exception
            if e is None:
                raise PLSQLException('OTHERS', f'{upper} used outside an exception handler')
            if upper == 'SQLERRM':
                if isinstance(e, PLSQLException):
                    return str(e)
                if isinstance(e, ZeroDivisionError):
                    return 'ZERO_DIVIDE'
                return 'OTHERS: ' + type(e).__name__
            if isinstance(e, PLSQLApplicationError):
                return e.code
            if isinstance(e, PLSQLException):
                return {'NO_DATA_FOUND': 100, 'ZERO_DIVIDE': -1476}.get(e.name, 1)
            if isinstance(e, ZeroDivisionError):
                return -1476
            return -1
        for prefix in ('NEW', 'OLD'):
            if upper.startswith(prefix + '.') and context.has_variable(prefix):
                row = context.get_variable(prefix)
                if isinstance(row, dict):
                    return row.get(name[4:])
        return None

    def _call_function(self, name: str, args: List[Any], context: ExecutionContext) -> Any:
        """Builtins, then user-defined functions, then SQL built-ins.

        AUD33-8 r6: the name is resolved first. The builtin type rules (numeric
        operands, comparison rule, no bool, TypeError -> VALUE_ERROR) apply only
        to builtins; a UDF's arguments are typed by its own declaration
        (validate_value) and its errors keep the UDF mapping (AUD33-16).
        """
        func_name = name.upper()
        if func_name not in context.functions:
            db = context.db_executor
            if db is not None and hasattr(db, 'udf_call') and \
                    getattr(db._registry, 'functions', None) is not None and any(
                        f.name.lower() == name.lower()
                        for f in db._registry.functions.get_functions()):
                return check_value(db.udf_call(name, args))
        if func_name in _NUMERIC_FUNCS:
            for a in args:
                if a is not None:
                    _numeric_operand(a)
        elif func_name in ('GREATEST', 'LEAST', 'NULLIF'):
            # AUD33-8 r4/r5: these compare their arguments, so the comparison rule applies.
            vals = [a for a in args if a is not None]
            for x, y in zip(vals, vals[1:]):
                _check_operand_types('<' if func_name != 'NULLIF' else '=', x, y)
        elif func_name not in _BOOL_OK_FUNCS:
            # AUD33-8 r5: bool is not a number or a string for any other builtin
            # (SUBSTR('abc', TRUE, 1), LENGTH(TRUE), ...).
            for a in args:
                if isinstance(a, bool):
                    raise PLSQLException('VALUE_ERROR', f"{func_name} does not accept bool")
        try:
            if func_name in context.functions:
                return check_value(context.functions[func_name](*args))
            from services.data_plane.optional.query.functions import FunctionRegistry
            if FunctionRegistry.exists(func_name):
                return check_value(FunctionRegistry.evaluate(func_name, *args))
        except TypeError:
            # AUD33-8 r5: a type mismatch inside a builtin is a PL/SQL VALUE_ERROR
            # (catchable by WHEN VALUE_ERROR); types only, never values.
            raise PLSQLException('VALUE_ERROR', f"{func_name}: argument type mismatch") from None
        raise PLSQLException('OTHERS', f"Unknown function: {name}")

    def _evaluate_condition(
        self,
        condition: str,
        context: ExecutionContext
    ) -> bool:
        """Evaluate an IF / ELSIF / WHILE / EXIT WHEN condition.

        The whole condition goes through the expression parser (one
        evaluation path, SQL 3VL); NULL (UNKNOWN) counts as false.
        """
        if not condition or not condition.strip():
            return False
        return bool(self._evaluate_expression(condition, context))

    def _interpolate_variables(
        self,
        sql: str,
        context: ExecutionContext
    ) -> str:
        """Replace ``:var``, ``NEW.col`` and ``OLD.col`` with SQL literals.

        Quoted string literals are left untouched; string values are escaped
        (``'`` doubled) so a value can never change the statement's structure.
        """
        def literal(value: Any) -> str:
            if value is None:
                return 'NULL'
            if isinstance(value, bool):
                return 'TRUE' if value else 'FALSE'
            if isinstance(value, (int, float)):
                return repr(value)
            return "'" + str(value).replace("'", "''") + "'"

        def replace_var(match):
            if match.group('str') is not None:
                return match.group('str')
            if match.group('rowref') is not None:
                var_name = f"{match.group('rowref').upper()}__{match.group('col')}"
            elif match.group('rowvar') is not None:
                var_name = match.group('rowvar')
            else:
                var_name = match.group('var')
            if context.has_variable(var_name):
                return literal(context.get_variable(var_name))
            return match.group(0)

        pattern = (r"(?P<str>'(?:[^']|'')*')"
                   r"|\b(?P<rowref>NEW|OLD)\.(?P<col>\w+)"
                   r"|\b(?P<rowvar>(?:NEW|OLD)__\w+)\b"
                   r"|(?<![:\w]):(?P<var>\w+)")
        return re.sub(pattern, replace_var, sql, flags=re.IGNORECASE)

    @staticmethod
    def _concat_str(value: Any) -> str:
        """Render a value for ``||`` (booleans as TRUE/FALSE)."""
        if isinstance(value, bool):
            return 'TRUE' if value else 'FALSE'
        return str(value)

    @staticmethod
    def _split_concat(expr: str) -> List[str]:
        """Split ``expr`` on top-level ``||`` (ignoring quotes and parentheses)."""
        parts: List[str] = []
        depth, start, i, quote = 0, 0, 0, None
        while i < len(expr):
            ch = expr[i]
            if quote:
                if ch == quote:
                    if i + 1 < len(expr) and expr[i + 1] == quote:
                        i += 1
                    else:
                        quote = None
            elif ch in ("'", '"'):
                quote = ch
            elif ch == '(':
                depth += 1
            elif ch == ')':
                depth -= 1
            elif ch == '|' and depth == 0 and expr[i:i + 2] == '||':
                parts.append(expr[start:i].strip())
                start = i + 2
                i += 1
            i += 1
        parts.append(expr[start:].strip())
        return parts

    def _split_args(self, args_str: str) -> List[str]:
        """Split function arguments respecting parentheses and quoted strings."""
        args = []
        current = []
        depth = 0

        quote = False
        for c in args_str:
            if c == "'":
                quote = not quote
                current.append(c)
            elif quote:
                current.append(c)
            elif c == '(':
                depth += 1
                current.append(c)
            elif c == ')':
                depth -= 1
                current.append(c)
            elif c == ',' and depth == 0:
                args.append(''.join(current).strip())
                current = []
            else:
                current.append(c)

        if current:
            args.append(''.join(current).strip())

        return args
