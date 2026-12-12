"""
Check Constraints - Phase 13

Implements column-level and table-level CHECK constraints.
"""

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Callable, Union
import threading
import re
import operator

from .interface import (
    validate_column_list, validate_constraint_name,
    Constraint,
    ConstraintType,
    ConstraintViolation,
)


@dataclass
class CheckConstraint(Constraint):
    """
    Check constraint definition.

    Example:
        CHECK (age >= 0 AND age <= 150)
        CHECK (end_date > start_date)
    """
    # The check expression as string (for display/storage)
    expression: str = ""

    # Compiled expression function
    check_fn: Optional[Callable[[Dict[str, Any]], bool]] = None

    def __post_init__(self):
        self.constraint_type = ConstraintType.CHECK


_TOKEN_RE = re.compile(r"""
    \s*(?:
      (?P<num>\d+\.\d*|\.\d+|\d+)
    | (?P<str>'(?:[^']|'')*')
    | (?P<qid>"(?:[^"]|"")*")
    | (?P<op><=|>=|<>|!=|==|=|<|>|\+|-|\*|/|%|\(|\)|,)
    | (?P<ident>[^\W\d]\w*)
    )""", re.VERBOSE)

_KEYWORDS = {'AND', 'OR', 'NOT', 'IS', 'NULL', 'IN', 'BETWEEN', 'LIKE',
             'TRUE', 'FALSE'}

# Maximum nesting depth of a CHECK expression (parentheses, NOT, unary
# signs, function calls).  Deeper input is rejected with ValueError instead
# of overflowing the Python stack.
MAX_CHECK_DEPTH = 64


def _check_identifier(name: str) -> str:
    """Reject identifiers that could reach Python internals (dunders)."""
    if not name or name.startswith('__') or name.endswith('__'):
        raise ValueError(f"Invalid identifier {name!r} in CHECK expression")
    return name


class CheckEvaluationError(ValueError):
    """A CHECK expression could not be evaluated for a row (e.g. 1/0).

    Semantics: like PostgreSQL, a runtime error inside a CHECK rejects the
    write rather than counting as UNKNOWN; validate() reports it as a
    violation naming the CHECK.
    """


def _truth(v: Any) -> Optional[bool]:
    """Map a value to SQL three-valued truth (None = UNKNOWN)."""
    return None if v is None else bool(v)


class CheckExpressionParser:
    """
    Parses CHECK constraint expressions with a tokenizer and recursive-descent
    parser; evaluates them with SQL three-valued logic (None = UNKNOWN).

    Precedence (low to high): OR, AND, NOT, predicates (comparison, IS [NOT]
    NULL, [NOT] IN, [NOT] BETWEEN, [NOT] LIKE), + -, * / %, unary minus.
    Functions: LENGTH, LEN, UPPER, LOWER, ABS, COALESCE, TRIM, LTRIM, RTRIM.
    """

    OPERATORS = {
        '=': operator.eq, '==': operator.eq, '!=': operator.ne,
        '<>': operator.ne, '<': operator.lt, '>': operator.gt,
        '<=': operator.le, '>=': operator.ge, '+': operator.add,
        '-': operator.sub, '*': operator.mul, '/': operator.truediv,
        '%': operator.mod,
    }

    def __init__(self):
        self._functions = {
            'LENGTH': lambda x: len(x) if x is not None else None,
            'LEN': lambda x: len(x) if x is not None else None,
            'UPPER': lambda x: x.upper() if isinstance(x, str) else x,
            'LOWER': lambda x: x.lower() if isinstance(x, str) else x,
            'ABS': lambda x: abs(x) if x is not None else None,
            'COALESCE': self._coalesce,
            'TRIM': lambda x: x.strip() if isinstance(x, str) else x,
            'LTRIM': lambda x: x.lstrip() if isinstance(x, str) else x,
            'RTRIM': lambda x: x.rstrip() if isinstance(x, str) else x,
        }

    @staticmethod
    def _coalesce(*args):
        for a in args:
            if a is not None:
                return a
        return None

    # ---- tokenizer -------------------------------------------------------

    def _tokenize(self, expr: str) -> List[tuple]:
        toks: List[tuple] = []
        pos = 0
        expr = expr.rstrip()
        while pos < len(expr):
            m = _TOKEN_RE.match(expr, pos)
            if not m or m.end() == pos:
                raise ValueError(f"Unexpected character at {pos}: {expr[pos:]!r}")
            pos = m.end()
            if m.group('num') is not None:
                t = m.group('num')
                toks.append(('val', float(t) if '.' in t else int(t)))
            elif m.group('str') is not None:
                s = m.group('str')
                q = s[0]
                toks.append(('val', s[1:-1].replace(q + q, q)))
            elif m.group('qid') is not None:
                # SQL: double quotes delimit an identifier, not a string.
                name = m.group('qid')[1:-1].replace('""', '"')
                toks.append(('id', _check_identifier(name)))
            elif m.group('op') is not None:
                toks.append(('op', m.group('op')))
            else:
                word = m.group('ident')
                up = word.upper()
                if up in _KEYWORDS:
                    toks.append(('kw', up))
                elif not word.isidentifier():
                    raise ValueError(f"Invalid identifier {word!r} in CHECK expression")
                else:
                    toks.append(('id', _check_identifier(word)))
        return toks

    def _peek(self, kind: str, value: Any = None, off: int = 0) -> bool:
        i = self._pos + off
        if i >= len(self._toks):
            return False
        k, v = self._toks[i]
        return k == kind and (value is None or v == value)

    def _accept(self, kind: str, value: Any = None) -> bool:
        if self._peek(kind, value):
            self._pos += 1
            return True
        return False

    def _expect(self, kind: str, value: Any = None) -> None:
        if not self._accept(kind, value):
            got = self._toks[self._pos] if self._pos < len(self._toks) else 'end'
            raise ValueError(f"Expected {value or kind}, got {got}")

    # ---- grammar ---------------------------------------------------------

    def parse(self, expression: str) -> Callable[[Dict[str, Any]], Optional[bool]]:
        """
        Parse a CHECK expression and return a validation function.

        Args:
            expression: SQL-like CHECK expression

        Returns:
            Function returning True, False, or None (UNKNOWN; a CHECK passes on it)

        Raises:
            ValueError: On a syntax error or unknown function.
        """
        self._toks = self._tokenize(expression)
        self.columns: set = set()
        self._pos = 0
        self._depth = 0
        if not self._toks:
            raise ValueError("Empty CHECK expression")
        fn = self._parse_or()
        if self._pos != len(self._toks):
            raise ValueError(f"Unexpected token {self._toks[self._pos]}")
        return lambda row, f=fn: _truth(f(row))

    def _enter(self) -> None:
        self._depth += 1
        if self._depth > MAX_CHECK_DEPTH:
            raise ValueError(
                f"CHECK expression nested too deeply (limit {MAX_CHECK_DEPTH})")

    def _parse_or(self) -> Callable:
        self._enter()
        try:
            return self._parse_or_inner()
        finally:
            self._depth -= 1

    def _parse_or_inner(self) -> Callable:
        fns = [self._parse_and()]
        while self._accept('kw', 'OR'):
            fns.append(self._parse_and())
        if len(fns) == 1:
            return fns[0]

        def _or(row):
            unknown = False
            for f in fns:
                v = _truth(f(row))
                if v is None:
                    unknown = True
                elif v:
                    return True
            return None if unknown else False
        return _or

    def _parse_and(self) -> Callable:
        fns = [self._parse_not()]
        while self._accept('kw', 'AND'):
            fns.append(self._parse_not())
        if len(fns) == 1:
            return fns[0]

        def _and(row):
            unknown = False
            for f in fns:
                v = _truth(f(row))
                if v is None:
                    unknown = True
                elif not v:
                    return False
            return None if unknown else True
        return _and

    def _parse_not(self) -> Callable:
        self._enter()
        try:
            return self._parse_not_inner()
        finally:
            self._depth -= 1

    def _parse_not_inner(self) -> Callable:
        if self._accept('kw', 'NOT'):
            f = self._parse_not()

            def _not(row):
                v = _truth(f(row))
                return None if v is None else not v
            return _not
        return self._parse_predicate()

    def _parse_predicate(self) -> Callable:
        left = self._parse_additive()

        if self._peek('op') and self._toks[self._pos][1] in (
                '=', '==', '!=', '<>', '<', '>', '<=', '>='):
            op = self.OPERATORS[self._toks[self._pos][1]]
            self._pos += 1
            right = self._parse_additive()
            return lambda row: self._safe_compare(left(row), right(row), op)

        if self._accept('kw', 'IS'):
            neg = self._accept('kw', 'NOT')
            self._expect('kw', 'NULL')
            return lambda row: (left(row) is not None) if neg else (left(row) is None)

        neg = False
        if self._peek('kw', 'NOT') and any(
                self._peek('kw', k, 1) for k in ('IN', 'BETWEEN', 'LIKE')):
            self._pos += 1
            neg = True

        def _negate(f):
            if not neg:
                return f

            def g(row):
                v = f(row)
                return None if v is None else not v
            return g

        if self._accept('kw', 'IN'):
            self._expect('op', '(')
            items = [self._parse_additive()]
            while self._accept('op', ','):
                items.append(self._parse_additive())
            self._expect('op', ')')

            def _in(row):
                v = left(row)
                if v is None:
                    return None
                unknown = False
                for it in items:
                    r = self._safe_compare(v, it(row), operator.eq)
                    if r is None:
                        unknown = True
                    elif r:
                        return True
                return None if unknown else False
            return _negate(_in)

        if self._accept('kw', 'BETWEEN'):
            low = self._parse_additive()
            self._expect('kw', 'AND')
            high = self._parse_additive()

            def _between(row):
                v = left(row)
                a = self._safe_compare(v, low(row), operator.ge)
                b = self._safe_compare(v, high(row), operator.le)
                if a is False or b is False:
                    return False
                if a is None or b is None:
                    return None
                return True
            return _negate(_between)

        if self._accept('kw', 'LIKE'):
            pat = self._parse_additive()

            def _like(row):
                v, p = left(row), pat(row)
                if v is None or p is None:
                    return None
                rx = ''.join('.*' if c == '%' else '.' if c == '_' else re.escape(c)
                             for c in str(p))
                return re.fullmatch(rx, str(v), re.IGNORECASE | re.DOTALL) is not None
            return _negate(_like)

        if neg:
            raise ValueError("Expected IN, BETWEEN or LIKE after NOT")
        return left

    def _arith(self, sub: Callable, ops: tuple) -> Callable:
        left = sub()
        while self._peek('op') and self._toks[self._pos][1] in ops:
            op = self.OPERATORS[self._toks[self._pos][1]]
            self._pos += 1
            right = sub()

            def node(row, l=left, r=right, op=op):
                a, b = l(row), r(row)
                if a is None or b is None:
                    return None
                try:
                    return op(a, b)
                except ZeroDivisionError:
                    # SQL raises on division by zero; it is not UNKNOWN.
                    raise CheckEvaluationError("division by zero")
            left = node
        return left

    def _parse_additive(self) -> Callable:
        return self._arith(self._parse_multiplicative, ('+', '-'))

    def _parse_multiplicative(self) -> Callable:
        return self._arith(self._parse_unary, ('*', '/', '%'))

    def _parse_unary(self) -> Callable:
        self._enter()
        try:
            return self._parse_unary_inner()
        finally:
            self._depth -= 1

    def _parse_unary_inner(self) -> Callable:
        if self._accept('op', '-'):
            f = self._parse_unary()
            return lambda row: None if f(row) is None else -f(row)
        if self._accept('op', '+'):
            return self._parse_unary()
        return self._parse_primary()

    def _parse_primary(self) -> Callable:
        if self._pos >= len(self._toks):
            raise ValueError("Unexpected end of expression")
        kind, val = self._toks[self._pos]
        if kind == 'val':
            self._pos += 1
            return lambda row, v=val: v
        if kind == 'kw' and val in ('NULL', 'TRUE', 'FALSE'):
            self._pos += 1
            lit = {'NULL': None, 'TRUE': True, 'FALSE': False}[val]
            return lambda row, v=lit: v
        if self._accept('op', '('):
            f = self._parse_or()
            self._expect('op', ')')
            return f
        if kind == 'id':
            self._pos += 1
            if self._accept('op', '('):
                name = val.upper()
                if name not in self._functions:
                    raise ValueError(f"Unknown function '{val}'")
                args: List[Callable] = []
                if not self._accept('op', ')'):
                    args.append(self._parse_or())
                    while self._accept('op', ','):
                        args.append(self._parse_or())
                    self._expect('op', ')')
                fn = self._functions[name]
                return lambda row, f=fn, a=args: f(*[x(row) for x in a])
            self.columns.add(val)
            return lambda row, c=val: row.get(c)
        raise ValueError(f"Unexpected token {val!r} in CHECK expression")

    def _safe_compare(self, left: Any, right: Any, op: Callable) -> Optional[bool]:
        """Compare two values; NULL operands give UNKNOWN (None)."""
        if left is None or right is None:
            return None
        try:
            return bool(op(left, right))
        except TypeError:
            return False


class CheckConstraintManager:
    """
    Manages CHECK constraints for all tables.

    Supports:
    - Column-level and table-level constraints
    - Complex expressions with AND, OR, NOT
    - Built-in functions
    - Named constraints
    """

    def __init__(self, schema_source: Optional[Callable[[str], Optional[List[str]]]] = None):
        self._constraints: Dict[str, Dict[str, CheckConstraint]] = {}
        self._parser = CheckExpressionParser()
        self._lock = threading.RLock()
        self._schema_source = schema_source

    def set_schema_source(self, source: Optional[Callable[[str], Optional[List[str]]]]) -> None:
        """Set a callable mapping table name -> column names (None = unknown, skip check)."""
        self._schema_source = source

    def add_check(self, check: CheckConstraint) -> None:
        """
        Add a CHECK constraint.

        Args:
            check: Check constraint to add

        Raises:
            ValueError: If constraint is invalid or duplicate
        """
        validate_constraint_name(check.name)
        validate_constraint_name(check.table_name, "table name")
        validate_column_list(check.columns, allow_empty=True)
        if not isinstance(check.expression, str):
            raise TypeError("CHECK expression must be a string")
        if check.check_fn is not None and not callable(check.check_fn):
            raise TypeError("check_fn must be callable")
        if not check.expression and not check.check_fn:
            raise ValueError("Check constraint must have expression or check_fn")

        # Compile expression if needed
        if check.expression and not check.check_fn:
            with self._lock:
                try:
                    check.check_fn = self._parser.parse(check.expression)
                except Exception as e:
                    raise ValueError(f"Invalid CHECK expression: {e}")
                referenced = set(self._parser.columns)
            cols = self._schema_source(check.table_name) if self._schema_source else None
            if cols is not None:
                unknown = sorted(referenced - set(cols))
                if unknown:
                    raise ValueError(
                        f"CHECK constraint '{check.name}' references unknown column(s) "
                        f"{unknown} on table '{check.table_name}'")

        with self._lock:
            if check.table_name not in self._constraints:
                self._constraints[check.table_name] = {}

            if check.name in self._constraints[check.table_name]:
                raise ValueError(
                    f"Constraint '{check.name}' already exists on table '{check.table_name}'"
                )

            self._constraints[check.table_name][check.name] = check

    def remove_check(self, table_name: str, constraint_name: str) -> bool:
        """Remove a CHECK constraint."""
        with self._lock:
            if table_name not in self._constraints:
                return False
            if constraint_name not in self._constraints[table_name]:
                return False

            del self._constraints[table_name][constraint_name]
            return True

    def get_checks(self, table_name: str) -> List[CheckConstraint]:
        """Get all CHECK constraints for a table."""
        with self._lock:
            if table_name not in self._constraints:
                return []
            return list(self._constraints[table_name].values())

    def validate(
        self,
        table_name: str,
        row: Dict[str, Any]
    ) -> List[ConstraintViolation]:
        """
        Validate a row against CHECK constraints.

        Args:
            table_name: Name of the table
            row: Row data to validate

        Returns:
            List of violations (empty if valid)
        """
        violations = []

        with self._lock:
            checks = self._constraints.get(table_name, {})

            for check in checks.values():
                if not check.enabled:
                    continue

                try:
                    # SQL: a CHECK fails only when it is FALSE; UNKNOWN (None) passes.
                    result = check.check_fn(row) if check.check_fn else True
                    if result is not None and not result:
                        violations.append(ConstraintViolation(
                            constraint_name=check.name,
                            constraint_type=ConstraintType.CHECK,
                            table_name=table_name,
                            column_name=", ".join(check.columns) if check.columns else None,
                            message=f"Check constraint '{check.name}' violated",
                            violating_value=row,
                            details={
                                "expression": check.expression,
                            }
                        ))
                except Exception as e:
                    violations.append(ConstraintViolation(
                        constraint_name=check.name,
                        constraint_type=ConstraintType.CHECK,
                        table_name=table_name,
                        column_name=None,
                        message=(f"Error evaluating check '{check.name}': "
                                 f"{e if isinstance(e, CheckEvaluationError) else type(e).__name__}"),
                        violating_value=row,
                    ))

        return violations

    def get_all_constraints(self) -> Dict[str, List[CheckConstraint]]:
        """Get all CHECK constraints."""
        with self._lock:
            return {
                table: list(checks.values())
                for table, checks in self._constraints.items()
            }
