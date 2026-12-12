"""
Trigger Implementation - Phase 14

Implements database triggers (BEFORE/AFTER INSERT/UPDATE/DELETE).
"""

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Callable, Tuple, Set
import threading
from enum import Enum
import re

# AUD33-1: rewrite NEW.x / OLD.x to NEW__x / OLD__x outside single-quoted
# literals only ('' is an escaped quote inside a literal).
_ROWREF_RE = re.compile(r"(?P<str>'(?:[^']|'')*')|\b(?P<p>NEW|OLD)\.(?P<c>\w+)",
                        re.IGNORECASE)


def _rewrite_rowrefs(body: str) -> str:
    """Rewrite row references in a trigger body, leaving string literals intact."""
    return _ROWREF_RE.sub(lambda m: m.group('str') if m.group('str') is not None
                          else f"{m.group('p').upper()}__{m.group('c')}", body)

from .plsql_parser import check_expression_nesting, depth_guarded
from .interface import (
    ITriggerManager,
    TriggerTiming,
    TriggerEvent,
    TriggerLevel,
    TriggerInfo,
)



class TriggerConditionError(ValueError):
    """A trigger WHEN condition could not be parsed (raised at registration)."""


_COND_TOKEN = None


def _tokenize_condition(text: str) -> List[Tuple[str, Any]]:
    """Split a WHEN condition into (kind, value) tokens."""
    import re
    global _COND_TOKEN
    if _COND_TOKEN is None:
        _COND_TOKEN = re.compile(
            r"\s*(?:(?P<num>\d+\.\d*|\.\d+|\d+)"
            r"|(?P<str>'(?:[^']|'')*')"
            r"|(?P<ref>(?:NEW|OLD)\s*\.\s*[A-Za-z_]\w*)"
            r"|(?P<word>[A-Za-z_]\w*)"
            r"|(?P<op><=|>=|<>|!=|==|=|<|>|\(|\)|,|\+|-|\*|/))", re.IGNORECASE)
    tokens: List[Tuple[str, Any]] = []
    pos, text = 0, text.rstrip()
    while pos < len(text):
        m = _COND_TOKEN.match(text, pos)
        if not m or m.end() == pos:
            raise TriggerConditionError(
                f"Invalid trigger condition near {text[pos:pos + 15]!r}")
        pos = m.end()
        if m.group('num') is not None:
            v = m.group('num')
            tokens.append(('lit', float(v) if '.' in v else int(v)))
        elif m.group('str') is not None:
            tokens.append(('lit', m.group('str')[1:-1].replace("''", "'")))
        elif m.group('ref') is not None:
            side, col = [x.strip() for x in m.group('ref').split('.', 1)]
            tokens.append(('ref', (side.upper(), col)))
        elif m.group('word') is not None:
            w = m.group('word').upper()
            if w in ('NULL', 'TRUE', 'FALSE'):
                tokens.append(('lit', {'NULL': None, 'TRUE': True, 'FALSE': False}[w]))
            elif w in ('AND', 'OR', 'NOT', 'IS', 'IN'):
                tokens.append(('kw', w))
            else:
                raise TriggerConditionError(
                    f"Unknown identifier {m.group('word')!r} in trigger condition "
                    f"(use NEW.col / OLD.col)")
        else:
            tokens.append(('op', m.group('op')))
    return tokens


def _cmp(op: str, a: Any, b: Any) -> Optional[bool]:
    if a is None or b is None:
        return None  # SQL: comparison with NULL is UNKNOWN
    try:
        if op in ('=', '=='):
            return a == b
        if op in ('!=', '<>'):
            return a != b
        if op == '<':
            return a < b
        if op == '<=':
            return a <= b
        if op == '>':
            return a > b
        return a >= b
    except TypeError:
        return None


def _arith(op: str, a: Any, b: Any) -> Any:
    if a is None or b is None:
        return None
    try:
        if op == '+':
            return a + b
        if op == '-':
            return a - b
        if op == '*':
            return a * b
        if b == 0:
            raise ZeroDivisionError('division by zero')
        return a / b
    except TypeError:
        return None


@depth_guarded
def compile_trigger_condition(text: str) -> Callable[[Dict[str, Any], Dict[str, Any]], Optional[bool]]:
    """Parse a SQL-style WHEN condition into a closure ``fn(new_row, old_row)``.

    Supports NEW.col / OLD.col, numeric/string/NULL/TRUE/FALSE literals
    (``''`` escapes a quote), = == != <> < <= > >=, + - * /, IS [NOT] NULL,
    [NOT] IN (...), AND/OR/NOT with SQL three-valued logic, and parentheses.
    The result is True, False or None (UNKNOWN); a trigger fires only on True.
    Pure recursive-descent interpreter: no Python eval()/compile().

    Raises:
        TriggerConditionError: if the text is empty or malformed.
    """
    if not isinstance(text, str) or not text.strip():
        raise TriggerConditionError("Trigger condition must be a non-empty string")
    check_expression_nesting(text)  # same counter as PL/SQL expressions
    toks = _tokenize_condition(text)
    pos = [0]

    def peek(kind: str, val: Any = None) -> bool:
        if pos[0] >= len(toks):
            return False
        k, v = toks[pos[0]]
        return k == kind and (val is None or v == val)

    def take(kind: str, val: Any = None) -> Any:
        if not peek(kind, val):
            got = toks[pos[0]][1] if pos[0] < len(toks) else 'end of condition'
            raise TriggerConditionError(
                f"Invalid trigger condition {text!r}: expected {val or kind}, got {got!r}")
        pos[0] += 1
        return toks[pos[0] - 1][1]

    def p_or():
        parts = [p_and()]
        while peek('kw', 'OR'):
            take('kw')
            parts.append(p_and())
        if len(parts) == 1:
            return parts[0]

        def f(n, o):
            res: Optional[bool] = False
            for p in parts:
                v = p(n, o)
                if v is True:
                    return True
                if v is None:
                    res = None
            return res
        return f

    def p_and():
        parts = [p_not()]
        while peek('kw', 'AND'):
            take('kw')
            parts.append(p_not())
        if len(parts) == 1:
            return parts[0]

        def f(n, o):
            res: Optional[bool] = True
            for p in parts:
                v = p(n, o)
                if v is False:
                    return False
                if v is None:
                    res = None
            return res
        return f

    def p_not():
        if peek('kw', 'NOT'):
            take('kw')
            inner = p_not()

            def f(n, o):
                v = inner(n, o)
                return None if v is None else not v
            return f
        return p_cmp()

    def p_cmp():
        left = p_add()
        if peek('kw', 'IS'):
            take('kw')
            neg = peek('kw', 'NOT')
            if neg:
                take('kw')
            if not peek('lit', None) or toks[pos[0]][1] is not None:
                raise TriggerConditionError(f"Invalid trigger condition {text!r}: IS expects NULL")
            take('lit')
            return lambda n, o: (left(n, o) is not None) if neg else (left(n, o) is None)
        neg = False
        if peek('kw', 'NOT') and pos[0] + 1 < len(toks) and toks[pos[0] + 1] == ('kw', 'IN'):
            take('kw')
            neg = True
        if peek('kw', 'IN'):
            take('kw')
            take('op', '(')
            items = [p_add()]
            while peek('op', ','):
                take('op')
                items.append(p_add())
            take('op', ')')

            def f(n, o):
                v = left(n, o)
                if v is None:
                    return None
                vals = [i(n, o) for i in items]
                hit = v in [x for x in vals if x is not None]
                if hit:
                    return not neg
                return None if None in vals else neg
            return f
        for op in ('=', '==', '!=', '<>', '<', '<=', '>', '>='):
            if peek('op', op):
                take('op')
                right = p_add()
                return lambda n, o: _cmp(op, left(n, o), right(n, o))
        return left

    def p_add():
        left = p_mul()
        while peek('op', '+') or peek('op', '-'):
            op = take('op')
            right = p_mul()
            left = (lambda l, r, op: lambda n, o: _arith(op, l(n, o), r(n, o)))(left, right, op)
        return left

    def p_mul():
        left = p_unary()
        while peek('op', '*') or peek('op', '/'):
            op = take('op')
            right = p_unary()
            left = (lambda l, r, op: lambda n, o: _arith(op, l(n, o), r(n, o)))(left, right, op)
        return left

    def p_unary():
        if peek('op', '-'):
            take('op')
            inner = p_unary()
            return lambda n, o: _arith('-', 0, inner(n, o))
        return p_primary()

    def p_primary():
        if peek('op', '('):
            take('op')
            inner = p_or()
            take('op', ')')
            return inner
        if peek('lit'):
            v = take('lit')
            return lambda n, o: v
        if peek('ref'):
            side, col = take('ref')
            if side == 'NEW':
                return lambda n, o: (n or {}).get(col)
            return lambda n, o: (o or {}).get(col)
        got = toks[pos[0]][1] if pos[0] < len(toks) else 'end of condition'
        raise TriggerConditionError(f"Invalid trigger condition {text!r}: unexpected {got!r}")

    fn = p_or()
    if pos[0] != len(toks):
        raise TriggerConditionError(
            f"Invalid trigger condition {text!r}: unexpected {toks[pos[0]][1]!r}")
    return fn


class TriggerRecursionError(RuntimeError):
    """A trigger re-fired itself more than ``max_recursion_depth`` times."""


@dataclass
class TriggerContext:
    """
    Context passed to trigger execution.

    Provides access to OLD and NEW row values.
    """
    event: TriggerEvent
    timing: TriggerTiming
    table_name: str
    old_row: Optional[Dict[str, Any]] = None
    new_row: Optional[Dict[str, Any]] = None
    # For statement-level triggers
    affected_rows: List[Dict[str, Any]] = field(default_factory=list)
    # User-defined context variables
    variables: Dict[str, Any] = field(default_factory=dict)
    # Control flow
    should_abort: bool = False
    abort_message: str = ""

    @property
    def OLD(self) -> Optional[Dict[str, Any]]:
        """Access OLD row (for UPDATE/DELETE)."""
        return self.old_row

    @property
    def NEW(self) -> Optional[Dict[str, Any]]:
        """Access NEW row (for INSERT/UPDATE)."""
        return self.new_row

    def set_new(self, column: str, value: Any) -> None:
        """Modify a NEW row column (for BEFORE triggers)."""
        if self.new_row is not None:
            self.new_row[column] = value

    def abort(self, message: str = "Trigger aborted operation") -> None:
        """Abort the operation (for BEFORE triggers)."""
        self.should_abort = True
        self.abort_message = message


@dataclass
class TriggerDefinition:
    """
    Complete trigger definition.

    Example:
        CREATE TRIGGER audit_log
        AFTER INSERT OR UPDATE ON users
        FOR EACH ROW
        BEGIN
            INSERT INTO audit_log VALUES (NEW.id, 'modified');
        END
    """
    name: str
    table_name: str
    timing: TriggerTiming
    events: List[TriggerEvent]
    level: TriggerLevel
    body: str = ""
    # Compiled action function
    action_fn: Optional[Callable[[TriggerContext], None]] = None
    # Metadata
    enabled: bool = True
    ordering: int = 0  # For FOLLOWS/PRECEDES
    # Condition (WHEN clause)
    condition: Optional[str] = None
    condition_fn: Optional[Callable[[TriggerContext], bool]] = None
    # Recursion control
    max_recursion_depth: int = 16
    # Compiled form of ``condition`` (set by TriggerManager.create_trigger)
    compiled_condition: Optional[Callable[..., Optional[bool]]] = field(
        default=None, repr=False, compare=False)

    def matches(self, event: TriggerEvent, timing: TriggerTiming) -> bool:
        """Check if this trigger should fire for the given event/timing."""
        return (
            self.enabled and
            event in self.events and
            self.timing == timing
        )


class TriggerExecutor:
    """
    Executes trigger actions.

    Handles:
    - OLD/NEW row access
    - Variable scoping
    - Recursion control
    - Error handling
    """

    def __init__(self, db_executor: Optional[Any] = None):
        self._db_executor = db_executor
        # trigger key -> current nesting depth (a set could never exceed one entry)
        # AUD33-3: bodies now run outside the manager lock, so the recursion
        # depth is per thread (a shared dict leaked counts across threads).
        self._tls = threading.local()
        self._max_recursion = 16


    def _stack(self) -> Dict[str, int]:
        """This thread's trigger recursion depths."""
        d = getattr(self._tls, 'd', None)
        if d is None:
            d = self._tls.d = {}
        return d
    def execute(
        self,
        trigger: TriggerDefinition,
        context: TriggerContext
    ) -> bool:
        """
        Execute a trigger.

        Args:
            trigger: Trigger definition
            context: Execution context with OLD/NEW

        Returns:
            True if execution succeeded
        """
        # Check recursion
        trigger_key = f"{trigger.name}:{context.table_name}:{context.event.value}"
        depth = self._stack().get(trigger_key, 0)
        if depth >= trigger.max_recursion_depth:
            raise TriggerRecursionError(
                f"Trigger '{trigger.name}' recursion limit ({trigger.max_recursion_depth}) "
                f"exceeded on {context.table_name}"
            )

        # Check condition
        if trigger.condition_fn and not trigger.condition_fn(context):
            return True  # Condition not met, skip but don't fail
        if trigger.condition and trigger.compiled_condition is None:
            trigger.compiled_condition = compile_trigger_condition(trigger.condition)
        if trigger.compiled_condition is not None and \
                trigger.compiled_condition(context.new_row, context.old_row) is not True:
            return True  # WHEN is FALSE/UNKNOWN: skip

        try:
            self._stack()[trigger_key] = depth + 1

            # Execute the action
            if trigger.action_fn:
                trigger.action_fn(context)
            else:
                # Parse and execute body
                self._execute_body(trigger.body, context)

            return not context.should_abort

        finally:
            if depth:
                self._stack()[trigger_key] = depth
            else:
                self._stack().pop(trigger_key, None)

    def _execute_body(self, body: str, context: TriggerContext) -> None:
        """Execute a PL/SQL trigger body.

        ``NEW.col`` / ``OLD.col`` are exposed as variables ``NEW__col`` /
        ``OLD__col``; a ``SET NEW.col = ...`` in a BEFORE trigger writes back to
        the row. ``RAISE EXCEPTION 'msg'`` aborts the operation with that message.
        """
        import re
        from services.data_plane.core.procedures.plsql_executor import (
            PLSQLExecutor, PLSQLException, ExecutionContext,
        )
        if not body or not body.strip():
            return
        code = _rewrite_rowrefs(body)
        if not code.strip().upper().startswith(('BEGIN', 'DECLARE')):
            code = f"BEGIN {code} END;"
        executor = PLSQLExecutor(self._db_executor)
        exec_ctx = ExecutionContext(db_executor=self._db_executor,
                                    functions=executor._builtins.copy())
        for prefix, row in (('NEW', context.new_row), ('OLD', context.old_row)):
            for col, val in (row or {}).items():
                exec_ctx.declare_variable(f"{prefix}__{col}", val)
        exec_ctx.declare_variable("ROW_COUNT", len(context.affected_rows or []))
        try:
            executor.execute(code, context=exec_ctx)
        except PLSQLException as e:
            context.abort(str(e))
            return
        if context.new_row is not None:
            for col in list(context.new_row):
                if exec_ctx.has_variable(f"NEW__{col}"):
                    context.new_row[col] = exec_ctx.get_variable(f"NEW__{col}")


def _validate_trigger_body(body: str) -> None:
    """Register-time depth guard for a trigger body (syntax stays lazy).

    Uses the same NEW.col rewrite and wrapping as ``_execute_body``.
    """
    import re
    from services.data_plane.core.procedures.plsql_parser import check_plsql_body
    code = _rewrite_rowrefs(body).strip()
    if not code:
        return
    if not code.upper().startswith(('BEGIN', 'DECLARE')):
        code = f"BEGIN {code} END;"
    check_plsql_body(code, strict=False)


class TriggerManager(ITriggerManager):
    """
    Manages database triggers.

    Features:
    - BEFORE/AFTER triggers
    - INSERT/UPDATE/DELETE events
    - Row-level and statement-level triggers
    - Trigger ordering
    - Recursive trigger prevention
    - INSTEAD OF triggers are NOT supported (create_trigger raises
      NotImplementedError); there is no TRUNCATE trigger event
    """

    def __init__(self, db_executor: Optional[Any] = None):
        # trigger_name -> TriggerDefinition
        self._triggers: Dict[str, TriggerDefinition] = {}
        # table_name -> [trigger_name, ...]
        self._table_triggers: Dict[str, List[str]] = {}
        self._executor = TriggerExecutor(db_executor)
        self._lock = threading.RLock()

    def create_trigger(
        self,
        name: str,
        table_name: str,
        timing: TriggerTiming,
        events: List[TriggerEvent],
        level: TriggerLevel,
        body: str = "",
        action_fn: Optional[Callable[[TriggerContext], None]] = None,
        condition: Optional[str] = None,
        condition_fn: Optional[Callable[[TriggerContext], bool]] = None,
        ordering: int = 0,
        **kwargs
    ) -> bool:
        """Create a new trigger."""
        with self._lock:
            if name in self._triggers:
                raise ValueError(f"Trigger '{name}' already exists")
            if timing == TriggerTiming.INSTEAD_OF or getattr(timing, 'value', timing) == 'instead_of':
                # Views are not writable and nothing dispatches INSTEAD OF;
                # refuse loudly rather than register a trigger that never fires.
                raise NotImplementedError(
                    f"Trigger '{name}': INSTEAD OF triggers are not supported "
                    f"(views are read-only; the trigger would never fire)")
            if body and action_fn is None:
                _validate_trigger_body(body)
            compiled = None
            if condition is not None:
                # STATEMENT-level triggers have no NEW/OLD row: reject WHEN.
                if level == TriggerLevel.STATEMENT:
                    raise TriggerConditionError(
                        f"Trigger '{name}': a WHEN condition is only allowed on "
                        f"FOR EACH ROW triggers, not STATEMENT-level")
                compiled = compile_trigger_condition(condition)  # raises if malformed

            trigger = TriggerDefinition(
                name=name,
                table_name=table_name,
                timing=timing,
                events=events,
                level=level,
                body=body,
                action_fn=action_fn,
                condition=condition,
                condition_fn=condition_fn,
                ordering=ordering,
                compiled_condition=compiled,
            )

            self._triggers[name] = trigger

            if table_name not in self._table_triggers:
                self._table_triggers[table_name] = []
            self._table_triggers[table_name].append(name)

            return True

    def drop_trigger(self, name: str) -> bool:
        """Drop a trigger."""
        with self._lock:
            if name not in self._triggers:
                return False

            trigger = self._triggers[name]

            # Remove from table index
            if trigger.table_name in self._table_triggers:
                self._table_triggers[trigger.table_name] = [
                    n for n in self._table_triggers[trigger.table_name]
                    if n != name
                ]

            del self._triggers[name]
            return True

    def enable_trigger(self, name: str) -> bool:
        """Enable a trigger."""
        with self._lock:
            if name not in self._triggers:
                return False
            self._triggers[name].enabled = True
            return True

    def disable_trigger(self, name: str) -> bool:
        """Disable a trigger."""
        with self._lock:
            if name not in self._triggers:
                return False
            self._triggers[name].enabled = False
            return True

    def get_triggers(self, table_name: Optional[str] = None) -> List[TriggerInfo]:
        """Get triggers, optionally filtered by table."""
        with self._lock:
            result = []

            for trigger in self._triggers.values():
                if table_name is None or trigger.table_name == table_name:
                    result.append(TriggerInfo(
                        name=trigger.name,
                        table_name=trigger.table_name,
                        timing=trigger.timing,
                        events=trigger.events,
                        level=trigger.level,
                        enabled=trigger.enabled,
                        ordering=trigger.ordering,
                    ))

            return result

    def fire_triggers(
        self,
        table_name: str,
        event: TriggerEvent,
        timing: TriggerTiming,
        old_row: Optional[Dict[str, Any]] = None,
        new_row: Optional[Dict[str, Any]] = None,
        level: Optional[TriggerLevel] = None,
    ) -> Tuple[Optional[Dict[str, Any]], bool]:
        """
        Fire matching triggers.

        Args:
            level: Only fire triggers of this level (None fires every level).

        Returns:
            (potentially modified new_row, should_proceed)
        """
        # AUD33-3: snapshot under the lock, run bodies outside it (a body that
        # writes through the engine must not hold the manager lock while it
        # waits for table locks: ABBA deadlock with any thread firing a trigger).
        matching = self._snapshot_matching(
            table_name, event, timing,
            lambda t: level is None or t.level == level)
        result_row = dict(new_row) if new_row else None
        for trigger in matching:
            if not self._still_live(trigger):
                continue   # dropped or disabled since the snapshot
            context = TriggerContext(
                event=event,
                timing=timing,
                table_name=table_name,
                old_row=old_row,
                new_row=result_row,
            )
            self._executor.execute(trigger, context)
            if context.should_abort:
                return (context.abort_message, False)
            if trigger.level == TriggerLevel.ROW and result_row:
                result_row = context.new_row
        return (result_row, True)

    def _snapshot_matching(self, table_name: str, event: TriggerEvent,
                           timing: TriggerTiming, pred: Callable[[Any], bool]) -> List[Any]:
        """Matching triggers sorted by ordering, copied under the lock."""
        with self._lock:
            found = [self._triggers[n] for n in self._table_triggers.get(table_name, [])
                     if n in self._triggers]
        found = [t for t in found if t.matches(event, timing) and pred(t)]
        found.sort(key=lambda t: t.ordering)
        return found

    def _still_live(self, trigger: Any) -> bool:
        """True if ``trigger`` is still registered (same object) and enabled."""
        with self._lock:
            return self._triggers.get(trigger.name) is trigger and getattr(trigger, 'enabled', True)

    def fire_statement_triggers(
        self,
        table_name: str,
        event: TriggerEvent,
        timing: TriggerTiming,
        affected_rows: List[Dict[str, Any]],
    ) -> bool:
        """Fire statement-level triggers (bodies run outside the manager lock)."""
        matching = self._snapshot_matching(
            table_name, event, timing, lambda t: t.level == TriggerLevel.STATEMENT)
        for trigger in matching:
            if not self._still_live(trigger):
                continue
            context = TriggerContext(
                event=event,
                timing=timing,
                table_name=table_name,
                affected_rows=affected_rows,
            )
            self._executor.execute(trigger, context)
            if context.should_abort:
                self.last_statement_abort_message = context.abort_message
                return False
        return True

    # Message of the most recent STATEMENT-trigger abort *on this thread*
    # (fire_statement_triggers keeps its bool return for existing callers; a plain
    # attribute leaked messages between concurrent threads).
    _abort_tls = threading.local()

    @property
    def last_statement_abort_message(self) -> str:
        return getattr(self._abort_tls, 'msg', '')

    @last_statement_abort_message.setter
    def last_statement_abort_message(self, value: str) -> None:
        self._abort_tls.msg = value

    def get_trigger(self, name: str) -> Optional[TriggerDefinition]:
        """Get a specific trigger by name."""
        with self._lock:
            return self._triggers.get(name)
