"""
Stored Procedures Implementation - Phase 14

Implements stored procedures with parameters, local variables, and control flow.
"""

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Callable, Tuple
import threading

from .interface import (
    IProcedureManager,
    ParameterMode,
    ProcedureInfo,
)


@dataclass
class ProcedureParameter:
    """Definition of a procedure parameter."""
    name: str
    data_type: str
    mode: ParameterMode = ParameterMode.IN
    default_value: Any = None

    def __post_init__(self) -> None:
        # AUD33-9-MODESTR: a string mode ("IN", "inout") used to skip every
        # enum comparison, and so the type check. Normalise or refuse.
        if not isinstance(self.mode, ParameterMode):
            try:
                self.mode = ParameterMode(str(self.mode).strip().lower())
            except ValueError:
                raise ValueError(f"Unknown parameter mode for '{self.name}': {self.mode!r}") from None

    def validate_value(self, value: Any) -> bool:
        """Validate a value against this parameter's type."""
        if value is None:
            return True  # NULL is always valid

        # AUD33-8: bool is not a number here (same rule as the SQL path).
        type_validators = {
            'int': lambda v: isinstance(v, int) and not isinstance(v, bool),
            'integer': lambda v: isinstance(v, int) and not isinstance(v, bool),
            'float': lambda v: isinstance(v, (int, float)) and not isinstance(v, bool),
            'double': lambda v: isinstance(v, (int, float)) and not isinstance(v, bool),
            'string': lambda v: isinstance(v, str),
            'varchar': lambda v: isinstance(v, str),
            'text': lambda v: isinstance(v, str),
            'bool': lambda v: isinstance(v, bool),
            'boolean': lambda v: isinstance(v, bool),
            'any': lambda v: True,
        }
        # AUD33-8 r2: numeric aliases follow the same no-bool rule.
        _num = type_validators['float']
        for alias in ('number', 'numeric', 'decimal', 'real', 'bigint', 'smallint'):
            type_validators[alias] = _num if alias in ('number', 'numeric', 'decimal', 'real') \
                else type_validators['int']

        validator = type_validators.get(self.data_type.lower(), lambda v: True)
        return validator(value)


@dataclass
class StoredProcedure:
    """
    Complete stored procedure definition.

    Example:
        CREATE PROCEDURE update_salary(
            IN emp_id INT,
            IN amount FLOAT,
            OUT new_salary FLOAT
        )
        BEGIN
            DECLARE current_salary FLOAT;
            SELECT salary INTO current_salary FROM employees WHERE id = emp_id;
            SET new_salary = current_salary + amount;
            UPDATE employees SET salary = new_salary WHERE id = emp_id;
        END
    """
    name: str
    parameters: List[ProcedureParameter]
    body: str = ""
    # Compiled action function
    action_fn: Optional[Callable[[Dict[str, Any], Any], Dict[str, Any]]] = None
    # Language
    language: str = "plsql"
    # Security: INERT (AUD6-8). Stored and persisted for compatibility but
    # never consulted; every body runs with the invoker's identity.
    definer: Optional[str] = None
    security_type: str = "definer"  # informational only, not enforced

    def get_in_parameters(self) -> List[ProcedureParameter]:
        """Get input parameters."""
        return [p for p in self.parameters if p.mode in (ParameterMode.IN, ParameterMode.INOUT)]

    def get_out_parameters(self) -> List[ProcedureParameter]:
        """Get output parameters."""
        return [p for p in self.parameters if p.mode in (ParameterMode.OUT, ParameterMode.INOUT)]


class ProcedureExecutor:
    """
    Executes stored procedures.

    Handles:
    - Parameter binding
    - Local variable scoping
    - Control flow (IF, LOOP, WHILE)
    - Exception handling
    """

    def __init__(self, db_executor: Optional[Any] = None):
        self._db_executor = db_executor
        # Set by ProcedureManager: fn(name, positional_args) for CALL statements
        self.call_handler: Optional[Callable] = None

    def execute(
        self,
        procedure: StoredProcedure,
        args: Dict[str, Any],
    ) -> Dict[str, Any]:
        """
        Execute a stored procedure.

        Args:
            procedure: Procedure definition
            args: Input parameter values

        Returns:
            Dict of output parameter values
        """
        # AUD33-9-ARGKEYS: every argument key must name a parameter (exact
        # match). Unknown keys used to be bound as unchecked variables.
        known = {p.name for p in procedure.parameters}
        unknown = sorted(k for k in (args or {}) if k not in known)
        if unknown:
            raise ValueError(f"Unknown parameter(s) for procedure '{procedure.name}': {unknown}")
        # Validate input parameters
        for param in procedure.get_in_parameters():
            if param.name in args:
                if not param.validate_value(args[param.name]):
                    raise TypeError(
                        f"Invalid type for parameter '{param.name}': "
                        f"expected {param.data_type}"
                    )
            elif param.default_value is None and param.mode == ParameterMode.IN:
                raise ValueError(f"Missing required parameter: {param.name}")

        # Initialize output parameters
        outputs = {}
        for param in procedure.get_out_parameters():
            outputs[param.name] = None

        # Execute
        if procedure.action_fn:
            result = procedure.action_fn(args, self._db_executor)
            if isinstance(result, dict):
                outputs.update(result)
        else:
            # Parse and execute body using PLSQLExecutor
            outputs = self._execute_body(procedure.body, args, outputs)

        return outputs

    def _execute_body(
        self,
        body: str,
        inputs: Dict[str, Any],
        outputs: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Execute the procedure body as PL/SQL.

        Inputs and (initially NULL) OUT parameters are bound as variables; the
        final values of OUT parameters are returned, plus ``return_value`` if
        the body executes ``RETURN``.
        """
        from services.data_plane.core.procedures.plsql_executor import (
            PLSQLExecutor, ExecutionContext, check_value,
        )
        code = (body or '').strip()
        if not code:
            return outputs
        if not code.upper().startswith(('BEGIN', 'DECLARE')):
            code = f"BEGIN {code} END;"
        executor = PLSQLExecutor(self._db_executor)
        ctx = ExecutionContext(db_executor=self._db_executor,
                               functions=executor._builtins.copy(),
                               call_handler=self.call_handler)
        for name, value in {**outputs, **inputs}.items():
            check_value(value)  # AUD33-5: bound args are construction sites
            ctx.declare_variable(name, value)
        result = executor.execute(code, context=ctx)
        final = {name: ctx.get_variable(name) for name in outputs}
        if result is not None:
            final['return_value'] = result
        return final


MAX_CALL_DEPTH = 32


class _CallResult(dict):
    """Outputs of a CALL plus ``positional_out``: {arg index: (value, out_only)}."""
    positional_out: Dict[int, Any] = {}


class ProcedureRecursionError(RuntimeError):
    """Nested CALLs exceeded ``MAX_CALL_DEPTH``."""


class ProcedureTxnHooks:
    """Transaction callbacks a caller hands to ``call_procedure`` (AUD6-2).

    ``begin()`` returns a new txn id; ``commit(txn_id)`` / ``rollback(txn_id)``
    end it. ``savepoint(txn_id)`` / ``rollback_to(txn_id, mark)`` are optional:
    when both are given, a call that joins an existing txn rolls back only its
    own writes on error; otherwise the whole joined txn is rolled back.
    """

    def __init__(self, begin: Callable[[], str],
                 commit: Callable[[str], Any],
                 rollback: Callable[[str], Any],
                 savepoint: Optional[Callable[[str], Any]] = None,
                 rollback_to: Optional[Callable[[str, Any], Any]] = None) -> None:
        self.begin = begin
        self.commit = commit
        self.rollback = rollback
        self.savepoint = savepoint
        self.rollback_to = rollback_to


class ProcedureManager(IProcedureManager):
    """
    Manages stored procedures.

    Features:
    - Procedure creation and dropping
    - Parameter handling (IN, OUT, INOUT)
    - Default parameter values
    - Procedure execution
    - Exception handling
    """

    def __init__(self, db_executor: Optional[Any] = None):
        self._procedures: Dict[str, StoredProcedure] = {}
        self._executor = ProcedureExecutor(db_executor)
        self._executor.call_handler = self._call_from_plsql
        self._lock = threading.RLock()
        # AUD6-6-CALL: fn(name) set by the engine; raises to refuse a call
        # (top-level and nested CALL alike). None = every call allowed.
        self.call_guard: Optional[Callable[[str], None]] = None
        self._depth = threading.local()

    def _call_from_plsql(self, name: str, args: List[Any]) -> Dict[str, Any]:
        """CALL name(args) from a PL/SQL body: positional args map to IN/INOUT params."""
        guard = self.call_guard
        if guard is not None:
            guard(name)  # before any arity error: no existence oracle
        proc = self.get_procedure(name)
        if proc is None:
            raise ValueError(f"Procedure '{name}' not found")
        all_params = list(proc.parameters)
        if len(args) == len(all_params) and any(p.mode != ParameterMode.IN for p in all_params):
            # Positional over every parameter: OUT / IN OUT slots are caller
            # variables that receive the callee's final values.
            inputs = {p.name: a for p, a in zip(all_params, args) if p.mode != ParameterMode.OUT}
            result = _CallResult(self.call_procedure(name, inputs))
            result.positional_out = {i: (result.get(p.name), p.mode == ParameterMode.OUT)
                                     for i, p in enumerate(all_params) if p.mode != ParameterMode.IN}
            return result
        params = [p for p in all_params if p.mode != ParameterMode.OUT]
        if len(args) > len(params):
            raise ValueError(f"Procedure '{name}' takes {len(params)} arguments, got {len(args)}")
        return self.call_procedure(name, {p.name: a for p, a in zip(params, args)})

    @staticmethod
    def _validate_body(body: str) -> None:
        """Parse a BEGIN/DECLARE body now so unsupported PL/SQL fails at create time."""
        from services.data_plane.core.procedures.plsql_parser import check_plsql_body
        text = (body or '').strip()
        if text[:7].upper().startswith(('BEGIN', 'DECLARE')):
            check_plsql_body(text)
        elif text:
            # Bare bodies are wrapped at call time; only depth is checked here.
            check_plsql_body(f"BEGIN {text} END;", strict=False)

    def create_procedure(
        self,
        name: str,
        parameters: List[Tuple[str, str, ParameterMode]],
        body: str = "",
        action_fn: Optional[Callable] = None,
        **kwargs
    ) -> bool:
        """Create a stored procedure."""
        if body and action_fn is None:
            self._validate_body(body)
        with self._lock:
            if name.lower() in self._procedures:
                raise ValueError(f"Procedure '{name}' already exists")

            # Convert parameter tuples to ProcedureParameter objects
            params = []
            for param_tuple in parameters:
                if len(param_tuple) == 3:
                    param_name, param_type, param_mode = param_tuple
                else:
                    param_name, param_type = param_tuple
                    param_mode = ParameterMode.IN

                params.append(ProcedureParameter(
                    name=param_name,
                    data_type=param_type,
                    mode=param_mode,
                ))

            procedure = StoredProcedure(
                name=name,
                parameters=params,
                body=body,
                action_fn=action_fn,
                **kwargs
            )

            self._procedures[name.lower()] = procedure
            return True

    def drop_procedure(self, name: str) -> bool:
        """Drop a procedure."""
        with self._lock:
            if name.lower() not in self._procedures:
                return False
            del self._procedures[name.lower()]
            return True

    def call_procedure(
        self,
        name: str,
        args: Dict[str, Any],
        txn_id: Optional[str] = None,
        txn_hooks: Optional[ProcedureTxnHooks] = None,
    ) -> Dict[str, Any]:
        """Execute a stored procedure.

        AUD6-2 atomicity: with ``txn_hooks`` the whole body runs in one
        transaction and every embedded SQL statement (nested CALLs and trigger
        cascades on this thread included) passes that ``txn_id``.

        - ``txn_id`` given: the call joins it and never commits it. On error
          its own writes are undone (``rollback_to`` a savepoint when the hooks
          provide one, else the whole joined txn is rolled back) and the error
          is re-raised.
        - ``txn_id`` None: ``hooks.begin()`` opens a txn; on error it is rolled
          back; on success ``hooks.commit`` is called once, outside the error
          path, so a commit failure is never followed by a rollback (the commit
          line may already be durable; the caller decides from its outcome).
        - A call nested inside an atomic call joins the active txn implicitly.
        - Neither ``txn_hooks`` nor ``txn_id``: legacy autocommit per statement.
        - ``txn_id`` without hooks: statements join it; the caller owns
          rollback on error.
        """
        from .plsql_executor import _PROC_TXN
        guard = self.call_guard
        if guard is not None:
            guard(name)
        with self._lock:
            if name.lower() not in self._procedures:
                raise ValueError(f"Procedure '{name}' not found")

            procedure = self._procedures[name.lower()]
        depth = getattr(self._depth, 'n', 0)
        if depth >= MAX_CALL_DEPTH:
            raise ProcedureRecursionError(
                f"Procedure call depth limit ({MAX_CALL_DEPTH}) exceeded calling '{name}'")
        active = _PROC_TXN.get()
        if txn_id is None and active is not None:
            txn_id, txn_hooks = active, None  # nested: the outermost call owns the txn
        if txn_id is not None and active is not None and txn_id != active:
            raise ValueError("Nested procedure call cannot switch transactions")
        owns = txn_id is None and txn_hooks is not None
        if owns:
            txn_id = txn_hooks.begin()
        mark = None
        if not owns and txn_hooks is not None and txn_id is not None \
                and txn_hooks.savepoint is not None and txn_hooks.rollback_to is not None:
            mark = txn_hooks.savepoint(txn_id)
        self._depth.n = depth + 1
        tok = _PROC_TXN.set(txn_id) if txn_id is not None else None
        try:
            result = self._executor.execute(procedure, args)
        except BaseException as exc:
            if txn_hooks is not None and txn_id is not None:
                try:
                    if mark is not None:
                        txn_hooks.rollback_to(txn_id, mark)
                    else:
                        txn_hooks.rollback(txn_id)
                except Exception as rb_err:  # keep the original error primary
                    exc.add_note(f"procedure rollback failed: {rb_err!r}")
            raise
        finally:
            if tok is not None:
                _PROC_TXN.reset(tok)
            self._depth.n = depth
        if owns:
            txn_hooks.commit(txn_id)
        return result

    def get_procedures(self) -> List[ProcedureInfo]:
        """Get all stored procedures."""
        with self._lock:
            result = []
            for proc in self._procedures.values():
                result.append(ProcedureInfo(
                    name=proc.name,
                    parameters=[
                        (p.name, p.data_type, p.mode)
                        for p in proc.parameters
                    ],
                    body=proc.body,
                    language=proc.language,
                ))
            return result

    def get_procedure(self, name: str) -> Optional[StoredProcedure]:
        """Get a specific procedure."""
        with self._lock:
            return self._procedures.get(name.lower())

    def procedure_exists(self, name: str) -> bool:
        """Check if a procedure exists."""
        with self._lock:
            return name.lower() in self._procedures
