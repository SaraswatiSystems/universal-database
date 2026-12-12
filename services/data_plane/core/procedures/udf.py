"""
User-Defined Functions Implementation - Phase 14

Implements scalar and table-valued user-defined functions.
"""

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Callable, Tuple, Union
import threading

_UNCACHEABLE = object()
_UDF_CACHE_MAX = 4096


def _udf_cache_key(v: Any) -> Any:
    """Type-tagged cache key; _UNCACHEABLE for values that must bypass the cache (AUD33-15)."""
    t = type(v)
    if t is float:
        return ('float', 'nan') if v != v else ('float', v.hex())
    if v is None or t in (bool, int, str, bytes):
        return (t.__name__, v)
    if t in (list, tuple):
        parts = tuple(_udf_cache_key(x) for x in v)
        if any(p is _UNCACHEABLE for p in parts):
            return _UNCACHEABLE
        return (t.__name__, parts)
    return _UNCACHEABLE

from .interface import (
    IFunctionManager,
    FunctionInfo,
)


@dataclass
class FunctionParameter:
    """Definition of a function parameter."""
    name: str
    data_type: str
    default_value: Any = None


@dataclass
class UserDefinedFunction:
    """
    User-defined function definition.

    Example (scalar):
        CREATE FUNCTION calculate_tax(amount FLOAT, rate FLOAT)
        RETURNS FLOAT
        DETERMINISTIC
        BEGIN
            RETURN amount * rate;
        END

    Example (table-valued):
        CREATE FUNCTION get_employees_by_dept(dept_id INT)
        RETURNS TABLE (id INT, name VARCHAR, salary FLOAT)
        BEGIN
            RETURN SELECT id, name, salary FROM employees WHERE department_id = dept_id;
        END
    """
    name: str
    parameters: List[FunctionParameter]
    return_type: str
    body: str = ""
    # Compiled function
    impl_fn: Optional[Callable[..., Any]] = None
    # Function characteristics
    is_deterministic: bool = True
    is_table_valued: bool = False
    table_columns: List[Tuple[str, str]] = field(default_factory=list)  # For table-valued
    # Language
    language: str = "plsql"
    # Caching for deterministic functions
    cache_enabled: bool = False
    _cache: Dict[tuple, Any] = field(default_factory=dict)


class FunctionExecutor:
    """
    Executes user-defined functions.

    Handles:
    - Parameter validation
    - Deterministic caching
    - Table-valued functions
    """

    def __init__(self, db_executor: Optional[Any] = None):
        self._db_executor = db_executor

    def execute(
        self,
        function: UserDefinedFunction,
        args: List[Any],
    ) -> Any:
        """
        Execute a user-defined function.

        Args:
            function: Function definition
            args: Positional arguments

        Returns:
            Function result
        """
        # Validate argument count
        required_params = [
            p for p in function.parameters
            if p.default_value is None
        ]
        if len(args) < len(required_params):
            raise ValueError(
                f"Function '{function.name}' requires at least "
                f"{len(required_params)} arguments, got {len(args)}"
            )

        # Check cache for deterministic functions
        use_cache = function.is_deterministic and function.cache_enabled
        if use_cache:
            cache_key = tuple(_udf_cache_key(a) for a in args)
            if any(k is _UNCACHEABLE for k in cache_key):
                use_cache = False
        if use_cache:
            cached = function._cache.get(cache_key, _UNCACHEABLE)  # one step (AUD33-4)
            if cached is not _UNCACHEABLE:
                return cached

        # Execute
        if function.impl_fn:
            result = function.impl_fn(*args)
        else:
            result = self._execute_body(function, args)

        # Cache result
        if use_cache:
            if len(function._cache) >= _UDF_CACHE_MAX:
                function._cache.clear()
            function._cache[cache_key] = result

        return result

    def _execute_body(
        self,
        function: UserDefinedFunction,
        args: List[Any]
    ) -> Any:
        """Execute the function body as PL/SQL; parameters are bound by name.

        A bare expression body (``x * 2``) is treated as ``RETURN x * 2;``.
        """
        from services.data_plane.core.procedures.plsql_executor import PLSQLExecutor
        code = (function.body or '').strip()
        if not code:
            return None
        upper = code.upper()
        if not upper.startswith(('BEGIN', 'DECLARE')):
            if not upper.startswith('RETURN'):
                code = f"RETURN {code.rstrip(';')};"
            else:
                code = code.rstrip().rstrip(';') + ';'
            code = f"BEGIN {code} END;"
        bound = {}
        for i, param in enumerate(function.parameters):
            bound[param.name] = args[i] if i < len(args) else param.default_value
        return PLSQLExecutor(self._db_executor).execute(code, bound)


class FunctionManager(IFunctionManager):
    """
    Manages user-defined functions.

    Features:
    - Scalar functions (return single value)
    - Table-valued functions (return result set)
    - Deterministic function marking
    - Result caching
    - Function overloading (by parameter count)
    """

    def __init__(self, db_executor: Optional[Any] = None):
        # Store by (name, param_count) for overloading
        self._functions: Dict[str, Dict[int, UserDefinedFunction]] = {}
        self._executor = FunctionExecutor(db_executor)
        self._lock = threading.RLock()

    @staticmethod
    def _validate_body(body: str) -> None:
        """Parse a BEGIN/DECLARE body now so unsupported PL/SQL fails at create time."""
        from services.data_plane.core.procedures.plsql_parser import check_plsql_body
        text = (body or '').strip()
        upper = text.upper()
        if upper[:7].startswith(('BEGIN', 'DECLARE')):
            check_plsql_body(text)
        elif text:
            # Same wrapping as FunctionExecutor._execute_body; depth only.
            code = text.rstrip().rstrip(';') + ';' if upper.startswith('RETURN') \
                else f"RETURN {text.rstrip(';')};"
            check_plsql_body(f"BEGIN {code} END;", strict=False)

    def create_function(
        self,
        name: str,
        parameters: List[Tuple[str, str]],
        return_type: str,
        body: str = "",
        impl_fn: Optional[Callable] = None,
        is_deterministic: bool = True,
        is_table_valued: bool = False,
        table_columns: Optional[List[Tuple[str, str]]] = None,
        cache_enabled: bool = False,
        **kwargs
    ) -> bool:
        """Create a user-defined function."""
        if body and impl_fn is None:
            self._validate_body(body)
        with self._lock:
            name_lower = name.lower()
            param_count = len(parameters)

            # Check for duplicate
            if name_lower in self._functions:
                if param_count in self._functions[name_lower]:
                    raise ValueError(
                        f"Function '{name}' with {param_count} parameters already exists"
                    )

            # Convert parameter tuples
            params = [
                FunctionParameter(name=p[0], data_type=p[1])
                for p in parameters
            ]

            function = UserDefinedFunction(
                name=name,
                parameters=params,
                return_type=return_type,
                body=body,
                impl_fn=impl_fn,
                is_deterministic=is_deterministic,
                is_table_valued=is_table_valued,
                table_columns=table_columns or [],
                cache_enabled=cache_enabled,
            )

            if name_lower not in self._functions:
                self._functions[name_lower] = {}
            self._functions[name_lower][param_count] = function

            return True

    def drop_function(self, name: str, param_count: Optional[int] = None) -> bool:
        """
        Drop a function.

        Args:
            name: Function name
            param_count: If specified, only drop the overload with this param count
        """
        with self._lock:
            name_lower = name.lower()

            if name_lower not in self._functions:
                return False

            if param_count is not None:
                if param_count in self._functions[name_lower]:
                    del self._functions[name_lower][param_count]
                    if not self._functions[name_lower]:
                        del self._functions[name_lower]
                    return True
                return False
            else:
                # Drop all overloads
                del self._functions[name_lower]
                return True

    def call_function(
        self,
        name: str,
        args: List[Any]
    ) -> Any:
        """Execute a user-defined function."""
        with self._lock:
            name_lower = name.lower()

            if name_lower not in self._functions:
                raise ValueError(f"Function '{name}' not found")

            # Find matching overload
            overloads = self._functions[name_lower]
            arg_count = len(args)

            # Exact match first
            if arg_count in overloads:
                function = overloads[arg_count]
            else:
                # Find overload with defaults that can accept this arg count
                matching = [
                    f for pc, f in overloads.items()
                    if self._can_match_args(f, args)
                ]
                if not matching:
                    available = list(overloads.keys())
                    raise ValueError(
                        f"No matching overload of '{name}' for {arg_count} arguments. "
                        f"Available: {available}"
                    )
                function = matching[0]

        # Run the body outside the registry lock (AUD33-4): definitions are
        # immutable, so an in-flight call finishes on what it resolved.
        return self._executor.execute(function, args)

    def _can_match_args(
        self,
        function: UserDefinedFunction,
        args: List[Any]
    ) -> bool:
        """Check if arguments can match function parameters."""
        required = sum(
            1 for p in function.parameters
            if p.default_value is None
        )
        total = len(function.parameters)
        return required <= len(args) <= total

    def get_functions(self) -> List[FunctionInfo]:
        """Get all user-defined functions."""
        with self._lock:
            result = []
            for name, overloads in self._functions.items():
                for function in overloads.values():
                    result.append(FunctionInfo(
                        name=function.name,
                        parameters=[
                            (p.name, p.data_type)
                            for p in function.parameters
                        ],
                        return_type=function.return_type,
                        body=function.body,
                        is_deterministic=function.is_deterministic,
                        language=function.language,
                    ))
            return result

    def get_function(
        self,
        name: str,
        param_count: Optional[int] = None
    ) -> Optional[UserDefinedFunction]:
        """Get a specific function."""
        with self._lock:
            name_lower = name.lower()

            if name_lower not in self._functions:
                return None

            overloads = self._functions[name_lower]

            if param_count is not None:
                return overloads.get(param_count)
            elif len(overloads) == 1:
                return list(overloads.values())[0]
            else:
                # Multiple overloads, return first
                return list(overloads.values())[0]

    def function_exists(self, name: str) -> bool:
        """Check if a function exists."""
        with self._lock:
            return name.lower() in self._functions

    def clear_cache(self, name: Optional[str] = None) -> None:
        """Clear function result cache."""
        with self._lock:
            if name:
                name_lower = name.lower()
                if name_lower in self._functions:
                    for function in self._functions[name_lower].values():
                        function._cache.clear()
            else:
                for overloads in self._functions.values():
                    for function in overloads.values():
                        function._cache.clear()
