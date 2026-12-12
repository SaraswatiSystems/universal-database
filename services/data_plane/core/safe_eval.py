"""Safe replacements for ``eval()`` on data read from disk or users.

Two jobs, both previously done with bare ``eval``:

* ``resolve_type(name)`` — turn a stored type name (``"int"``) back into a
  Python type. Anything outside ``SAFE_TYPES`` raises ``ValueError``.
* ``compile_expression(expr)`` / ``evaluate(expr, row)`` — computed-column
  expressions such as ``"price * quantity"`` or ``"round(a / b, 2) if b else 0"``.
  The AST is checked against a whitelist *before* anything is evaluated.

Why not ``eval(expr, {"__builtins__": {}}, row)``? An empty builtins dict is
not a sandbox: ``().__class__.__base__.__subclasses__()`` reaches every class
in the process (and from there ``os.system``). Every such escape needs
attribute access, which this module rejects outright, together with
subscripts, lambdas, comprehensions, walrus and dunder names.
"""
from __future__ import annotations

import ast
import datetime as _dt
from functools import lru_cache
from typing import Any, Callable, Dict, Mapping, Optional

SAFE_TYPES: Dict[str, type] = {
    'int': int, 'float': float, 'str': str, 'bool': bool, 'bytes': bytes,
    'list': list, 'dict': dict, 'tuple': tuple, 'set': set, 'complex': complex,
    'type': type, 'object': object,
    'datetime': _dt.datetime, 'date': _dt.date,
}


def resolve_type(type_name: Any) -> type:
    """Map a stored type name to a type, refusing anything not whitelisted."""
    if isinstance(type_name, type) and type_name in SAFE_TYPES.values():
        return type_name
    name = str(type_name)
    if name.startswith("<class '") and name.endswith("'>"):      # repr(int) form
        name = name[8:-2]
    resolved = SAFE_TYPES.get(name)
    if resolved is None:
        raise ValueError(
            f"Unknown or disallowed type {type_name!r}. "
            f"Allowed: {', '.join(SAFE_TYPES)}")
    return resolved


SAFE_FUNCTIONS: Dict[str, Callable[..., Any]] = {
    'abs': abs, 'min': min, 'max': max, 'round': round, 'int': int,
    'float': float, 'str': str, 'bool': bool, 'len': len, 'sum': sum,
}

_CONSTANT_NAMES = {'True': True, 'False': False, 'None': None}
MAX_POW_EXPONENT = 64

_ALLOWED_NODES = (
    ast.Expression, ast.BinOp, ast.UnaryOp, ast.BoolOp, ast.Compare, ast.IfExp,
    ast.Call, ast.Name, ast.Load, ast.Constant, ast.Tuple, ast.List,
    # operators
    ast.Add, ast.Sub, ast.Mult, ast.Div, ast.FloorDiv, ast.Mod, ast.Pow,
    ast.UAdd, ast.USub, ast.Not, ast.And, ast.Or,
    ast.Eq, ast.NotEq, ast.Lt, ast.LtE, ast.Gt, ast.GtE,
    ast.In, ast.NotIn, ast.Is, ast.IsNot,
)


class UnsafeExpressionError(ValueError):
    """Raised when an expression uses a construct outside the whitelist."""


def _check(tree: ast.AST, functions: Mapping[str, Any]) -> None:
    for node in ast.walk(tree):
        if not isinstance(node, _ALLOWED_NODES):
            raise UnsafeExpressionError(
                f"disallowed syntax: {type(node).__name__}")
        if isinstance(node, ast.Name) and node.id.startswith('__'):
            raise UnsafeExpressionError(f"disallowed name: {node.id}")
        if isinstance(node, ast.Call):
            if not isinstance(node.func, ast.Name) or node.func.id not in functions:
                raise UnsafeExpressionError(
                    "only calls to " + ", ".join(sorted(functions)) + " are allowed")
            if node.keywords and any(k.arg is None for k in node.keywords):
                raise UnsafeExpressionError("**kwargs not allowed")
            if any(isinstance(a, ast.Starred) for a in node.args):
                raise UnsafeExpressionError("*args not allowed")
        if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Pow):
            exp = node.right
            if isinstance(exp, ast.UnaryOp) and isinstance(exp.op, ast.USub):
                exp = exp.operand
            if not (isinstance(exp, ast.Constant) and isinstance(exp.value, (int, float))
                    and abs(exp.value) <= MAX_POW_EXPONENT):
                raise UnsafeExpressionError(
                    f"** needs a constant exponent with |e| <= {MAX_POW_EXPONENT}")
        if isinstance(node, ast.Constant) and not isinstance(
                node.value, (int, float, complex, str, bool, type(None))):
            raise UnsafeExpressionError(
                f"disallowed constant type: {type(node.value).__name__}")


@lru_cache(maxsize=1024)
def compile_expression(expression: str):
    """Parse + whitelist-check an expression; return a code object.

    Raises UnsafeExpressionError (a ValueError) or SyntaxError.
    """
    if not isinstance(expression, str):
        raise UnsafeExpressionError("expression must be a string")
    if len(expression) > 2000:
        raise UnsafeExpressionError("expression too long")
    tree = ast.parse(expression, mode='eval')
    _check(tree, SAFE_FUNCTIONS)
    return compile(tree, '<computed-column>', 'eval')


def evaluate(expression: str, row: Mapping[str, Any],
             functions: Optional[Mapping[str, Callable[..., Any]]] = None) -> Any:
    """Evaluate a whitelisted expression with the row's columns as variables."""
    code = compile_expression(expression)
    env: Dict[str, Any] = dict(_CONSTANT_NAMES)
    env.update(functions or SAFE_FUNCTIONS)
    env.update(row)
    return eval(code, {'__builtins__': {}}, env)  # noqa: S307 — AST whitelisted above
