# In-process Catalog Service implementation
# Thread-safe version with RLock

import ast
import threading
from typing import Any, Callable, Dict, List, Optional

from services.data_plane.core.catalog.interface import CatalogService
from services.data_plane.core import safe_eval


# Allowed names for safe expression evaluation in computed columns.
_SAFE_BUILTINS: Dict[str, Any] = {
    "abs": abs,
    "min": min,
    "max": max,
    "round": round,
    "int": int,
    "float": float,
    "str": str,
    "bool": bool,
    "len": len,
    "sum": sum,
    "True": True,
    "False": False,
    "None": None,
}



def normalize_type_spec(spec: Any) -> Any:
    """Resolve a type name such as ``"int"`` to its type (CAT-STR-TYPE).

    Type objects (and any other non-string spec) are returned unchanged.
    A string is resolved with ``safe_eval.resolve_type`` (exact whitelisted
    name or ``repr(type)`` form), then case-insensitively like the data model
    (``"INT"``). An unknown name raises ``ValueError``.
    """
    if not isinstance(spec, str):
        return spec
    try:
        return safe_eval.resolve_type(spec)
    except ValueError:
        pass
    from services.data_plane.core.data_model.local import _as_type
    resolved = _as_type(spec.strip())
    if resolved is None:
        raise ValueError(f"Unknown or disallowed column type {spec!r}")
    return resolved


def split_column_specs(schema: Dict[str, Any]):
    """Split ``{col: type | {'type': t, opt: v}}`` into (plain types, options).

    String type names (``"int"``) are resolved to type objects, so every
    catalog and storage engine sees the same types as for ``{col: int}``.
    """
    plain: Dict[str, Any] = {}
    options: Dict[str, Dict[str, Any]] = {}
    for col, spec in schema.items():
        if isinstance(spec, dict):
            plain[col] = normalize_type_spec(spec.get('type', str))
            opts = {k: v for k, v in spec.items() if k != 'type' and v not in (None, False)}
            if opts:
                options[col] = opts
        else:
            plain[col] = normalize_type_spec(spec)
    return plain, options


def is_strict_model(model: Optional[Dict[str, Any]]) -> bool:
    """True if a persisted table model refuses extra fields.

    Mirrors ``DataModelService._extra_fields_ok``: only row/timeseries (and kv)
    models without ``allow_extra_fields`` are strict. No model means lax.
    """
    if not isinstance(model, dict):
        return False
    if model.get('type') not in ('row', 'timeseries', 'kv'):
        return False
    return not bool((model.get('constraints') or {}).get('allow_extra_fields', False))


def expr_names(expression: str) -> set:
    """Column names referenced by a (safe_eval-validated) expression.

    Only true Name loads; the func of a Call is a whitelisted function name,
    not a column (dropping column 'abs' must not drop 'abs(a)').
    """
    try:
        tree = ast.parse(expression, mode='eval')
    except SyntaxError:
        return set()
    funcs = {id(n.func) for n in ast.walk(tree)
             if isinstance(n, ast.Call) and isinstance(n.func, ast.Name)}
    return {n.id for n in ast.walk(tree)
            if isinstance(n, ast.Name) and isinstance(n.ctx, ast.Load)
            and id(n) not in funcs}


def check_strict_refs(model: Optional[Dict[str, Any]], expression: str,
                      columns: Any, computed: Any) -> None:
    """Refuse a computed-column expression naming an undeclared column on a
    strict table (AUD9-1 r4; shared by the memory and file catalogs)."""
    if not is_strict_model(model):
        return
    known = set(columns) | set(computed) | set(safe_eval.SAFE_FUNCTIONS)
    if expr_names(expression) - known:
        raise ValueError(
            "Computed column expression references a column the "
            "strict table does not declare")

class InProcessCatalogService(CatalogService):
    """
    Thread-safe in-process catalog service.

    Uses RLock to protect schema operations.
    """

    def __init__(self, storage: Optional[Any] = None):
        self._schemas: Dict[str, Dict[str, type]] = {}
        self._computed_columns: Dict[str, Dict[str, str]] = {}  # table -> {col_name: expression}
        self._column_options: Dict[str, Dict[str, Dict[str, Any]]] = {}  # table -> col -> {opt: val}
        self._table_models: Dict[str, Dict[str, Any]] = {}  # table -> {'type', 'constraints'}
        self._lock = threading.RLock()
        self._storage = storage  # Optional storage reference for transform_column

    def register_table(self, table_name: str, schema: Dict[str, type]) -> None:
        """Register a table schema."""
        with self._lock:
            if table_name in self._schemas:
                raise ValueError(f"Table already exists: {table_name}")
            plain, options = split_column_specs(schema)
            self._schemas[table_name] = plain
            if options:
                self._column_options[table_name] = options

    def unregister_table(self, table_name: str) -> None:
        """Unregister a table schema."""
        with self._lock:
            if table_name not in self._schemas:
                raise KeyError(f"Unknown table: {table_name}")
            del self._schemas[table_name]
            self._computed_columns.pop(table_name, None)
            self._column_options.pop(table_name, None)
            self._table_models.pop(table_name, None)

    def set_table_model(self, table_name: str, model: Dict[str, Any]) -> None:
        """Record a table's data-model config (``type`` plus optional ``constraints``)."""
        import copy
        with self._lock:
            self._table_models[table_name] = copy.deepcopy(model)

    def get_table_model(self, table_name: str) -> Optional[Dict[str, Any]]:
        """Return the recorded data-model config, or None if never recorded."""
        import copy
        with self._lock:
            m = self._table_models.get(table_name)
            return copy.deepcopy(m) if m is not None else None

    def get_schema(self, table_name: str) -> Dict[str, type]:
        """Get schema for a table."""
        with self._lock:
            if table_name not in self._schemas:
                raise KeyError(f"Unknown table: {table_name}")
            return self._schemas[table_name]

    def list_tables(self) -> List[str]:
        """List all registered tables."""
        with self._lock:
            return list(self._schemas.keys())

    def table_exists(self, table_name: str) -> bool:
        """Check if table is registered."""
        with self._lock:
            return table_name in self._schemas

    def update_schema(self, table_name: str, schema: Dict[str, type]) -> None:
        """Update schema for an existing table."""
        with self._lock:
            if table_name not in self._schemas:
                raise KeyError(f"Unknown table: {table_name}")
            plain, options = split_column_specs(schema)
            self._schemas[table_name] = plain
            kept = {c: o for c, o in self._column_options.get(table_name, {}).items() if c in plain}
            kept.update(options)
            self._column_options[table_name] = kept

    def get_column_options(self, table_name: str) -> Dict[str, Dict[str, Any]]:
        """Per-column options (e.g. ``{'id': {'auto_increment': True}}``)."""
        with self._lock:
            return {c: dict(o) for c, o in self._column_options.get(table_name, {}).items()}

    def get_column_type(self, table_name: str, column_name: str) -> type:
        """Get type for a specific column."""
        with self._lock:
            if table_name not in self._schemas:
                raise KeyError(f"Unknown table: {table_name}")
            schema = self._schemas[table_name]
            if column_name not in schema:
                raise KeyError(f"Unknown column: {column_name}")
            return schema[column_name]

    def get_columns(self, table_name: str) -> List[str]:
        """Get list of column names for a table."""
        with self._lock:
            if table_name not in self._schemas:
                raise KeyError(f"Unknown table: {table_name}")
            return list(self._schemas[table_name].keys())

    # ------------------------------------------------------------------
    # Computed / virtual columns
    # ------------------------------------------------------------------

    def add_computed_column(
        self, table_name: str, column_name: str, expression: str
    ) -> None:
        """Register a virtual column computed from an expression.

        The expression is a Python expression string that will be evaluated
        with row column values available as local variables.  For example,
        ``'price * quantity'`` will multiply the ``price`` and ``quantity``
        column values for each row.

        Args:
            table_name: Target table.
            column_name: Name for the new computed column.
            expression: Python expression string referencing existing columns.

        Raises:
            KeyError: If the table does not exist.
            ValueError: If the column name already exists as a regular or
                computed column, or if the expression has invalid syntax.
        """
        with self._lock:
            if table_name not in self._schemas:
                raise KeyError(f"Unknown table: {table_name}")

            schema = self._schemas[table_name]
            computed = self._computed_columns.get(table_name, {})

            if column_name in schema:
                raise ValueError(
                    f"Column '{column_name}' already exists as a regular column "
                    f"in table '{table_name}'"
                )
            if column_name in computed:
                raise ValueError(
                    f"Computed column '{column_name}' already exists in table '{table_name}'"
                )

            # Validate the expression by compiling it (catches syntax errors
            # early without executing anything).
            try:
                safe_eval.compile_expression(expression)   # syntax + whitelist
            except (SyntaxError, ValueError) as exc:
                raise ValueError(
                    f"Invalid expression for computed column '{column_name}': {exc}"
                ) from exc
            # AUD9-1-F1: same strict-table rule as the file catalog.
            check_strict_refs(self._table_models.get(table_name), expression,
                              schema, computed)

            if table_name not in self._computed_columns:
                self._computed_columns[table_name] = {}
            self._computed_columns[table_name][column_name] = expression

    def get_computed_columns(self, table_name: str) -> Dict[str, str]:
        """Return all computed columns for a table."""
        with self._lock:
            if table_name not in self._schemas:
                raise KeyError(f"Unknown table: {table_name}")
            return self._computed_columns.get(table_name, {})

    def remove_computed_column(self, table_name: str, column_name: str) -> None:
        """Remove a computed column from a table."""
        with self._lock:
            if table_name not in self._schemas:
                raise KeyError(f"Unknown table: {table_name}")
            computed = self._computed_columns.get(table_name, {})
            if column_name not in computed:
                raise KeyError(f"Computed column '{column_name}' does not exist")
            del self._computed_columns[table_name][column_name]

    def evaluate_computed_columns(
        self, table_name: str, row: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Evaluate all computed columns for a given row.

        Returns a new dict containing all original columns plus the
        computed ones.  Each expression is evaluated with the row's
        column values available as local variables and a restricted set
        of safe built-in functions (abs, min, max, round, int, float,
        str, bool, len, sum).

        Args:
            table_name: Target table.
            row: The data row to evaluate against.

        Returns:
            A new dict with original and computed values.

        Raises:
            KeyError: If the table does not exist.
        """
        with self._lock:
            if table_name not in self._schemas:
                raise KeyError(f"Unknown table: {table_name}")

            computed = self._computed_columns.get(table_name, {})
            if not computed:
                return row

            result = {}
            for k in row:
                result[k] = row[k]
            for col_name, expression in computed.items():
                # The row's values serve as local variables for the expression.
                try:
                    value = safe_eval.evaluate(expression, row, _SAFE_BUILTINS)
                except Exception:
                    # If evaluation fails (e.g. missing column), set to None.
                    value = None
                result[col_name] = value

            return result

    # ------------------------------------------------------------------
    # Schema diff and comparison
    # ------------------------------------------------------------------

    def schema_diff(
        self, schema_a: Dict[str, type], schema_b: Dict[str, type]
    ) -> Dict[str, Any]:
        """Compare two schemas and return the differences.

        Args:
            schema_a: The "before" schema.
            schema_b: The "after" schema.

        Returns:
            A dict with keys:
            - ``'added'``: dict of columns present in *b* but not *a*,
              mapping column name to its type.
            - ``'removed'``: dict of columns present in *a* but not *b*,
              mapping column name to its type.
            - ``'modified'``: dict mapping column names to
              ``{'old': old_type, 'new': new_type}`` for type changes.
        """
        keys_a = set(schema_a.keys())
        keys_b = set(schema_b.keys())

        added = {col: schema_b[col] for col in sorted(keys_b - keys_a)}
        removed = {col: schema_a[col] for col in sorted(keys_a - keys_b)}

        modified: Dict[str, Dict[str, type]] = {}
        for col in sorted(keys_a & keys_b):
            if schema_a[col] != schema_b[col]:
                modified[col] = {"old": schema_a[col], "new": schema_b[col]}

        return {"added": added, "removed": removed, "modified": modified}

    # ------------------------------------------------------------------
    # Automatic migration generation
    # ------------------------------------------------------------------

    def generate_migration(
        self,
        table_name: str,
        old_schema: Dict[str, type],
        new_schema: Dict[str, type],
    ) -> List[Dict[str, Any]]:
        """Generate a list of DDL operations to transform *old_schema* into *new_schema*.

        Each operation is a dict with at least an ``'action'`` key:
        - ``'ADD_COLUMN'``: with ``'column'`` and ``'type'`` keys.
        - ``'DROP_COLUMN'``: with ``'column'`` and ``'type'`` keys.
        - ``'MODIFY_COLUMN'``: with ``'column'``, ``'old_type'`` and ``'new_type'``.

        The operations are ordered: drops first, then modifications, then
        additions.  This ordering avoids name conflicts and lets callers
        apply them sequentially.

        Args:
            table_name: The table these schemas belong to.
            old_schema: Current schema.
            new_schema: Desired schema.

        Returns:
            Ordered list of migration operations.
        """
        diff = self.schema_diff(old_schema, new_schema)
        operations: List[Dict[str, Any]] = []

        # 1. Drops first -- removing columns cannot conflict with adds.
        for col, col_type in diff["removed"].items():
            operations.append({
                "action": "DROP_COLUMN",
                "table": table_name,
                "column": col,
                "type": col_type,
            })

        # 2. Modifications.
        for col, type_info in diff["modified"].items():
            operations.append({
                "action": "MODIFY_COLUMN",
                "table": table_name,
                "column": col,
                "old_type": type_info["old"],
                "new_type": type_info["new"],
            })

        # 3. Additions last.
        for col, col_type in diff["added"].items():
            operations.append({
                "action": "ADD_COLUMN",
                "table": table_name,
                "column": col,
                "type": col_type,
            })

        return operations

    # ------------------------------------------------------------------
    # Complex schema transformations
    # ------------------------------------------------------------------

    def transform_column(
        self,
        table_name: str,
        column_name: str,
        transform_fn: Callable[[Any], Any],
        new_type: Optional[type] = None,
    ) -> int:
        """Not supported on the in-memory catalog (AUD9-3-MEM).

        Matches FileBackedCatalogService: the catalog cannot safely convert
        stored rows (and changing only the type string would leave rows
        inconsistent with the schema). Use ALTER TABLE / online DDL instead.

        Raises:
            KeyError: If the table or column does not exist.
            NotImplementedError: Always, for an existing column; the schema
                is left unchanged.
        """
        with self._lock:
            if table_name not in self._schemas:
                raise KeyError(f"Unknown table: {table_name}")
            if column_name not in self._schemas[table_name]:
                raise KeyError(
                    f"Unknown column: '{column_name}' in table '{table_name}'"
                )
        raise NotImplementedError(
            "InProcessCatalogService.transform_column cannot convert stored rows; "
            "use ALTER TABLE (online DDL) to change a column type")
