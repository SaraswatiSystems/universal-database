# File-backed Catalog Service implementation

import json
import logging
import os
import tempfile
import threading
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional

from services.data_plane.core.catalog.interface import CatalogService
from services.data_plane.core import safe_eval
from services.data_plane.core.catalog.local import (
    check_strict_refs, expr_names as _expr_names, is_strict_model, split_column_specs)

_log = logging.getLogger(__name__)


def _locked(fn: Callable) -> Callable:
    """Run a catalog mutation under the instance save lock."""
    import functools

    @functools.wraps(fn)
    def wrapper(self, *a, **k):
        with self._save_lock:
            return fn(self, *a, **k)
    return wrapper


class FileBackedCatalogService(CatalogService):
    """File-backed catalog that persists schemas to disk."""

    def __init__(self, data_dir: str = "./data", sync_mode: str = 'fsync'):
        if sync_mode not in ('none', 'fsync', 'fdatasync'):
            raise ValueError(f"Unsupported sync_mode: {sync_mode}")
        self._sync_mode = sync_mode
        self._data_dir = Path(data_dir)
        self._data_dir.mkdir(parents=True, exist_ok=True)
        self._catalog_file = self._data_dir / "catalog.json"
        # Column options live in a separate file so catalog.json keeps its
        # historical {table: {col: type_name}} layout.
        self._options_file = self._data_dir / "column_options.json"
        self._column_options: Dict[str, Dict[str, Dict[str, Any]]] = {}
        # Data-model config per table ({'type': ..., 'constraints': {...}}).
        self._models_file = self._data_dir / "table_models.json"
        self._table_models: Dict[str, Dict[str, Any]] = {}
        self._schemas = {}
        # Computed (virtual) columns: {table: {column: expression}} (AUD9-1).
        self._computed_file = self._data_dir / "computed_columns.json"
        self._computed_columns: Dict[str, Dict[str, str]] = {}
        # Serializes every snapshot+write of the JSON files (concurrent DDL).
        self._save_lock = threading.RLock()
        self._load_catalog()

    @_locked
    def register_table(self, table_name: str, schema: dict) -> None:
        """Register a table schema."""
        if table_name in self._schemas:
            raise ValueError(f"Table already exists: {table_name}")

        plain, options = split_column_specs(schema)
        # Column options (AUTOINCREMENT, NOT NULL, DEFAULT) are made durable
        # BEFORE the schema entry: a crash in between leaves orphan options
        # (ignored on load) rather than a table that silently lost them.
        if options:
            self._column_options[table_name] = options
            self._save_options()
        elif self._column_options.pop(table_name, None) is not None:
            self._save_options()  # stale orphan from an interrupted create
        if self._computed_columns.pop(table_name, None) is not None:
            self._save_computed()  # stale orphan from an interrupted drop
        # Convert types to strings for JSON serialization
        self._schemas[table_name] = {k: (v if isinstance(v, str) else v.__name__)
                                     for k, v in plain.items()}
        self._save_catalog()

    @_locked
    def update_schema(self, table_name: str, schema: dict) -> None:
        """Replace the schema of an existing table (online DDL)."""
        if table_name not in self._schemas:
            raise KeyError(f"Unknown table: {table_name}")
        plain, options = split_column_specs(schema)
        old_cols = set(self._schemas[table_name])
        new_schema = {k: (v if isinstance(v, str) else v.__name__)
                      for k, v in plain.items()}
        # Same order as register_table (AUD9-5): options are durable BEFORE
        # the schema; a crash in between leaves options for columns the
        # schema lacks, which _load_catalog purges.
        kept = {c: o for c, o in self._column_options.get(table_name, {}).items() if c in plain}
        kept.update(options)
        if kept != self._column_options.get(table_name, {}):
            self._column_options[table_name] = kept
            self._save_options()
        self._schemas[table_name] = new_schema
        self._save_catalog()
        # Computed columns: drop those shadowed by a regular column and those
        # referencing a column that this change removed (DROP / RENAME COLUMN).
        removed = old_cols - set(new_schema)
        comp = self._computed_columns.get(table_name, {})
        # Transitive (AUD9-1 r2): a computed column dropped here is itself a
        # removed name, so computed-on-computed dependents go too (fixpoint).
        keep_comp = {c: e for c, e in comp.items() if c not in new_schema}
        gone = set(removed)
        while True:
            dropped = {c for c, e in keep_comp.items() if _expr_names(e) & gone}
            if not dropped:
                break
            gone |= dropped
            for c in dropped:
                del keep_comp[c]
        if keep_comp != comp:
            if keep_comp:
                self._computed_columns[table_name] = keep_comp
            else:
                self._computed_columns.pop(table_name, None)
            self._save_computed()

    def get_column_options(self, table_name: str) -> Dict[str, Dict[str, Any]]:
        """Per-column options (e.g. ``{'id': {'auto_increment': True}}``)."""
        return {c: dict(o) for c, o in self._column_options.get(table_name, {}).items()}

    def get_schema(self, table_name: str) -> dict:
        """Get table schema."""
        if table_name not in self._schemas:
            raise KeyError(f"Unknown table: {table_name}")

        # Convert string type names back to actual types
        schema_str = self._schemas[table_name]
        schema = {}
        for field, type_name in schema_str.items():
            schema[field] = safe_eval.resolve_type(type_name)
        return schema

    def get_column_type(self, table_name: str, column_name: str) -> type:
        """Get the type of one column (same contract as ``LocalCatalog``)."""
        if table_name not in self._schemas:
            raise KeyError(f"Unknown table: {table_name}")
        schema = self._schemas[table_name]
        if column_name not in schema:
            raise KeyError(f"Unknown column: {column_name}")
        return safe_eval.resolve_type(schema[column_name])

    def get_columns(self, table_name: str) -> List[str]:
        """Get the ordered list of column names for a table."""
        if table_name not in self._schemas:
            raise KeyError(f"Unknown table: {table_name}")
        return list(self._schemas[table_name].keys())

    def table_exists(self, table_name: str) -> bool:
        """Return True if the table is registered."""
        return table_name in self._schemas

    @_locked
    def unregister_table(self, table_name: str) -> None:
        """Remove a table from the catalog and persist the change."""
        if table_name in self._schemas:
            del self._schemas[table_name]
            self._save_catalog()
        if self._column_options.pop(table_name, None) is not None:
            self._save_options()
        if self._table_models.pop(table_name, None) is not None:
            self._save_json(self._models_file, self._table_models)
        if self._computed_columns.pop(table_name, None) is not None:
            self._save_computed()

    @_locked
    def set_table_model(self, table_name: str, model: Dict[str, Any]) -> None:
        """Persist a table's data-model config (``type`` plus optional ``constraints``)."""
        self._table_models[table_name] = json.loads(json.dumps(model))
        self._save_json(self._models_file, self._table_models)

    def get_table_model(self, table_name: str) -> Optional[Dict[str, Any]]:
        """Return the persisted data-model config, or None if never recorded."""
        m = self._table_models.get(table_name)
        return json.loads(json.dumps(m)) if m is not None else None

    def _is_strict(self, table_name: str) -> bool:
        """True if the table's persisted model refuses extra fields (shared rule)."""
        return is_strict_model(self._table_models.get(table_name))

    def list_tables(self) -> list:
        """List all tables."""
        return list(self._schemas.keys())

    def _read_json(self, path: Path) -> Any:
        """Read one catalog JSON file; corruption raises RuntimeError naming it."""
        try:
            with open(path, 'r') as f:
                return json.load(f)
        except (ValueError, UnicodeDecodeError) as exc:
            raise RuntimeError(
                f"{path} is corrupt ({exc}); restore it from backup — it is not rewritten"
            ) from exc

    @staticmethod
    def _bad_shape(path: Path, why: str) -> RuntimeError:
        return RuntimeError(f"{path} has an invalid shape ({why}); restore it from backup")

    def _load_catalog(self) -> None:
        """Load catalog files from disk, validating shape and types (AUD9-4)."""
        if self._catalog_file.exists():
            data = self._read_json(self._catalog_file)
            if not isinstance(data, dict):
                raise self._bad_shape(self._catalog_file, "top level is not an object")
            for t, cols in data.items():
                if not isinstance(cols, dict):
                    raise self._bad_shape(self._catalog_file, f"{t!r} is not an object")
                for c, tn in cols.items():
                    if not isinstance(tn, str):
                        raise self._bad_shape(self._catalog_file, f"{t}.{c}: type is not a string")
                    try:
                        safe_eval.resolve_type(tn)
                    except ValueError as exc:
                        raise self._bad_shape(self._catalog_file, f"{t}.{c}: {exc}") from exc
            self._schemas = data
        if self._models_file.exists():
            data = self._read_json(self._models_file)
            if not isinstance(data, dict) or not all(isinstance(m, dict) for m in data.values()):
                raise self._bad_shape(self._models_file, "expected {table: object}")
            self._table_models = data
        if self._options_file.exists():
            data = self._read_json(self._options_file)
            if not isinstance(data, dict) or not all(isinstance(o, dict) for o in data.values()):
                raise self._bad_shape(self._options_file, "expected {table: object}")
            self._column_options = data
        if self._computed_file.exists():
            data = self._read_json(self._computed_file)
            if not isinstance(data, dict) or not all(
                    isinstance(cc, dict) and all(isinstance(e, str) for e in cc.values())
                    for cc in data.values()):
                raise self._bad_shape(self._computed_file, "expected {table: {column: expr}}")
            for t, cc in data.items():
                for c, e in cc.items():
                    try:  # same whitelist as add_computed_column; never eval
                        safe_eval.compile_expression(e)
                    except (SyntaxError, ValueError) as exc:
                        raise self._bad_shape(
                            self._computed_file, f"{t}.{c}: unsafe or invalid expression "
                            f"({exc})") from exc
            self._computed_columns = data
        # Options/models/computed written for a create that crashed before its
        # schema entry landed are orphans: drop them (in memory) so they cannot leak.
        for orphan in [t for t in self._column_options if t not in self._schemas]:
            del self._column_options[orphan]
        for orphan in [t for t in self._table_models if t not in self._schemas]:
            del self._table_models[orphan]
        for orphan in [t for t in self._computed_columns if t not in self._schemas]:
            del self._computed_columns[orphan]
        # Column options for columns the schema lacks (AUD9-5 crash window).
        for t, opts in self._column_options.items():
            for c in [c for c in opts if c not in self._schemas[t]]:
                del opts[c]
        # Dangling computed columns (AUD9-1 residual): update_schema writes
        # catalog.json before computed_columns.json, so a crash in between
        # leaves computed columns that reference a dropped/renamed column.
        # Run the same transitive fixpoint as update_schema: a computed column
        # survives only if every name it references is a declared column, a
        # surviving computed column, or a whitelisted function name.
        # Lax tables are skipped (a missing key is NULL there).
        dirty = False
        for t, cc in list(self._computed_columns.items()):
            if not self._is_strict(t):
                continue
            kept = dict(cc)
            while True:
                known = (set(self._schemas[t]) | set(kept)
                         | set(safe_eval.SAFE_FUNCTIONS))
                dropped = {c for c, e in kept.items() if _expr_names(e) - known}
                if not dropped:
                    break
                for c in dropped:
                    del kept[c]
            if kept != cc:
                dirty = True
                _log.warning("catalog: dropping computed columns %s of %r that reference "
                             "missing columns (interrupted schema change)",
                             sorted(set(cc) - set(kept)), t)
            if kept:
                self._computed_columns[t] = kept
            else:
                del self._computed_columns[t]
        if dirty:
            try:
                self._save_computed()
            except OSError as exc:  # in-memory view is already clean
                _log.warning("catalog: could not persist cleaned %s: %s",
                             self._computed_file, exc)

    def _save_json(self, path: Path, data: Any) -> None:
        """Write JSON atomically: unique same-dir temp, fsync, rename, dir fsync."""
        with self._save_lock:
            text = json.dumps(data, indent=2)
            fd, tmp = tempfile.mkstemp(prefix='.' + path.name + '.', suffix='.tmp',
                                       dir=str(path.parent))
            try:
                with os.fdopen(fd, 'w') as f:
                    f.write(text)
                    if self._sync_mode != 'none':
                        f.flush()
                        os.fsync(f.fileno())
                os.replace(tmp, path)
            except BaseException:
                try:
                    os.unlink(tmp)
                except OSError:
                    pass
                raise
            self._fsync_dir()

    def _save_options(self) -> None:
        """Persist column options atomically."""
        self._save_json(self._options_file, self._column_options)

    def _save_computed(self) -> None:
        """Persist computed columns atomically (AUD9-1)."""
        self._save_json(self._computed_file, self._computed_columns)

    def _fsync_dir(self) -> None:
        """fsync the catalog directory so a completed rename survives power loss."""
        if self._sync_mode == 'none':
            return
        try:
            fd = os.open(str(self._data_dir), os.O_RDONLY | getattr(os, 'O_DIRECTORY', 0))
            try:
                os.fsync(fd)
            finally:
                os.close(fd)
        except OSError:
            pass

    def _save_catalog(self) -> None:
        """Save catalog to disk (atomic + durable, see ``_save_json``)."""
        self._save_json(self._catalog_file, self._schemas)

    # ------------------------------------------------------------------
    # Computed / virtual columns
    # ------------------------------------------------------------------

    @_locked
    def add_computed_column(
        self, table_name: str, column_name: str, expression: str
    ) -> None:
        """Register a virtual column computed from an expression."""
        if table_name not in self._schemas:
            raise KeyError(f"Unknown table: {table_name}")
        if column_name in self._schemas[table_name]:
            raise ValueError(f"Column '{column_name}' already exists as a regular column")
        if table_name not in self._computed_columns:
            self._computed_columns[table_name] = {}
        if column_name in self._computed_columns[table_name]:
            raise ValueError(f"Computed column '{column_name}' already exists")
        try:
            safe_eval.compile_expression(expression)    # reject unsafe / invalid now
            # AUD9-1 r4: a strict table can never hold an undeclared key, so
            # refuse the reference now instead of dropping it on reopen.
            check_strict_refs(self._table_models.get(table_name), expression,
                              self._schemas[table_name],
                              self._computed_columns[table_name])
        except BaseException:
            if not self._computed_columns[table_name]:
                del self._computed_columns[table_name]
            raise
        self._computed_columns[table_name][column_name] = expression
        try:
            self._save_computed()
        except BaseException:
            del self._computed_columns[table_name][column_name]
            if not self._computed_columns[table_name]:
                del self._computed_columns[table_name]
            raise

    def get_computed_columns(self, table_name: str) -> Dict[str, str]:
        """Return all computed columns for a table."""
        if table_name not in self._schemas:
            raise KeyError(f"Unknown table: {table_name}")
        return dict(self._computed_columns.get(table_name, {}))

    @_locked
    def remove_computed_column(self, table_name: str, column_name: str) -> None:
        """Remove a computed column from a table."""
        if table_name not in self._schemas:
            raise KeyError(f"Unknown table: {table_name}")
        computed = self._computed_columns.get(table_name, {})
        if column_name not in computed:
            raise KeyError(f"Computed column '{column_name}' does not exist")
        expression = computed.pop(column_name)
        if not computed:
            self._computed_columns.pop(table_name, None)
        try:
            self._save_computed()
        except BaseException:
            self._computed_columns.setdefault(table_name, {})[column_name] = expression
            raise

    def evaluate_computed_columns(
        self, table_name: str, row: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Evaluate all computed columns for a given row."""
        if table_name not in self._schemas:
            raise KeyError(f"Unknown table: {table_name}")
        result = dict(row)
        computed = self._computed_columns.get(table_name, {})
        for col_name, expression in computed.items():
            try:
                result[col_name] = safe_eval.evaluate(expression, row)
            except Exception:
                result[col_name] = None
        return result

    # ------------------------------------------------------------------
    # Schema diff and comparison
    # ------------------------------------------------------------------

    def schema_diff(
        self, schema_a: Dict[str, type], schema_b: Dict[str, type]
    ) -> Dict[str, Any]:
        """Compare two schemas and return the differences."""
        added = {k: v for k, v in schema_b.items() if k not in schema_a}
        removed = {k: v for k, v in schema_a.items() if k not in schema_b}
        modified = {}
        for k in schema_a:
            if k in schema_b and schema_a[k] != schema_b[k]:
                modified[k] = {'old': schema_a[k], 'new': schema_b[k]}
        return {'added': added, 'removed': removed, 'modified': modified}

    # ------------------------------------------------------------------
    # Automatic migration generation
    # ------------------------------------------------------------------

    def generate_migration(
        self,
        table_name: str,
        old_schema: Dict[str, type],
        new_schema: Dict[str, type],
    ) -> List[Dict[str, Any]]:
        """Generate a list of DDL operations to transform old_schema into new_schema."""
        diff = self.schema_diff(old_schema, new_schema)
        operations: List[Dict[str, Any]] = []
        for col, col_type in diff['added'].items():
            operations.append({
                'action': 'ADD_COLUMN',
                'table': table_name,
                'column': col,
                'type': col_type,
            })
        for col, col_type in diff['removed'].items():
            operations.append({
                'action': 'DROP_COLUMN',
                'table': table_name,
                'column': col,
                'type': col_type,
            })
        for col, types in diff['modified'].items():
            operations.append({
                'action': 'MODIFY_COLUMN',
                'table': table_name,
                'column': col,
                'old_type': types['old'],
                'new_type': types['new'],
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
        """Not supported on the file-backed catalog (AUD9-3).

        This catalog has no access to the stored rows, so it cannot convert
        data; changing only the type string would leave rows inconsistent
        with the schema. Use ALTER TABLE / online DDL instead.

        Raises:
            KeyError: If the table or column does not exist.
            NotImplementedError: Always, for an existing column.
        """
        if table_name not in self._schemas:
            raise KeyError(f"Unknown table: {table_name}")
        if column_name not in self._schemas[table_name]:
            raise KeyError(f"Unknown column: {column_name}")
        raise NotImplementedError(
            "FileBackedCatalogService.transform_column cannot convert stored rows; "
            "use ALTER TABLE (online DDL) to change a column type")
