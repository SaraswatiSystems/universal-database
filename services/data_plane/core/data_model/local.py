# In-process Data Model Service implementation

import copy
import json
import math
import threading
from datetime import datetime
from collections import deque
from typing import Any, Dict, List, Optional, Tuple
from services.data_plane.core.data_model.interface import DataModelService, NotNullViolationError


_TYPE_NAMES = {'int': int, 'float': float, 'str': str, 'bool': bool,
               'bytes': bytes, 'list': list, 'dict': dict}


def _as_type(field_type):
    """Resolve a type object or a type name ('int') to a type; None if unknown."""
    if isinstance(field_type, type):
        return field_type
    if isinstance(field_type, str):
        return _TYPE_NAMES.get(field_type.lower())
    return None


def _check_type(value, field_type):
    """True if ``value`` already has the declared type (unknown specs always pass)."""
    t = _as_type(field_type)
    if t is None or t is object:
        return True
    if t is float:
        # NaN/inf are refused (AUD9-10): they break ordering, equality and JSON.
        if isinstance(value, float):
            return math.isfinite(value)
        return isinstance(value, int) and not isinstance(value, bool)
    if t is int:
        return isinstance(value, int) and not isinstance(value, bool)  # AUD9-10
    if t is bool:
        return isinstance(value, bool)
    return isinstance(value, t)


def _convert_value(value, field_type):
    """Losslessly convert ``value`` to the declared type; None if impossible."""
    t = _as_type(field_type)
    try:
        if t is int:
            if isinstance(value, float) and value.is_integer():
                return int(value)
            if isinstance(value, str):
                digits = value.strip()
                if digits[:1] in '+-':
                    digits = digits[1:]
                # ASCII digits only ('²'.isdigit() is True but int('²') fails)
                if digits and digits.isascii() and digits.isdigit() and len(digits) <= 4300:
                    return int(value)
        elif t is float:
            if isinstance(value, str):
                f = float(value)
                return f if math.isfinite(f) else None
        elif t is str:
            if isinstance(value, (int, float)) and not isinstance(value, bool):
                return str(value)
    except ValueError:
        return None
    return None


class InProcessDataModelService(DataModelService):
    """In-process implementation of data model service supporting row, document,
    graph, and composite type models."""

    def __init__(self):
        self._models = {}
        self._auto_counters: Dict[Tuple[str, str], int] = {}
        self._auto_lock = threading.Lock()

        # Graph storage: model_name -> graph data
        self._graphs: Dict[str, Dict[str, Any]] = {}

        # Composite type registry: type_name -> {field_name: type}
        self._composite_types: Dict[str, Dict[str, type]] = {}

    def _resolve_field_config(self, field_spec: Any) -> Dict[str, Any]:
        """Resolve a field specification to a normalized config dict.

        Handles bare types (``int``), extended dicts
        (``{'type': int, 'nullable': True}``), and composite type names
        (``'address'``) that have been registered via
        :meth:`register_composite_type`.

        Args:
            field_spec: A Python type, a dict with extended config, or a
                string naming a registered composite type.

        Returns:
            Dict with keys 'type', 'nullable', 'auto_increment', and
            optionally 'composite' (str name when a composite type is used).
        """
        # Extended dict format
        if isinstance(field_spec, dict) and 'type' in field_spec:
            cfg: Dict[str, Any] = {
                'type': field_spec['type'],
                'nullable': bool(field_spec.get('nullable', False)),
                'auto_increment': bool(field_spec.get('auto_increment', False)),
                # Declared NOT NULL: an explicit None is rejected too (legacy
                # strict columns only require presence).
                'not_null': bool(field_spec.get('not_null', False)),
            }
            # The type value itself might be a composite type name
            if isinstance(field_spec['type'], str) and field_spec['type'] in self._composite_types:
                cfg['composite'] = field_spec['type']
                cfg['type'] = 'dict'  # underlying Python type is dict
            return cfg

        # String referencing a registered composite type
        if isinstance(field_spec, str) and field_spec in self._composite_types:
            return {
                'type': 'dict',
                'nullable': False,
                'auto_increment': False,
                'composite': field_spec,
            }

        # Old format: field_spec is a bare type (e.g. int, str)
        return {
            'type': field_spec,
            'nullable': False,
            'auto_increment': False,
        }

    def register_model(self, name: str, config: Dict[str, Any]) -> None:
        """Register a data model.

        Config format:
        {
            'type': 'row' | 'document' | 'kv' | 'graph' | 'timeseries',
            'schema': {...},  # Type-specific schema
            'constraints': {...}  # Optional constraints
        }

        Schema fields support both old format ``{'id': int}`` and new
        extended format ``{'id': {'type': int, 'nullable': True, 'auto_increment': True}}``.
        """
        if name in self._models:
            raise ValueError(f"Model already registered: {name}")

        model_type = config.get('type', 'row')
        if model_type not in ('row', 'document', 'kv', 'graph', 'timeseries'):
            raise ValueError(f"Unknown model type: {model_type}")
        if 'unique' in (config.get('constraints') or {}):
            raise ValueError(
                "UNIQUE is enforced by the constraints service; use constraint_add_unique")

        raw_schema = config.get('schema', {})

        # Parse the schema: build a resolved schema and track auto-increment fields
        resolved_schema: Dict[str, Dict[str, Any]] = {}
        for field_name, field_spec in raw_schema.items():
            field_cfg = self._resolve_field_config(field_spec)
            resolved_schema[field_name] = field_cfg

            # Initialise auto-increment counter
            if field_cfg['auto_increment']:
                with self._auto_lock:
                    self._auto_counters[(name, field_name)] = 1

        self._models[name] = {
            'type': model_type,
            'schema': raw_schema,
            'resolved_schema': resolved_schema,
            'constraints': config.get('constraints', {}),
        }
        self._models[name]['_fast'] = self._compile_fast_check(raw_schema, resolved_schema)

    @staticmethod
    def _compile_fast_check(raw_schema: Dict[str, Any],
                            resolved_schema: Dict[str, Dict[str, Any]]):
        """Precompute (column set, [(column, isinstance types)]) for the common case.

        A record whose keys equal the schema's and whose values already have the
        exact declared types needs no validation or normalisation work. Returns
        None when any column type isn't a plain Python type (then the full path runs).
        """
        checks = []
        for col, spec in raw_schema.items():
            cfg = resolved_schema.get(col) or {}
            t = cfg.get('type', spec)
            if not isinstance(t, type) or t is object:
                return None
            # bool is an int subclass; float accepts only real floats here (ints take
            # the full path, which converts them).
            checks.append((col, (t,)))
        return frozenset(raw_schema), tuple(checks)

    def _is_fast_valid(self, model_config: Dict[str, Any], record: Dict[str, Any]) -> bool:
        fast = model_config.get('_fast')
        if fast is None or model_config['type'] != 'row' or model_config['constraints']:
            return False
        keys, checks = fast
        if len(record) != len(keys) or not keys.issuperset(record):
            return False
        for col, types in checks:
            v = record[col]
            if type(v) not in types:
                return False
            if type(v) is float and not math.isfinite(v):
                return False
        return True

    def validate_and_normalize(self, model: str,
                               record: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        """Validate then normalize ``record`` with a single fast-path check.

        Same result as ``validate_record`` + ``normalize_record`` on a copy, but the
        fast check runs once. The caller's dict is never mutated.

        Returns:
            The normalized new dict, or None when no model is registered for ``model``.

        Raises:
            ValueError / TypeError: the record is invalid.
        """
        model_config = self._models.get(model)
        if model_config is None:
            return None
        if self._is_fast_valid(model_config, record):
            return dict(record)  # complete and already correctly typed
        record = dict(record)  # validation converts values in place
        self.validate_record(model, record)
        return self.normalize_record(model, record)

    def validate_fields(self, model: str, fields: Dict[str, Any],
                        merged: Optional[Dict[str, Any]] = None) -> Optional[Dict[str, Any]]:
        """Validate and normalize only ``fields`` with the model's per-field rules.

        FACADE-UPDATE-LEGACY: the same type, coercion, finiteness, NOT NULL and
        extra-field rules ``validate_and_normalize`` applies to these fields on
        insert; fields not given (and required-field presence) are not checked.

        Returns:
            Normalized copy of ``fields``, or None when no model is registered.

        Raises:
            ValueError / TypeError: a given field is invalid.
        """
        cfg = self._models.get(model)
        if cfg is None:
            return None
        model_type, schema = cfg['type'], cfg['schema']
        constraints = cfg['constraints'] or {}
        rec = dict(fields)
        if model_type in ('row', 'timeseries'):
            resolved = cfg.get('resolved_schema', {})
            if model_type == 'timeseries':
                tf = constraints.get('time_field', 'timestamp')
                ts = rec.get(tf, 0)
                if tf in rec and (ts is None or isinstance(ts, bool)
                                  or not isinstance(ts, (int, float, datetime))):
                    self._validate_timeseries({tf: ts}, {}, {'time_field': tf}, {})
            sub = {k: schema[k] for k in rec if k in schema}
            sub_res = {k: resolved[k] for k in sub if k in resolved}
            self._validate_row(rec, sub, constraints, sub_res)
            for k, v in rec.items():  # normalize_record's coercion for present fields
                if k not in sub or v is None:
                    continue
                t = _as_type(sub_res[k]['type'] if k in sub_res else sub[k])
                if t is None or t is object:
                    continue
                if t is float and isinstance(v, int) and not isinstance(v, bool):
                    if model_type == 'row':  # insert keeps int on timeseries
                        rec[k] = float(v)
                elif not _check_type(v, t):
                    converted = _convert_value(v, t)
                    if converted is not None:
                        rec[k] = converted
            return rec
        if model_type == 'document':
            self._validate_document(rec, schema, {})
            # Whole-document constraints (max_size_kb) apply to the record that
            # will be stored, so check them on the merged row when given.
            if merged is not None and constraints.get('max_size_kb'):
                self._validate_document(dict(merged), {},
                                        {'max_size_kb': constraints['max_size_kb']})
            return rec
        if model_type == 'kv':
            if 'key' in rec and not _check_type(rec['key'], schema.get('key_type', 'str')):
                raise TypeError(f"Key must be {schema.get('key_type', 'str')}")
            vt = schema.get('value_type')
            if 'value' in rec and vt and not _check_type(rec['value'], vt):
                raise TypeError(f"Value must be {vt}")
            if not constraints.get('allow_extra_fields', False):
                for k in rec:
                    if k not in ('key', 'value'):
                        raise ValueError(f"Unexpected field in KV record: {k}")
            return rec
        if model_type == 'graph':
            self._validate_graph(rec, schema)
            return rec
        raise ValueError(f"Unknown model type: {model_type}")

    @staticmethod
    def _extra_fields_ok(model_type: str, constraints: Dict[str, Any]) -> bool:
        """THE extra-field rule: only row/timeseries models (validated by
        ``_validate_row``) refuse unknown fields, unless ``allow_extra_fields``."""
        if model_type == 'kv':
            return bool((constraints or {}).get('allow_extra_fields', False))
        if model_type not in ('row', 'timeseries'):
            return True  # document / graph accept extra fields
        return bool((constraints or {}).get('allow_extra_fields', False))

    def accepts_extra_fields(self, model: str) -> bool:
        """True if records of ``model`` may carry fields outside its schema
        (the same rule ``validate_record`` applies on insert)."""
        cfg = self.get_model(model)
        return self._extra_fields_ok(cfg['type'], cfg.get('constraints') or {})

    def validate_record(self, model: str, record: Dict[str, Any]) -> bool:
        """Validate record against model schema and constraints."""
        model_config = self.get_model(model)
        if self._is_fast_valid(model_config, record):
            return True
        model_type = model_config['type']
        schema = model_config['schema']
        constraints = model_config['constraints']
        resolved_schema = model_config.get('resolved_schema', {})

        if model_type == 'row':
            return self._validate_row(record, schema, constraints, resolved_schema)
        elif model_type == 'document':
            return self._validate_document(record, schema, constraints)
        elif model_type == 'kv':
            return self._validate_kv(record, schema, constraints)
        elif model_type == 'graph':
            return self._validate_graph(record, schema)
        elif model_type == 'timeseries':
            return self._validate_timeseries(record, schema, constraints, resolved_schema)
        raise ValueError(f"Unknown model type: {model_type}")

    def _validate_graph(self, record: Dict[str, Any], schema: Dict[str, Any]) -> bool:
        """Validate a graph record: a dict whose schema'd properties have the right types."""
        if not isinstance(record, dict):
            raise TypeError("Graph record must be a dictionary")
        self._validate_graph_properties(record, schema, "graph")
        return True

    def _validate_timeseries(self, record: Dict[str, Any], schema: Dict[str, Any],
                             constraints: Dict[str, Any],
                             resolved_schema: Dict[str, Dict[str, Any]]) -> bool:
        """Validate a time-series record: a numeric/datetime time field plus row rules."""
        if not isinstance(record, dict):
            raise TypeError("Time-series record must be a dictionary")
        time_field = constraints.get('time_field', 'timestamp')
        ts = record.get(time_field)
        if ts is None:
            raise ValueError(f"Time-series record requires non-null '{time_field}'")
        if isinstance(ts, bool) or not isinstance(ts, (int, float, datetime)):
            raise TypeError(
                f"Time-series field '{time_field}' must be int, float or datetime, "
                f"got {type(ts).__name__}")
        return self._validate_row(record, schema, constraints, resolved_schema)

    def normalize_record(self, model: str, record: Dict[str, Any]) -> Dict[str, Any]:
        """Normalize record by applying defaults and type conversions.

        For row models this handles:
        - Auto-increment fields: assigns the next counter value when the field
          is missing from the record.
        - Nullable fields: defaults to ``None`` instead of a type default when
          the field is missing.
        - Regular fields: falls back to a type-based default value.
        """
        model_config = self.get_model(model)
        if self._is_fast_valid(model_config, record):
            return dict(record)  # complete and already correctly typed
        model_type = model_config['type']
        schema = model_config['schema']
        resolved_schema = model_config.get('resolved_schema', {})

        normalized = dict(record)

        if model_type == 'row':
            # Apply default values for missing fields and type coercion for existing ones
            for field_name, field_spec in schema.items():
                field_cfg = resolved_schema.get(field_name)

                if field_name not in normalized:
                    if field_cfg and field_cfg['auto_increment']:
                        normalized[field_name] = self.next_auto_increment(model, field_name)
                    elif field_cfg and field_cfg['nullable']:
                        normalized[field_name] = None
                    else:
                        # Legacy path: field_spec is a bare type
                        field_type = field_cfg['type'] if field_cfg else field_spec
                        normalized[field_name] = self._get_default_value(field_type)
                else:
                    # Coerce existing values to the declared type when possible
                    t = _as_type(field_cfg['type'] if field_cfg else field_spec)
                    val = normalized[field_name]
                    if t is None or t is object or val is None:
                        continue
                    if t is float and isinstance(val, int) and not isinstance(val, bool):
                        normalized[field_name] = float(val)  # documented int -> float widening
                    elif not _check_type(val, t):
                        converted = _convert_value(val, t)
                        if converted is not None:
                            normalized[field_name] = converted
                        # else: left as-is (validate_record is the gate)
        elif model_type == 'document':
            # Documents are flexible, just ensure it's a dict
            if not isinstance(normalized, dict):
                raise TypeError("Document records must be dictionaries")

        return normalized

    def unregister_model(self, name: str) -> bool:
        """Remove a model (table dropped or schema replaced). Returns True if it existed."""
        return self._models.pop(name, None) is not None

    def get_model(self, name: str) -> Dict[str, Any]:
        """Get model configuration."""
        if name not in self._models:
            raise KeyError(f"Unknown model: {name}")
        return self._models[name]

    def next_auto_increment(self, model: str, field: str) -> int:
        """Get the next auto-increment value for a field.

        Thread-safe: uses an internal lock to guarantee unique sequential values.

        Args:
            model: Model name
            field: Field name configured with auto_increment

        Returns:
            Next integer value in the auto-increment sequence

        Raises:
            KeyError: If the model/field pair has no auto-increment counter.
        """
        key = (model, field)
        with self._auto_lock:
            if key not in self._auto_counters:
                raise KeyError(
                    f"No auto-increment counter for field '{field}' on model '{model}'"
                )
            value = self._auto_counters[key]
            self._auto_counters[key] = value + 1
            return value

    def reset_auto_increment(self, model: str, field: str, value: int) -> None:
        """Reset the auto-increment counter for a field.

        Args:
            model: Model name
            field: Field name configured with auto_increment
            value: Value to reset the counter to (next call returns this value)

        Raises:
            KeyError: If the model/field pair has no auto-increment counter.
        """
        key = (model, field)
        with self._auto_lock:
            if key not in self._auto_counters:
                raise KeyError(
                    f"No auto-increment counter for field '{field}' on model '{model}'"
                )
            self._auto_counters[key] = value

    def _validate_row(self, record: Dict[str, Any], schema: Dict[str, type],
                      constraints: Dict[str, Any],
                      resolved_schema: Dict[str, Dict[str, Any]] = None) -> bool:
        """Validate row-based record.

        Supports extended field configs via *resolved_schema* while remaining
        backward-compatible with bare-type schemas.
        """
        if resolved_schema is None:
            resolved_schema = {}

        # Check all schema fields are present
        for field_name, field_spec in schema.items():
            field_cfg = resolved_schema.get(field_name)

            if field_name not in record:
                # Auto-increment fields may be absent (filled by normalize)
                if field_cfg and field_cfg['auto_increment']:
                    continue
                # Nullable fields may be absent (default to None)
                if field_cfg and field_cfg['nullable']:
                    continue
                if constraints.get('allow_missing', False):
                    continue
                raise NotNullViolationError(f"Missing required field: {field_name}")

            # Type check
            value = record[field_name]
            field_type = field_cfg['type'] if field_cfg else field_spec

            # Allow None for nullable fields
            if value is None:
                if field_cfg and field_cfg['nullable']:
                    continue
                if field_cfg and field_cfg.get('not_null'):
                    raise NotNullViolationError(f"NULL value in NOT NULL column: {field_name}")
                # Legacy behaviour: None was already allowed (skipped type check)
                continue

            if not _check_type(value, field_type):
                # Try to convert
                converted = _convert_value(value, field_type)
                if converted is not None:
                    record[field_name] = converted
                elif isinstance(field_type, type):
                    raise TypeError(
                        f"Field '{field_name}' expects {field_type.__name__}, "
                        f"got {type(value).__name__}: {value!r}"
                    )
                # non-type specs (e.g. compiled/string types): accept as-is

        # Check for extra fields
        if not self._extra_fields_ok('row', constraints):
            for field_name in record:
                if field_name not in schema:
                    raise ValueError(f"Unexpected field: {field_name}")

        return True

    def _validate_document(self, record: Dict[str, Any], schema: Dict[str, Any],
                           constraints: Dict[str, Any]) -> bool:
        """Validate document-based record."""
        if not isinstance(record, dict):
            raise TypeError("Document must be a dictionary")

        # If schema is provided, validate against it
        if schema:
            for field_name, field_spec in schema.items():
                if field_name in record:
                    value = record[field_name]
                    expected_type = field_spec.get('type') if isinstance(field_spec, dict) else field_spec
                    if expected_type and not _check_type(value, expected_type):
                        raise TypeError(
                            f"Field {field_name} expected {expected_type}"
                        )

        # Check size constraints
        max_size = constraints.get('max_size_kb')
        if max_size:
            try:
                encoded = json.dumps(record, allow_nan=False)
            except (TypeError, ValueError, RecursionError) as exc:
                raise ValueError(
                    "Document with max_size_kb must be JSON-serialisable (no bytes, "
                    f"NaN/inf or excessive nesting): {type(exc).__name__}") from None
            size_kb = len(encoded.encode()) / 1024
            if size_kb > max_size:
                raise ValueError(f"Document exceeds max size: {size_kb:.2f}KB > {max_size}KB")

        return True

    def _validate_kv(self, record: Dict[str, Any], schema: Dict[str, Any],
                     constraints: Dict[str, Any]) -> bool:
        """Validate key-value record."""
        if 'key' not in record:
            raise ValueError("KV record must have 'key' field")
        if 'value' not in record:
            raise ValueError("KV record must have 'value' field")

        # Check key type
        key_type = schema.get('key_type', 'str')
        if not _check_type(record['key'], key_type):
            raise TypeError(f"Key must be {key_type}")

        # Check value type if specified
        value_type = schema.get('value_type')
        if value_type and not _check_type(record['value'], value_type):
            raise TypeError(f"Value must be {value_type}")

        # AUD9-10: a KV record is exactly {key, value} unless allow_extra_fields.
        if not (constraints or {}).get('allow_extra_fields', False):
            for field_name in record:
                if field_name not in ('key', 'value'):
                    raise ValueError(f"Unexpected field in KV record: {field_name}")

        return True

    _DEFAULTS = {int: 0, float: 0.0, str: '', bool: False, bytes: b'',
                 list: [], dict: {}}

    def _get_default_value(self, field_type) -> Any:
        """Default for a type object or type name; a fresh copy for mutable types."""
        t = _as_type(field_type)
        return copy.deepcopy(self._DEFAULTS.get(t)) if t is not None else None

    # ------------------------------------------------------------------
    # Graph model operations
    # ------------------------------------------------------------------

    def create_graph_model(self, model_name: str, vertex_schema: Dict[str, type],
                           edge_schema: Dict[str, type]) -> None:
        """Create a graph model with vertex and edge type definitions.

        Args:
            model_name: Name for the graph model
            vertex_schema: Schema dict for vertex properties
            edge_schema: Schema dict for edge properties

        Raises:
            ValueError: If model_name already exists
        """
        if model_name in self._graphs:
            raise ValueError(f"Graph model already exists: {model_name}")

        self._graphs[model_name] = {
            'vertex_schema': vertex_schema,
            'edge_schema': edge_schema,
            'vertices': {},           # vertex_id -> properties dict
            'adj_out': {},            # vertex_id -> list of edge dicts
            'adj_in': {},             # vertex_id -> list of edge dicts
        }

    def add_vertex(self, model_name: str, vertex_id: str,
                   properties: Dict[str, Any]) -> None:
        """Add a vertex to a graph model.

        Args:
            model_name: Graph model name
            vertex_id: Unique identifier for the vertex
            properties: Vertex properties

        Raises:
            KeyError: If model_name does not exist
            ValueError: If vertex_id already exists
        """
        graph = self._get_graph(model_name)

        if vertex_id in graph['vertices']:
            raise ValueError(f"Vertex already exists: {vertex_id}")

        # Validate properties against vertex schema
        self._validate_graph_properties(
            properties, graph['vertex_schema'], "vertex"
        )

        graph['vertices'][vertex_id] = dict(properties)
        graph['adj_out'][vertex_id] = []
        graph['adj_in'][vertex_id] = []

    def add_edge(self, model_name: str, from_vertex: str, to_vertex: str,
                 edge_type: str, properties: Optional[Dict[str, Any]] = None) -> None:
        """Add a directed edge between two vertices.

        Args:
            model_name: Graph model name
            from_vertex: Source vertex ID
            to_vertex: Target vertex ID
            edge_type: Label/type for the edge
            properties: Optional edge properties

        Raises:
            KeyError: If model_name, from_vertex, or to_vertex does not exist
        """
        graph = self._get_graph(model_name)
        props = properties or {}

        if from_vertex not in graph['vertices']:
            raise KeyError(f"Source vertex not found: {from_vertex}")
        if to_vertex not in graph['vertices']:
            raise KeyError(f"Target vertex not found: {to_vertex}")

        # Validate edge properties against edge schema
        self._validate_graph_properties(
            props, graph['edge_schema'], "edge"
        )

        edge_record = {
            'from_vertex': from_vertex,
            'to_vertex': to_vertex,
            'edge_type': edge_type,
            'properties': dict(props),
        }

        graph['adj_out'][from_vertex].append(edge_record)
        graph['adj_in'][to_vertex].append(edge_record)

    def get_neighbors(self, model_name: str, vertex_id: str,
                      direction: str = 'out') -> List[Dict[str, Any]]:
        """Get neighboring vertices for a given vertex.

        Args:
            model_name: Graph model name
            vertex_id: Vertex to find neighbors for
            direction: 'out', 'in', or 'both'

        Returns:
            List of neighbor dicts with 'vertex_id', 'edge_type',
            'properties', and 'direction'.

        Raises:
            KeyError: If model_name or vertex_id does not exist
            ValueError: If direction is invalid
        """
        if direction not in ('out', 'in', 'both'):
            raise ValueError(f"Invalid direction: {direction}. Must be 'out', 'in', or 'both'")

        graph = self._get_graph(model_name)
        if vertex_id not in graph['vertices']:
            raise KeyError(f"Vertex not found: {vertex_id}")

        neighbors: List[Dict[str, Any]] = []

        if direction in ('out', 'both'):
            for edge in graph['adj_out'].get(vertex_id, []):
                neighbors.append({
                    'vertex_id': edge['to_vertex'],
                    'edge_type': edge['edge_type'],
                    'properties': copy.deepcopy(edge['properties']),
                    'direction': 'out',
                })

        if direction in ('in', 'both'):
            for edge in graph['adj_in'].get(vertex_id, []):
                neighbors.append({
                    'vertex_id': edge['from_vertex'],
                    'edge_type': edge['edge_type'],
                    'properties': copy.deepcopy(edge['properties']),
                    'direction': 'in',
                })

        return neighbors

    def traverse_bfs(self, model_name: str, start_vertex: str,
                     max_depth: int) -> List[Dict[str, Any]]:
        """Perform breadth-first traversal from a starting vertex.

        Args:
            model_name: Graph model name
            start_vertex: Vertex to start traversal from
            max_depth: Maximum traversal depth (0 = only start vertex)

        Returns:
            List of dicts with 'vertex_id', 'depth', and 'properties'.

        Raises:
            KeyError: If model_name or start_vertex does not exist
        """
        graph = self._get_graph(model_name)
        if start_vertex not in graph['vertices']:
            raise KeyError(f"Vertex not found: {start_vertex}")

        visited: List[Dict[str, Any]] = []
        seen = set()

        queue: deque = deque()
        queue.append((start_vertex, 0))
        seen.add(start_vertex)

        while queue:
            current_id, depth = queue.popleft()

            visited.append({
                'vertex_id': current_id,
                'depth': depth,
                'properties': dict(graph['vertices'][current_id]),
            })

            if depth < max_depth:
                for edge in graph['adj_out'].get(current_id, []):
                    neighbor_id = edge['to_vertex']
                    if neighbor_id not in seen:
                        seen.add(neighbor_id)
                        queue.append((neighbor_id, depth + 1))

        return visited

    def _get_graph(self, model_name: str) -> Dict[str, Any]:
        """Retrieve graph data or raise KeyError.

        Args:
            model_name: Graph model name

        Returns:
            Internal graph data dict

        Raises:
            KeyError: If the graph model does not exist
        """
        if model_name not in self._graphs:
            raise KeyError(f"Graph model not found: {model_name}")
        return self._graphs[model_name]

    @staticmethod
    def _validate_graph_properties(properties: Dict[str, Any],
                                   schema: Dict[str, type],
                                   entity_kind: str) -> None:
        """Validate properties against a graph vertex/edge schema.

        Only checks types for properties that appear in the schema.  Extra
        properties that are not in the schema are allowed (graph data is
        semi-structured).

        Args:
            properties: Property dict to validate
            schema: Expected field types
            entity_kind: 'vertex' or 'edge' (used in error messages)

        Raises:
            TypeError: If a field value has the wrong type
        """
        for field_name, expected_type in schema.items():
            if field_name in properties:
                value = properties[field_name]
                if value is not None and not _check_type(value, expected_type):
                    raise TypeError(
                        f"Graph {entity_kind} property '{field_name}' expected "
                        f"{expected_type}"
                    )

    # ------------------------------------------------------------------
    # Composite (nested) type operations
    # ------------------------------------------------------------------

    def register_composite_type(self, type_name: str,
                                fields: Dict[str, type]) -> None:
        """Register a named composite (nested struct) type.

        Args:
            type_name: Name for the composite type (e.g. 'address')
            fields: Dict mapping field names to Python types

        Raises:
            ValueError: If type_name already exists
        """
        if type_name in self._composite_types:
            raise ValueError(f"Composite type already registered: {type_name}")
        self._composite_types[type_name] = dict(fields)

    def validate_composite(self, type_name: str,
                           value: Dict[str, Any]) -> bool:
        """Validate a dict value against a registered composite type.

        Args:
            type_name: Registered composite type name
            value: Dict to validate

        Returns:
            True if valid

        Raises:
            KeyError: If type_name is not registered
            TypeError: If a field has the wrong type or value is not a dict
            ValueError: If a required field is missing
        """
        if type_name not in self._composite_types:
            raise KeyError(f"Unknown composite type: {type_name}")

        if not isinstance(value, dict):
            raise TypeError(
                f"Composite type '{type_name}' expects a dict, "
                f"got {type(value).__name__}"
            )

        fields = self._composite_types[type_name]

        # Check all required fields are present
        for field_name, field_type in fields.items():
            if field_name not in value:
                raise ValueError(
                    f"Missing required field '{field_name}' for composite type '{type_name}'"
                )
            field_value = value[field_name]
            if field_value is not None:
                # Support nested composite types
                if isinstance(field_type, str) and field_type in self._composite_types:
                    self.validate_composite(field_type, field_value)
                elif isinstance(field_type, str) and _as_type(field_type) is None:
                    # Unregistered composite / unknown type name: fail closed.
                    raise TypeError(
                        f"Field '{field_name}' in composite type '{type_name}' "
                        f"references an unknown type"
                    )
                elif not _check_type(field_value, field_type):
                    raise TypeError(
                        f"Field '{field_name}' in composite type '{type_name}' "
                        f"expected {field_type}"
                    )

        return True
