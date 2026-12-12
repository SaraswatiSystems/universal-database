"""Schema Service Implementation."""

import json
import os
import threading
import uuid
from datetime import datetime
from typing import Any, Dict, List, Optional

from .interfaces import ISchemaService, SchemaVersion, SchemaValidationResult

SCHEMA_FILE = "schemas.json"
COMPATIBILITY_MODES = ("backward", "none")

# Allowed field type names. "string" is a legacy alias of "str". A field type
# may also be a nested schema: a dict with "fields" (and optional
# "required" / "defaults"). Anything else is rejected at register/update time.
TYPE_MAP: Dict[str, type] = {
    "int": int, "float": float, "str": str, "string": str,
    "bool": bool, "list": list, "dict": dict,
}
_DEF_KEYS = {"fields", "required", "defaults"}


class SchemaStoreCorrupt(Exception):
    """schemas.json exists but cannot be parsed. The file is left untouched."""


class InvalidSchemaDefinition(ValueError):
    """A schema definition uses an unknown type name or malformed structure."""


def validate_definition(definition: Any, path: str = "") -> None:
    """Raise InvalidSchemaDefinition unless ``definition`` is well formed.

    Format: {"fields": {name: type}, "required": [names],
    "defaults": {name: value}} where type is a TYPE_MAP key or a nested
    definition dict.
    """
    where = path or "<root>"
    if not isinstance(definition, dict):
        raise InvalidSchemaDefinition(f"{where}: definition must be a dict")
    unknown = set(definition) - _DEF_KEYS
    if unknown:
        raise InvalidSchemaDefinition(f"{where}: unknown keys {sorted(unknown)}")
    fields = definition.get("fields", {})
    if not isinstance(fields, dict):
        raise InvalidSchemaDefinition(f"{where}: 'fields' must be a dict")
    for name, ftype in fields.items():
        fpath = f"{path}.{name}" if path else name
        if isinstance(ftype, dict):
            validate_definition(ftype, fpath)
        elif not isinstance(ftype, str) or ftype not in TYPE_MAP:
            raise InvalidSchemaDefinition(
                f"{fpath}: unknown type {ftype!r} (allowed: "
                f"{sorted(TYPE_MAP)} or a nested schema dict)")
    required = definition.get("required", [])
    if not isinstance(required, list) or any(r not in fields for r in required):
        raise InvalidSchemaDefinition(
            f"{where}: 'required' must list declared fields")
    defaults = definition.get("defaults", {})
    if not isinstance(defaults, dict) or any(d not in fields for d in defaults):
        raise InvalidSchemaDefinition(
            f"{where}: 'defaults' must map declared fields")


class SchemaService(ISchemaService):
    """Schema management and validation service.

    Thread-safe (one RLock guards all state). In-memory by default; pass
    ``data_dir`` to persist every mutation to ``<data_dir>/schemas.json``
    (written atomically: temp file + fsync + os.replace) and reload it on
    construction.
    """

    def __init__(self, data_dir: Optional[str] = None) -> None:
        self.schemas: Dict[str, List[SchemaVersion]] = {}  # name -> versions
        self._lock = threading.RLock()
        self._data_dir = data_dir
        if data_dir is not None:
            os.makedirs(data_dir, exist_ok=True)
            self._load()

    # ── persistence ─────────────────────────────
    def _path(self) -> str:
        return os.path.join(self._data_dir, SCHEMA_FILE)

    def _load(self) -> None:
        path = self._path()
        if not os.path.exists(path):
            return
        try:
            with open(path, "r", encoding="utf-8") as f:
                raw = json.load(f)
            loaded = {}
            for name, versions in raw["schemas"].items():
                loaded[name] = [
                    SchemaVersion(
                        version_id=v["version_id"],
                        schema_name=name,
                        schema_definition=v["schema_definition"],
                        created_at=datetime.fromisoformat(v["created_at"]),
                        metadata=v.get("metadata", {}),
                    )
                    for v in versions
                ]
        except (ValueError, KeyError, TypeError, AttributeError) as e:
            raise SchemaStoreCorrupt(
                f"{path} is corrupt ({type(e).__name__}: {e}); file left "
                "untouched -- repair or move it aside and restart") from e
        self.schemas.update(loaded)

    def _save(self) -> None:
        if self._data_dir is None:
            return
        payload = {"schemas": {
            name: [{
                "version_id": v.version_id,
                "schema_definition": v.schema_definition,
                "created_at": v.created_at.isoformat(),
                "metadata": v.metadata,
            } for v in versions]
            for name, versions in self.schemas.items()
        }}
        path = self._path()
        tmp = path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(payload, f)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)

    # ── CRUD ────────────────────────────────────
    def _append_version(self, schema_name: str,
                        schema_definition: Dict[str, Any]) -> SchemaVersion:
        versions = self.schemas.setdefault(schema_name, [])
        sv = SchemaVersion(
            version_id=str(uuid.uuid4()),
            schema_name=schema_name,
            schema_definition=json.loads(json.dumps(schema_definition)),
            metadata={"version": len(versions) + 1},
        )
        versions.append(sv)
        self._save()
        return sv

    def register_schema(self, schema_name: str, schema_definition: Dict[str, Any]) -> SchemaVersion:
        """Register a schema. Re-registering an existing name appends a new
        version without compatibility checks (use update_schema for checked
        evolution)."""
        validate_definition(schema_definition)
        with self._lock:
            return self._append_version(schema_name, schema_definition)

    def get_schema(self, schema_name: str, version: Optional[str] = None) -> Optional[SchemaVersion]:
        """Get the latest schema, or a specific version by version_id or
        version number (int)."""
        with self._lock:
            versions = self.schemas.get(schema_name)
            if not versions:
                return None
            if version is None:
                return versions[-1]
            for sv in versions:
                if sv.version_id == version or sv.metadata.get("version") == version:
                    return sv
            return None

    def get_version_history(self, schema_name: str) -> List[SchemaVersion]:
        """Return all versions of a schema, oldest first (empty if unknown)."""
        with self._lock:
            return list(self.schemas.get(schema_name, []))

    def list_schemas(self) -> List[SchemaVersion]:
        """List all schemas (latest version of each)."""
        with self._lock:
            return [v[-1] for v in self.schemas.values() if v]

    def validate_data(self, schema_name: str, data: Dict[str, Any],
                      strict: bool = True) -> SchemaValidationResult:
        """Validate data against the latest schema version.

        Fields not declared in the schema are errors by default (fail
        closed); with ``strict=False`` they are only warnings. ``bool`` is not accepted for
        ``int``/``float`` fields.
        """
        schema = self.get_schema(schema_name)
        if schema is None:
            return SchemaValidationResult(
                is_valid=False, errors=[f"Schema '{schema_name}' not found"])

        errors: List[str] = []
        warnings: List[str] = []
        self._validate_obj(schema.schema_definition, data, "", strict, errors, warnings)
        return SchemaValidationResult(is_valid=not errors, errors=errors, warnings=warnings)

    def _validate_obj(self, schema_def: Dict[str, Any], data: Dict[str, Any],
                      prefix: str, strict: bool, errors: List[str],
                      warnings: List[str]) -> None:
        """Validate ``data`` against one (possibly nested) definition."""
        for field_name in schema_def.get("required", []):
            if field_name not in data:
                errors.append(f"Required field '{prefix}{field_name}' is missing")
        fields = schema_def.get("fields", {})
        for field_name, field_type in fields.items():
            if field_name not in data:
                continue
            value = data[field_name]
            if isinstance(field_type, dict):
                if not isinstance(value, dict):
                    errors.append(f"Field '{prefix}{field_name}' has invalid type "
                                  "(expected nested object)")
                else:
                    self._validate_obj(field_type, value, f"{prefix}{field_name}.",
                                       strict, errors, warnings)
            elif not self._check_type(value, field_type):
                errors.append(f"Field '{prefix}{field_name}' has invalid type "
                              f"(expected {field_type})")
        for field_name in data:
            if field_name not in fields:
                msg = f"Unexpected field '{prefix}{field_name}' not in schema"
                (errors if strict else warnings).append(msg)

    def check_compatibility(self, old_definition: Dict[str, Any],
                            new_definition: Dict[str, Any]) -> List[str]:
        """Return backward-compatibility violations (empty list = compatible).

        Allowed: adding optional fields, dropping a required constraint,
        making a field required when it has a default.
        Rejected: removing a field, changing a field's type (nested schemas
        are compared recursively), and a field that becomes required
        (newly added or previously optional) without an entry in
        ``defaults`` -- data written under the old version would fail it.
        """
        return self._compat(old_definition, new_definition, "")

    def _compat(self, old_def: Dict[str, Any], new_def: Dict[str, Any],
                prefix: str) -> List[str]:
        problems: List[str] = []
        old_fields = old_def.get("fields", {})
        new_fields = new_def.get("fields", {})
        for name, old_type in old_fields.items():
            if name not in new_fields:
                problems.append(f"Field '{prefix}{name}' removed")
            elif isinstance(old_type, dict) and isinstance(new_fields[name], dict):
                problems.extend(self._compat(old_type, new_fields[name],
                                             f"{prefix}{name}."))
            elif new_fields[name] != old_type:
                problems.append(f"Field '{prefix}{name}' type changed "
                                f"{old_type} -> {new_fields[name]}")
        old_req = set(old_def.get("required", []))
        defaults = new_def.get("defaults", {})
        for name in new_def.get("required", []):
            if name not in old_req and name not in defaults:
                problems.append(f"Field '{prefix}{name}' became required "
                                "without a default")
        return problems

    def update_schema(self, schema_name: str, schema_definition: Dict[str, Any],
                      compatibility: str = "backward") -> SchemaVersion:
        """Create a new version of an existing schema.

        Concurrency: updates are serialised by the lock and each one is
        checked against the version current at that moment. Concurrent
        writers that each derive their definition from a stale version are
        therefore rejected (ValueError, e.g. "field removed") rather than
        silently lost; every update that returns has landed. Callers should
        re-read and retry on ValueError.

        Raises:
            KeyError: schema does not exist.
            InvalidSchemaDefinition: unknown type name / malformed definition.
            ValueError: unknown compatibility mode, or the change violates
                backward compatibility (see check_compatibility). Pass
                ``compatibility="none"`` to skip the check.
        """
        if compatibility not in COMPATIBILITY_MODES:
            raise ValueError(f"compatibility must be one of {COMPATIBILITY_MODES}")
        validate_definition(schema_definition)
        with self._lock:
            versions = self.schemas.get(schema_name)
            if not versions:
                raise KeyError(f"Schema '{schema_name}' does not exist")
            if compatibility == "backward":
                problems = self.check_compatibility(
                    versions[-1].schema_definition, schema_definition)
                if problems:
                    raise ValueError(
                        f"Incompatible update to '{schema_name}': " + "; ".join(problems))
            return self._append_version(schema_name, schema_definition)

    def delete_schema(self, schema_name: str) -> bool:
        """Delete a schema and its whole history."""
        with self._lock:
            if schema_name in self.schemas:
                del self.schemas[schema_name]
                self._save()
                return True
            return False

    def _check_type(self, value: Any, expected_type: str) -> bool:
        """Check if value matches expected type (bool is not accepted as int).

        Unknown type names fail closed (only reachable via a hand-edited
        store, since definitions are validated on register/update).
        """
        if expected_type not in TYPE_MAP:
            return False
        if isinstance(value, bool) and expected_type != "bool":
            return False
        return isinstance(value, TYPE_MAP[expected_type])

    def get_stats(self) -> Dict[str, Any]:
        """Get schema statistics."""
        with self._lock:
            return {
                "total_schemas": len(self.schemas),
                "total_versions": sum(len(v) for v in self.schemas.values()),
            }


def main():
    """Example usage."""
    service = SchemaService()

    # Register schema
    schema = service.register_schema(
        schema_name="users",
        schema_definition={
            "fields": {
                "id": "int",
                "name": "string",
                "email": "string",
                "age": "int"
            },
            "required": ["id", "name", "email"]
        }
    )
    print(f"Registered schema: {schema.schema_name}, version: {schema.version_id}")

    # Validate data
    result = service.validate_data("users", {
        "id": 1,
        "name": "John Doe",
        "email": "john@example.com",
        "age": 30
    })
    print(f"Validation: valid={result.is_valid}, errors={result.errors}")

    # Invalid data
    result = service.validate_data("users", {
        "id": 1,
        "name": "Jane Doe"
        # Missing required field 'email'
    })
    print(f"Validation: valid={result.is_valid}, errors={result.errors}")

    # Stats
    stats = service.get_stats()
    print(f"Stats: {stats}")


if __name__ == "__main__":
    main()
