"""API explorer backend (TODO UI2-0b, docs/design/WEB_UI_V2.md section 7).

Default-deny allowlist over the public ``DatabaseEngine`` facade. Every public
member is classified into ``read`` / ``write`` / ``destructive`` / ``deny``;
a test asserts the classification is complete so new methods force a decision.

Only the facade is ever called (never services or the registry), so the
gateway's bound session principal keeps RLS, masking and ACL in force.
Route wiring lives in ``http_gateway.py`` (a later step).
"""

import base64
import binascii
import collections.abc
import datetime
import enum
import inspect
import json
import math
import os
import re
import typing
from typing import Any, Callable, Dict, List, Optional, Tuple

from engine.database_engine import DatabaseEngine

# ---------------------------------------------------------------- classification

_READ = """acl_audit_orphans engine_warnings asset_list asset_get annotation_load_error annotation_get annotation_list annotation_search acl_has_permission advanced_index_search alert_active alert_list_rules
analytics_get_stats analytics_health_check analytics_slow_queries backup_list backup_verify
blob_get blob_list blob_stat blob_stats blob_tier_stats blob_verify cache_stats
cache_stats_query cdc_current_lsn constraint_validate_record cs_aggregate cs_get_column_stats
cs_list_tables cs_pushdown_aggregate cs_scan cs_stats ddl_get_operation_status
ddl_get_schema_version execute_aggregate explain_query find_by_index fts_count
fts_get_document fts_search fts_stats fts_suggest generate_migration get_available_engines
get_columns get_compaction_stats get_computed_columns get_metrics get_replication_stats
get_row_ttl get_schema get_shard_for_key get_sharding_stats get_stats get_table_engine
get_table_stats get_traces ha_get_cluster_info health_status join kv_exists kv_get kv_keys
kv_ttl list_advanced_indexes list_tables maintenance_list_tasks maintenance_stats
media_download media_download_range media_get_metadata media_list media_stats
metrics_error_rate metrics_latency_percentiles metrics_throughput monitoring_get_stats
monitoring_list_metrics mvcc_shadow_stats mvcc_stats optimize_query procedure_exists
procedure_get procedure_list replication_status role_list schema_diff
rows_by_keys security_can_read security_view_visible security_get_visible_columns security_visible_columns_for security_is_secure security_list_rls_policies select sql_cte
sql_window stream_get_status stream_list_sessions stream_stats table_exists trigger_list
ts_aggregate ts_list_metrics ts_read_latest ts_read_range ts_stats user_get user_list
vector_batch_distance vector_get vector_search vector_stats view_list view_query""".split()

# alert_add_rule (condition) and constraint_add_check (expression) are in the
# classifier's write list but fail the import-time code-argument self-check, so
# they are denied here (dedicated Schema Studio pages will cover them).
_WRITE = """annotation_set add_replica add_shard alert_acknowledge alert_resolve backup_create
backup_create_incremental
blob_auto_tier blob_put blob_set_compression blob_set_tier cache_invalidate
cache_invalidate_query cache_put cdc_ack cdc_subscribe checkpoint compact_table
constraint_add_fk constraint_add_unique constraint_set_default create_advanced_index
create_index create_table cs_create_table cs_insert cs_insert_batch ddl_add_column
ddl_rename_column disable_cdc disable_mpp enable_cdc enable_mpp fts_add_document
fts_index_table insert insert_batch kv_expire kv_purge_expired kv_put maintenance_run_now
media_upload monitoring_record  purge_expired_rows rebalance record_metric
role_create   set_row_ttl sql_upsert start_compaction
stop_compaction trigger_disable trigger_enable ts_apply_retention ts_downsample
ts_write_batch ts_write_point update vacuum vector_add vector_index_table view_create
view_refresh""".split()

_DESTRUCTIVE = """asset_delete annotation_clear acl_grant privilege_add role_grant security_set_secure
acl_revoke alert_remove_rule backup_delete backup_pending_drops backup_restore backup_restore_resolve blob_delete blob_gc
cdc_unsubscribe constraint_remove cs_drop_table ddl_drop_column delete drop_advanced_index
drop_table fts_remove_document ha_add_node ha_remove_node kv_delete maintenance_unschedule
media_delete procedure_drop remove_computed_column remove_replica remove_shard role_drop
role_revoke security_remove_column_policy security_remove_rls_policy split_shard trigger_drop
udf_drop user_alter user_drop vector_delete view_drop""".split()

DENY_REASONS: Dict[str, str] = {
    'LOCK_TIMEOUT': 'class constant, not a method',
    # G1 (2026-12-11, user-approved): backup file/key operations and
    # unbounded scans stay out of the explorer; use the CLI/facade.
    'backup_export': 'writes backup files outside the engine (use the facade/CLI)',
    'backup_import': 'reads external backup files into the backup dir (use the facade/CLI)',
    'backup_cleanup': 'deletes backups by retention policy (use the facade/CLI)',
    'backup_chain': 'backup-chain inspection; file-system detail (use the facade/CLI)',
    'backup_restore_incremental': 'destructive restore (use the facade/CLI)',
    'backup_restore_errors': 'restore diagnostics; file-system detail (use the facade/CLI)',
    'backup_rotate_key': 'rotates the backup HMAC key (use the facade/CLI)',
    'backup_key_status': 'backup HMAC key metadata (use the facade/CLI)',
    'kv_scan': 'unbounded key/value scan; use the KV page or SQL with LIMIT',
    'close': 'lifecycle: stops engine/threads, releases data_dir lock',
    'batch': 'context manager (group commit), not a one-shot call',
    'recover_from_wal': 'lifecycle/recovery internal (replays + checkpoints while serving)',
    'as_user': 'returns a context manager; identity swap (explore-as-user has its own route)',
    'write_gate': 'returns a context manager / lock handle, not JSON',
    'begin_scan': 'returns a live iterator; predicate is a callable',
    'blob_iter': 'returns a live chunk iterator (use blob_get)',
    'audit_verify': 'audit log integrity: admin facade/CLI only (AUD27-3)',
    'audit_query': 'audit log contents: admin facade only (AUD27-3)',
    'create_snapshot': 'returns live snapshot object holding MVCC state',
    'security_audit_log': 'returns the AuditLogger object (HMAC key material reachable)',
    'security_principal_for': 'returns Principal object; identity/credential surface',
    'security_set_user': 'identity/roles of session principals (credential-equivalent)',
    'security_add_rls_policy': 'filter_fn callable / check expressions',
    'security_add_column_policy': 'mask_fn callable',
    'security_mask_row': 'simulates masking for arbitrary roles; use explore-as-user',
    'security_mask_rows': 'same as security_mask_row',
    'user_create': 'credential: password in request',
    'agent_create': 'credential: returns an agent token (agents page, UI2-8)',
    'agent_rotate': 'credential: returns an agent token',
    'agent_revoke': 'agent credential lifecycle (agents page, UI2-8)',
    'agent_list': 'agent credential metadata (agents page, UI2-8)',
    'agent_get': 'agent credential metadata (agents page, UI2-8)',
    'agent_update_scope': 'agent credential scope (agents page, UI2-8)',
    'agent_authenticate': 'credential: token oracle; returns Principal',
    'ensure_service_account': 'bootstrap of the gateway service account (startup only)',
    'service_account_principal': 'returns Principal object; identity surface (gateway auth resolver)',
    'user_change_password': 'credential: passwords in request',
    'user_authenticate': 'credential: password oracle',
    'udf_register': 'code string (Schema Studio page)',
    'udf_call': 'executes user code',
    'procedure_register': 'code string (Schema Studio page)',
    'procedure_call': 'executes stored code with arbitrary side effects',
    'trigger_register': 'code string body/condition (Schema Studio page)',
    'add_computed_column': 'code/expression string',
    'constraint_add_check': 'expression string (code argument; Schema Studio page)',
    'alert_add_rule': 'condition string (code argument)',
    'maintenance_schedule': 'fn: callable',
    'saga_execute': 'saga_definition contains callables',
    'execute': 'raw query string; SQL has its own console route',
    'execute_sql': 'SQL console route handles it with row caps and txn sessions',
    'execute_json': 'free-form query language; covered by dedicated routes',
    'mpp_query': 'txn_id + arbitrary query plan; long-running',
    'profile_query': 'executes arbitrary SQL (incl. DML); use the SQL console route',
    'analytics_record_query': 'injects fake analytics; no operator value',
    'blob_put_file': 'unconfined filesystem path read',
    'begin_transaction': 'txn lifecycle: explorer is stateless',
    'begin_transaction_with_undo': 'txn lifecycle',
    'commit_transaction': 'txn lifecycle; bypasses txn ownership',
    'commit_with_undo': 'txn lifecycle',
    'rollback_transaction': "txn lifecycle; could kill other sessions' txns",
    'rollback_with_undo': 'txn lifecycle',
    'rollback_to_savepoint': 'txn lifecycle',
    'savepoint_mark': 'txn lifecycle',
    'transaction_info': "txn ids are session capabilities; leaks other sessions' txns",
    'insert_with_undo': 'requires txn_id',
    'update_with_undo': 'requires txn_id',
    'delete_with_undo': 'requires txn_id',
    'distributed_begin': 'txn lifecycle (2PC)',
    'distributed_commit': 'txn lifecycle (2PC)',
    'distributed_rollback': 'txn lifecycle (2PC)',
    'start_trace': 'stateful trace handle',
    'end_trace': 'stateful trace handle',
    'cache_get': 'arbitrary cached objects, may hold other users\' results',
    'cache_lookup': 'cached results pre-RLS',
    'cache_store': 'poisons the query-result cache served to other users',
    'cdc_poll': 'blocks under the engine lock; raw change events bypass RLS',
    'stream_start_upload': 'binary upload protocol',
    'stream_upload_chunk': 'binary upload protocol',
    'stream_complete_upload': 'binary upload protocol',
    'stream_cancel': 'binary upload protocol',
    'stream_create_multipart': 'binary upload protocol',
    'stream_upload_part': 'binary upload protocol',
    'stream_complete_multipart': 'binary upload protocol',
    'stream_create_ingestion': 'stateful stream protocol',
    'stream_ingest': 'stateful stream protocol',
    'stream_consume': 'stateful stream protocol (offsets shared with real consumers)',
    'stream_ack': 'advances consumer offsets of real consumers',
    'vector_cluster': 'unbounded CPU under the engine lock',
    'asset_put': 'body is a forbidden param; dedicated /ui-api/assets routes only',
    'asset_import': 'bulk asset bodies; dedicated /ui-api/assets/import route only',
    'asset_run': 'executes stored SQL; dedicated /ui-api/assets/<id>/run route only',
}

TIERS: Dict[str, str] = {}
for _tier, _names in (('read', _READ), ('write', _WRITE), ('destructive', _DESTRUCTIVE)):
    for _n in _names:
        assert _n not in TIERS, _n
        TIERS[_n] = _tier
for _n in DENY_REASONS:
    assert _n not in TIERS, _n
    TIERS[_n] = 'deny'

# ---------------------------------------------------------------- argument rules

_STRIP_ALWAYS = {'txn_id'}
_STRIP_PER_METHOD: Dict[str, set] = {'backup_create': {'path'}, 'create_table': {'_internal'},
                                     # actor is a spoofable audit label; the principal is authoritative
                                     'annotation_set': {'actor'}, 'annotation_clear': {'actor'}}
_FORBIDDEN_PARAM_NAMES = {'path', 'filename', 'fn', 'body', 'expression', 'condition'}
_CAPPED_NUMERIC = {'limit', 'k', 'n', 'workers', 'top_k'}
_NUMERIC_CAP = 1000
_TABLE_ARG_NAMES = {'table', 'table_name', 'left_table', 'right_table', 'ref_table',
                    'object_name', 'name', 'tables'}

MAX_TEXT_LEN = 64 * 1024
MAX_JSON_BYTES = 256 * 1024
MAX_JSON_DEPTH = 32
MAX_BASE64_DECODED = 8 * 1024 * 1024
MAX_RESULT_BYTES = 1024 * 1024

# Fixed schema type-name table (Dict[str, type] arguments).
SCHEMA_TYPES: Dict[str, type] = {'int': int, 'float': float, 'str': str, 'bool': bool,
                                 'bytes': bytes, 'list': list, 'dict': dict}
_TYPE_NAMES: Dict[type, str] = {v: k for k, v in SCHEMA_TYPES.items()}

_SECRET_KEY_RE = re.compile(r"password|secret|token|key|credential|hash", re.I)


def _redact_user(user: Any) -> Any:
    """Copy of a user dict with secret-looking attribute values shown as '***'.

    Mirrors ``http_gateway._redact_user`` (copied: the gateway will import this
    module, so importing it back would be circular).
    """
    attrs = user.get("attributes") if isinstance(user, dict) else None
    if not isinstance(attrs, dict):
        return user
    out = dict(user)
    out["attributes"] = {k: ("***" if _SECRET_KEY_RE.search(str(k)) else v)
                         for k, v in attrs.items()}
    return out


def _unwrap_optional(hint: Any) -> Tuple[Any, bool]:
    """Return (inner hint, is_optional) for Optional[X]."""
    if typing.get_origin(hint) is typing.Union:
        args = [a for a in typing.get_args(hint) if a is not type(None)]
        opt = len(args) != len(typing.get_args(hint))
        if len(args) == 1:
            return args[0], opt
        return typing.Union[tuple(args)], opt
    return hint, False


def _is_callable_hint(hint: Any) -> bool:
    """True when the hint is (or contains) a Callable."""
    if hint is Callable or hint is collections.abc.Callable \
            or typing.get_origin(hint) is collections.abc.Callable:
        return True
    return any(_is_callable_hint(a) for a in typing.get_args(hint) if a is not Ellipsis
               and not isinstance(a, list))


def _kind_for(hint: Any) -> Tuple[str, Optional[List[str]]]:
    """Map a type hint to a form kind and select options."""
    if hint is bool:
        return 'checkbox', None
    if hint in (int, float):
        return 'number', None
    if hint is str:
        return 'text', None
    if hint is bytes or (typing.get_origin(hint) is typing.Union and bytes in typing.get_args(hint)):
        return 'base64', None
    if isinstance(hint, type) and issubclass(hint, enum.Enum):
        return 'select', [m.name for m in hint]
    if typing.get_origin(hint) is typing.Literal:
        return 'select', [str(a) for a in typing.get_args(hint)]
    return 'json', None


def _json_default(v: Any) -> Any:
    """Make a Python default JSON-safe for the method listing."""
    try:
        return _encode(v, 0)
    except (TypeError, ValueError):
        return None


class _Param:
    """One exposed parameter of an allowlisted method."""

    def __init__(self, name: str, hint: Any, required: bool, default: Any,
                 maps_to: Optional[str] = None) -> None:
        inner, opt = _unwrap_optional(hint)
        self.name = name
        self.hint = inner
        self.nullable = opt or (not required and default is None)
        self.required = required
        self.default = default
        self.kind, self.options = _kind_for(inner)
        self.maps_to = maps_to

    def describe(self) -> Dict[str, Any]:
        """JSON-safe description for list_methods()."""
        return {'name': self.name, 'kind': self.kind, 'required': self.required,
                'default': None if self.required else _json_default(self.default),
                'options': self.options}


def _build_params(name: str) -> List[_Param]:
    """Exposed parameters of ``DatabaseEngine.<name>`` after stripping rules."""
    fn = getattr(DatabaseEngine, name)
    if name == 'user_alter':
        # Only ``disabled`` (-> is_active=not disabled); facade has no 'roles' field
        # (role membership goes through role_grant/role_revoke).
        return [_Param('username', str, True, None),
                _Param('disabled', bool, True, None, maps_to='is_active')]
    hints = typing.get_type_hints(fn)
    strip = _STRIP_ALWAYS | _STRIP_PER_METHOD.get(name, set())
    out = []
    for p in list(inspect.signature(fn).parameters.values())[1:]:
        if p.kind in (p.VAR_KEYWORD, p.VAR_POSITIONAL) or p.name in strip:
            continue
        hint = hints.get(p.name, Any)
        if p.annotation is inspect.Parameter.empty:
            hint = Any
        req = p.default is inspect.Parameter.empty
        dflt = None if req or getattr(p.default, '__class__', None).__name__ == '_AnnUnset' \
            else p.default  # 'not given' sentinel: omitted args keep it, listing shows null
        out.append(_Param(p.name, hint, req, dflt))
    return out


def _self_check(specs: Dict[str, List[_Param]]) -> None:
    """Refuse at import any allowlisted code/path/callable parameter."""
    for m, params in specs.items():
        for p in params:
            n = p.name
            if n in _FORBIDDEN_PARAM_NAMES or n.endswith('_fn') or _is_callable_hint(p.hint) \
                    or n in _STRIP_ALWAYS:
                raise AssertionError(f"ui_explorer: {m}({n}) is not allowed in the explorer")


_SPECS: Dict[str, List[_Param]] = {n: _build_params(n) for n, t in TIERS.items() if t != 'deny'}
_self_check(_SPECS)


def _summary(name: str) -> str:
    """First line of the method docstring."""
    doc = inspect.getdoc(getattr(DatabaseEngine, name)) or ''
    return doc.strip().splitlines()[0] if doc.strip() else ''


def list_methods() -> List[Dict[str, Any]]:
    """Allowlisted methods with tier, doc summary and form parameter schemas."""
    return [{'name': n, 'tier': TIERS[n], 'doc': _summary(n),
             'params': [p.describe() for p in _SPECS[n]]} for n in sorted(_SPECS)]


# ---------------------------------------------------------------- coercion

def _check_json(v: Any, depth: int = 0) -> None:
    """Validate a JSON value: plain JSON types only, depth capped."""
    if depth > MAX_JSON_DEPTH:
        raise ValueError("JSON argument nested too deeply")
    if v is None or isinstance(v, (bool, str)):
        return
    if isinstance(v, (int, float)):
        if isinstance(v, float) and not math.isfinite(v):
            raise ValueError("non-finite number in JSON argument")
        return
    if isinstance(v, list):
        for x in v:
            _check_json(x, depth + 1)
        return
    if isinstance(v, dict):
        for k, x in v.items():
            if not isinstance(k, str):
                raise ValueError("JSON object keys must be strings")
            _check_json(x, depth + 1)
        return
    raise ValueError(f"unsupported JSON value type {type(v).__name__}")


def _shape(v: Any, hint: Any, arg: str) -> Any:
    """Convert a validated JSON value to the container shape of ``hint``."""
    hint, opt = _unwrap_optional(hint)
    if v is None:
        if opt or hint is Any:
            return None
        raise ValueError(f"{arg}: null not allowed")
    origin = typing.get_origin(hint)
    args = typing.get_args(hint)
    if hint is Any or hint is inspect.Parameter.empty:
        return v
    if hint is bool:
        if not isinstance(v, bool):
            raise ValueError(f"{arg}: expected boolean")
        return v
    if hint is int:
        if isinstance(v, bool) or not isinstance(v, int):
            raise ValueError(f"{arg}: expected integer")
        return v
    if hint is float:
        if isinstance(v, bool) or not isinstance(v, (int, float)):
            raise ValueError(f"{arg}: expected number")
        return float(v)
    if hint is str:
        if not isinstance(v, str):
            raise ValueError(f"{arg}: expected string")
        return v
    if hint is type:
        if not isinstance(v, str) or v not in SCHEMA_TYPES:
            raise ValueError(f"{arg}: unknown type name {v!r}; allowed {sorted(SCHEMA_TYPES)}")
        return SCHEMA_TYPES[v]
    if hint in (list, set, tuple) or origin in (list, set, tuple):
        if not isinstance(v, list):
            raise ValueError(f"{arg}: expected array")
        if origin is tuple and args and args[-1] is not Ellipsis:
            if len(v) != len(args):
                raise ValueError(f"{arg}: expected array of length {len(args)}")
            return tuple(_shape(x, a, arg) for x, a in zip(v, args))
        inner = args[0] if args else Any
        items = [_shape(x, inner, arg) for x in v]
        if hint is set or origin is set:
            return set(items)
        if hint is tuple or origin is tuple:
            return tuple(items)
        return items
    if hint is dict or origin is dict:
        if not isinstance(v, dict):
            raise ValueError(f"{arg}: expected object")
        vh = args[1] if len(args) == 2 else Any
        return {k: _shape(x, vh, arg) for k, x in v.items()}
    if origin is typing.Union:
        for a in args:
            try:
                return _shape(v, a, arg)
            except ValueError:
                continue
        raise ValueError(f"{arg}: value does not match {hint}")
    return v


def _refuse_internal(arg: str, value: Any) -> None:
    """Refuse table/object names starting with '__'."""
    if arg not in _TABLE_ARG_NAMES and not arg.endswith('_table'):
        return
    vals = value if isinstance(value, (list, tuple, set)) else [value]
    for x in vals:
        if isinstance(x, str) and x.startswith('__'):
            raise PermissionError(f"{arg}: internal '__' objects are not accessible")


def _coerce(p: _Param, v: Any) -> Any:
    """Strictly coerce one request value for parameter ``p``."""
    if v is None:
        if p.nullable:
            return None
        raise ValueError(f"{p.name}: value required")
    if p.kind == 'checkbox':
        if not isinstance(v, bool):
            raise ValueError(f"{p.name}: expected boolean")
        out: Any = v
    elif p.kind == 'number':
        if isinstance(v, bool) or not isinstance(v, (int, float)):
            raise ValueError(f"{p.name}: expected number")
        if p.hint is int:
            if not isinstance(v, int):
                raise ValueError(f"{p.name}: expected integer")
            out = v
        else:
            if not math.isfinite(v):
                raise ValueError(f"{p.name}: non-finite number")
            out = float(v)
        if p.name in _CAPPED_NUMERIC and not (0 <= out <= _NUMERIC_CAP):
            raise ValueError(f"{p.name}: must be between 0 and {_NUMERIC_CAP}")
    elif p.kind == 'text':
        if not isinstance(v, str):
            raise ValueError(f"{p.name}: expected string")
        if len(v) > MAX_TEXT_LEN:
            raise ValueError(f"{p.name}: text too long")
        out = v
    elif p.kind == 'base64':
        if not isinstance(v, str):
            raise ValueError(f"{p.name}: expected base64 string")
        if len(v) > (MAX_BASE64_DECODED // 3 + 1) * 4:
            raise ValueError(f"{p.name}: base64 data too large (max {MAX_BASE64_DECODED} bytes)")
        try:
            out = base64.b64decode(v, validate=True)
        except (binascii.Error, ValueError):
            raise ValueError(f"{p.name}: invalid base64") from None
    elif p.kind == 'select':
        if not isinstance(v, str) or v not in (p.options or []):
            raise ValueError(f"{p.name}: must be one of {p.options}")
        out = p.hint[v] if isinstance(p.hint, type) and issubclass(p.hint, enum.Enum) else v
    else:
        _check_json(v)
        if len(json.dumps(v)) > MAX_JSON_BYTES:
            raise ValueError(f"{p.name}: JSON argument too large")
        out = _shape(v, p.hint, p.name)
    _refuse_internal(p.name, out)
    return out


def _refuse_internal_sql(text: str) -> None:
    """Refuse SQL text with '__' anywhere outside single-quoted literals.

    Conservative: double-quoted identifiers and comments count as outside, and an
    unterminated literal is refused.
    """
    i, n = 0, len(text)
    while i < n:
        if text[i] == "'":
            j = i + 1
            while True:
                j = text.find("'", j)
                if j < 0:
                    raise ValueError("query: unterminated string literal")
                if j + 1 < n and text[j + 1] == "'":
                    j += 2
                    continue
                break
            i = j + 1
            continue
        if text.startswith('__', i):
            raise PermissionError("query: internal '__' objects are not accessible")
        i += 1


def _strip_paths(v: Any) -> Any:
    """Replace absolute server paths in backup results with basenames."""
    if isinstance(v, list):
        return [_strip_paths(x) for x in v]
    if isinstance(v, dict):
        return {k: (os.path.basename(x) if k == 'path' and isinstance(x, str) else _strip_paths(x))
                for k, x in v.items()}
    return v


def _confirm_target(name: str, kwargs: Dict[str, Any]) -> str:
    """Value a destructive call must be confirmed with."""
    for p in _SPECS[name]:
        if p.required and p.kind == 'text':
            return str(kwargs.get(p.name))
    return name


# ---------------------------------------------------------------- result encoding

def _encode(v: Any, depth: int) -> Any:
    """Recursively make a result JSON-safe; refuse unknown types."""
    from services.data_plane.optional.security.column_security import MaskedValue
    if depth > 64:
        raise ValueError("result nested too deeply")
    if isinstance(v, MaskedValue):
        return str(v)
    if v is None or isinstance(v, (bool, int, str)):
        return v
    if isinstance(v, float):
        return v if math.isfinite(v) else str(v)
    if isinstance(v, (bytes, bytearray, memoryview)):
        return base64.b64encode(bytes(v)).decode('ascii')
    if isinstance(v, enum.Enum):
        return v.name
    if isinstance(v, type) and v in _TYPE_NAMES:
        return _TYPE_NAMES[v]
    if isinstance(v, (datetime.datetime, datetime.date)):
        return v.isoformat()
    if isinstance(v, (list, tuple, set, frozenset)):
        items = sorted(v, key=repr) if isinstance(v, (set, frozenset)) else v
        return [_encode(x, depth + 1) for x in items]
    if isinstance(v, dict):
        out = {}
        for k, x in v.items():
            if isinstance(k, enum.Enum):
                k = k.name
            elif not isinstance(k, (str, int, float, bool)) and k is not None:
                raise TypeError(f"unsupported result key type {type(k).__name__}")
            out[str(k) if not isinstance(k, str) else k] = _encode(x, depth + 1)
        return out
    raise TypeError(f"result type {type(v).__name__} is not JSON-safe")


def encode_result(value: Any, max_bytes: int = MAX_RESULT_BYTES) -> Dict[str, Any]:
    """Encode ``value`` and cap its JSON size; lists are trimmed, others dropped."""
    enc = _encode(value, 0)
    if len(json.dumps(enc)) <= max_bytes:
        return {'result': enc, 'truncated': False}
    if isinstance(enc, list):
        lo, hi = 0, len(enc)
        while lo < hi:
            mid = (lo + hi + 1) // 2
            if len(json.dumps(enc[:mid])) <= max_bytes:
                lo = mid
            else:
                hi = mid - 1
        return {'result': enc[:lo], 'truncated': True}
    return {'result': None, 'truncated': True}


# ---------------------------------------------------------------- call

def _audit(db: Any, name: str, tier: str, arg_names: List[str], success: bool) -> None:
    """Record write/destructive calls (method + argument NAMES only)."""
    log = getattr(db, '__dict__', {}).get('_sec_audit')
    fn = getattr(log, 'log_admin_action', None)
    if fn is None:
        return
    from services.data_plane.optional.security.audit_log import AuditAction
    from services.data_plane.optional.security.context import current_principal
    pr = current_principal()
    fn(AuditAction.CONFIG_CHANGED, admin_user_id=pr.user if pr else 'anonymous',
       success=success, source='ui_explorer', method=name, tier=tier,
       arg_names=sorted(arg_names))


class ObjectNotFound(LookupError):
    """EXPL-500: the facade reported an unknown object (KeyError or a
    not-found ValueError). Carries no message: the original may name
    internal objects."""


class FeatureUnavailable(Exception):
    """EXPL-500: the facade method's backing service/feature is not wired
    ("... not available" / "not enabled" / "does not support")."""


_UNAVAILABLE_RE = re.compile(r"not enabled|enable_\w+=True|not available|does not support")
# "Unknown" only when it names an object; "Unknown privilege 'X'" / "Unknown
# advanced index kind" are bad input and must stay 400 with their message.
_NOT_FOUND_RE = re.compile(
    r"not found|does not exist|no such|"
    # The noun must be followed directly by ':' or a quote ("Unknown table: t",
    # "Unknown view 'v'"); "Unknown index type: x" / "Unknown column in SQL
    # expression" / "Unknown function: f" (SQL input) stay 400.
    r"\bunknown (table|column|view|index|advanced index|subscription|"
    r"procedure|trigger|udf|user|role|shard|replica|node|metric|"
    r"session|upload|backup|document|object|table or column)\s*[:'\"]",
    re.IGNORECASE)


# UI2-3e round 3: dq_rule/dq_result assets belong to /ui-api/quality/rules
# only. Like the generic /ui-api/assets routes (http_gateway
# _DQ_ASSET_KINDS), every explorer asset method treats those kinds as
# nonexistent: a dq kind is refused like an unknown kind and a dq asset id
# answers like a missing id (hidden == missing, no existence oracle).
DQ_ASSET_KINDS = frozenset({'dq_rule', 'dq_result'})
_ASSET_ID_METHODS = frozenset({'asset_get', 'asset_delete', 'asset_run', 'asset_put'})


def _public_asset_kinds(db: Any) -> tuple:
    kinds = getattr(type(db), '_ASSET_KINDS', ())
    return tuple(k for k in kinds if k not in DQ_ASSET_KINDS)


def _asset_guard_before(db: Any, name: str, kwargs: Dict[str, Any]) -> None:
    """Refuse dq kinds / dq asset ids before the facade call."""
    if not name.startswith('asset_'):
        return
    kind = kwargs.get('kind')
    if kind is not None and kind in DQ_ASSET_KINDS or (
            name == 'asset_list' and kind is not None
            and kind not in _public_asset_kinds(db)):
        raise ValueError(f"asset kind must be one of {_public_asset_kinds(db)}")
    for item in kwargs.get('items') or ():
        if isinstance(item, dict) and item.get('kind') in DQ_ASSET_KINDS:
            raise ValueError(f"asset kind must be one of {_public_asset_kinds(db)}")
    aid = kwargs.get('asset_id')
    if name in _ASSET_ID_METHODS and aid is not None:
        try:
            cur = db.asset_get(aid)
        except KeyError:
            return  # the facade call answers "not found" itself
        if isinstance(cur, dict) and cur.get('kind') in DQ_ASSET_KINDS:
            raise ObjectNotFound()


def _asset_filter_after(name: str, result: Any) -> Any:
    """Drop dq assets from any asset result (defence in depth)."""
    if not name.startswith('asset_'):
        return result
    if isinstance(result, list):
        return [a for a in result
                if not (isinstance(a, dict) and a.get('kind') in DQ_ASSET_KINDS)]
    if isinstance(result, dict) and result.get('kind') in DQ_ASSET_KINDS:
        raise ObjectNotFound()
    return result


def call(db: Any, name: str, args: Dict[str, Any], confirm: Optional[str]) -> Dict[str, Any]:
    """Validate and run one allowlisted facade method.

    Returns:
        ``{"result": <JSON-safe>, "truncated": bool}``.
    Raises:
        PermissionError: denied/unknown method, missing confirmation, '__' objects.
        ValueError: bad arguments (or a facade ValueError that is not "not found").
        ObjectNotFound: the facade raised KeyError / a not-found ValueError.
        FeatureUnavailable: the facade's service/feature is not enabled.
        Anything else the facade raises (TypeError, ...) propagates unchanged.
    """
    if not isinstance(name, str) or name.startswith('_') or TIERS.get(name) in (None, 'deny'):
        reason = DENY_REASONS.get(name, 'not in the explorer allowlist') if isinstance(name, str) else 'bad name'
        raise PermissionError(f"method {name!r} refused: {reason}")
    if not isinstance(args, dict):
        raise ValueError("args must be an object")
    tier = TIERS[name]
    params = {p.name: p for p in _SPECS[name]}
    unknown = set(args) - set(params)
    if unknown:
        raise ValueError(f"unknown argument(s) {sorted(unknown)}")
    kwargs: Dict[str, Any] = {}
    for pname, p in params.items():
        if pname in args:
            kwargs[p.maps_to or pname] = _coerce(p, args[pname])
        elif p.required:
            raise ValueError(f"missing required argument {pname!r}")
    if name == 'view_create':
        _refuse_internal_sql(kwargs['query'])
    if 'is_active' in kwargs:
        kwargs['is_active'] = not kwargs['is_active']
    if tier == 'write' and confirm != 'yes':
        raise PermissionError(f"{name} is a write: confirm must be 'yes'")
    if tier == 'destructive':
        target = _confirm_target(name, {k: args.get(k) for k in params})
        if confirm != target:
            raise PermissionError(f"{name} is destructive: confirm must equal {target!r}")
    _asset_guard_before(db, name, kwargs)
    method = getattr(db, name)
    ok = False
    try:
        try:
            result = method(**kwargs)
        except KeyError as exc:
            # Only a "not found"-shaped KeyError is a missing object; other
            # KeyErrors (bad input, internal bugs) must not be masked as 404.
            text = str(exc.args[0]) if exc.args else ''
            if _NOT_FOUND_RE.search(text) or re.search(
                    r"\bunknown (cdc )?(subscription|peer|follower|query_id)\b", text, re.I):
                raise ObjectNotFound() from None
            if re.search(r"\bhas no\b|\bdoes not have\b|\bunknown columns?(\(s\))? in\b|"
                         r"\bnot in table\b", text, re.I):
                raise ValueError("invalid request for this object") from None
            raise
        except ValueError as exc:
            if _NOT_FOUND_RE.search(str(exc)):
                raise ObjectNotFound() from None
            raise
        except (RuntimeError, NotImplementedError) as exc:
            msg = str(exc)
            if _UNAVAILABLE_RE.search(msg) and len(msg) <= 200:
                # Fixed text, never the facade's message (it could carry input).
                raise FeatureUnavailable(
                    "feature not enabled on this server: " + name) from None
            raise
        ok = True
    finally:
        if tier in ('write', 'destructive'):
            _audit(db, name, tier, list(args), ok)
    result = _asset_filter_after(name, result)
    if name == 'user_list' and isinstance(result, list):
        result = [_redact_user(u) for u in result]
    elif name in ('user_get', 'user_alter'):
        result = _redact_user(result)
    elif name in ('backup_create', 'backup_list'):
        result = _strip_paths(result)
    return encode_result(result)
