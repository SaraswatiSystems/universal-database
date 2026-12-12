"""
Wire error codes - typed errors for the client/server protocol.

The server attaches an ``error_code`` to failed responses; the client maps it
to the DB-API 2.0 exception hierarchy. A missing/unknown code means generic
(``DatabaseError``), so old servers and old clients stay compatible.

Engine exceptions are classified by class name (MRO walk) only, so the network
package never imports engine internals.
"""

import logging
import os
import re
import uuid
from typing import Tuple

_log = logging.getLogger(__name__)

INTEGRITY = "INTEGRITY"
TRIGGER_ABORT = "TRIGGER_ABORT"
PROGRAMMING = "PROGRAMMING"
OPERATIONAL = "OPERATIONAL"
INTERNAL = "INTERNAL"
DATA = "DATA"
# OPERATIONAL subclass: a statement ran past its deadline.
QUERY_TIMEOUT = "QUERY_TIMEOUT"
# Security policy (RLS/ACL/ownership) refused the request.
PERMISSION = "PERMISSION"

class TransactionStateError(RuntimeError):
    """Session transaction state forbids the request (e.g. BEGIN twice)."""


# Engine/service exception classes by name. The network package never
# imports engine internals, so classes are matched by walking the raised
# exception's MRO and looking each class name up here (subclasses inherit
# their base's code). tests/test_network_robustness.py enumerates every
# Exception subclass under engine/ and services/ and requires an entry here
# (or an inherited one) unless the class is in INTERNAL_ALLOWLIST.
_BY_CLASS_NAME = {
    # buffer pool / page cache resource exhaustion (generic text, OPERATIONAL)
    "PoolFullError": OPERATIONAL,
    # 2026-12-11: DDL intent slot busy (DDL-CRASH-F1 r4); unknown index (UPG-LSM-INDEX)
    "DDLIntentPendingError": OPERATIONAL,
    "IndexNotFoundError": PROGRAMMING,
    # 2026-11-15: role caps (AUD14-11), tool API args (TS-5), FTS index files
    "RoleLimitError": OPERATIONAL,
    "ToolStoreError": PROGRAMMING,
    "FTSPersistError": DATA,
    "RoleHierarchyError": PROGRAMMING,
    "BackupRestoreRefused": OPERATIONAL,
    "PendingDropsError": OPERATIONAL,
    "ChunkVerificationError": DATA,
    # INTEGRITY: constraint / check / unique / FK
    "ConstraintViolationError": INTEGRITY,
    "IntegrityError": INTEGRITY,
    "NotNullViolationError": INTEGRITY,
    "CheckEvaluationError": INTEGRITY,
    # TRIGGER_ABORT
    "TriggerAbortError": TRIGGER_ABORT,
    "TriggerRecursionError": TRIGGER_ABORT,
    # PROGRAMMING: parse / expression / unknown object / bad definition
    "PLSQLSyntaxError": PROGRAMMING,
    "ProgrammingError": PROGRAMMING,
    "SQLParseError": PROGRAMMING,
    "SqlExprError": PROGRAMMING,
    "UnsafeExpressionError": PROGRAMMING,
    "TriggerConditionError": PROGRAMMING,
    "ViewNotFoundError": PROGRAMMING,
    "InvalidSchemaDefinition": PROGRAMMING,
    # OPERATIONAL: conflicts, locks, txn state, availability, limits
    "TransactionStateError": OPERATIONAL,
    "TransactionAlreadyCommitted": OPERATIONAL,
    "EnginePoisonedError": OPERATIONAL,
    "StoragePoisonedError": OPERATIONAL,  # TS-1-F3-F2 r3: reopen to recover
    "EngineReadOnlyError": OPERATIONAL,  # AUD16-1: fixed generic text
    "TableUnavailableError": OPERATIONAL,
    "WriteConflictError": OPERATIONAL,
    "DataDirLockedError": OPERATIONAL,
    "DeadlockError": OPERATIONAL,
    "LockTimeoutError": OPERATIONAL,
    "OperationalError": OPERATIONAL,
    "AssetVersionConflict": OPERATIONAL,
    "PLSQLException": OPERATIONAL,          # user RAISE / application error
    "ProcedureRecursionError": OPERATIONAL,
    "QueryCancelled": OPERATIONAL,
    "ResourceLimitExceeded": OPERATIONAL,
    "BufferPoolFullError": OPERATIONAL,
    "StreamBackpressureError": OPERATIONAL,
    "UploadExpiredError": OPERATIONAL,
    "PoolExhaustedError": OPERATIONAL,
    "AuditLogLockedError": OPERATIONAL,
    "ReplicationError": OPERATIONAL,
    "MPPWorkerError": OPERATIONAL,
    "ViewRefreshError": OPERATIONAL,
    "StorageNodeRemovalError": OPERATIONAL,
    "TooManyMetricsError": OPERATIONAL,
    "CDCGapError": OPERATIONAL,
    "InvalidStateTransitionError": OPERATIONAL,
    "SnapshotError": OPERATIONAL,
    # 2026-11-19: COW B+tree store (storage/cow/pager.py)
    "CowLocked": OPERATIONAL,   # data dir held by another writer; retryable
    "CowError": DATA,           # generic text (see _GENERIC_MESSAGES)
    "CorruptMeta": DATA,        # generic text (see _GENERIC_MESSAGES)
    # QUERY_TIMEOUT (OPERATIONAL subclass on the client)
    "QueryTimeout": QUERY_TIMEOUT,
    "SQLTimeoutError": QUERY_TIMEOUT,
    # PL/SQL resource limit (value size / work budget / time): the caller's
    # procedure exceeded a bound; fixed message, no internals.
    "PLSQLLimitError": OPERATIONAL,
    "BackupKeyMissingError": OPERATIONAL,  # BKP2-3: fixed text, no key paths
    "BackupTooLargeError": OPERATIONAL,  # BKP2-4: fixed text
    # AR-3-NET: mpp_query row/deadline/concurrency cap hit (fixed text).
    "MPPLimitError": OPERATIONAL,
    # AUD8-I-5 / NET-IDLE-ERR: the session txn was reaped by the idle
    # timeout; the message is fixed engine text (no user input).
    "TransactionTimedOutError": OPERATIONAL,
    # AUD15-8-F1: a streaming scan saw a concurrent TOAST rewrite; retryable,
    # fixed engine text (no row values).
    "ScanConcurrentModificationError": OPERATIONAL,
    "SagaStateError": OPERATIONAL,
    "StorageOperationalError": OPERATIONAL,
    "TableBusyError": OPERATIONAL,
    # DATA: bad input values
    "DataImportError": DATA,
    "MPPWorkerValueError": DATA,
    "MediaError": DATA,
    "CodecError": DATA,
    "BlobTooLargeError": DATA,
}

# Deliberately INTERNAL (generic message + error id): corruption, crypto and
# persistence faults whose text may reveal storage internals, and PL/SQL
# control-flow signals that must never escape the executor.
INTERNAL_ALLOWLIST = frozenset({
    "_CallbackError",  # toolstore internal: re-raised as the original callback exception
    "_Over",  # AUD8-8 size_caps internal early-exit signal; converted to ValueError before escaping
    "FrameTooLargeError",  # AUD8-8: LogCorruptError subclass (oversize complete frame = corruption)
    "FrameCorruptionError",  # AUD8-9-JSON: JSON frame CRC mismatch (storage internals)
    "PageCorruptionError", "CDCLogCorruptError", "SchemaStoreCorrupt",
    "LogCorruptError", "LSMCorruptionError", "TwoPCLogCorruptError",
    "LSMEnginePoisonedError",
    "AuthStateCorruptError",  # AUD7-6-ENG: auth state file corrupt/tampered
    "AuthDurabilityUncertainError",  # AUD7-6-ENG r3: dir fsync failed after publish
    "AuditPersistError", "EncryptionError", "DirtyEvictionError", "DirtyPageError",
    "CorpusMismatch", "BreakException", "ContinueException", "ReturnException",
    "_StillRunning",  # health_monitor internal control flow, never escapes
    "_PhantomRefused",  # NETC-6-F1: column-probe internal signal, turned into [] inside result_columns
})

# Legacy: the engine still raises these as *plain* builtin ValueError/KeyError
# with no dedicated class, so only their message prefix identifies them.
# Matched case-insensitively and only for exact builtin ValueError/KeyError.
_PLAIN_PREFIXES = (
    (("missing required field", "unexpected field",
      "null value in not null column"), INTEGRITY),
    (("unknown function", "unknown column", "unknown table", "invalid ",
      "unsupported ", "expected "), PROGRAMMING),
)

def _message(exc: BaseException) -> str:
    """str(exc), without the quotes KeyError adds around its message."""
    if isinstance(exc, KeyError) and len(exc.args) == 1 and isinstance(exc.args[0], str):
        return exc.args[0]
    return str(exc)


def generic_internal(exc: BaseException, where: str = "request") -> str:
    """Log ``exc`` server-side and return a client-safe message with an error id.

    Args:
        exc: The unclassified exception.
        where: Short context label for the log line.

    Returns:
        Generic message carrying only an opaque error id.
    """
    err_id = uuid.uuid4().hex[:12]
    # Never log the message text by default: it may carry row values or
    # parameters. Class + id identify the fault; full detail only on debug.
    _log.error("network %s failed [error id %s]: %s", where, err_id,
               type(exc).__name__)
    if os.environ.get("DB_NETWORK_DEBUG_ERRORS") == "1":
        _log.debug("error id %s detail: %.200r", err_id, str(exc), exc_info=exc)
    return f"internal server error (error id {err_id})"


_PERM_OP_RE = re.compile(r"^([A-Z]+) on '")


def _permission_message(msg: str) -> str:
    """Client-safe permission message: names the operation, never the object.

    Engine messages name the table and user; for a table hidden from the
    caller that would be an oracle (SEC-VIS: hidden == missing), and the
    network layer cannot tell visible from hidden, so the object is dropped.
    """
    m = _PERM_OP_RE.match(msg)
    return f"permission denied: {m.group(1)}" if m else "permission denied"


# Classes whose engine message names an object: sent with a fixed message,
# never the input (AUD8-4/5 round 6).
_GENERIC_MESSAGES = {
    "TableBusyError": "table is busy; retry later",
    "BackupKeyMissingError": "backup HMAC key is missing; backup operation refused",
    "BackupTooLargeError": "backup exceeds max_backup_bytes; operation refused",
    "CowLocked": "store is locked by another process; retry later",
    "CowError": "storage error in copy-on-write store",
    "CorruptMeta": "storage metadata is corrupt",
}


def classify_exception(exc: BaseException) -> Tuple[str, str]:
    """
    Map a server-side exception to (error_code, message).

    Args:
        exc: Exception raised while executing a request.

    Returns:
        Tuple of wire error code and human-readable message.
    """
    msg = _message(exc)
    # Expression evaluator (SqlExprError) and plain ValueError share this
    # text; division by zero is a data error whichever raised it.
    if isinstance(exc, ValueError) and "division by zero" in msg.lower():
        return DATA, msg
    for cls in type(exc).__mro__:
        name = cls.__name__
        if name in INTERNAL_ALLOWLIST:
            return INTERNAL, generic_internal(exc)
        if name in _GENERIC_MESSAGES:
            return _BY_CLASS_NAME[name], _GENERIC_MESSAGES[name]
        code = _BY_CLASS_NAME.get(name)
        if code == PERMISSION:
            break
        if code:
            return code, msg
    if isinstance(exc, PermissionError):
        return PERMISSION, _permission_message(msg)
    if isinstance(exc, TimeoutError):
        return QUERY_TIMEOUT, msg or "statement timed out"
    if isinstance(exc, (TypeError, ZeroDivisionError, OverflowError)):
        return DATA, msg
    if type(exc) in (ValueError, KeyError):
        low = msg.lower()
        # TODO(NET-1): replace with a QueryDepthError(ValueError) subclass
        # raised by sql_service/sql_expr; until then the depth guard is
        # identified by its message (case-insensitive, isolated here).
        if "too deeply nested" in low:
            return PROGRAMMING, msg
        if "division by zero" in low:
            return DATA, msg
        if re.match(r"field '[^']*' expects ", low):
            return DATA, msg
        for prefixes, code in _PLAIN_PREFIXES:
            if low.startswith(prefixes):
                return code, msg
    # Legacy plain RuntimeError from the engine's table-lock acquire path.
    if type(exc) is RuntimeError and msg.startswith("Could not acquire lock"):
        return OPERATIONAL, msg
    # "Feature X not enabled / pass enable_x=True": a configuration problem.
    if type(exc) in (RuntimeError, NotImplementedError) and \
            re.search(r"not enabled|enable_\w+=True|not supported", msg):
        return OPERATIONAL, msg
    return INTERNAL, generic_internal(exc)
