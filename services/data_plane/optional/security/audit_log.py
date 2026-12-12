# Audit Logging Service
# Phase 9.3: Comprehensive audit trail for database operations

from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Optional, Set
from datetime import datetime, timedelta, timezone
from enum import Enum
import hashlib
import hmac
import secrets
import json
import os
import logging
import threading
from collections import deque

try:
    import fcntl  # type: ignore
    _HAVE_FCNTL = True
except ImportError:  # pragma: no cover
    _HAVE_FCNTL = False

GENESIS_HASH = "0" * 64


def _to_naive_utc(t: Optional[datetime]) -> Optional[datetime]:
    """Normalise ``t`` to the log's naive-UTC convention (AUD14-2-F1).

    Aware datetimes are converted to UTC and stripped of tzinfo; naive ones
    are assumed to be UTC already and returned unchanged.
    """
    if t is None or t.tzinfo is None or t.utcoffset() is None:
        return t
    return t.astimezone(timezone.utc).replace(tzinfo=None)
AUDIT_KEY_ENV = "DB_AUDIT_KEY"


def canonical_json(obj: Any) -> str:
    """Canonical JSON used for chain MACs (sorted keys, compact)."""
    return json.dumps(obj, sort_keys=True, separators=(',', ':'), default=str)


def record_mac(key: bytes, record: Dict[str, Any]) -> str:
    """HMAC-SHA256 over the canonical JSON of every field except ``hash``.

    Covering the whole record (not just the event) means an added, removed
    or edited field anywhere in the line changes the MAC.
    """
    body = {k: v for k, v in record.items() if k != "hash"}
    return hmac.new(key, canonical_json(body).encode("utf-8"),
                    hashlib.sha256).hexdigest()


def _head_mac(key: bytes, count: int, last_mac: str) -> str:
    return hmac.new(key, canonical_json({"count": count, "last_mac": last_mac})
                    .encode("utf-8"), hashlib.sha256).hexdigest()


def _atomic_write(path: str, data: bytes, mode: int = 0o600) -> None:
    """Write data to path via tmp + fsync + os.replace (+ dir fsync)."""
    tmp = f"{path}.tmp.{os.getpid()}.{threading.get_ident()}"
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, mode)
    try:
        os.write(fd, data)
        os.fsync(fd)
    finally:
        os.close(fd)
    os.replace(tmp, path)
    try:
        dfd = os.open(os.path.dirname(os.path.abspath(path)), os.O_RDONLY)
        try:
            os.fsync(dfd)
        finally:
            os.close(dfd)
    except OSError:
        pass


_logger = logging.getLogger(__name__)


class AuditPersistError(IOError):
    """Raised when an audit event cannot be persisted."""


class AuditLogLockedError(RuntimeError):
    """Raised when another AuditLogger already holds ``<log_path>.lock``."""


class ChainVerificationFailure:
    """Detailed (falsy) result of a failed chain verification."""

    def __init__(self, line: int, reason: str,
                 expected: Optional[str] = None,
                 actual: Optional[str] = None) -> None:
        self.ok = False
        self.line = line
        self.reason = reason
        self.expected = expected
        self.actual = actual

    def __bool__(self) -> bool:
        return False

    def to_dict(self) -> Dict[str, Any]:
        """Return failure details as a dict."""
        return {"ok": False, "line": self.line, "reason": self.reason,
                "expected": self.expected, "actual": self.actual}

    def __repr__(self) -> str:
        return f"ChainVerificationFailure({self.to_dict()!r})"


class AuditAction(Enum):
    """Types of auditable actions."""
    # Data operations
    SELECT = "SELECT"
    INSERT = "INSERT"
    UPDATE = "UPDATE"
    DELETE = "DELETE"

    # Schema operations
    CREATE_TABLE = "CREATE_TABLE"
    DROP_TABLE = "DROP_TABLE"
    ALTER_TABLE = "ALTER_TABLE"
    CREATE_INDEX = "CREATE_INDEX"
    DROP_INDEX = "DROP_INDEX"

    # Authentication
    LOGIN = "LOGIN"
    LOGOUT = "LOGOUT"
    LOGIN_FAILED = "LOGIN_FAILED"
    PASSWORD_CHANGE = "PASSWORD_CHANGE"

    # Authorization
    ACCESS_DENIED = "ACCESS_DENIED"
    RLS_FILTERED = "RLS_FILTERED"  # DML skipped rows hidden by RLS
    PERMISSION_GRANTED = "PERMISSION_GRANTED"
    PERMISSION_REVOKED = "PERMISSION_REVOKED"

    # Administrative
    USER_CREATED = "USER_CREATED"
    USER_DELETED = "USER_DELETED"
    ROLE_ASSIGNED = "ROLE_ASSIGNED"
    ROLE_REMOVED = "ROLE_REMOVED"
    CONFIG_CHANGED = "CONFIG_CHANGED"

    # Transaction
    BEGIN_TRANSACTION = "BEGIN_TRANSACTION"
    COMMIT = "COMMIT"
    ROLLBACK = "ROLLBACK"

    # Audit log maintenance
    CLEARED = "CLEARED"
    AUDIT_RECOVERED = "AUDIT_RECOVERED"  # torn tail truncated after a crash
    FILTER_CHANGED = "FILTER_CHANGED"  # set_audit_filter called (AUD14-2)


_UNFILTERABLE = frozenset({
    AuditAction.ACCESS_DENIED, AuditAction.FILTER_CHANGED,
    AuditAction.CLEARED, AuditAction.AUDIT_RECOVERED,
})


class AuditSeverity(Enum):
    """Severity levels for audit events."""
    DEBUG = "DEBUG"
    INFO = "INFO"
    WARNING = "WARNING"
    ERROR = "ERROR"
    CRITICAL = "CRITICAL"


@dataclass
class AuditEvent:
    """Represents an audit log entry."""
    event_id: str
    timestamp: datetime
    action: AuditAction
    severity: AuditSeverity

    # Actor information
    user_id: Optional[str] = None
    tenant_id: Optional[str] = None
    session_id: Optional[str] = None
    client_ip: Optional[str] = None

    # Target information
    resource_type: Optional[str] = None  # table, index, user, etc.
    resource_name: Optional[str] = None
    database: Optional[str] = None

    # Operation details
    query: Optional[str] = None
    affected_rows: int = 0
    duration_ms: float = 0.0
    success: bool = True
    error_message: Optional[str] = None

    # Additional context
    old_values: Optional[Dict[str, Any]] = None
    new_values: Optional[Dict[str, Any]] = None
    metadata: Dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> Dict[str, Any]:
        """Convert to dictionary for serialization."""
        return {
            "event_id": self.event_id,
            "timestamp": self.timestamp.isoformat(),
            "action": self.action.value,
            "severity": self.severity.value,
            "user_id": self.user_id,
            "tenant_id": self.tenant_id,
            "session_id": self.session_id,
            "client_ip": self.client_ip,
            "resource_type": self.resource_type,
            "resource_name": self.resource_name,
            "database": self.database,
            "query": self.query,
            "affected_rows": self.affected_rows,
            "duration_ms": self.duration_ms,
            "success": self.success,
            "error_message": self.error_message,
            "old_values": self.old_values,
            "new_values": self.new_values,
            "metadata": self.metadata,
        }

    def to_json(self) -> str:
        """Convert to JSON string."""
        return json.dumps(self.to_dict())

    @classmethod
    def from_dict(cls, d: Dict[str, Any]) -> "AuditEvent":
        """Rebuild an event from ``to_dict`` output.

        Raises:
            ValueError, KeyError, TypeError: on a malformed or unknown record.
        """
        if not isinstance(d, dict):
            raise TypeError("event is not an object")
        md = d.get("metadata") or {}
        if not isinstance(md, dict):
            raise TypeError("metadata is not an object")
        return cls(
            event_id=str(d["event_id"]),
            timestamp=datetime.fromisoformat(str(d["timestamp"])),
            action=AuditAction(d["action"]),
            severity=AuditSeverity(d["severity"]),
            user_id=d.get("user_id"),
            tenant_id=d.get("tenant_id"),
            session_id=d.get("session_id"),
            client_ip=d.get("client_ip"),
            resource_type=d.get("resource_type"),
            resource_name=d.get("resource_name"),
            database=d.get("database"),
            query=d.get("query"),
            affected_rows=int(d.get("affected_rows") or 0),
            duration_ms=float(d.get("duration_ms") or 0.0),
            success=bool(d.get("success", True)),
            error_message=d.get("error_message"),
            old_values=d.get("old_values"),
            new_values=d.get("new_values"),
            metadata=md,
        )


#: AUD27-CAP: identity/resource strings are capped so a huge principal or
#: resource name cannot bloat every audit line; the query text gets more room.
MAX_AUDIT_FIELD_CHARS = 1024
MAX_AUDIT_QUERY_CHARS = 8192
_CAPPED_FIELDS = ("user_id", "tenant_id", "session_id", "client_ip",
                  "resource_type", "resource_name", "database", "error_message")


def _cap_str(v: Any, limit: int) -> Any:
    if isinstance(v, str) and len(v) > limit:
        return v[:limit] + f"...[truncated {len(v) - limit} chars]"
    return v


def _cap_event_strings(event: "AuditEvent") -> "AuditEvent":
    """Return ``event`` with oversized string fields truncated (a copy only
    when something changed, so callers' objects are never mutated)."""
    changes = {}
    for f in _CAPPED_FIELDS:
        v = getattr(event, f, None)
        c = _cap_str(v, MAX_AUDIT_FIELD_CHARS)
        if c is not v:
            changes[f] = c
    q = getattr(event, "query", None)
    cq = _cap_str(q, MAX_AUDIT_QUERY_CHARS)
    if cq is not q:
        changes["query"] = cq
    if not changes:
        return event
    import dataclasses
    return dataclasses.replace(event, **changes)


class AuditLogger:
    """Audit logging service.

    Provides comprehensive audit trail for all database operations
    including data access, schema changes, and administrative actions.

    Example:
        audit = AuditLogger()

        # Log a SELECT query
        audit.log_data_access(
            action=AuditAction.SELECT,
            user_id="john",
            table="users",
            query="SELECT * FROM users",
            affected_rows=10,
            duration_ms=5.2
        )

        # Log a login
        audit.log_auth(
            action=AuditAction.LOGIN,
            user_id="john",
            success=True,
            client_ip="192.168.1.1"
        )

        # Query audit log
        events = audit.query(
            user_id="john",
            actions=[AuditAction.SELECT, AuditAction.INSERT],
            start_time=datetime(2024, 1, 1)
        )

    Single writer: with ``log_path`` the logger holds an exclusive flock on
    ``<log_path>.lock`` until ``close()``; a second logger on the same path
    (same or another process) raises AuditLogLockedError. Before each append
    ``.head`` is re-read and must match this logger's in-memory head, so a
    writer that bypasses the lock is caught at the next append.

    Limits inherent to a local-only scheme (log, .head, .key on one host):
      - Deleting all three files yields a silent fresh chain.
      - Replaying an older snapshot of all three files verifies clean.
      - ``rotate()`` seals the live file as ``<log>.seg-NNNNNN`` plus a
        MACed ``.seal``; deleting archived segments is allowed (and
        reported by ``verify(all_segments=True)``), deleting the newest
        ``.seal`` makes the live file fail verification.
    For real tamper evidence, ship ``.head`` (count, last_mac) to an external
    anchor, e.g. a remote or append-only store, and compare against it.
    """

    def __init__(
        self,
        max_entries: int = 100000,
        persist_fn: Optional[Callable[[AuditEvent], None]] = None,
        log_path: Optional[str] = None,
        hmac_key: Optional[Any] = None,
        strict: bool = False,
        chain_tail: Optional[int] = None
    ):
        """Initialize audit logger.

        Args:
            max_entries: Maximum entries to keep in memory (cache only)
            persist_fn: Optional function to persist events externally;
                exceptions propagate to the caller only in in-memory mode (no log_path); with a log_path it is a best-effort sink (errors counted in persist_fn_errors, local HMAC chain stays authoritative).
            log_path: Optional JSONL file for the keyed, anchored chain.
                Each line carries ``hash`` = HMAC-SHA256(key, canonical JSON
                of the rest of the record). Every append is fsynced and the
                sidecar ``<log_path>.head`` ({count, last_mac, mac}) is
                rewritten atomically. On reopen the file is verified against
                the head; any mismatch (truncation, deleted file, forged
                lines) marks the logger tampered (see ``tampered``).
            hmac_key: MAC key (bytes or str). Falls back to the env var
                ``DB_AUDIT_KEY``. Without either, a random key is generated
                into ``<log_path>.key`` (mode 0600) and reused. That fallback
                is WEAKER: anyone who can write the log directory can read
                the key and re-MAC a forged log. Keep the key outside the
                log's filesystem for real tamper evidence.
            strict: Raise AuditPersistError on reopen instead of only
                flagging the log as tampered.
            chain_tail: In-memory mode only (no log_path): how many of the
                newest chain records to keep for ``verify_chain()``
                (default ``max_entries``). Older records are dropped; the
                total count and last MAC are still tracked, and verification
                covers the retained tail (links, seq, MACs, tail == last MAC),
                not the dropped prefix (AUD27-4).
        """
        self._events: deque = deque(maxlen=max_entries)
        self._persist_fn = persist_fn
        self._persist_fn_errors = 0
        self._lock = threading.RLock()
        self._event_counter = 0
        self._log_path = log_path
        self._last_hash = GENESIS_HASH
        self._count = 0
        self._tampered: Optional[ChainVerificationFailure] = None
        # True when the key was read from a pre-existing <log_path>.key:
        # that file is only ever created together with a genesis head, so
        # a key without log and head means both were deleted.
        self._key_preexisting = False
        self._lock_fd: Optional[int] = None
        if log_path is not None:
            self._acquire_file_lock(log_path)
        self._key = self._resolve_key(hmac_key, log_path)
        # In-memory chain records (used by verify_chain without a file).
        # Bounded (AUD27-4): only the newest ``chain_tail`` records are kept.
        tail = max_entries if chain_tail is None else chain_tail
        if not isinstance(tail, int) or isinstance(tail, bool) or tail < 1:
            raise ValueError("chain_tail must be a positive int")
        self._chain: deque = deque(maxlen=tail)
        self._recovered_bytes = 0
        # AUD14-2: reopen loads persisted events; failures are reported here.
        self._events_loaded = 0
        self._load_error: Optional[str] = None
        self._filtered_dropped = 0
        # LOGIN_FAILED seen (written or filtered), incl. loaded history.
        self._login_failed_count = 0
        self._login_failed_filtered = 0
        self._load_peak = 0
        self._filtered_dropped_by_action: Dict[str, int] = {}
        if log_path is not None:
            self._open_existing(log_path)
            if self._tampered is not None and strict:
                raise AuditPersistError(
                    f"audit log {log_path} failed verification: "
                    f"{self._tampered.reason}")
        if self._recovered_bytes and self._tampered is None:
            # The truncation is itself audited.
            self._append(AuditEvent(
                event_id=self._generate_event_id(), timestamp=datetime.utcnow(),
                action=AuditAction.AUDIT_RECOVERED, severity=AuditSeverity.WARNING,
                resource_type="audit_log", resource_name=log_path,
                metadata={"truncated_bytes": self._recovered_bytes}))

        # Actions to audit (None = all)
        self._audited_actions: Optional[Set[AuditAction]] = None
        # Tables to audit (None = all)
        self._audited_tables: Optional[Set[str]] = None
        # Users to audit (None = all)
        self._audited_users: Optional[Set[str]] = None

        # Callbacks for real-time alerting
        self._alert_callbacks: List[Callable[[AuditEvent], None]] = []

    def _acquire_file_lock(self, log_path: str) -> None:
        """Take an exclusive non-blocking flock on ``<log_path>.lock``.

        Raises:
            AuditLogLockedError: another logger holds the lock.
        """
        if self._lock_fd is not None or not _HAVE_FCNTL:
            return
        try:
            fd = os.open(log_path + ".lock", os.O_RDWR | os.O_CREAT, 0o600)
        except FileNotFoundError:
            return  # directory missing; retried on append (which will fail)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            os.close(fd)
            raise AuditLogLockedError(
                f"audit log {log_path} is already open by another AuditLogger "
                f"(lock {log_path}.lock held); close() it first")
        self._lock_fd = fd

    def close(self) -> None:
        """Release the ``<log_path>.lock`` flock. Safe to call twice."""
        fd, self._lock_fd = getattr(self, "_lock_fd", None), None
        if fd is not None:
            try:
                if _HAVE_FCNTL:
                    fcntl.flock(fd, fcntl.LOCK_UN)
            except OSError:
                pass
            os.close(fd)

    def __enter__(self) -> "AuditLogger":
        return self

    def __exit__(self, *exc: Any) -> None:
        self.close()

    def __del__(self) -> None:
        try:
            self.close()
        except Exception:
            pass

    def _resolve_key(self, hmac_key: Optional[Any], log_path: Optional[str]) -> bytes:
        """Key from argument, then DB_AUDIT_KEY, then <log_path>.key."""
        if hmac_key is None:
            hmac_key = os.environ.get(AUDIT_KEY_ENV) or None
        if hmac_key is not None:
            key = hmac_key.encode("utf-8") if isinstance(hmac_key, str) else bytes(hmac_key)
            if not key:
                raise ValueError("hmac_key must not be empty")
            return key
        if log_path is None:
            return secrets.token_bytes(32)
        key_path = log_path + ".key"
        if os.path.exists(key_path):
            with open(key_path, "rb") as f:
                key = f.read().strip()
            if not key:
                raise AuditPersistError(f"empty audit key file {key_path}")
            self._key_preexisting = True
            return key
        key = secrets.token_hex(32).encode("ascii")
        try:
            # Genesis head first, then the key: a crash in between leaves
            # a head with no key, which the next open simply rewrites (a
            # fresh key cannot verify an older head anyway). A key never
            # exists without a head, so key-without-head means deletion.
            head_path = log_path + ".head"
            if not os.path.exists(log_path):
                head = {"count": 0, "last_mac": GENESIS_HASH,
                        "mac": _head_mac(key, 0, GENESIS_HASH)}
                _atomic_write(head_path, canonical_json(head).encode("utf-8"))
            _atomic_write(key_path, key, 0o600)
            os.chmod(key_path, 0o600)
        except OSError:
            # Directory may not exist yet; appends will fail loudly anyway.
            pass
        return key

    @property
    def tampered(self) -> Optional["ChainVerificationFailure"]:
        """Failure detected when the log was reopened, else None."""
        return self._tampered

    def _read_head(self, path: str) -> Any:
        """Return head dict, None if absent, or a ChainVerificationFailure."""
        head_path = path + ".head"
        if not os.path.exists(head_path):
            return None
        try:
            with open(head_path, "r", encoding="utf-8") as f:
                head = json.load(f)
            count, last = int(head["count"]), str(head["last_mac"])
        except (OSError, ValueError, KeyError, TypeError) as e:
            return ChainVerificationFailure(0, f"unreadable head anchor: {e}")
        if not hmac.compare_digest(str(head.get("mac", "")),
                                   _head_mac(self._key, count, last)):
            return ChainVerificationFailure(0, "head anchor MAC mismatch")
        return {"count": count, "last_mac": last}

    @staticmethod
    def _check_one(n: int, rec: Any, key: bytes, prev: str,
                   seq: int) -> Optional[ChainVerificationFailure]:
        """Verify one record against the expected prev MAC and seq."""
        if not isinstance(rec, dict) or set(rec.keys()) != {"seq", "prev_hash", "hash", "event"}:
            return ChainVerificationFailure(
                n, "malformed record (fields added or removed)")
        if rec["prev_hash"] != prev:
            return ChainVerificationFailure(
                n, "prev_hash mismatch (line deleted, inserted or reordered)",
                expected=prev, actual=rec["prev_hash"])
        if rec["seq"] != seq:
            return ChainVerificationFailure(
                n, "sequence mismatch (line deleted, inserted or reordered)",
                expected=str(seq), actual=str(rec["seq"]))
        mac = record_mac(key, rec)
        if not hmac.compare_digest(mac, str(rec["hash"])):
            return ChainVerificationFailure(
                n, "MAC mismatch (record edited or forged without the key)",
                expected=mac, actual=rec["hash"])
        return None

    def _check_records(self, records: Any, start_count: int = 0,
                       start_prev: str = GENESIS_HASH) -> Any:
        """Verify MACs and links of an iterable of (line_no, record).

        ``start_count``/``start_prev`` are the chain state before the first
        record (genesis by default; a segment base or the oldest retained
        in-memory record otherwise). Returns (count, last_mac) or a failure.
        """
        prev, count = start_prev, start_count
        for n, rec in records:
            bad = self._check_one(n, rec, self._key, prev, count + 1)
            if bad is not None:
                return bad
            prev, count = rec["hash"], count + 1
        return count, prev

    # -- segments (AUD27-5) -------------------------------------------------

    def _seg_name(self, path: str, k: int) -> str:
        return f"{path}.seg-{k:06d}"

    def _list_segments(self, path: str) -> Dict[int, Dict[str, bool]]:
        """Map segment number -> {"seg": file exists, "seal": seal exists}."""
        d = os.path.dirname(os.path.abspath(path))
        prefix = os.path.basename(path) + ".seg-"
        out: Dict[int, Dict[str, bool]] = {}
        try:
            names = os.listdir(d)
        except OSError:
            return out
        for nm in names:
            if not nm.startswith(prefix):
                continue
            rest = nm[len(prefix):]
            is_seal = rest.endswith(".seal")
            num = rest[:-5] if is_seal else rest
            if len(num) != 6 or not num.isdigit():
                continue
            ent = out.setdefault(int(num), {"seg": False, "seal": False})
            ent["seal" if is_seal else "seg"] = True
        return out

    def _seal_mac(self, body: Dict[str, Any]) -> str:
        return hmac.new(self._key, canonical_json(
            {k: v for k, v in body.items() if k != "mac"}).encode("utf-8"),
            hashlib.sha256).hexdigest()

    def _read_seal(self, path: str, k: int) -> Any:
        """Return the MAC-verified seal dict of segment k, or a failure."""
        sp = self._seg_name(path, k) + ".seal"
        try:
            with open(sp, "r", encoding="utf-8") as f:
                seal = json.load(f)
            int(seal["start_count"]), int(seal["count"])
            str(seal["start_prev"]), str(seal["last_mac"])
        except (OSError, ValueError, KeyError, TypeError) as e:
            return ChainVerificationFailure(0, f"unreadable segment seal {k}: {e}")
        if seal.get("segment") != k or not hmac.compare_digest(
                str(seal.get("mac", "")), self._seal_mac(seal)):
            return ChainVerificationFailure(0, f"segment seal {k} MAC mismatch")
        return seal

    def _segment_base(self, path: str) -> Any:
        """Chain state (count, last_mac) the live file starts from.

        The newest seal's end, or genesis when the log was never rotated.
        """
        segs = self._list_segments(path)
        sealed = [k for k, v in segs.items() if v["seal"]]
        if not sealed:
            return 0, GENESIS_HASH
        seal = self._read_seal(path, max(sealed))
        if isinstance(seal, ChainVerificationFailure):
            return seal
        return int(seal["count"]), str(seal["last_mac"])

    def _write_seal(self, path: str, k: int, start: Any, end: Any) -> None:
        seal = {"segment": k, "start_count": start[0], "start_prev": start[1],
                "count": end[0], "last_mac": end[1]}
        seal["mac"] = self._seal_mac(seal)
        _atomic_write(self._seg_name(path, k) + ".seal",
                      canonical_json(seal).encode("utf-8"))

    def _finish_rotation(self, path: str) -> None:
        """Seal a segment renamed by a ``rotate()`` that crashed before its
        seal was written (segment file present, seal missing, number above
        every seal). Only sealed when it verifies and ends at ``.head``."""
        segs = self._list_segments(path)
        sealed = [k for k, v in segs.items() if v["seal"]]
        top = max(sealed) if sealed else 0
        pending = [k for k, v in segs.items() if v["seg"] and not v["seal"]
                   and k > top]
        if len(pending) != 1 or pending[0] != top + 1:
            return
        k = pending[0]
        base = self._segment_base(path)
        head = self._read_head(path)
        if isinstance(base, ChainVerificationFailure) or not isinstance(head, dict):
            return
        scan = self._scan(self._seg_name(path, k), base, load=False)
        if scan["fail"] is not None or scan["torn"]:
            return
        if (scan["count"], scan["last"]) != (head["count"], head["last_mac"]):
            return
        if os.path.exists(path) and os.path.getsize(path) > 0:
            return
        try:
            self._write_seal(path, k, base, (scan["count"], scan["last"]))
        except OSError:
            pass

    def rotate(self) -> Dict[str, Any]:
        """Seal the live log as a segment and start a new, chained one.

        The live file is renamed to ``<log_path>.seg-NNNNNN`` and a MACed
        ``.seal`` ({segment, start_count, start_prev, count, last_mac}) is
        written next to it. ``.head`` is unchanged: the next record continues
        the same chain (seq count+1, prev_hash = the sealed last MAC), so the
        new live file verifies from the newest seal. Sealed segment files may
        then be archived or deleted; keep the newest ``.seal`` (it anchors
        the live file). A crash between the rename and the seal is repaired
        on the next open.

        Returns:
            {"segment": N, "count": records sealed so far, "last_mac": ...}

        Raises:
            ValueError: in-memory mode (no log_path).
            AuditPersistError: the log is tampered or the head moved.
        """
        if self._log_path is None:
            raise ValueError("rotate() needs a log_path")
        path = self._log_path
        with self._lock:
            if self._tampered is not None:
                raise AuditPersistError(
                    f"refusing to rotate a tampered audit log: "
                    f"{self._tampered.reason}")
            head = self._read_head(path)
            if not isinstance(head, dict) or \
                    (head["count"], head["last_mac"]) != (self._count, self._last_hash):
                raise AuditPersistError(
                    "audit head does not match this logger; not rotating")
            base = self._segment_base(path)
            if isinstance(base, ChainVerificationFailure):
                raise AuditPersistError(f"cannot rotate: {base.reason}")
            segs = self._list_segments(path)
            k = (max(segs) if segs else 0) + 1
            seg = self._seg_name(path, k)
            try:
                if os.path.exists(path):
                    os.rename(path, seg)
                else:
                    fd = os.open(seg, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
                    os.close(fd)
                dfd = os.open(os.path.dirname(os.path.abspath(path)), os.O_RDONLY)
                try:
                    os.fsync(dfd)
                finally:
                    os.close(dfd)
                self._write_seal(path, k, base, (self._count, self._last_hash))
            except OSError as e:
                raise AuditPersistError(f"audit rotate failed: {e}") from e
            return {"segment": k, "count": self._count,
                    "last_mac": self._last_hash}

    # -- streaming scan (AUD27-5) -------------------------------------------

    def _scan(self, path: str, base: Any, load: bool) -> Dict[str, Any]:
        """One streaming pass over ``path`` (never a list of all records).

        Verifies the chain from ``base`` (count, last_mac), tracks the torn
        last line (no trailing newline) separately, the prev_hash of the last
        record, the highest ``audit_N`` event id, and with ``load`` the newest
        ``max_entries`` events after the last CLEARED (AUD14-2-F1).
        """
        st: Dict[str, Any] = {
            "fail": None, "count": base[0], "last": base[1],
            "last_prev": None, "torn": 0, "body_len": 0,
            "body": None, "max_eid": 0, "buf": None, "login_failed": 0,
            "load_error": None, "lines": 0}
        buf: deque = deque(maxlen=self._events.maxlen)
        key = self._key
        offset = 0
        with open(path, "rb") as fh:
            for n, raw in enumerate(fh, 1):
                torn = not raw.endswith(b"\n")
                if torn:
                    st["torn"] = len(raw)
                    st["body_len"] = offset
                    st["body"] = (st["fail"], st["count"], st["last"])
                offset += len(raw)
                st["lines"] = n
                try:
                    rec = json.loads(raw) if raw.strip() else None
                except ValueError as e:  # incl. UnicodeDecodeError
                    rec, perr = None, e
                else:
                    perr = None
                if isinstance(rec, dict):
                    ev = rec.get("event")
                    eid = str(ev.get("event_id", "")) if isinstance(ev, dict) else ""
                    if eid.startswith("audit_") and eid[6:].isdigit():
                        v = int(eid[6:])
                        if v > st["max_eid"]:
                            st["max_eid"] = v
                if st["fail"] is not None:
                    continue
                if not raw.strip():
                    st["fail"] = ChainVerificationFailure(n, "blank line in audit log")
                    continue
                if perr is not None:
                    st["fail"] = ChainVerificationFailure(n, f"unparseable line: {perr}")
                    continue
                bad = self._check_one(n, rec, key, st["last"], st["count"] + 1)
                if bad is not None:
                    st["fail"] = bad
                    continue
                st["last_prev"] = rec["prev_hash"]
                st["last"], st["count"] = rec["hash"], st["count"] + 1
                if load and not torn and st["load_error"] is None:
                    try:
                        ev = AuditEvent.from_dict(rec["event"])
                    except (ValueError, KeyError, TypeError) as e:
                        st["load_error"] = (f"line {n}: cannot load event "
                                            f"({type(e).__name__})")
                        buf.clear()
                        continue
                    if ev.action is AuditAction.CLEARED:
                        buf.clear()
                    elif ev.action is AuditAction.LOGIN_FAILED:
                        st["login_failed"] += 1
                    buf.append(ev)
        if not st["torn"]:
            st["body_len"] = offset
            st["body"] = (st["fail"], st["count"], st["last"])
        st["buf"] = buf
        return st

    def _evaluate(self, path: str, recover: bool, load: bool) -> Any:
        """Verify ``path`` against its segment base and head in one pass.

        With ``recover`` (open, under the flock) also repairs the two
        documented crash windows of ``_append``: (a) exactly ONE valid line
        beyond the anchor that chains from it rolls ``.head`` forward; (b) a
        torn last line whose preceding lines verify against ``.head`` is
        truncated (fsynced) and its size recorded in ``_recovered_bytes``.
        Returns ((count, last_mac), scan) or (failure, scan).
        """
        if recover:
            self._finish_rotation(path)
        head = self._read_head(path)
        if isinstance(head, ChainVerificationFailure):
            return head, None
        base = self._segment_base(path)
        if isinstance(base, ChainVerificationFailure):
            return base, None
        if not os.path.exists(path):
            if head is not None and head["count"] > base[0]:
                return ChainVerificationFailure(
                    1, "audit log file missing but head anchor exists",
                    expected=str(head["count"]), actual=str(base[0])), None
            if head is None and self._key_preexisting:
                return ChainVerificationFailure(
                    1, "audit log and head anchor missing but key file "
                    "exists (log deleted)"), None
            return tuple(base), None
        try:
            scan = self._scan(path, base, load)
        except OSError as e:
            return ChainVerificationFailure(0, f"cannot read audit log: {e}"), None
        fail, count, last = scan["fail"], scan["count"], scan["last"]
        if recover and isinstance(head, dict):
            bfail, bcount, blast = scan["body"]
            if scan["torn"] and bfail is None and \
                    (bcount, blast) == (head["count"], head["last_mac"]):
                try:
                    fd = os.open(path, os.O_WRONLY)
                    try:
                        os.ftruncate(fd, scan["body_len"])
                        os.fsync(fd)
                    finally:
                        os.close(fd)
                    self._recovered_bytes = scan["torn"]
                    fail, count, last = None, bcount, blast
                except OSError:
                    pass
            elif not scan["torn"] and fail is None and \
                    count == head["count"] + 1 and \
                    scan["last_prev"] == head["last_mac"]:
                new = {"count": count, "last_mac": last,
                       "mac": _head_mac(self._key, count, last)}
                try:
                    _atomic_write(path + ".head",
                                  canonical_json(new).encode("utf-8"))
                    head = {"count": count, "last_mac": last}
                except OSError:
                    pass
        if fail is not None:
            return fail, scan
        if head is None:
            if count:
                return ChainVerificationFailure(
                    count, "head anchor missing for non-empty audit log"), scan
        elif count != head["count"] or last != head["last_mac"]:
            return ChainVerificationFailure(
                count - base[0] + 1, "chain tail does not match head anchor "
                "(trailing lines deleted or log rolled back)",
                expected=f"{head['count']}:{head['last_mac']}",
                actual=f"{count}:{last}"), scan
        return (count, last), scan

    def _verify_file(self, path: str) -> Any:
        """Full streaming check of a log file against its anchors."""
        return self._evaluate(path, recover=False, load=False)[0]

    def _open_existing(self, path: str) -> None:
        """Verify, repair crash windows and load events in one pass (AUD27-5).

        Tampering is flagged (and logged at ERROR, AUD27-3) instead of
        silently restarting the chain.
        """
        can_recover = not (_HAVE_FCNTL and self._lock_fd is None)
        res, scan = self._evaluate(path, recover=can_recover, load=True)
        if isinstance(res, ChainVerificationFailure):
            self._tampered = res
            _logger.error("audit log %s failed verification at open "
                          "(line %s): %s", path, res.line, res.reason)
            # Continue from whatever the head says so new lines never
            # silently start a fresh chain over a damaged one.
            head = self._read_head(path)
            if isinstance(head, dict):
                self._count, self._last_hash = head["count"], head["last_mac"]
        else:
            self._count, self._last_hash = res
            if scan is not None:
                if scan["load_error"] is not None:
                    self._load_error = scan["load_error"]
                    _logger.warning("audit reopen: %s", self._load_error)
                    self._events.clear()
                else:
                    buf = scan["buf"]
                    self._load_peak = len(buf)
                    self._events.extend(buf)
                    self._events_loaded = len(self._events)
                    self._login_failed_count += scan["login_failed"]
        if scan is not None:
            self._event_counter = max(self._event_counter, scan["max_eid"])
        self._event_counter = max(self._event_counter, self._count)

    def _generate_event_id(self) -> str:
        """Generate unique event ID."""
        with self._lock:
            self._event_counter += 1
            return f"audit_{self._event_counter:08d}"

    def log(self, event: AuditEvent) -> None:
        """Log an audit event.

        Args:
            event: Audit event to log
        """
        event = _cap_event_strings(event)
        # Check filters. ACCESS_DENIED and audit-maintenance events are never
        # filtered (AUD14-2, principal-engineer decision 2026-11-12); every
        # other dropped event is counted in get_stats()['filtered_dropped'].
        # LOGIN_FAILED filtering is read-side only (AUD14-2-F1): it is always
        # written to the chain and counted (login_failed_count), and the
        # filter only hides it from the in-memory cache / query results.
        if event.action is AuditAction.LOGIN_FAILED:
            with self._lock:
                self._login_failed_count += 1
        if event.action not in _UNFILTERABLE and (
                (self._audited_actions and event.action not in self._audited_actions)
                or (self._audited_tables and event.resource_name not in self._audited_tables)
                or (self._audited_users and event.user_id not in self._audited_users)):
            with self._lock:
                self._filtered_dropped += 1
                if event.action is AuditAction.LOGIN_FAILED:
                    self._login_failed_filtered += 1
                k = event.action.value
                self._filtered_dropped_by_action[k] = \
                    self._filtered_dropped_by_action.get(k, 0) + 1
            if event.action is AuditAction.LOGIN_FAILED:
                self._append(event, cache=False)
                if event.severity in (AuditSeverity.ERROR, AuditSeverity.CRITICAL):
                    self._fire_alerts(event)
            return

        self._append(event)

        # Fire alerts for critical events
        if event.severity in (AuditSeverity.ERROR, AuditSeverity.CRITICAL):
            self._fire_alerts(event)

    def _append(self, event: AuditEvent, cache: bool = True) -> None:
        """MAC, persist (fsync), anchor and cache one event. Raises on failure."""
        with self._lock:
            prev = self._last_hash
            seq = self._count + 1
            record = {"seq": seq, "prev_hash": prev, "event": event.to_dict()}
            record["hash"] = record_mac(self._key, record)
            if self._log_path is not None:
                self._acquire_file_lock(self._log_path)
                if self._lock_fd is None and _HAVE_FCNTL:
                    raise AuditPersistError(
                        f"cannot lock audit log {self._log_path}")
                head = self._read_head(self._log_path)
                if isinstance(head, ChainVerificationFailure):
                    raise AuditPersistError(
                        f"audit head changed under this logger: {head.reason}")
                if (head is None and self._count != 0) or (
                        head is not None and
                        (head["count"], head["last_mac"]) != (self._count, prev)):
                    raise AuditPersistError(
                        f"audit head {self._log_path}.head does not match this "
                        f"logger (expected {self._count}:{prev}); another "
                        f"writer appended or the head was rolled back")
                line = canonical_json(record) + "\n"
                try:
                    fd = os.open(self._log_path,
                                 os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o600)
                    try:
                        data = line.encode("utf-8")
                        written = os.write(fd, data)
                        if written != len(data):
                            raise AuditPersistError("short write to audit log")
                        os.fsync(fd)
                    finally:
                        os.close(fd)
                    head = {"count": seq, "last_mac": record["hash"],
                            "mac": _head_mac(self._key, seq, record["hash"])}
                    _atomic_write(self._log_path + ".head",
                                  canonical_json(head).encode("utf-8"))
                except OSError as e:
                    raise AuditPersistError(
                        f"failed to persist audit event to {self._log_path}: {e}"
                    ) from e
            else:
                # No local file: persist_fn is the only durable sink, so call it
                # BEFORE touching the in-memory chain and let errors propagate
                # (nothing was appended, state is unchanged).
                if self._persist_fn:
                    self._persist_fn(event)
                self._chain.append(record)
            # AUD14-1: the local chain line and .head are durable at this
            # point, so in-memory state must advance unconditionally; otherwise
            # every later append sees a head mismatch and the log is bricked.
            self._last_hash = record["hash"]
            self._count = seq
            if cache:
                self._events.append(event)
            # File mode: persist_fn is a best-effort external sink called AFTER
            # the local durable write (the HMAC chain + .head anchor are authoritative).
            # Its failures are counted and logged, never propagated.
            if self._persist_fn and self._log_path is not None:
                try:
                    self._persist_fn(event)
                except Exception as e:  # noqa: BLE001 - external sink
                    self._persist_fn_errors += 1
                    _logger.warning("audit persist_fn failed for %s: %s",
                                    record["event"].get("event_id"),
                                    type(e).__name__)

    @property
    def last_hash(self) -> str:
        """MAC of the most recent chain entry (genesis if empty)."""
        return self._last_hash

    def verify_chain(self, path: Optional[str] = None) -> Any:
        """Verify the keyed, anchored chain.

        Args:
            path: JSONL log to verify (defaults to this logger's log_path,
                or the in-memory chain when no file is configured). Must
                have been written with this logger's key.

        Returns:
            True if intact, else a falsy ChainVerificationFailure with the
            1-based line number and reason. Detects edited, added-field,
            deleted, inserted, reordered and re-MACed-without-key lines,
            trailing truncation and a deleted file (via ``<path>.head``),
            and any tampering already detected when this logger reopened.
        """
        path = path or self._log_path
        with self._lock:
            own = path is not None and path == self._log_path
            if own and self._tampered is not None:
                return self._tampered
            if path is None:
                if self._chain:
                    first = self._chain[0]
                    start = (int(first.get("seq", 1)) - 1,
                             str(first.get("prev_hash", "")))
                else:
                    start = (self._count, self._last_hash)
                res = self._check_records(
                    ((i + 1, r) for i, r in enumerate(self._chain)),
                    start_count=start[0], start_prev=start[1])
            else:
                res = self._verify_file(path)
            if isinstance(res, ChainVerificationFailure):
                return res
            if (own or path is None) and \
                    (res[0], res[1]) != (self._count, self._last_hash):
                return ChainVerificationFailure(
                    res[0] + 1, "chain tail does not match last known MAC "
                    "(trailing lines deleted)",
                    expected=self._last_hash, actual=res[1])
        return True

    def verify(self, all_segments: bool = False) -> Dict[str, Any]:
        """Structured verification result (AUD27-3, service half).

        Args:
            all_segments: also verify every sealed segment still on disk
                against its seal and check that consecutive seals chain.

        Returns:
            {"ok", "mode" ("file"/"memory"), "path", "count", "last_mac",
            "tampered_at_open", "failure" (dict or None), "retained"
            (memory mode: records kept), "segments" (list of per-segment
            dicts when ``all_segments``)}
        """
        res = self.verify_chain()
        out: Dict[str, Any] = {
            "ok": res is True,
            "mode": "file" if self._log_path is not None else "memory",
            "path": self._log_path,
            "count": self._count,
            "last_mac": self._last_hash,
            "tampered_at_open": self._tampered is not None,
            "failure": None if res is True else res.to_dict(),
        }
        if self._log_path is None:
            out["retained"] = len(self._chain)
        if all_segments and self._log_path is not None:
            segs_out: List[Dict[str, Any]] = []
            path = self._log_path
            with self._lock:
                segs = self._list_segments(path)
                prev_end = None
                for k in sorted(segs):
                    ent: Dict[str, Any] = {"segment": k, "ok": True,
                                           "archived": not segs[k]["seg"]}
                    if not segs[k]["seal"]:
                        ent.update(ok=False, reason="segment without seal")
                        segs_out.append(ent)
                        prev_end = None
                        continue
                    seal = self._read_seal(path, k)
                    if isinstance(seal, ChainVerificationFailure):
                        ent.update(ok=False, reason=seal.reason)
                        segs_out.append(ent)
                        prev_end = None
                        continue
                    start = (int(seal["start_count"]), str(seal["start_prev"]))
                    end = (int(seal["count"]), str(seal["last_mac"]))
                    if prev_end is not None and start != prev_end:
                        ent.update(ok=False, reason="seal does not chain "
                                   "from the previous seal")
                    elif segs[k]["seg"]:
                        try:
                            scan = self._scan(self._seg_name(path, k), start,
                                              load=False)
                        except OSError as e:
                            scan = {"fail": ChainVerificationFailure(
                                0, f"cannot read segment: {e}")}
                        if scan["fail"] is not None:
                            ent.update(ok=False, reason=scan["fail"].reason,
                                       line=scan["fail"].line)
                        elif scan["torn"] or (scan["count"], scan["last"]) != end:
                            ent.update(ok=False, reason="segment does not "
                                       "end at its seal")
                    ent["count"] = end[0]
                    prev_end = end
                    segs_out.append(ent)
            out["segments"] = segs_out
            if any(not e["ok"] for e in segs_out):
                out["ok"] = False
        return out

    def log_data_access(
        self,
        action: AuditAction,
        user_id: str,
        table: str,
        query: Optional[str] = None,
        affected_rows: int = 0,
        duration_ms: float = 0.0,
        success: bool = True,
        error_message: Optional[str] = None,
        old_values: Optional[Dict] = None,
        new_values: Optional[Dict] = None,
        **kwargs
    ) -> AuditEvent:
        """Log a data access event.

        Args:
            action: Data action (SELECT, INSERT, UPDATE, DELETE)
            user_id: User performing the action
            table: Target table
            query: SQL query (optional)
            affected_rows: Number of affected rows
            duration_ms: Query duration in milliseconds
            success: Whether operation succeeded
            error_message: Error message if failed
            old_values: Previous values (for UPDATE/DELETE)
            new_values: New values (for INSERT/UPDATE)
            **kwargs: Additional metadata

        Returns:
            Created audit event
        """
        severity = AuditSeverity.INFO if success else AuditSeverity.ERROR

        event = AuditEvent(
            event_id=self._generate_event_id(),
            timestamp=datetime.utcnow(),
            action=action,
            severity=severity,
            user_id=user_id,
            tenant_id=kwargs.get("tenant_id"),
            session_id=kwargs.get("session_id"),
            client_ip=kwargs.get("client_ip"),
            resource_type="table",
            resource_name=table,
            database=kwargs.get("database"),
            query=query,
            affected_rows=affected_rows,
            duration_ms=duration_ms,
            success=success,
            error_message=error_message,
            old_values=old_values,
            new_values=new_values,
            metadata=kwargs,
        )

        self.log(event)
        return event

    def log_auth(
        self,
        action: AuditAction,
        user_id: str,
        success: bool = True,
        error_message: Optional[str] = None,
        **kwargs
    ) -> AuditEvent:
        """Log an authentication event.

        Args:
            action: Auth action (LOGIN, LOGOUT, LOGIN_FAILED)
            user_id: User involved
            success: Whether auth succeeded
            error_message: Error message if failed
            **kwargs: Additional metadata (client_ip, etc.)

        Returns:
            Created audit event
        """
        if action == AuditAction.LOGIN_FAILED:
            severity = AuditSeverity.WARNING
        elif not success:
            severity = AuditSeverity.ERROR
        else:
            severity = AuditSeverity.INFO

        event = AuditEvent(
            event_id=self._generate_event_id(),
            timestamp=datetime.utcnow(),
            action=action,
            severity=severity,
            user_id=user_id,
            tenant_id=kwargs.get("tenant_id"),
            session_id=kwargs.get("session_id"),
            client_ip=kwargs.get("client_ip"),
            resource_type="user",
            resource_name=user_id,
            success=success,
            error_message=error_message,
            metadata=kwargs,
        )

        self.log(event)
        return event

    def log_schema_change(
        self,
        action: AuditAction,
        user_id: str,
        resource_type: str,
        resource_name: str,
        success: bool = True,
        error_message: Optional[str] = None,
        **kwargs
    ) -> AuditEvent:
        """Log a schema change event.

        Args:
            action: Schema action (CREATE_TABLE, DROP_TABLE, etc.)
            user_id: User performing the action
            resource_type: Type of resource (table, index)
            resource_name: Name of resource
            success: Whether operation succeeded
            error_message: Error message if failed
            **kwargs: Additional metadata

        Returns:
            Created audit event
        """
        severity = AuditSeverity.WARNING if success else AuditSeverity.ERROR

        event = AuditEvent(
            event_id=self._generate_event_id(),
            timestamp=datetime.utcnow(),
            action=action,
            severity=severity,
            user_id=user_id,
            tenant_id=kwargs.get("tenant_id"),
            session_id=kwargs.get("session_id"),
            client_ip=kwargs.get("client_ip"),
            resource_type=resource_type,
            resource_name=resource_name,
            database=kwargs.get("database"),
            success=success,
            error_message=error_message,
            metadata=kwargs,
        )

        self.log(event)
        return event

    def log_admin_action(
        self,
        action: AuditAction,
        admin_user_id: str,
        target_user_id: Optional[str] = None,
        success: bool = True,
        **kwargs
    ) -> AuditEvent:
        """Log an administrative action.

        Args:
            action: Admin action (USER_CREATED, ROLE_ASSIGNED, etc.)
            admin_user_id: Admin performing the action
            target_user_id: Target user (if applicable)
            success: Whether operation succeeded
            **kwargs: Additional metadata

        Returns:
            Created audit event
        """
        severity = AuditSeverity.WARNING

        event = AuditEvent(
            event_id=self._generate_event_id(),
            timestamp=datetime.utcnow(),
            action=action,
            severity=severity,
            user_id=admin_user_id,
            tenant_id=kwargs.get("tenant_id"),
            session_id=kwargs.get("session_id"),
            client_ip=kwargs.get("client_ip"),
            resource_type="user",
            resource_name=target_user_id,
            success=success,
            metadata=kwargs,
        )

        self.log(event)
        return event

    def log_access_denied(
        self,
        user_id: str,
        resource_type: str,
        resource_name: str,
        action_attempted: str,
        **kwargs
    ) -> AuditEvent:
        """Log an access denied event.

        Args:
            user_id: User who was denied
            resource_type: Type of resource
            resource_name: Name of resource
            action_attempted: Action that was attempted
            **kwargs: Additional metadata

        Returns:
            Created audit event
        """
        event = AuditEvent(
            event_id=self._generate_event_id(),
            timestamp=datetime.utcnow(),
            action=AuditAction.ACCESS_DENIED,
            severity=AuditSeverity.WARNING,
            user_id=user_id,
            tenant_id=kwargs.get("tenant_id"),
            session_id=kwargs.get("session_id"),
            client_ip=kwargs.get("client_ip"),
            resource_type=resource_type,
            resource_name=resource_name,
            success=False,
            metadata={"action_attempted": action_attempted, **kwargs},
        )

        self.log(event)
        return event

    def query(
        self,
        user_id: Optional[str] = None,
        actions: Optional[List[AuditAction]] = None,
        resource_type: Optional[str] = None,
        resource_name: Optional[str] = None,
        start_time: Optional[datetime] = None,
        end_time: Optional[datetime] = None,
        success_only: Optional[bool] = None,
        severity: Optional[List[AuditSeverity]] = None,
        limit: int = 100,
        offset: int = 0
    ) -> List[AuditEvent]:
        """Query audit events with filters.

        Args:
            user_id: Filter by user
            actions: Filter by action types
            resource_type: Filter by resource type
            resource_name: Filter by resource name
            start_time: Filter events after this time
            end_time: Filter events before this time
            success_only: Filter by success status
            severity: Filter by severity levels
            limit: Maximum results
            offset: Result offset

        Returns:
            List of matching audit events
        """
        # Aware bounds are compared in naive UTC (AUD14-2-F1).
        start_time = _to_naive_utc(start_time)
        end_time = _to_naive_utc(end_time)
        with self._lock:
            results = []

            for event in reversed(self._events):
                # Apply filters
                if user_id and event.user_id != user_id:
                    continue
                if actions and event.action not in actions:
                    continue
                if resource_type and event.resource_type != resource_type:
                    continue
                if resource_name and event.resource_name != resource_name:
                    continue
                if start_time and _to_naive_utc(event.timestamp) < start_time:
                    continue
                if end_time and _to_naive_utc(event.timestamp) > end_time:
                    continue
                if success_only is not None and event.success != success_only:
                    continue
                if severity and event.severity not in severity:
                    continue

                results.append(event)

            # Apply offset and limit
            return results[offset:offset + limit]

    def get_recent(self, count: int = 100) -> List[AuditEvent]:
        """Get most recent audit events.

        Args:
            count: Number of events to return

        Returns:
            List of recent events (newest first)
        """
        with self._lock:
            return list(reversed(list(self._events)))[:count]

    def get_user_activity(
        self,
        user_id: str,
        hours: int = 24
    ) -> List[AuditEvent]:
        """Get user's recent activity.

        Args:
            user_id: User ID
            hours: Hours to look back

        Returns:
            List of user's audit events
        """
        start_time = datetime.utcnow() - timedelta(hours=hours)
        return self.query(user_id=user_id, start_time=start_time,
                          limit=len(self._events) or 1)

    def get_failed_logins(
        self,
        hours: int = 1,
        threshold: int = 5
    ) -> Dict[str, int]:
        """Get users with failed login attempts.

        Args:
            hours: Hours to look back
            threshold: Minimum failures to include

        Returns:
            Dict of user_id -> failure count
        """
        events = self.query(
            actions=[AuditAction.LOGIN_FAILED],
            success_only=False,
            start_time=datetime.utcnow() - timedelta(hours=hours),
            limit=len(self._events) or 1,
        )

        failures: Dict[str, int] = {}
        for event in events:
            if event.user_id:
                failures[event.user_id] = failures.get(event.user_id, 0) + 1

        return {u: c for u, c in failures.items() if c >= threshold}

    def set_audit_filter(
        self,
        actions: Optional[Set[AuditAction]] = None,
        tables: Optional[Set[str]] = None,
        users: Optional[Set[str]] = None
    ) -> None:
        """Set filters for which events to audit.

        Args:
            actions: Actions to audit (None = all)
            tables: Tables to audit (None = all)
            users: Users to audit (None = all)

        ACCESS_DENIED (and audit-maintenance events such as FILTER_CHANGED,
        CLEARED, AUDIT_RECOVERED) are always recorded, whatever the filter.
        Every call appends a FILTER_CHANGED event with the old and new
        filter, and events dropped by the filter are counted in
        ``get_stats()['filtered_dropped']`` (AUD14-2).
        """
        def _names(v: Optional[Set[Any]]) -> Optional[List[str]]:
            if v is None:
                return None
            return sorted(x.value if isinstance(x, AuditAction) else str(x) for x in v)
        with self._lock:
            old = {"actions": _names(self._audited_actions),
                   "tables": _names(self._audited_tables),
                   "users": _names(self._audited_users)}
            new = {"actions": _names(actions), "tables": _names(tables),
                   "users": _names(users)}
            self._append(AuditEvent(
                event_id=self._generate_event_id(),
                timestamp=datetime.utcnow(),
                action=AuditAction.FILTER_CHANGED,
                severity=AuditSeverity.WARNING,
                resource_type="audit_log",
                old_values=old, new_values=new))
            self._audited_actions = set(actions) if actions is not None else None
            self._audited_tables = set(tables) if tables is not None else None
            self._audited_users = set(users) if users is not None else None

    def add_alert_callback(
        self,
        callback: Callable[[AuditEvent], None]
    ) -> None:
        """Add callback for real-time alerts.

        Args:
            callback: Function to call on critical events
        """
        self._alert_callbacks.append(callback)

    def _fire_alerts(self, event: AuditEvent) -> None:
        """Fire alert callbacks for an event."""
        for callback in self._alert_callbacks:
            try:
                callback(event)
            except Exception:
                pass  # Don't fail on callback errors

    def clear(self) -> None:
        """Clear the in-memory cache and append a CLEARED event.

        The persisted chain is never truncated.
        """
        with self._lock:
            self._events.clear()
            event = AuditEvent(
                event_id=self._generate_event_id(),
                timestamp=datetime.utcnow(),
                action=AuditAction.CLEARED,
                severity=AuditSeverity.WARNING,
                resource_type="audit_log",
            )
            self._append(event)

    def get_stats(self) -> Dict[str, Any]:
        """Get audit logging statistics.

        Returns:
            Statistics dict
        """
        with self._lock:
            events_list = list(self._events)
            dropped = self._filtered_dropped
            dropped_by = dict(self._filtered_dropped_by_action)
            lf_count = self._login_failed_count
            lf_filtered = self._login_failed_filtered

        action_counts = {}
        severity_counts = {}
        success_count = 0
        failure_count = 0

        for event in events_list:
            action = event.action.value
            action_counts[action] = action_counts.get(action, 0) + 1

            severity = event.severity.value
            severity_counts[severity] = severity_counts.get(severity, 0) + 1

            if event.success:
                success_count += 1
            else:
                failure_count += 1

        return {
            "total_events": len(events_list),
            "max_events": self._events.maxlen,
            "persist_fn_errors": self._persist_fn_errors,
            "events_loaded": self._events_loaded,
            "load_error": self._load_error,
            "tampered": (self._tampered.reason
                         if self._tampered is not None else None),
            "filtered_dropped": dropped,
            "filtered_dropped_by_action": dropped_by,
            "login_failed_count": lf_count,
            "login_failed_filtered": lf_filtered,
            "actions": action_counts,
            "severities": severity_counts,
            "success_count": success_count,
            "failure_count": failure_count,
        }
