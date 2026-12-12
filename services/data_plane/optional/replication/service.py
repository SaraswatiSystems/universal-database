"""Data plane replication service implementation.

Provides single-leader and multi-leader replication with LSN-based log
tracking, configurable sync/async modes, follower state management,
catch-up support, conflict resolution, read-your-writes consistency,
cascading replication, and comprehensive monitoring.
"""

import logging
import os
import time
import threading
import uuid
import weakref
from typing import Any, Callable, Dict, List, Optional

from services.data_plane.optional.replication.interfaces import (
    IReplicationService,
    ReplicaRole,
    ReplicationMode,
    FollowerState,
)


_LOG = logging.getLogger(__name__)

_SCHEMA_HINTS = ("unknown table", "unexpected field", "unknown column",
                 "missing field", "no such table", "schema")


def _failure_reason(exc: BaseException, transport: bool = False) -> str:
    """Fixed reason code for a follower failure (never echoes exc text)."""
    if transport:
        return "transport"
    text = str(exc).lower()
    if isinstance(exc, (KeyError, ValueError, TypeError)) and \
            any(h in text for h in _SCHEMA_HINTS):
        return "schema_mismatch"
    return "apply_failed"


# Set (per thread) while a follower is applying a replicated batch; the
# follower's own replication service then does not re-ship those writes.
_APPLYING = threading.local()


class ReplicationError(RuntimeError):
    """A committed write could not be replicated as the mode requires.

    Raised by the engine facade AFTER the leader commit (the leader write
    is not undone).  ``status`` is the ``replicate_batch`` status dict.
    """

    def __init__(self, message: str, status: Optional[Dict[str, Any]] = None) -> None:
        super().__init__(message)
        self.status = status or {}


class ReplicationUnavailableError(ReplicationError):
    """SYNC fail-closed: no in-sync follower could acknowledge the write.

    REPL-SYNC-DEGRADE.  Like ``ReplicationError`` this is raised AFTER the
    leader's durable commit line: the write is committed locally (and
    stays committed -- a durable commit is never undone), it is just not
    replicated.  The caller must treat it as "committed locally, not
    replicated", never as "not committed".
    """


def replication_error_for(status: Dict[str, Any], mode: Any) -> Optional[ReplicationError]:
    """Build the post-commit exception for a ``replicate_batch`` status.

    Returns None when ``status["ok"]`` is true.  ``ReplicationUnavailableError``
    when the status is ``unavailable`` (SYNC, no in-sync follower acked),
    otherwise ``ReplicationError``.  Messages always say the write is
    committed locally and not replicated.
    """
    if status.get("ok", True):
        return None
    mode_v = getattr(mode, "value", mode)
    detail = status.get("message") or "; ".join(
        (status.get("failed") or {}).values()) or "no follower acked"
    cls = ReplicationUnavailableError if status.get("unavailable") else ReplicationError
    return cls(f"committed locally, not replicated ({mode_v}): {detail}", status)


def _redact_entry(entry: Dict[str, Any]) -> Dict[str, Any]:
    """Public view of a log entry: SEC_STATE carries no security state."""
    if str(entry.get("operation", "")).upper() != "SEC_STATE":
        return entry
    data = entry.get("data") or {}
    return dict(entry, data={"epoch": data.get("epoch"), "version": data.get("version"),
                             "digest": data.get("digest"), "redacted": True})


class DataPlaneReplicationService(IReplicationService):
    """Replication service for the data plane.

    Maintains a replication log indexed by LSN (Log Sequence Number).
    Each write operation appended to the log is assigned a monotonically
    increasing LSN.  Followers track their acknowledged LSN so that
    catch-up and lag monitoring work correctly.

    Supports single-leader, multi-leader, and cascading topologies with
    conflict resolution and read-your-writes consistency.

    Replication modes:
      - SYNC:      Leader waits for ALL followers to acknowledge.
      - SEMI_SYNC: Leader waits for at least one follower to acknowledge.
      - ASYNC:     Leader does not wait; followers apply at their own pace.
    """

    # Maximum number of log entries retained before the oldest are pruned.
    _MAX_LOG_SIZE: int = 10_000

    def __init__(self, mode: ReplicationMode = ReplicationMode.SYNC,
                 transport: Optional[Any] = None) -> None:
        """Initialize the replication service.

        Args:
            mode: Initial replication synchronization mode.
            transport: Optional ``NetworkedReplicationTransport`` for real
                network I/O.  When ``None``, the service falls back to
                in-process simulation (backward compatible).
        """
        self._role: ReplicaRole = ReplicaRole.LEADER
        self._mode: ReplicationMode = mode

        # Optional networked transport layer
        self._transport = transport

        # Replication log: list of dicts, each keyed by 'lsn'.
        self._replication_log: List[Dict[str, Any]] = []

        # Next LSN to assign (1-based).
        self._next_lsn: int = 1

        # Follower registry: follower_id -> metadata dict.
        self._followers: Dict[str, Dict[str, Any]] = {}

        # Aggregate statistics.
        self._stats: Dict[str, int] = {
            "operations_replicated": 0,
            "replication_failures": 0,
            "total_acks_received": 0,
            "echo_suppressed": 0,
            "degraded_batches": 0,
            "semi_sync_degraded": 0,
        }

        # Node identity (origin tag on shipped entries) and batch counter.
        self.node_id: str = uuid.uuid4().hex
        self._next_batch: int = 0
        # Recent shipping errors (bounded).
        self._errors: List[Dict[str, Any]] = []

        # Lock for thread-safe access to shared state.
        self._lock: threading.Lock = threading.Lock()

        # --- Async replication lag ---
        self._max_replication_lag_seconds: Optional[float] = None
        self._lag_alerts: List[Dict[str, Any]] = []
        self._writes_paused: bool = False

        # --- Multi-leader peers ---
        self._peers: Dict[str, str] = {}
        self._peer_lsns: Dict[str, int] = {}

        # --- Conflict resolution ---
        self._conflict_strategy: str = "last-write-wins"
        self._custom_resolver: Optional[Callable] = None

        # --- Read-your-writes consistency ---
        self._session_lsns: Dict[str, int] = {}

        # --- Cascading replication ---
        self._cascade_targets: Dict[str, List[str]] = {}

        # --- In-process shipping ---
        # follower_id -> callable(entry) that applies a log entry.
        self._appliers: Dict[str, Callable[[Dict[str, Any]], Any]] = {}
        # follower_id -> batches (lists of entries) queued, not yet applied.
        self._pending: Dict[str, List[List[Dict[str, Any]]]] = {}
        # Background applier for queued (ASYNC / SEMI_SYNC overflow) batches:
        # the leader only enqueues and signals; this thread applies and acks.
        self._auto_drain: bool = True
        self._drain_wakeup = threading.Event()
        self._drain_thread: Optional[threading.Thread] = None
        self._drain_stop = threading.Event()
        # Per-follower apply locks keep delivery to one follower in order
        # while applies run outside ``self._lock``.  Lock order: follower
        # apply lock first, then ``self._lock``.
        self._apply_locks: Dict[str, threading.RLock] = {}
        # AR-SEC-2 leader security version tracker (None = not shipping).
        self._sec_tracker: Optional[Any] = None
        self._sec_order_lock = threading.Lock()
        # REPL-SYNC-DEGRADE: SYNC acks required (int >= 1 or "all").
        self._sync_acks: Any = 1

    # ------------------------------------------------------------------
    # Role management
    # ------------------------------------------------------------------

    def set_role(self, role: ReplicaRole) -> None:
        """Set this node's replica role.

        Args:
            role: The role to assign (LEADER or FOLLOWER).
        """
        with self._lock:
            self._role = role

    def get_role(self) -> ReplicaRole:
        """Get this node's current replica role.

        Returns:
            The current ReplicaRole.
        """
        with self._lock:
            return self._role

    # ------------------------------------------------------------------
    # Mode management
    # ------------------------------------------------------------------

    def set_replication_mode(self, mode: ReplicationMode) -> None:
        """Set the replication synchronization mode.

        Args:
            mode: The replication mode (SYNC, ASYNC, or SEMI_SYNC).
        """
        with self._lock:
            self._mode = mode

    def get_replication_mode(self) -> ReplicationMode:
        """Get the current replication synchronization mode.

        Returns:
            The current ReplicationMode.
        """
        with self._lock:
            return self._mode

    # ------------------------------------------------------------------
    # Follower management
    # ------------------------------------------------------------------

    def add_follower(self, follower_id: str, endpoint: str) -> None:
        """Register a follower replica.

        The follower starts with ``last_acked_lsn`` of 0 (no entries
        acknowledged) and in the CATCHING_UP state.

        When a ``NetworkedReplicationTransport`` is configured, the
        endpoint is parsed as ``host:port`` and the transport client
        is connected.

        Args:
            follower_id: Unique identifier for the follower.
            endpoint: Network endpoint of the follower (``host:port``).
        """
        with self._lock:
            self._followers[follower_id] = {
                "endpoint": endpoint,
                "state": FollowerState.CATCHING_UP,
                "last_acked_lsn": 0,
                "last_ack_time": time.time(),
                "operations_sent": 0,
                "operations_acked": 0,
                "joined_at": time.time(),
            }
            # Connect via network transport if available
            if self._transport is not None:
                try:
                    host, port = endpoint.rsplit(":", 1)
                    self._transport.add_follower(follower_id, host, int(port))
                except Exception:
                    pass  # Fall back to simulation if connect fails

    def remove_follower(self, follower_id: str) -> bool:
        """Remove a follower replica.

        Args:
            follower_id: Identifier of the follower to remove.

        Returns:
            True if the follower was found and removed, False otherwise.
        """
        with self._lock:
            if follower_id in self._followers:
                del self._followers[follower_id]
                self._appliers.pop(follower_id, None)
                self._pending.pop(follower_id, None)
                if self._transport is not None:
                    try:
                        self._transport.remove_follower(follower_id)
                    except Exception:
                        pass
                return True
            return False

    def get_follower_state(self, follower_id: str) -> Optional[Dict[str, Any]]:
        """Get the current state of a specific follower.

        Args:
            follower_id: Identifier of the follower.

        Returns:
            Dictionary with follower state info, or None if not found.
            Keys: endpoint, state, last_acked_lsn, last_ack_time,
            operations_sent, operations_acked, joined_at, lsn_lag.
        """
        with self._lock:
            info = self._followers.get(follower_id)
            if info is None:
                return None
            current_lsn = self._next_lsn - 1
            return {
                "follower_id": follower_id,
                "endpoint": info["endpoint"],
                "state": info["state"].value,
                "last_acked_lsn": info["last_acked_lsn"],
                "last_ack_time": info["last_ack_time"],
                "operations_sent": info["operations_sent"],
                "operations_acked": info["operations_acked"],
                "joined_at": info["joined_at"],
                "lsn_lag": current_lsn - info["last_acked_lsn"],
            }

    def get_follower_count(self) -> int:
        """Get the number of registered followers.

        Returns:
            Count of followers.
        """
        with self._lock:
            return len(self._followers)

    # ------------------------------------------------------------------
    # Replication log
    # ------------------------------------------------------------------

    def replicate_operation(self, operation: str, table: str, data: Any) -> int:
        """Replicate one write operation to followers (a batch of one).

        Args:
            operation: Operation type (INSERT, UPDATE, DELETE).
            table: Target table name.
            data: Operation payload.

        Returns:
            Number of followers that acknowledged the operation.
        """
        return self.replicate_batch([(operation, table, data)])["acks"]

    def replicate_batch(self, ops: List[tuple],
                        origin: Optional[str] = None,
                        _security_only: bool = False) -> Dict[str, Any]:
        """Replicate one committed transaction as an atomic batch.

        Each operation gets its own LSN; all share a ``batch`` id and an
        ``origin`` (the node that first committed them).  An applier that
        exposes ``apply_batch`` (e.g. ``EngineFollowerApplier``) applies the
        whole batch in one follower transaction, so a failure leaves the
        follower unchanged; a plain callable applier is called per entry and
        is NOT atomic.

        Mode semantics (in-process shipping):
          - SYNC: every connected follower applies the batch now.
          - SEMI_SYNC: followers are tried in order until one acks; the
            rest get the batch queued as in ASYNC.
          - ASYNC: the batch is queued; ``acknowledge``/``drain_follower``
            apply it.

        A failing follower is marked DISCONNECTED (kept for
        ``catch_up_follower``) and the error is recorded in
        ``get_stats()['errors']``.  Failure policy (fail-closed reporting):
        the leader write is already committed and is never undone; the
        returned status has ``ok=False`` when SYNC had any follower failure
        or SEMI_SYNC got no ack, and the engine facade then raises
        ``ReplicationError`` after the commit.

        Echo suppression: while this thread is applying a replicated batch
        (``EngineFollowerApplier``), writes committed by that apply are not
        re-shipped, so leader<->leader pairs do not loop.  This also means
        cascading re-shipping through a follower engine is not done.

        Args:
            ops: List of ``(operation, table, data)`` tuples.
            origin: Originating node id (defaults to this node).

        Returns:
            Status dict: ``ok``, ``acks``, ``lsns``, ``failed``
            ({follower_id: error}), ``queued`` (follower ids),
            ``suppressed`` (echo) and ``paused``.
        """
        status: Dict[str, Any] = {"ok": True, "acks": 0, "lsns": [],
                                  "failed": {}, "queued": [],
                                  "suppressed": False, "paused": False,
                                  "skipped": {}, "degraded": False,
                                  "unavailable": False, "message": None}
        if not ops and not _security_only:
            return status
        if getattr(_APPLYING, "origin", None) is not None:
            with self._lock:
                self._stats["echo_suppressed"] += len(ops)
            status["suppressed"] = True
            return status
        # AR-SEC-2: stamp the batch with the leader security version and
        # ship the full state first whenever it changed.  Polled outside
        # self._lock (it reads the leader engine's security locks) but
        # inside _sec_order_lock.  Lock order: _sec_order_lock -> engine
        # _sec_lock (released) -> ONE admin manager lock at a time (each
        # released before the next) -> self._lock.  Callers may hold the
        # engine's _feed_pub_lock; it is therefore NOT a leaf lock while
        # security shipping is on.
        # The security poll and LSN assignment are one critical section
        # (_sec_order_lock), so SEC_STATE versions are LSN-ordered.
        self._sec_order_lock.acquire()
        staged = False
        payload = None
        try:
            sec_stamp = None
            tracker = self._sec_tracker
            if tracker is not None and self._role in (ReplicaRole.LEADER,
                                                      ReplicaRole.MULTI_LEADER):
                sec_version, payload = tracker.poll()
                sec_stamp = (tracker.epoch, sec_version)
                if payload is not None:
                    from services.data_plane.optional.replication.security_sync import (
                        SEC_STATE_OP, SEC_STATE_TABLE)
                    ops = [(SEC_STATE_OP, SEC_STATE_TABLE, payload)] + list(ops)
            if not ops:
                return status
            with self._lock:
                if self._role not in (ReplicaRole.LEADER, ReplicaRole.MULTI_LEADER):
                    return status

                if self._writes_paused:
                    self._check_lag_threshold()
                    if self._writes_paused:
                        status["paused"] = True
                        return status

                self._next_batch += 1
                batch_id = self._next_batch
                now = time.time()
                entries: List[Dict[str, Any]] = []
                for operation, table, data in ops:
                    lsn = self._next_lsn
                    self._next_lsn += 1
                    entry = {
                        "lsn": lsn, "timestamp": now, "operation": operation,
                        "table": table, "data": data, "batch": batch_id,
                        "origin": origin or self.node_id,
                    }
                    if sec_stamp is not None:
                        entry["sec_epoch"], entry["sec_version"] = sec_stamp
                    entries.append(entry)
                self._replication_log.extend(entries)
                status["lsns"] = [e["lsn"] for e in entries]

                if len(self._replication_log) > self._MAX_LOG_SIZE:
                    overflow = len(self._replication_log) - self._MAX_LOG_SIZE
                    self._replication_log = self._replication_log[overflow:]

                self._dispatch_to_followers(entries, status)
                self._stats["operations_replicated"] += len(entries)
                self._check_lag_threshold()
                sync_targets = status.pop("_sync")
                semi = self._mode == ReplicationMode.SEMI_SYNC
            staged = True
        finally:
            self._sec_order_lock.release()
            if not staged and payload is not None and self._sec_tracker is not None:
                self._sec_tracker.force_reship()  # polled state was not logged

        # SYNC / SEMI_SYNC applies run outside self._lock, through the same
        # per-follower path as the ASYNC drainer (ordered, serialised).
        last = entries[-1]["lsn"]
        for i, fid in enumerate(sync_targets):
            if semi and status["acks"]:
                status["queued"].extend(sync_targets[i:])
                with self._lock:
                    self._signal_drain_locked()
                break
            status["attempted"] += 1
            if self._apply_to_follower(fid, last):
                status["acks"] += 1
            else:
                with self._lock:
                    info = self._followers.get(fid) or {}
                    status["failed"][fid] = info.get(
                        "last_error", f"follower '{fid}' did not ack")

        # REPL-SYNC-DEGRADE.  The leader commit is already durable here;
        # only the replication outcome is decided.  SYNC fails closed when
        # no in-sync follower acked (quarantined followers are skipped, so
        # they count as not in sync); SEMI_SYNC / ASYNC never fail, they
        # only report ``degraded``.
        with self._lock:
            candidates = status.pop("_candidates", 0)
            no_ack = candidates > 0 and status["acks"] == 0
            if self._mode == ReplicationMode.SYNC:
                need = candidates if self._sync_acks == "all" else self._sync_acks
                if candidates > 0 and status["acks"] < need:
                    status["sync_acks_required"] = need
                    status["ok"] = False
                    status["unavailable"] = True
                    reasons = list(status["failed"].values()) + [
                        f"follower '{f}' quarantined: {m}"
                        for f, m in status["skipped"].items()]
                    status["message"] = (
                        f"{status['acks']} of {need} required follower acks for LSN "
                        f"{status['lsns'][0]}-{status['lsns'][-1]}"
                        + (": " + "; ".join(reasons) if reasons else ""))
                elif status["failed"]:
                    status["ok"] = False  # a SYNC follower missed this batch
            elif self._mode == ReplicationMode.SEMI_SYNC and no_ack \
                    and (status["attempted"] or status["skipped"]):
                self._stats["semi_sync_degraded"] += 1
            status["degraded"] = bool(status["failed"] or status["skipped"]
                                      or no_ack)
            if status["degraded"]:
                self._stats["degraded_batches"] += 1
            return status

    def _record_failure(self, follower_id: str, info: Dict[str, Any],
                        lsns: List[int], exc: BaseException,
                        transport: bool = False) -> str:
        """Quarantine a follower (DISCONNECTED) and record the error. Holds lock.

        A quarantined follower is skipped by every later dispatch, so it
        never blocks other followers or later batches; it keeps its
        ``last_acked_lsn`` and recovers through ``catch_up_follower``.
        The first blocking error and LSN are kept until it recovers.
        """
        # Stored/returned text is the exception type plus a fixed reason
        # code only: str(exc) can carry row data.  Details go to the log.
        reason = _failure_reason(exc, transport)
        msg = (f"follower '{follower_id}' failed applying LSN "
               f"{lsns[0]}-{lsns[-1]}: {type(exc).__name__} ({reason})")
        _LOG.warning("replication follower %s failed LSN %s-%s: %r",
                     follower_id, lsns[0], lsns[-1], exc)
        self._stats["replication_failures"] += 1
        info["state"] = FollowerState.DISCONNECTED
        info["last_error"] = msg
        if not info.get("quarantine"):
            info["quarantine"] = {"since": time.time(), "lsn": lsns[0],
                                  "error": msg, "reason": reason}
        self._errors.append({"time": time.time(), "follower_id": follower_id,
                             "lsns": list(lsns), "error": msg})
        del self._errors[:-100]
        return msg

    def _apply_batch_locked(self, follower_id: str, info: Dict[str, Any],
                            applier: Callable, entries: List[Dict[str, Any]],
                            count_sent: bool = True) -> None:
        """Apply a batch through ``applier`` and ack every entry. Holds lock.

        Raises whatever the applier raises (after recording the failure).
        """
        if count_sent:
            info["operations_sent"] += len(entries)
        try:
            if hasattr(applier, "apply_batch"):
                applier.apply_batch(entries)
            else:
                for entry in entries:
                    applier(entry)
        except Exception as exc:
            self._record_failure(follower_id, info,
                                 [e["lsn"] for e in entries], exc)
            raise
        now = time.time()
        for entry in entries:
            self._apply_ack(info, entry["lsn"], now)
            self._stats["total_acks_received"] += 1
        if info["last_acked_lsn"] >= (self._next_lsn - 1):
            info["state"] = FollowerState.STREAMING

    def _dispatch_to_followers(self, entries: List[Dict[str, Any]],
                               status: Dict[str, Any]) -> None:
        """Send a batch to all registered followers per the replication mode.

        Must be called while holding ``self._lock``.  Fills ``status``.
        """
        lsns = [e["lsn"] for e in entries]
        now = time.time()
        status["attempted"] = 0
        status["_sync"] = []
        status["_candidates"] = 0

        for follower_id, info in self._followers.items():
            if info["state"] == FollowerState.STOPPED:
                continue

            if self._transport is not None:
                status["_candidates"] += 1
                try:
                    info["operations_sent"] += len(entries)
                    for entry in entries:
                        self._transport.send_to_follower(
                            follower_id, 'apply_log_entry', {
                                'lsn': entry['lsn'],
                                'operation': entry.get('operation'),
                                'table': entry.get('table'),
                                'data': entry.get('data'),
                                'timestamp': entry.get('timestamp'),
                                'batch': entry.get('batch'),
                                'origin': entry.get('origin'),
                                'sec_epoch': entry.get('sec_epoch'),
                                'sec_version': entry.get('sec_version'),
                            })
                        self._apply_ack(info, entry['lsn'], now)
                        self._stats["total_acks_received"] += 1
                    status["acks"] += 1
                    if info["last_acked_lsn"] >= (self._next_lsn - 1):
                        info["state"] = FollowerState.STREAMING
                except Exception as exc:
                    status["failed"][follower_id] = self._record_failure(
                        follower_id, info, lsns, exc, transport=True)
                continue

            # In-process shipping.  A follower without an applier receives
            # nothing and never acks, so its lag stays visible.
            applier = self._appliers.get(follower_id)
            if applier is None:
                continue
            status["_candidates"] += 1
            if info["state"] == FollowerState.DISCONNECTED:
                # Quarantined: skipped (never blocks the others); recovers
                # through catch_up_follower, which replays from the log.
                status["skipped"][follower_id] = info.get(
                    "last_error", "disconnected")
                continue
            # Every in-process apply goes through the follower's queue, so
            # batches reach a follower in LSN order whatever the mode.
            self._pending.setdefault(follower_id, []).append(list(entries))
            info["operations_sent"] += len(entries)
            if self._mode == ReplicationMode.ASYNC:
                status["queued"].append(follower_id)
                self._signal_drain_locked()
            else:
                status["_sync"].append(follower_id)

    @staticmethod
    def _apply_ack(info: Dict[str, Any], lsn: int, timestamp: float) -> None:
        """Update a follower info dict for a successful acknowledgement.

        Args:
            info: Mutable follower metadata dictionary.
            lsn: The LSN being acknowledged.
            timestamp: Time of the acknowledgement.
        """
        info["last_acked_lsn"] = max(info["last_acked_lsn"], lsn)
        info["last_ack_time"] = timestamp
        info["operations_acked"] += 1

    # ------------------------------------------------------------------
    # LSN and log access
    # ------------------------------------------------------------------

    def get_current_lsn(self) -> int:
        """Get the current log sequence number (tip of the replication log).

        Returns:
            The latest assigned LSN, or 0 if no operations have been logged.
        """
        with self._lock:
            return self._next_lsn - 1

    def get_log_entries(
        self, from_lsn: int, to_lsn: Optional[int] = None
    ) -> List[Dict[str, Any]]:
        """Retrieve replication log entries in an LSN range.

        Args:
            from_lsn: Starting LSN (inclusive).
            to_lsn: Ending LSN (inclusive).  If None, returns up to the
                     current tip.

        Returns:
            List of log entry dictionaries within the requested range.
            ``SEC_STATE`` payloads (users, password hashes, grants) are
            redacted to ``{epoch, version, digest, redacted: True}``.
        """
        with self._lock:
            if to_lsn is None:
                to_lsn = self._next_lsn - 1

            return [
                _redact_entry(entry)
                for entry in self._replication_log
                if from_lsn <= entry["lsn"] <= to_lsn
            ]

    # ------------------------------------------------------------------
    # Follower catch-up and acknowledgement
    # ------------------------------------------------------------------

    def catch_up_follower(self, follower_id: str) -> int:
        """Trigger a catch-up for a lagging follower.

        Sends all log entries from the follower's last acknowledged LSN
        up to the current tip.  The follower's state is set to
        CATCHING_UP during the process and transitions to STREAMING once
        complete.

        Args:
            follower_id: Identifier of the follower to catch up.

        Returns:
            Number of entries sent to the follower.

        Raises:
            ValueError: If the follower is not registered.
        """
        with self._lock:
            flock = self._apply_lock(follower_id)
        with flock:
            return self._catch_up_locked(follower_id)

    def _catch_up_locked(self, follower_id: str) -> int:
        """Body of ``catch_up_follower``; caller holds the apply lock."""
        with self._lock:
            if follower_id not in self._followers:
                raise ValueError(
                    f"Follower '{follower_id}' is not registered"
                )

            info = self._followers[follower_id]
            info["state"] = FollowerState.CATCHING_UP

            from_lsn = info["last_acked_lsn"] + 1
            current_tip = self._next_lsn - 1

            if from_lsn > current_tip:
                # Already up to date.
                info["state"] = FollowerState.STREAMING
                return 0

            oldest = (self._replication_log[0]["lsn"]
                      if self._replication_log else current_tip + 1)
            if from_lsn < oldest:
                info["state"] = FollowerState.DISCONNECTED
                raise RuntimeError(
                    f"Follower '{follower_id}' needs LSN {from_lsn} but the "
                    f"log was pruned to start at LSN {oldest}; reseed it"
                )

            entries = [
                e for e in self._replication_log
                if from_lsn <= e["lsn"] <= current_tip
            ]
            applier = self._appliers.get(follower_id)
            if applier is None:
                info["state"] = FollowerState.DISCONNECTED
                raise RuntimeError(
                    f"Follower '{follower_id}' has no applier registered"
                )

            self._pending.pop(follower_id, None)
            # Replay batch by batch so each transaction stays atomic.
            groups: List[List[Dict[str, Any]]] = []
            for entry in entries:
                if groups and groups[-1][0].get("batch") is not None \
                        and groups[-1][0].get("batch") == entry.get("batch"):
                    groups[-1].append(entry)
                else:
                    groups.append([entry])
            for group in groups:
                self._apply_batch_locked(follower_id, info, applier, group)
            info["state"] = FollowerState.STREAMING
            info.pop("quarantine", None)
            return len(entries)

    def register_applier(
        self, follower_id: str, fn: Callable[[Dict[str, Any]], Any]
    ) -> None:
        """Register the in-process callback that applies log entries.

        Args:
            follower_id: A registered follower.
            fn: Called with each log entry dict (lsn, operation, table, data).

        Raises:
            ValueError: If the follower is not registered.
        """
        with self._lock:
            if follower_id not in self._followers:
                raise ValueError(
                    f"Follower '{follower_id}' is not registered"
                )
            self._appliers[follower_id] = fn
            tracker = self._sec_tracker
        if tracker is not None:
            tracker.force_reship()  # a new follower needs the full state

    # ------------------------------------------------------------------
    # Security state shipping (AR-SEC-2)
    # ------------------------------------------------------------------

    def set_security_source(
        self, source: Optional[Callable[[], Dict[str, Any]]]
    ) -> None:
        """Ship the leader security state returned by ``source`` (AR-SEC-2).

        Every later batch is stamped with ``(sec_epoch, sec_version)``; a
        ``SEC_STATE`` entry carrying the full state is prepended when the
        state changed or a follower was registered.  ``None`` detaches
        (batches are then unstamped and followers stay fail-closed).
        Prefer :func:`enable_security_sync` for an engine leader.
        """
        from services.data_plane.optional.replication.security_sync import (
            SecurityVersionTracker)
        with self._lock:
            self._sec_tracker = (SecurityVersionTracker(source)
                                 if source is not None else None)

    def security_version(self) -> Optional[Dict[str, Any]]:
        """``{epoch, version}`` of the leader security state, or None."""
        t = self._sec_tracker
        return None if t is None else {"epoch": t.epoch, "version": t.version}

    def ship_security(self, force: bool = True) -> Dict[str, Any]:
        """Ship the security state now, without waiting for a data write.

        Use after a security-only change (policy, user, grant).  With
        ``force=False`` nothing ships when the state is unchanged.

        Returns:
            The ``replicate_batch`` status (``lsns`` empty when nothing
            shipped).

        Raises:
            RuntimeError: No security source is attached.
        """
        t = self._sec_tracker
        if t is None:
            raise RuntimeError("no security source attached (set_security_source)")
        if force:
            t.force_reship()
        return self.replicate_batch([], _security_only=True)

    def _apply_lock(self, follower_id: str) -> "threading.RLock":
        """Return the per-follower apply lock (creating it). Holds lock."""
        lk = self._apply_locks.get(follower_id)
        if lk is None:
            lk = self._apply_locks[follower_id] = threading.RLock()
        return lk

    def _apply_to_follower(self, follower_id: str, up_to: int) -> bool:
        """Flush a follower's queue through ``up_to`` in order; True if acked.

        The single apply path for SYNC, SEMI_SYNC, ASYNC drain and manual
        drain.  Caller must NOT hold ``self._lock``.
        """
        try:
            self._drain_follower_unlocked(follower_id, up_to, force=True)
        except Exception:
            return False
        with self._lock:
            info = self._followers.get(follower_id)
            return info is not None and info["last_acked_lsn"] >= up_to

    def _drain_follower_unlocked(self, follower_id: str,
                                 up_to: Optional[int],
                                 force: bool = False) -> int:
        """Apply queued batches (last LSN <= up_to) for one follower.

        Caller must NOT hold ``self._lock``.  The head batch is read under
        the lock, applied outside it (so the leader is never blocked by a
        slow apply), then removed and acked under the lock.  On failure
        the batch stays queued, the follower is marked DISCONNECTED and
        the applier's exception is re-raised.

        Returns:
            Number of entries applied.
        """
        with self._lock:
            flock = self._apply_lock(follower_id)
        applied = 0
        with flock:
            while True:
                with self._lock:
                    if self._drain_stop.is_set() and \
                            threading.current_thread() is self._drain_thread:
                        return applied
                    info = self._followers.get(follower_id)
                    applier = self._appliers.get(follower_id)
                    queue = self._pending.get(follower_id)
                    if info is None or applier is None or not queue:
                        return applied
                    if info["state"] == FollowerState.DISCONNECTED and \
                            threading.current_thread() is self._drain_thread:
                        return applied  # wait for catch_up/manual drain
                    batch = queue[0]
                    if up_to is not None and batch[-1]["lsn"] > up_to:
                        return applied
                try:
                    if hasattr(applier, "apply_batch"):
                        applier.apply_batch(batch)
                    else:
                        for entry in batch:
                            applier(entry)
                except Exception as exc:
                    with self._lock:
                        self._record_failure(follower_id, info,
                                             [e["lsn"] for e in batch], exc)
                    raise
                with self._lock:
                    q = self._pending.get(follower_id)
                    if q and q[0] is batch:
                        q.pop(0)
                    now = time.time()
                    for entry in batch:
                        self._apply_ack(info, entry["lsn"], now)
                        self._stats["total_acks_received"] += 1
                    if info["last_acked_lsn"] >= (self._next_lsn - 1):
                        info["state"] = FollowerState.STREAMING
                    elif info["state"] == FollowerState.DISCONNECTED:
                        info["state"] = FollowerState.CATCHING_UP
                    info.pop("quarantine", None)
                applied += len(batch)

    def set_async_auto_drain(self, enabled: bool) -> None:
        """Enable/disable the background applier for queued batches.

        When enabled (the default), queued ASYNC batches are applied and
        acked by a daemon thread soon after the leader enqueues them, so
        lag and ack counters advance without blocking the leader. Disable
        it to drive delivery manually via ``acknowledge``/``drain_follower``.
        """
        with self._lock:
            self._auto_drain = bool(enabled)
            if self._auto_drain and any(self._pending.values()):
                self._signal_drain_locked()

    def wait_for_async(self, timeout: float = 5.0) -> bool:
        """Wait until no queued batches remain (or timeout).

        Returns:
            True if every queue drained.  False on timeout, or as soon as a
            follower with queued batches is DISCONNECTED (a failed apply
            keeps its batches; recover with ``catch_up_follower`` or
            ``drain_follower``).
        """
        deadline = time.time() + timeout
        while True:
            with self._lock:
                busy = {f for f, q in self._pending.items() if q}
                if not busy:
                    thread = self._drain_thread
                    break
                if any(self._followers.get(f, {}).get("state")
                       == FollowerState.DISCONNECTED for f in busy):
                    return False
            if time.time() >= deadline:
                return False
            time.sleep(0.005)
        if thread is not None and thread is not threading.current_thread():
            thread.join(max(0.0, min(0.5, deadline - time.time())))
        return True

    def _signal_drain_locked(self) -> None:
        """Wake (lazily starting) the background drain thread. Holds lock."""
        if not self._auto_drain or self._drain_stop.is_set():
            return
        if self._drain_thread is None or not self._drain_thread.is_alive():
            self._drain_wakeup.set()
            self._drain_thread = threading.Thread(
                target=DataPlaneReplicationService._drain_loop,
                args=(weakref.ref(self),),
                name="replication-async-drain", daemon=True)
            self._drain_thread.start()
            return
        self._drain_wakeup.set()

    @staticmethod
    def _drain_loop(ref: "weakref.ref") -> None:
        """Background drainer; exits when idle, stopped, or service is gone.

        Holds only a weak reference between rounds so an unclosed service
        can still be collected.  A single drainer per service keeps
        per-follower order; applies run outside ``self._lock``.
        """
        while True:
            self = ref()
            if self is None:
                return
            wakeup, stop = self._drain_wakeup, self._drain_stop
            if stop.is_set():
                return
            wakeup.clear()
            with self._lock:
                fids = [f for f, q in self._pending.items() if q] \
                    if self._auto_drain else []
                for f in list(self._pending):
                    if f not in self._followers:
                        self._pending.pop(f, None)
            for fid in fids:
                try:
                    self._drain_follower_unlocked(fid, None)
                except Exception:
                    pass  # recorded; batches kept, follower DISCONNECTED
            with self._lock:
                if stop.is_set():
                    return
                work = self._auto_drain and any(
                    q and self._followers.get(f, {}).get("state")
                    != FollowerState.DISCONNECTED
                    for f, q in self._pending.items())
                if not work and not wakeup.is_set():
                    if self._drain_thread is threading.current_thread():
                        self._drain_thread = None
                    return
            del self
            wakeup.wait(0.5)

    def close(self) -> None:
        """Stop and join the background drain thread. Idempotent.

        Queued batches are kept (``drain_follower`` still works).
        """
        with self._lock:
            self._drain_stop.set()
            self._drain_wakeup.set()
            thread = self._drain_thread
        if thread is not None and thread is not threading.current_thread():
            thread.join(5.0)
        with self._lock:
            if self._drain_thread is thread:
                self._drain_thread = None

    shutdown = close

    def drain_follower(self, follower_id: str) -> int:
        """Apply every queued ASYNC entry for a follower, then ack.

        Args:
            follower_id: A registered follower.

        Returns:
            Number of entries applied.

        Raises:
            ValueError: If the follower is not registered.
        """
        with self._lock:
            if follower_id not in self._followers:
                raise ValueError(
                    f"Follower '{follower_id}' is not registered"
                )
        return self._drain_follower_unlocked(follower_id, None)

    def acknowledge(self, follower_id: str, lsn: int) -> None:
        """Record that a follower has acknowledged up to a given LSN.

        Typically used in ASYNC mode where the follower confirms
        application of entries after the fact.

        Args:
            follower_id: Identifier of the acknowledging follower.
            lsn: The LSN the follower has applied through.

        Raises:
            ValueError: If the follower is not registered, or ``lsn`` is
                not an int (bool refused) in ``0 <= lsn <= tip``
                (AUD23-REPL-1).  Nothing changes on refusal.
        """
        if isinstance(lsn, bool) or not isinstance(lsn, int):
            raise ValueError("lsn must be an int")
        with self._lock:
            if follower_id not in self._followers:
                raise ValueError(
                    f"Follower '{follower_id}' is not registered"
                )
            if lsn < 0 or lsn > self._next_lsn - 1:
                raise ValueError("lsn is out of range (0 <= lsn <= tip)")

            info = self._followers[follower_id]
            shipping = follower_id in self._appliers
        if shipping:
            # Shipping follower: an ack means "applied", so apply first.
            self._drain_follower_unlocked(follower_id, lsn)
            return
        with self._lock:
            info = self._followers.get(follower_id)
            if info is None:
                raise ValueError(
                    f"Follower '{follower_id}' is not registered")
            self._apply_ack(info, lsn, time.time())
            self._stats["total_acks_received"] += 1

            # Transition to streaming if fully caught up.
            if info["last_acked_lsn"] >= (self._next_lsn - 1):
                info["state"] = FollowerState.STREAMING

    # ------------------------------------------------------------------
    # Monitoring
    # ------------------------------------------------------------------

    def set_sync_acks(self, value: Any) -> None:
        """Set how many follower acks a SYNC write needs.

        Args:
            value: An int >= 1 (default 1: any one in-sync follower), or
                ``"all"`` (every shipping follower; any quarantined
                follower then makes SYNC writes fail closed).  Quarantined
                followers never count as an ack.

        Raises:
            ValueError: For anything else (bools, 0, negatives, other strings).
        """
        if isinstance(value, str) and value.lower() == "all":
            value = "all"
        elif isinstance(value, bool) or not isinstance(value, int) or value < 1:
            raise ValueError("sync_acks must be an int >= 1 or 'all'")
        with self._lock:
            self._sync_acks = value

    def get_sync_acks(self) -> Any:
        """Return the SYNC ack requirement (int or ``"all"``)."""
        with self._lock:
            return self._sync_acks

    def replication_health(self) -> Dict[str, Any]:
        """Degraded-status summary (REPL-SYNC-DEGRADE).

        Returns:
            ``{mode, degraded, in_sync, quarantined, lsn_lag,
            first_blocking_error, degraded_batches}``.  ``quarantined``
            maps follower id to ``{lsn, error, since}`` (the first failing
            LSN and error); such a follower is skipped until
            ``catch_up_follower`` succeeds.  ``degraded`` is true when any
            shipping follower is quarantined or behind the tip.
        """
        with self._lock:
            tip = self._next_lsn - 1
            shipping = [f for f, i in self._followers.items()
                        if i["state"] != FollowerState.STOPPED
                        and (self._transport is not None or f in self._appliers)]
            quarantined = {f: dict(self._followers[f]["quarantine"])
                           for f in shipping if self._followers[f].get("quarantine")}
            lsn_lag = {f: tip - self._followers[f]["last_acked_lsn"] for f in shipping}
            in_sync = [f for f in shipping if f not in quarantined and lsn_lag[f] == 0]
            first = min(quarantined.values(), key=lambda q: q["since"])["error"] \
                if quarantined else None
            return {"mode": self._mode.value, "sync_acks": self._sync_acks,
                    "degraded": bool(quarantined) or any(lsn_lag.values()),
                    "in_sync": in_sync, "quarantined": quarantined,
                    "lsn_lag": lsn_lag, "first_blocking_error": first,
                    "degraded_batches": self._stats["degraded_batches"]}

    def get_replication_lag(self) -> Dict[str, float]:
        """Get replication lag for each follower.

        Lag is measured as seconds since the follower's last
        acknowledgement.

        Returns:
            Dictionary mapping follower_id to lag in seconds.
        """
        with self._lock:
            now = time.time()
            return {
                fid: now - info["last_ack_time"]
                for fid, info in self._followers.items()
            }

    def get_stats(self) -> Dict[str, Any]:
        """Get comprehensive replication statistics.

        Returns:
            Dictionary containing role, mode, follower count, current
            LSN, log size, aggregate counters, and per-follower details.
        """
        with self._lock:
            current_lsn = self._next_lsn - 1
            now = time.time()

            follower_details: Dict[str, Dict[str, Any]] = {}
            for fid, info in self._followers.items():
                follower_details[fid] = {
                    "endpoint": info["endpoint"],
                    "state": info["state"].value,
                    "last_acked_lsn": info["last_acked_lsn"],
                    "lsn_lag": current_lsn - info["last_acked_lsn"],
                    "operations_sent": info["operations_sent"],
                    "operations_acked": info["operations_acked"],
                    "lag_seconds": now - info["last_ack_time"],
                    "last_error": info.get("last_error"),
                    "quarantined": bool(info.get("quarantine")),
                    "pending": sum(len(b) for b in self._pending.get(fid, [])),
                }

            return {
                "role": self._role.value,
                "mode": self._mode.value,
                "followers": len(self._followers),
                "current_lsn": current_lsn,
                "replication_log_size": len(self._replication_log),
                "operations_replicated": self._stats["operations_replicated"],
                "replication_failures": self._stats["replication_failures"],
                "total_acks_received": self._stats["total_acks_received"],
                "echo_suppressed": self._stats["echo_suppressed"],
                "node_id": self.node_id,
                "errors": [dict(e) for e in self._errors],
                "follower_details": follower_details,
            }

    # ------------------------------------------------------------------
    # Async replication with configurable lag
    # ------------------------------------------------------------------

    def set_max_lag(self, seconds: float) -> None:
        """Set the maximum allowed replication lag in seconds.

        When any follower's lag exceeds this threshold, an alert is
        recorded and writes are paused until lag drops below the limit.

        Args:
            seconds: Maximum replication lag in seconds.  Must be > 0.
        """
        with self._lock:
            if seconds <= 0:
                raise ValueError("max_replication_lag_seconds must be positive")
            self._max_replication_lag_seconds = seconds

    def get_lag_config(self) -> Dict[str, Any]:
        """Get the current lag configuration.

        Returns:
            Dictionary with max_lag_seconds, writes_paused, and alerts.
        """
        with self._lock:
            return {
                "max_lag_seconds": self._max_replication_lag_seconds,
                "writes_paused": self._writes_paused,
                "alerts": list(self._lag_alerts),
            }

    def _check_lag_threshold(self) -> None:
        """Check if any follower exceeds the configured lag threshold.

        If the threshold is exceeded an alert is recorded and writes are
        paused.  If all followers are within the threshold, writes are
        resumed.  Must be called while holding ``self._lock``.
        """
        if self._max_replication_lag_seconds is None:
            return

        now = time.time()
        max_lag = 0.0
        for fid, info in self._followers.items():
            lag = self._follower_lag_seconds(info, now)
            if lag > max_lag:
                max_lag = lag

        if max_lag > self._max_replication_lag_seconds:
            self._writes_paused = True
            self._lag_alerts.append({
                "timestamp": now,
                "max_lag": max_lag,
                "threshold": self._max_replication_lag_seconds,
                "message": f"Replication lag {max_lag:.2f}s exceeds threshold "
                           f"{self._max_replication_lag_seconds:.2f}s",
            })
        else:
            self._writes_paused = False

    def _follower_lag_seconds(self, info: Dict[str, Any], now: float) -> float:
        """Seconds the follower's acks trail the tip (AUD23-REPL-4).

        0 when the follower has acked the tip (an idle, caught-up
        follower is never lagged).  Otherwise the age of the oldest
        entry it has not acked; if that entry was trimmed from the log,
        the age of the oldest retained entry (or time since last ack
        when the log is empty).  Caller holds ``self._lock``.
        """
        tip = self._next_lsn - 1
        acked = info["last_acked_lsn"]
        if acked >= tip:
            return 0.0
        log = self._replication_log
        if log:
            idx = (acked + 1) - log[0]["lsn"]
            if 0 <= idx < len(log) and log[idx]["lsn"] == acked + 1:
                ts = log[idx]["timestamp"]
            elif idx < 0:
                ts = log[0]["timestamp"]
            else:
                ts = next((e["timestamp"] for e in log
                           if e["lsn"] > acked), log[0]["timestamp"])
            return max(0.0, now - ts)
        return max(0.0, now - info["last_ack_time"])

    # ------------------------------------------------------------------
    # Multi-leader replication
    # ------------------------------------------------------------------

    def add_peer(self, peer_id: str, endpoint: str) -> None:
        """Not supported: multi-leader peering ships nothing (AUD23-REPL-3).

        There is no peer transport and conflicts are never exchanged, so
        registering a peer would only look like replication.

        Raises:
            NotImplementedError: Always.
        """
        raise NotImplementedError(
            "multi-leader peer replication is not supported: no data is "
            "transferred between leaders; use leader-follower replication")

    def remove_peer(self, peer_id: str) -> bool:
        """Remove a peer node.

        Args:
            peer_id: Identifier of the peer to remove.

        Returns:
            True if the peer was found and removed, False otherwise.
        """
        with self._lock:
            if peer_id in self._peers:
                del self._peers[peer_id]
                self._peer_lsns.pop(peer_id, None)
                return True
            return False

    def get_peers(self) -> Dict[str, str]:
        """Get all registered peers.

        Returns:
            Dictionary mapping peer_id to endpoint.
        """
        with self._lock:
            return dict(self._peers)

    def sync_with_peer(self, peer_id: str) -> int:
        """Not supported: no multi-leader data transfer (AUD23-REPL-3).

        Raises:
            NotImplementedError: Always.
        """
        raise NotImplementedError(
            "multi-leader peer sync is not supported: no data is "
            "transferred between leaders")

    # ------------------------------------------------------------------
    # Conflict resolution
    # ------------------------------------------------------------------

    def set_conflict_resolution(self, strategy: str, resolver: Optional[Callable] = None) -> None:
        """Set the conflict resolution strategy.

        Args:
            strategy: One of 'last-write-wins', 'first-write-wins', or 'custom'.
            resolver: A callable for custom resolution.  Required when
                      strategy is 'custom'.  The callable receives two
                      log entries (local, remote) and returns the winner.

        Raises:
            ValueError: If strategy is unknown or 'custom' without a resolver.
        """
        valid_strategies = ("last-write-wins", "first-write-wins", "custom")
        if strategy not in valid_strategies:
            raise ValueError(
                f"Unknown conflict resolution strategy '{strategy}'. "
                f"Must be one of {valid_strategies}"
            )
        if strategy == "custom" and resolver is None:
            raise ValueError(
                "A resolver callable is required for 'custom' strategy"
            )
        with self._lock:
            self._conflict_strategy = strategy
            self._custom_resolver = resolver if strategy == "custom" else None

    def resolve_conflict(
        self, local_entry: Dict[str, Any], remote_entry: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Resolve a conflict between a local and remote log entry.

        Uses the currently configured conflict resolution strategy.

        Args:
            local_entry: The local replication log entry.
            remote_entry: The remote replication log entry.

        Returns:
            The winning log entry.
        """
        with self._lock:
            if self._conflict_strategy == "last-write-wins":
                local_ts = local_entry.get("timestamp", 0.0)
                remote_ts = remote_entry.get("timestamp", 0.0)
                return remote_entry if remote_ts >= local_ts else local_entry

            elif self._conflict_strategy == "first-write-wins":
                local_ts = local_entry.get("timestamp", 0.0)
                remote_ts = remote_entry.get("timestamp", 0.0)
                return local_entry if local_ts <= remote_ts else remote_entry

            elif self._conflict_strategy == "custom":
                if self._custom_resolver is None:
                    raise RuntimeError("Custom resolver is not set")
                return self._custom_resolver(local_entry, remote_entry)

            else:
                raise RuntimeError(
                    f"Unknown conflict strategy: {self._conflict_strategy}"
                )

    # ------------------------------------------------------------------
    # Read-your-writes consistency
    # ------------------------------------------------------------------

    def register_write(self, session_id: str, lsn: int) -> None:
        """Record that a session has performed a write at the given LSN.

        Args:
            session_id: Unique identifier for the client session.
            lsn: The LSN of the write operation.
        """
        with self._lock:
            current = self._session_lsns.get(session_id, 0)
            self._session_lsns[session_id] = max(current, lsn)

    def read_after_write(self, session_id: str, min_lsn: int) -> bool:
        """Check if this node's own log tip is at least min_lsn.

        On a leader this compares against the leader's own tip, so it is
        always True for LSNs the leader issued; it says nothing about any
        follower.  Use ``can_read_on(follower_id, session_id)`` to ask
        whether a specific follower has acked a session's writes.

        Args:
            session_id: Unique identifier for the client session.
            min_lsn: The minimum LSN that must be applied.

        Returns:
            True if the current LSN is >= min_lsn, False otherwise.
        """
        with self._lock:
            current_lsn = self._next_lsn - 1
            return current_lsn >= min_lsn

    def can_read(self, session_id: str) -> bool:
        """Check if reads on THIS node are safe for the given session.

        Compares the session's recorded LSN with this node's own log tip.
        On a leader that is always True; it does not reflect follower lag
        (see ``can_read_on`` for a follower-aware check, AUD23-REPL-2).

        Args:
            session_id: Unique identifier for the client session.

        Returns:
            True if reads will see all of the session's own writes.
        """
        with self._lock:
            required_lsn = self._session_lsns.get(session_id, 0)
            current_lsn = self._next_lsn - 1
            return current_lsn >= required_lsn

    def can_read_on(self, follower_id: str, session_id: str) -> bool:
        """Whether a read on ``follower_id`` sees all of the session's writes.

        True when that follower's ``last_acked_lsn`` is at least the
        session's recorded write LSN (AUD23-REPL-2).

        Raises:
            ValueError: If the follower is not registered.
        """
        with self._lock:
            info = self._followers.get(follower_id)
            if info is None:
                raise ValueError(
                    f"Follower '{follower_id}' is not registered")
            return info["last_acked_lsn"] >= self._session_lsns.get(session_id, 0)

    # ------------------------------------------------------------------
    # Cascading replication
    # ------------------------------------------------------------------

    def set_cascade_target(self, follower_id: str, target_follower_id: str) -> None:
        """Not supported: followers do not re-ship (no A->B->C cascade).

        Replicated applies are tagged with their origin and are never
        re-published by the follower, so a chain cannot be built.  Attach
        every follower directly to the leader instead.

        Raises:
            NotImplementedError: Always.
        """
        raise NotImplementedError(
            "cascading replication is not supported: a follower does not "
            "re-ship replicated writes; add each follower to the leader "
            "directly (add_replica)")

    def get_cascade_topology(self) -> Dict[str, List[str]]:
        """Get the current cascading replication topology.

        Returns:
            Dictionary mapping follower_id to list of target follower IDs.
        """
        with self._lock:
            return {k: list(v) for k, v in self._cascade_targets.items()}

    # ------------------------------------------------------------------
    # Maintenance
    # ------------------------------------------------------------------

    def clear_log(self) -> None:
        """Clear the replication log and reset LSN counters.

        Also resets every follower's acknowledged LSN to 0 and sets
        their state to CATCHING_UP.  Clears session LSNs, peer LSNs,
        lag alerts, and cascade targets.
        """
        with self._lock:
            self._replication_log.clear()
            self._next_lsn = 1
            for info in self._followers.values():
                info["last_acked_lsn"] = 0
                info["state"] = FollowerState.CATCHING_UP
            self._session_lsns.clear()
            self._peer_lsns = {pid: 0 for pid in self._peers}
            self._lag_alerts.clear()
            self._writes_paused = False
            self._cascade_targets.clear()


# Convenience alias used by callers that prefer a shorter name.
ReplicationService = DataPlaneReplicationService


SECURITY_UNSYNCED_MARKER = 'security_unsynced'


def _security_marker_path(engine: Any) -> Optional[str]:
    """``<data_dir>/security_unsynced`` on file/lsm storage, else None."""
    sec_path = getattr(engine, '_sec_path', None)
    if not sec_path:
        return None
    return os.path.join(os.path.dirname(sec_path), SECURITY_UNSYNCED_MARKER)


def _fsync_dir(path: str) -> None:
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def mark_security_unsynced(engine: Any) -> None:
    """Mark a follower engine security-unsynced (AR-SEC-1).

    Sets the gate flag and, on file/lsm storage, writes and fsyncs the
    ``security_unsynced`` marker (and its directory) so a reopened follower
    stays fail-closed.
    """
    gate = getattr(engine, '_sec_gate', None)
    if gate is not None:
        gate.replica_unsynced = True
    marker = _security_marker_path(engine)
    if marker is None or os.path.exists(marker):
        return
    fd = os.open(marker, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    try:
        os.write(fd, b'1\n')
        os.fsync(fd)
    finally:
        os.close(fd)
    _fsync_dir(os.path.dirname(marker))


def mark_security_synced(engine: Any) -> None:
    """Clear the follower security-unsynced flag and marker (AR-SEC-2 hook).

    Call only once the follower's security state matches the leader's.
    """
    marker = _security_marker_path(engine)
    if marker is not None and os.path.exists(marker):
        os.remove(marker)
        _fsync_dir(os.path.dirname(marker))
    gate = getattr(engine, '_sec_gate', None)
    if gate is not None:
        gate.replica_unsynced = False


def enable_security_sync(leader: Any) -> None:
    """Ship ``leader``'s security state to its followers (AR-SEC-2).

    Attaches a security source to the leader's replication service; every
    later batch carries the leader security version, and followers become
    readable by bound principals once they have applied it.  Call after
    ``add_replica`` / security changes are fine either way; after a
    security-only change call ``leader._registry.replication.ship_security()``
    (or let the next data write carry it).

    Raises:
        NotImplementedError: The leader has no replication service.
    """
    from services.data_plane.optional.replication.security_sync import (
        export_security_state)
    rep = getattr(getattr(leader, '_registry', None), 'replication', None)
    if rep is None:
        raise NotImplementedError("Replication service not available")
    if getattr(rep, '_sec_tracker', None) is not None:
        rep._sec_tracker.force_reship()
        return
    rep.set_security_source(lambda: export_security_state(leader))


class EngineFollowerApplier:
    """Applies replication batches to a follower ``DatabaseEngine``.

    INSERT data is the row; UPDATE data is ``{'old': row, 'new': row}``;
    DELETE data is the old row.

    Row matching: when the follower table has an unconditional UNIQUE
    constraint (a primary key) whose columns are all non-NULL in the old
    row, UPDATE/DELETE match on that key and must hit exactly one row.
    Otherwise the whole visible row is matched; that is ambiguous when the
    table holds identical duplicate rows (all copies are updated/deleted),
    so give replicated tables a UNIQUE key.

    ``apply_batch`` runs the whole batch in one follower transaction and
    rolls back on any failure, so a follower never keeps part of a batch.
    """

    def __init__(self, follower: Any) -> None:
        """Args: follower: a DatabaseEngine (insert/update/delete API).

        AR-SEC-1: first contact marks the follower security-unsynced (in
        memory and, on file/lsm storage, durably via the
        ``security_unsynced`` marker) before any batch is applied, so
        principal-bound calls on it fail closed until
        :func:`mark_security_synced`.
        """
        self._follower = follower
        # AR-SEC-2: (epoch, version) of the last applied leader security
        # state, and whether that state was complete.
        self._sec_applied: Optional[tuple] = None
        self._sec_complete: bool = False
        mark_security_unsynced(follower)

    def security_applied(self) -> Optional[Dict[str, Any]]:
        """``{epoch, version, complete}`` last applied, or None."""
        if self._sec_applied is None:
            return None
        return {"epoch": self._sec_applied[0], "version": self._sec_applied[1],
                "complete": self._sec_complete}

    def _sec_caught_up(self, seen: Optional[tuple]) -> bool:
        a = self._sec_applied
        return (seen is not None and a is not None and self._sec_complete
                and a[0] == seen[0] and a[1] >= seen[1])

    def __call__(self, entry: Dict[str, Any]) -> None:
        """Apply one log entry (as a batch of one)."""
        self.apply_batch([entry])

    def apply_batch(self, entries: List[Dict[str, Any]]) -> None:
        """Apply entries atomically in one follower transaction.

        Raises:
            ValueError: On an unknown operation or a key mismatch.
            Exception: Whatever the follower raises; the follower
                transaction is rolled back first.
        """
        from services.data_plane.optional.replication.security_sync import (
            SEC_STATE_OP, apply_security_state)
        fol = self._follower
        sec_entries = [e for e in entries
                       if str(e.get("operation", "")).upper() == SEC_STATE_OP]
        data_entries = [e for e in entries
                        if str(e.get("operation", "")).upper() != SEC_STATE_OP]
        # AR-SEC-2: the leader security version seen in this batch.  An
        # unstamped batch (leader not shipping security) gives no proof of
        # sync, so the follower stays / goes fail-closed.
        # Stamps are assigned with the LSN under the leader's
        # _sec_order_lock, so the last entry carries the newest stamp.
        seen = None
        last = entries[-1] if entries else {}
        if last.get("sec_version") is not None:
            seen = (last.get("sec_epoch"), int(last["sec_version"]))
        if sec_entries or not self._sec_caught_up(seen):
            # before any data or policy change; resynced only on success
            mark_security_unsynced(fol)
        prev = getattr(_APPLYING, "origin", None)
        _APPLYING.origin = entries[0].get("origin", "?") if entries else "?"
        # Apply as a trusted unbound caller even when the leader write that
        # shipped this batch ran under a bound principal (AR-SEC-1).
        from services.data_plane.optional.security.context import bind_principal
        unbind = bind_principal(None)
        unbind.__enter__()
        try:
            # Security state first, so new rows never become readable under
            # an older policy set.  Idempotent (full replace) on replay.
            for entry in sec_entries:
                payload = entry["data"]
                ver = (payload["epoch"], int(payload["version"]))
                a = self._sec_applied
                if a is not None and a[0] == ver[0] and ver[1] < a[1]:
                    continue  # never roll security back to an older version
                self._sec_applied = None
                self._sec_complete = False
                ok = apply_security_state(fol, payload["state"])
                self._sec_applied = (payload["epoch"], int(payload["version"]))
                self._sec_complete = ok
            if data_entries:
                tx = fol.begin_transaction()
                try:
                    for entry in data_entries:
                        self._apply_one(entry, tx)
                except BaseException:
                    fol.rollback_transaction(tx)
                    raise
                fol.commit_transaction(tx)
        finally:
            unbind.__exit__(None, None, None)
            _APPLYING.origin = prev
        if self._sec_caught_up(seen):
            gate = getattr(fol, '_sec_gate', None)
            if gate is None or gate.replica_unsynced or \
                    (_security_marker_path(fol) and os.path.exists(_security_marker_path(fol))):
                mark_security_synced(fol)

    @staticmethod
    def _visible(row: Dict[str, Any]) -> Dict[str, Any]:
        return {k: v for k, v in row.items()
                if not (k.startswith('__') and k.endswith('__'))}

    def _key_cols(self, table: str, row: Dict[str, Any]) -> Optional[List[str]]:
        """Columns of an unconditional UNIQUE key fully present in ``row``."""
        cons = getattr(getattr(self._follower, '_registry', None), 'constraints', None)
        uniques = getattr(cons, 'uniques', None)
        if uniques is None:
            return None
        for uq in uniques.get_uniques(table):
            cols = list(uq.unique_columns)
            if uq.where_fn is None and not uq.where_clause and cols and \
                    all(row.get(c) is not None for c in cols):
                return cols
        return None

    def _match(self, table: str, row: Dict[str, Any]) -> tuple:
        cols = self._key_cols(table, row)
        if cols:
            return {c: row[c] for c in cols}, True
        return self._visible(dict(row)), False

    def _apply_one(self, entry: Dict[str, Any], tx: str) -> None:
        op = str(entry.get("operation", "")).upper()
        table = entry["table"]
        data = entry["data"]
        fol = self._follower
        if op == "INSERT":
            fol.insert(table, dict(data), txn_id=tx)
        elif op == "UPDATE":
            where, keyed = self._match(table, data["old"])
            n = fol.update(table, where, self._visible(dict(data["new"])), txn_id=tx)
            if keyed and n != 1:
                raise ValueError(f"replicated UPDATE on '{table}' matched {n} rows by key {where}")
        elif op == "DELETE":
            where, keyed = self._match(table, data)
            n = fol.delete(table, where, txn_id=tx)
            if keyed and n != 1:
                raise ValueError(f"replicated DELETE on '{table}' matched {n} rows by key {where}")
        elif op == "FTS_ADD":
            import json
            fields = data.get("fields")
            fol.fts_add_document(data["id"], data.get("text") or "",
                                 json.loads(fields) if fields else None, txn_id=tx)
        elif op == "FTS_REMOVE":
            fol.fts_remove_document(data["id"], txn_id=tx)
        elif op == "VEC_ADD":
            import json
            meta = data.get("metadata")
            fol.vector_add(data["id"], list(data.get("vector") or []),
                           json.loads(meta) if meta else None, txn_id=tx)
        elif op == "VEC_REMOVE":
            fol.vector_delete(data["id"], txn_id=tx)
        else:
            raise ValueError(f"Unknown replication operation '{op}'")
