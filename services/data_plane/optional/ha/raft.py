"""
Raft Consensus Implementation - Phase 18

Implements the Raft consensus algorithm for leader election
and log replication in a distributed database cluster.
"""

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Callable, Tuple, Set
from datetime import datetime, timedelta
import json
import math
import os
import threading
import random
import time
import logging

from .interface import (
    IRaftNode,
    IMultiRaftManager,
    NodeRole,
    NodeState,
    LogEntry,
    NodeInfo,
    ClusterConfig,
    VoteRequest,
    VoteResponse,
    AppendEntriesRequest,
    AppendEntriesResponse,
    MembershipChangePhase,
    MembershipChange,
    SnapshotMetadata,
    Snapshot,
    InstallSnapshotRequest,
    InstallSnapshotResponse,
)

logger = logging.getLogger(__name__)

# AUD10-4: replicated commands and snapshot state must be JSON-safe.
MAX_COMMAND_BYTES = 1 << 20
MAX_COMMAND_DEPTH = 64


from services.data_plane.optional.replication.service import ReplicationError


# AUD23-HA-2: set by MultiRaftManager around its own config submits;
# user submits of membership_change commands are refused.
_CFG_TLS = threading.local()

CONFIG_TYPE = 'membership_change'


def _is_config(command: Any) -> bool:
    """True if ``command`` is a membership (config) log entry."""
    return isinstance(command, dict) and command.get('_type') == CONFIG_TYPE


def _parse_endpoint(endpoint: str) -> Tuple[str, int]:
    """Split 'host:port' into (host, port); port 0 if absent/invalid."""
    host, sep, port = str(endpoint).rpartition(':')
    if not sep:
        return str(endpoint), 0
    try:
        return host, int(port)
    except ValueError:
        return host, 0


class RaftApplyHaltedError(ReplicationError):
    """Raised by submit_command while the state machine apply is halted
    after an apply failure (AUD10-3). Call ``resume_apply()`` to retry.

    A ReplicationError (RuntimeError) so the network layer types it
    OPERATIONAL."""


def _validate_json_value(value: Any, what: str = "command") -> None:
    """Raise ValueError unless ``value`` is a JSON-safe value that
    round-trips exactly (None, bool, int, finite float, str, list, dict
    with str keys), nested at most MAX_COMMAND_DEPTH deep and at most
    MAX_COMMAND_BYTES when encoded."""
    stack = [(value, 0)]
    while stack:
        v, d = stack.pop()
        if d > MAX_COMMAND_DEPTH:
            raise ValueError(f"{what} nested deeper than {MAX_COMMAND_DEPTH}")
        t = type(v)
        if v is None or t in (bool, int, str):
            continue
        if t is float:
            if not math.isfinite(v):
                raise ValueError(f"{what} contains a non-finite float")
            continue
        if t is list:
            stack.extend((x, d + 1) for x in v)
            continue
        if t is dict:
            for k, x in v.items():
                if type(k) is not str:
                    raise ValueError(f"{what} has a non-str dict key")
                stack.append((x, d + 1))
            continue
        raise ValueError(f"{what} contains unsupported type {t.__name__}")
    try:
        text = json.dumps(value, allow_nan=False)
    except (TypeError, ValueError) as e:
        raise ValueError(f"{what} is not JSON-serializable") from e
    if len(text.encode("utf-8")) > MAX_COMMAND_BYTES:
        raise ValueError(f"{what} exceeds {MAX_COMMAND_BYTES} bytes")
    if json.loads(text) != value:
        raise ValueError(f"{what} does not round-trip through JSON")


class RaftLog:
    """
    Persistent log for Raft consensus.

    Stores log entries and handles log operations.
    """

    def __init__(self):
        self._entries: List[LogEntry] = []
        self._lock = threading.RLock()
        self._commit_index = 0
        self._last_applied = 0

        # Snapshot state - entries before this offset have been compacted
        self._snapshot_last_index = 0
        self._snapshot_last_term = 0
        self._snapshot: Optional[Snapshot] = None

        # Persistence bookkeeping: entries[:_durable_len] are on disk;
        # _needs_rewrite forces a full atomic rewrite (truncate/compact).
        self._durable_len = 0
        self._needs_rewrite = False

    def _phys(self, index: int) -> int:
        """Physical list position of logical index, or -1 if not in _entries."""
        pos = index - self._snapshot_last_index - 1
        return pos if 0 <= pos < len(self._entries) else -1

    def _drop_from_phys(self, pos: int) -> None:
        """Drop entries from physical position pos; mark log for full rewrite."""
        self._entries = self._entries[:pos]
        self._durable_len = min(self._durable_len, pos)
        self._needs_rewrite = True

    def append(self, entry: LogEntry) -> int:
        """Append an entry, return its index."""
        with self._lock:
            entry.index = self._snapshot_last_index + len(self._entries) + 1
            self._entries.append(entry)
            return entry.index

    def append_entries(
        self,
        prev_index: int,
        prev_term: int,
        entries: List[LogEntry]
    ) -> bool:
        """
        Append entries from leader.

        Returns True if successful.
        """
        with self._lock:
            snap = self._snapshot_last_index
            # Check prev entry matches (entries <= snapshot are committed)
            if prev_index > snap:
                pos = self._phys(prev_index)
                if pos < 0 or self._entries[pos].term != prev_term:
                    return False
            elif prev_index == snap and snap > 0:
                if self._snapshot_last_term != prev_term:
                    return False

            # AUD10-17: entries must be contiguous, starting at prev_index+1.
            expect = prev_index + 1
            for entry in entries:
                if not isinstance(entry.index, int) or entry.index != expect:
                    return False
                expect += 1

            # Remove conflicting entries and append new ones
            for entry in entries:
                if entry.index <= snap:
                    continue  # Already covered by snapshot
                pos = self._phys(entry.index)
                if pos >= 0:
                    if self._entries[pos].term != entry.term:
                        self._drop_from_phys(pos)
                        self._entries.append(entry)
                else:
                    self._entries.append(entry)

            return True

    def get_entry(self, index: int) -> Optional[LogEntry]:
        """Get entry at index (1-based)."""
        with self._lock:
            pos = self._phys(index)
            return self._entries[pos] if pos >= 0 else None

    def get_entries_from(self, start_index: int) -> List[LogEntry]:
        """Get entries from start_index onwards (only those not compacted)."""
        with self._lock:
            pos = max(0, start_index - self._snapshot_last_index - 1)
            return self._entries[pos:]

    def get_last_index(self) -> int:
        """Get index of last entry (0 if empty)."""
        with self._lock:
            return self._snapshot_last_index + len(self._entries)

    def get_last_term(self) -> int:
        """Get term of last entry (0 if empty)."""
        with self._lock:
            if self._entries:
                return self._entries[-1].term
            return self._snapshot_last_term

    def get_term_at(self, index: int) -> int:
        """Get term at index."""
        with self._lock:
            if index > 0 and index == self._snapshot_last_index:
                return self._snapshot_last_term
            pos = self._phys(index)
            return self._entries[pos].term if pos >= 0 else 0

    def commit_to(self, index: int) -> List[LogEntry]:
        """
        Commit entries up to index.

        Returns newly committed entries.
        """
        with self._lock:
            newly_committed = []
            last = self.get_last_index()
            if index > self._commit_index:
                for i in range(self._commit_index + 1, min(index, last) + 1):
                    pos = self._phys(i)
                    if pos >= 0:
                        self._entries[pos].committed = True
                        newly_committed.append(self._entries[pos])
                self._commit_index = max(self._commit_index, min(index, last))
            return newly_committed

    @property
    def commit_index(self) -> int:
        """Get current commit index."""
        return self._commit_index

    @property
    def last_applied(self) -> int:
        """Get last applied index."""
        return self._last_applied

    def mark_applied(self, index: int) -> None:
        """Mark entry as applied to state machine."""
        with self._lock:
            self._last_applied = max(self._last_applied, index)

    def truncate_from(self, index: int) -> None:
        """Truncate log from index onwards (never below the snapshot)."""
        with self._lock:
            index = max(index, self._snapshot_last_index + 1)
            if index <= self.get_last_index():
                self._drop_from_phys(index - self._snapshot_last_index - 1)
                if self._commit_index >= index:
                    self._commit_index = index - 1

    def compact_to(self, index: int, term: int, snapshot: Snapshot) -> bool:
        """
        Compact log up to the given index by saving a snapshot.

        Entries up to and including `index` are discarded. The snapshot
        captures the state machine at that point.

        Args:
            index: Last index included in the snapshot.
            term: Term of the last included entry.
            snapshot: The snapshot capturing state up to index.

        Returns:
            True if compaction succeeded.
        """
        with self._lock:
            if index <= self._snapshot_last_index:
                return False  # Already compacted past this point

            if index > self._commit_index:
                return False  # Cannot compact uncommitted entries

            # Determine how many entries to remove
            offset = index - self._snapshot_last_index
            if offset > len(self._entries):
                # Snapshot is ahead of our log (e.g., installed from leader)
                self._entries = []
            else:
                self._entries = self._entries[offset:]

            self._snapshot_last_index = index
            self._snapshot_last_term = term
            self._snapshot = snapshot
            self._needs_rewrite = True

            return True

    def install_snapshot(self, snapshot: Snapshot) -> None:
        """
        Install a snapshot received from the leader.

        Replaces the log with the snapshot state.

        Args:
            snapshot: The snapshot to install.
        """
        with self._lock:
            meta = snapshot.metadata
            self._snapshot_last_index = meta.last_included_index
            self._snapshot_last_term = meta.last_included_term
            self._snapshot = snapshot
            self._needs_rewrite = True

            # Discard all entries covered by the snapshot
            keep_from = meta.last_included_index + 1
            self._entries = [
                e for e in self._entries
                if e.index >= keep_from
            ]

            # Update commit and applied indices
            self._commit_index = max(self._commit_index, meta.last_included_index)
            self._last_applied = max(self._last_applied, meta.last_included_index)

    def get_snapshot(self) -> Optional[Snapshot]:
        """Get the current snapshot, if any."""
        with self._lock:
            return self._snapshot

    @property
    def snapshot_last_index(self) -> int:
        """Get the last index included in the most recent snapshot."""
        return self._snapshot_last_index

    @property
    def snapshot_last_term(self) -> int:
        """Get the term of the last index included in the most recent snapshot."""
        return self._snapshot_last_term

    def _logical_to_physical(self, logical_index: int) -> int:
        """Convert a logical (1-based) log index to a physical array index."""
        return logical_index - self._snapshot_last_index - 1

    def __len__(self) -> int:
        return self._snapshot_last_index + len(self._entries)


class RaftNode(IRaftNode):
    """
    Raft consensus node implementation.

    Handles leader election, log replication, and state machine commands.
    """

    def __init__(
        self,
        node_id: str,
        cluster_config: ClusterConfig,
        state_machine_apply: Optional[Callable[[Any], Any]] = None,
        transport: Optional[Any] = None,
        data_dir: Optional[str] = None,
        snapshot_provider: Optional[Callable[[], Any]] = None
    ):
        self._node_id = node_id
        # AUD10-1: returns the state-machine state as of last_applied;
        # enables automatic snapshots at config.snapshot_threshold.
        self._snapshot_provider = snapshot_provider
        # AUD10-3: (index, repr(exc)) of a failed apply; halts applying.
        self._apply_error: Optional[Tuple[int, str]] = None
        self._data_dir = data_dir
        self._config = cluster_config
        # AUD23-HA-2 membership state. _config.nodes is C_old while joint
        # (C_new in _joint_new); both are derived from the log/snapshot.
        self._bootstrap_nodes: Dict[str, NodeInfo] = dict(cluster_config.nodes)
        self._joint_new: Optional[Dict[str, str]] = None
        self._config_index = 0
        self._config_entry: Optional[LogEntry] = None
        self._config_phase: Optional[str] = None
        # Set while MultiRaftManager drives a change (no auto C_new).
        self._mgr_driving = False
        self._apply_fn = state_machine_apply or (lambda x: x)

        # Optional networked transport layer
        self._transport = transport

        # Persistent state
        self._current_term = 0
        self._voted_for: Optional[str] = None
        self._log = RaftLog()

        # Volatile state
        self._role = NodeRole.FOLLOWER
        self._leader_id: Optional[str] = None
        self._commit_index = 0
        self._last_applied = 0

        # Leader state (reinitialized on election)
        self._next_index: Dict[str, int] = {}
        self._match_index: Dict[str, int] = {}

        # Timing
        self._last_heartbeat = datetime.now()
        self._election_timeout = self._random_election_timeout()
        # Check-quorum bookkeeping (leader only)
        self._leader_since: Optional[datetime] = None
        self._peer_contact: Dict[str, datetime] = {}

        # Threading
        self._lock = threading.RLock()
        self._running = False
        self._election_thread: Optional[threading.Thread] = None
        self._heartbeat_thread: Optional[threading.Thread] = None

        # Callbacks
        self._commit_callbacks: List[Callable[[LogEntry], None]] = []
        self._role_change_callbacks: List[Callable[[NodeRole, NodeRole], None]] = []

        # RPC handlers (for in-process simulation / fallback)
        self._rpc_handlers: Dict[str, Callable] = {}

        if self._data_dir:
            os.makedirs(self._data_dir, exist_ok=True)
            self._load_persistent_state()

    # --- Durable state (term, vote, log) ---

    def _write_atomic(self, name: str, text: str) -> None:
        """Write a file via tmp + fsync + os.replace, then fsync the dir."""
        path = os.path.join(self._data_dir, name)
        tmp = path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            f.write(text)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)
        try:
            dfd = os.open(self._data_dir, os.O_RDONLY)
            try:
                os.fsync(dfd)
            finally:
                os.close(dfd)
        except OSError:
            pass

    def _persist_state(self) -> None:
        """Persist currentTerm and votedFor."""
        if not self._data_dir:
            return
        self._write_atomic("raft_state.json", json.dumps(
            {"term": self._current_term, "voted_for": self._voted_for}))

    @staticmethod
    def _entry_line(e: LogEntry) -> str:
        d = {"term": e.term, "index": e.index, "command": e.command}
        if e.noop:
            d["noop"] = True
        return json.dumps(d)

    def _persist_log(self) -> None:
        """Persist the log durably before the caller acks.

        Normal appends are written in append mode with one fsync per batch;
        truncation and compaction trigger a full atomic rewrite.
        """
        if not self._data_dir:
            return
        log = self._log
        path = os.path.join(self._data_dir, "raft_log.jsonl")
        with log._lock:
            if log._needs_rewrite or not os.path.exists(path):
                lines = [json.dumps({
                    "snapshot_last_index": log._snapshot_last_index,
                    "snapshot_last_term": log._snapshot_last_term,
                })]
                lines.extend(self._entry_line(e) for e in log._entries)
                self._write_atomic("raft_log.jsonl", "\n".join(lines) + "\n")
            else:
                new = log._entries[log._durable_len:]
                if not new:
                    return
                with open(path, "a", encoding="utf-8") as f:
                    f.write("".join(self._entry_line(e) + "\n" for e in new))
                    f.flush()
                    os.fsync(f.fileno())
            log._durable_len = len(log._entries)
            log._needs_rewrite = False

    def _persist_snapshot(self, snapshot: Snapshot) -> None:
        """Durably write the snapshot (data + last_included index/term).

        Must be called BEFORE the log is rewritten without the compacted
        entries, so a crash in between never loses committed state.
        """
        if not self._data_dir:
            return
        meta = snapshot.metadata
        self._write_atomic("raft_snapshot.json", json.dumps({
            "last_included_index": meta.last_included_index,
            "last_included_term": meta.last_included_term,
            "timestamp": meta.timestamp.isoformat(),
            "member_config": meta.member_config,
            "member_config_new": meta.member_config_new,
            "data": snapshot.data,
        }))

    def _persist(self) -> None:
        """Persist term, vote and log."""
        self._persist_state()
        self._persist_log()

    def _load_persistent_state(self) -> None:
        """Load term, vote and log from data_dir if present."""
        state_path = os.path.join(self._data_dir, "raft_state.json")
        if os.path.exists(state_path):
            with open(state_path, encoding="utf-8") as f:
                st = json.load(f)
            self._current_term = int(st.get("term", 0))
            self._voted_for = st.get("voted_for")
        snap_path = os.path.join(self._data_dir, "raft_snapshot.json")
        snap: Optional[Snapshot] = None
        if os.path.exists(snap_path):
            with open(snap_path, encoding="utf-8") as f:
                sd = json.load(f)
            snap = Snapshot(
                metadata=SnapshotMetadata(
                    last_included_index=int(sd["last_included_index"]),
                    last_included_term=int(sd["last_included_term"]),
                    timestamp=datetime.fromisoformat(sd["timestamp"])
                    if sd.get("timestamp") else datetime.now(),
                    member_config=dict(sd.get("member_config") or {}),
                    member_config_new=(dict(sd["member_config_new"])
                                       if sd.get("member_config_new") is not None
                                       else None)),
                data=sd.get("data"))
        log_path = os.path.join(self._data_dir, "raft_log.jsonl")
        torn = False
        if os.path.exists(log_path):
            with open(log_path, encoding="utf-8") as f:
                raw = f.read()
            lines = raw.split("\n")
            rows = []
            for i, l in enumerate(lines):
                if not l.strip():
                    continue
                try:
                    rows.append(json.loads(l))
                except ValueError:
                    # Torn write: only tolerated on the final line.
                    if any(x.strip() for x in lines[i + 1:]):
                        raise
                    torn = True
            if not raw.endswith("\n") and raw:
                torn = True
            if rows:
                hdr = rows[0]
                self._log._snapshot_last_index = int(hdr.get("snapshot_last_index", 0))
                self._log._snapshot_last_term = int(hdr.get("snapshot_last_term", 0))
                self._log._entries = [
                    LogEntry(term=r["term"], index=r["index"], command=r["command"],
                             noop=bool(r.get("noop", False)))
                    for r in rows[1:]
                ]
                self._log._durable_len = len(self._log._entries)
        if snap is not None:
            log = self._log
            si = snap.metadata.last_included_index
            if si >= log._snapshot_last_index:
                if si > log._snapshot_last_index:
                    # Crash between snapshot write and log rewrite: drop
                    # entries the snapshot already covers.
                    log._entries = [e for e in log._entries if e.index > si]
                    log._durable_len = len(log._entries)
                    log._needs_rewrite = True
                log._snapshot_last_index = si
                log._snapshot_last_term = snap.metadata.last_included_term
                log._snapshot = snap
                log._commit_index = max(log._commit_index, si)
                log._last_applied = max(log._last_applied, si)
                self._commit_index = max(self._commit_index, si)
                self._last_applied = max(self._last_applied, si)
                if snap.data is not None:
                    self._apply_fn(snap.data)
        if torn or self._log._needs_rewrite:
            # Drop a torn tail / snapshot-covered entries on disk before
            # any append follows them.
            self._log._needs_rewrite = True
            self._persist_log()
        self._recompute_config()

    # --- Membership (AUD23-HA-2) ---

    def _members_to_nodes(self, members: Dict[str, str]) -> Dict[str, NodeInfo]:
        """Build NodeInfo objects for a member map, reusing known ones."""
        out: Dict[str, NodeInfo] = {}
        for nid, ep in members.items():
            host, port = _parse_endpoint(ep)
            cur = self._config.nodes.get(nid) or self._bootstrap_nodes.get(nid)
            if cur is not None and cur.address == host and cur.port == port:
                out[nid] = cur
            else:
                out[nid] = NodeInfo(node_id=nid, address=host, port=port,
                                    role=NodeRole.FOLLOWER,
                                    state=NodeState.HEALTHY,
                                    last_heartbeat=datetime.now())
        return out

    @staticmethod
    def _nodes_to_members(nodes: Dict[str, NodeInfo]) -> Dict[str, str]:
        return {nid: f"{n.address}:{n.port}" for nid, n in list(nodes.items())}

    def _apply_config_entry(self, entry: LogEntry) -> None:
        """Adopt the config carried by a config log entry."""
        cmd = entry.command
        if cmd.get('_phase') == 'joint':
            self._config.nodes = self._members_to_nodes(
                dict(cmd.get('_old_members') or {}))
            self._joint_new = dict(cmd.get('_new_members') or {})
            self._config_phase = 'joint'
        else:
            self._config.nodes = self._members_to_nodes(
                dict(cmd.get('_members') or {}))
            self._joint_new = None
            self._config_phase = 'new'
        self._config_index = entry.index
        self._config_entry = entry

    def _recompute_config(self) -> None:
        """Derive the active config: latest config entry in the log, else
        the snapshot's member config, else the bootstrap config.
        Caller holds the lock (or is __init__)."""
        log = self._log
        with log._lock:
            for e in reversed(log._entries):
                if _is_config(e.command):
                    if e is not self._config_entry:
                        self._apply_config_entry(e)
                    return
            snap = log._snapshot
        if snap is not None and snap.metadata.member_config:
            meta = snap.metadata
            self._config.nodes = self._members_to_nodes(dict(meta.member_config))
            self._joint_new = (dict(meta.member_config_new)
                               if meta.member_config_new is not None else None)
            self._config_phase = 'joint' if self._joint_new is not None else 'new'
            self._config_index = meta.last_included_index
            self._config_entry = None
            return
        if self._config_index > 0:
            # A previously adopted config entry was truncated away.
            self._config.nodes = dict(self._bootstrap_nodes)
            self._joint_new = None
            self._config_phase = None
            self._config_index = 0
            self._config_entry = None

    def _note_appended(self, entries: List[LogEntry]) -> None:
        """Track config after an append; full recompute after truncation."""
        if (self._config_index > self._log.snapshot_last_index
                and self._log.get_entry(self._config_index) is not self._config_entry):
            self._recompute_config()
            return
        for e in reversed(entries):
            if _is_config(e.command):
                cur = self._log.get_entry(e.index)
                if cur is not None and cur is not self._config_entry:
                    self._recompute_config()
                return

    def _voters(self) -> Set[str]:
        """All voting members: C_old ∪ C_new while joint."""
        v = set(self._config.nodes)
        if self._joint_new is not None:
            v |= set(self._joint_new)
        return v

    def _quorum_ok(self, acks: Set[str]) -> bool:
        """Majority of C_old and (while joint) of C_new."""
        def maj(members) -> bool:
            members = set(members)
            if not members:
                return True
            return len(acks & members) >= len(members) // 2 + 1
        if not maj(self._config.nodes):
            return False
        if self._joint_new is not None and not maj(self._joint_new):
            return False
        return True

    def _config_at(self, index: int) -> Tuple[Dict[str, str], Optional[Dict[str, str]]]:
        """(members, joint_new) of the config in force at log ``index``."""
        log = self._log
        with log._lock:
            for e in reversed(log._entries):
                if e.index <= index and _is_config(e.command):
                    c = e.command
                    if c.get('_phase') == 'joint':
                        return (dict(c.get('_old_members') or {}),
                                dict(c.get('_new_members') or {}))
                    return dict(c.get('_members') or {}), None
            snap = log._snapshot
        if snap is not None and snap.metadata.member_config:
            m = snap.metadata
            return (dict(m.member_config),
                    dict(m.member_config_new) if m.member_config_new is not None else None)
        if self._config_index == 0:
            return self._nodes_to_members(self._config.nodes), None
        return self._nodes_to_members(self._bootstrap_nodes), None

    def _after_commit(self) -> None:
        """Leader: finish a committed joint config with C_new; step down
        once a C_new that excludes this node commits. Caller holds lock."""
        if self._role != NodeRole.LEADER:
            return
        if self._config_index == 0 or self._config_index > self._commit_index:
            return
        if self._joint_new is not None:
            if self._mgr_driving:
                return  # MultiRaftManager appends C_new itself
            entry = LogEntry(term=self._current_term, index=0, command={
                '_type': CONFIG_TYPE, '_phase': 'new',
                '_members': dict(self._joint_new)})
            self._log.append(entry)
            self._persist_log()
            self._apply_config_entry(entry)
        elif self._config_phase == 'new' and self._node_id not in self._config.nodes:
            logger.debug(f"Node {self._node_id} removed from config; stepping down")
            self._set_role(NodeRole.FOLLOWER)
            self._leader_id = None
            self._last_heartbeat = datetime.now()

    def _random_election_timeout(self) -> timedelta:
        """Generate random election timeout."""
        ms = random.randint(
            self._config.election_timeout_min_ms,
            self._config.election_timeout_max_ms
        )
        return timedelta(milliseconds=ms)

    def start(self) -> None:
        """Start the Raft node."""
        with self._lock:
            if self._running:
                return

            self._running = True
            self._role = NodeRole.FOLLOWER
            self._last_heartbeat = datetime.now()

            # Start election timer thread
            self._election_thread = threading.Thread(
                target=self._election_timer_loop,
                daemon=True
            )
            self._election_thread.start()

    def stop(self) -> None:
        """Stop the Raft node."""
        with self._lock:
            self._running = False

        if self._election_thread:
            self._election_thread.join(timeout=1.0)
        if self._heartbeat_thread:
            self._heartbeat_thread.join(timeout=1.0)

    def submit_command(self, command: Any) -> Tuple[int, int]:
        """
        Submit a command to be replicated.

        Returns (term, index) if leader, (-1, -1) otherwise.

        Raises:
            ValueError: the command is not JSON-safe or too large.
            RaftApplyHaltedError: applying is halted after a failure.
        """
        self._validate_command(command)
        is_cfg = _is_config(command)
        if is_cfg and not getattr(_CFG_TLS, 'ok', False):
            raise ValueError(
                "membership_change commands are reserved; use "
                "MultiRaftManager.add_member/remove_member")
        with self._lock:
            if self._apply_error is not None:
                raise RaftApplyHaltedError(
                    f"apply halted at index {self._apply_error[0]}")
            if self._role != NodeRole.LEADER:
                return (-1, -1)
            if is_cfg:
                phase = command.get('_phase')
                if phase == 'joint':
                    if (self._joint_new is not None
                            or self._config_index > self._commit_index):
                        raise ValueError("a membership change is in progress")
                elif phase == 'new':
                    if (self._joint_new is None
                            or self._config_index > self._commit_index):
                        raise ValueError("no committed joint config to finish")
                else:
                    raise ValueError("unknown membership_change phase")

            term = self._current_term
            entry = LogEntry(
                term=term,
                index=0,  # Will be set by log
                command=command
            )
            index = self._log.append(entry)
            self._persist_log()
            if is_cfg:
                self._apply_config_entry(entry)

        # Replicate without holding the node lock (AUD10-2).
        self._replicate_to_followers()
        return (term, index)

    @staticmethod
    def _validate_command(command: Any) -> None:
        """Reject commands that would not persist/replicate losslessly."""
        _validate_json_value(command, "command")

    def handle_vote_request(self, request: VoteRequest) -> VoteResponse:
        """Handle incoming RequestVote RPC."""
        with self._lock:
            # Update term if needed
            if request.term > self._current_term:
                self._step_down(request.term)

            vote_granted = False

            if request.term < self._current_term:
                # Reject outdated request
                pass
            elif self._voted_for is None or self._voted_for == request.candidate_id:
                # Check if candidate's log is at least as up-to-date
                last_term = self._log.get_last_term()
                last_index = self._log.get_last_index()

                log_ok = (
                    request.last_log_term > last_term or
                    (request.last_log_term == last_term and
                     request.last_log_index >= last_index)
                )

                if log_ok:
                    self._voted_for = request.candidate_id
                    self._persist_state()
                    vote_granted = True
                    self._last_heartbeat = datetime.now()

            return VoteResponse(
                term=self._current_term,
                vote_granted=vote_granted,
                voter_id=self._node_id
            )

    def handle_append_entries(self, request: AppendEntriesRequest) -> AppendEntriesResponse:
        """Handle incoming AppendEntries RPC."""
        with self._lock:
            # Update term if needed
            if request.term > self._current_term:
                self._step_down(request.term)

            success = False
            match_index = 0

            if request.term < self._current_term:
                # Reject outdated request
                pass
            else:
                # Valid leader, reset election timer
                self._last_heartbeat = datetime.now()
                self._leader_id = request.leader_id

                if self._role == NodeRole.CANDIDATE:
                    self._set_role(NodeRole.FOLLOWER)

                # Try to append entries
                prev = request.prev_log_index
                snap_i = self._log.snapshot_last_index
                if prev == 0 or prev < snap_i:
                    # Entries at or below the snapshot are committed.
                    prev_ok = True
                elif prev == snap_i:
                    prev_ok = self._log.snapshot_last_term == request.prev_log_term
                else:
                    prev_ok = (
                        prev <= self._log.get_last_index() and
                        self._log.get_term_at(prev) == request.prev_log_term)
                if prev_ok:
                    success = True

                    # Append new entries
                    if request.entries:
                        self._log.append_entries(
                            request.prev_log_index,
                            request.prev_log_term,
                            request.entries
                        )
                        self._persist_log()
                        self._note_appended(request.entries)

                    match_index = request.prev_log_index + len(request.entries)

                    # Update commit index
                    if request.leader_commit > self._commit_index:
                        self._commit_index = min(
                            request.leader_commit,
                            self._log.get_last_index()
                        )
                        self._apply_committed_entries()

            return AppendEntriesResponse(
                term=self._current_term,
                success=success,
                follower_id=self._node_id,
                match_index=match_index
            )

    def get_state(self) -> Dict[str, Any]:
        """Get current node state."""
        with self._lock:
            return {
                'node_id': self._node_id,
                'role': self._role.value,
                'current_term': self._current_term,
                'voted_for': self._voted_for,
                'leader_id': self._leader_id,
                'commit_index': self._commit_index,
                'last_applied': self._last_applied,
                'log_length': len(self._log),
                'running': self._running,
                'apply_error': self._apply_error
            }

    @property
    def is_leader(self) -> bool:
        """Check if this node is the leader."""
        return self._role == NodeRole.LEADER

    @property
    def leader_id(self) -> Optional[str]:
        """Get current leader ID."""
        return self._leader_id

    @property
    def current_term(self) -> int:
        """Get current term."""
        return self._current_term

    @property
    def role(self) -> NodeRole:
        """Get current role."""
        return self._role

    def register_rpc_handler(
        self,
        node_id: str,
        handler: Callable
    ) -> None:
        """Register RPC handler for another node (for simulation)."""
        self._rpc_handlers[node_id] = handler

    def register_commit_callback(
        self,
        callback: Callable[[LogEntry], None]
    ) -> None:
        """Register callback for committed entries."""
        self._commit_callbacks.append(callback)

    def register_role_change_callback(
        self,
        callback: Callable[[NodeRole, NodeRole], None]
    ) -> None:
        """Register callback for role changes."""
        self._role_change_callbacks.append(callback)

    def _election_timer_loop(self) -> None:
        """Election timer loop - checks for election timeout."""
        while self._running:
            time.sleep(0.05)  # 50ms check interval

            with self._lock:
                if not self._running:
                    break

                if self._role == NodeRole.LEADER:
                    self._check_quorum()
                    continue

                # Check election timeout
                elapsed = datetime.now() - self._last_heartbeat
                timed_out = elapsed > self._election_timeout
            if timed_out:
                self._start_election()

    def _check_quorum(self) -> None:
        """Step down if a majority has not been heard from within an
        election timeout (check-quorum). Caller holds the lock.

        The term and vote are left unchanged (no new term is started).
        """
        peers = [n for n in self._voters() if n != self._node_id]
        if not peers:
            return
        now = datetime.now()
        window = timedelta(milliseconds=self._config.election_timeout_max_ms)
        since = self._leader_since or now
        if now - since <= window:
            return
        heard = {self._node_id} | {
            p for p in peers
            if (t := self._peer_contact.get(p)) is not None and now - t <= window}
        if not self._quorum_ok(heard):
            logger.debug(f"Node {self._node_id} lost quorum; stepping down")
            self._set_role(NodeRole.FOLLOWER)
            self._leader_id = None
            self._last_heartbeat = now

    def _start_election(self) -> None:
        """Start a new election (RPCs are sent without holding the lock)."""
        with self._lock:
            if self._role == NodeRole.LEADER:
                return
            if self._apply_error is not None:
                # Halted state machine: never stand for election.
                self._last_heartbeat = datetime.now()
                return
            if self._node_id not in self._voters():
                # Not (or no longer) a voting member: never stand.
                self._last_heartbeat = datetime.now()
                return
            self._current_term += 1
            self._set_role(NodeRole.CANDIDATE)
            self._voted_for = self._node_id
            self._election_timeout = self._random_election_timeout()
            self._last_heartbeat = datetime.now()
            self._persist_state()
            term = self._current_term

            logger.debug(f"Node {self._node_id} starting election for term {term}")

            nodes = [n for n in self._voters() if n != self._node_id]
            vote_request = VoteRequest(
                term=term,
                candidate_id=self._node_id,
                last_log_index=self._log.get_last_index(),
                last_log_term=self._log.get_last_term()
            )

        votes_received = {self._node_id}  # Vote for self
        responses = []
        for node_id in nodes:
            response = self._send_vote_request(node_id, vote_request)
            if response:
                responses.append(response)

        with self._lock:
            if self._role != NodeRole.CANDIDATE or self._current_term != term:
                return  # Stale election outcome
            for response in responses:
                if response.term > self._current_term:
                    self._step_down(response.term)
                    return
                if response.vote_granted and response.term == term:
                    votes_received.add(response.voter_id)

            if self._quorum_ok(votes_received):
                self._become_leader(term)

    def _become_leader(self, term: int, noop: bool = True) -> bool:
        """Transition to leader for ``term`` if still CANDIDATE in that term.

        Appends a no-op entry at the new term (Raft section 8) unless
        ``noop`` is False. Returns True if the node became leader.
        """
        with self._lock:
            if self._role != NodeRole.CANDIDATE or self._current_term != term:
                return False

            logger.debug(f"Node {self._node_id} becoming leader for term {term}")

            self._set_role(NodeRole.LEADER)
            self._leader_id = self._node_id
            self._leader_since = datetime.now()
            self._peer_contact = {}

            if noop:
                self._log.append(LogEntry(term=term, index=0, command=None, noop=True))
                self._persist_log()

            # Initialize leader state
            last_index = self._log.get_last_index()
            for node_id in self._voters():
                if node_id != self._node_id:
                    self._next_index[node_id] = last_index + 1
                    self._match_index[node_id] = 0
            # Finish an orphaned, already committed joint config.
            self._after_commit()

            # Start heartbeat thread (only one at a time)
            if self._heartbeat_thread is None or not self._heartbeat_thread.is_alive():
                self._heartbeat_thread = threading.Thread(
                    target=self._heartbeat_loop,
                    daemon=True
                )
                self._heartbeat_thread.start()
            return True

    def _heartbeat_loop(self) -> None:
        """Send periodic heartbeats as leader."""
        while self._running and self._role == NodeRole.LEADER:
            self._replicate_to_followers()
            if self._role != NodeRole.LEADER:
                break
            time.sleep(self._config.heartbeat_interval_ms / 1000.0)

    def _replicate_to_followers(self) -> None:
        """Replicate log entries (or the snapshot) to followers.

        Phase A builds the requests under the lock, phase B sends them
        without it, phase C re-locks and applies the responses (AUD10-2).
        """
        # Phase A
        with self._lock:
            if self._role != NodeRole.LEADER:
                return
            term = self._current_term
            snap = self._log.get_snapshot()
            snap_idx = self._log.snapshot_last_index
            plan: Dict[str, Tuple[str, int, Any]] = {}
            for node_id in self._voters():
                if node_id == self._node_id:
                    continue
                next_idx = self._next_index.get(node_id, 1)
                if snap is not None and next_idx <= snap_idx:
                    plan[node_id] = ('snap', next_idx, InstallSnapshotRequest(
                        term=term, leader_id=self._node_id, snapshot=snap))
                    continue
                prev_index = next_idx - 1
                prev_term = self._log.get_term_at(prev_index) if prev_index > 0 else 0
                entries = list(self._log.get_entries_from(next_idx))
                plan[node_id] = ('ae', next_idx, AppendEntriesRequest(
                    term=term,
                    leader_id=self._node_id,
                    prev_log_index=prev_index,
                    prev_log_term=prev_term,
                    entries=entries,
                    leader_commit=self._commit_index
                ))

        # Phase B (no lock)
        results: Dict[str, Any] = {}
        for node_id, (kind, _sent, req) in plan.items():
            if kind == 'snap':
                results[node_id] = self._send_install_snapshot(node_id, req)
            else:
                results[node_id] = self._send_append_entries(node_id, req)

        # Phase C
        with self._lock:
            for resp in results.values():
                if resp is not None and resp.term > self._current_term:
                    self._step_down(resp.term)
                    return
            if self._role != NodeRole.LEADER or self._current_term != term:
                return  # Stale round
            last_index = self._log.get_last_index()
            now = datetime.now()
            for node_id, (kind, sent_next, req) in plan.items():
                resp = results.get(node_id)
                if resp is None or node_id not in self._voters():
                    continue
                if resp.term != term:
                    continue
                self._peer_contact[node_id] = now
                old_match = self._match_index.get(node_id, 0)
                if kind == 'snap':
                    if resp.success:
                        si = req.snapshot.metadata.last_included_index
                        self._match_index[node_id] = max(old_match, si)
                        self._next_index[node_id] = max(self._next_index.get(node_id, 0), si + 1)
                    continue
                if resp.success:
                    m = max(old_match, min(resp.match_index, last_index))
                    self._match_index[node_id] = m
                    self._next_index[node_id] = max(
                        self._next_index.get(node_id, 1), m + 1)
                elif self._next_index.get(node_id, 1) == sent_next:
                    self._next_index[node_id] = max(1, sent_next - 1)

            # Update commit index based on majority
            self._update_commit_index()

    def _update_commit_index(self) -> None:
        """Update commit index based on replicated entries."""
        if self._role != NodeRole.LEADER:
            return

        # Highest N (current term) acked by a quorum of every active config.
        n = self._log.get_last_index()
        while n > self._commit_index:
            if self._log.get_term_at(n) != self._current_term:
                return  # Only entries from the current term commit directly
            acks = {self._node_id} | {
                nid for nid, m in self._match_index.items() if m >= n}
            if self._quorum_ok(acks):
                self._commit_index = n
                self._apply_committed_entries()
                self._after_commit()
                return
            n -= 1

    def _apply_committed_entries(self) -> None:
        """Apply newly committed entries to state machine. Caller holds lock.

        ``_last_applied`` advances only after the apply succeeds. An apply
        exception halts applying (fail-stop, AUD10-3) until resume_apply().
        """
        if self._apply_error is not None:
            return
        while self._last_applied < self._commit_index:
            idx = self._last_applied + 1
            entry = self._log.get_entry(idx)
            if entry is None or entry.noop or _is_config(entry.command):
                # Leader no-op / config entry: never applied to the
                # state machine (AUD23-HA-2).
                self._last_applied = idx
                continue
            try:
                self._apply_fn(entry.command)
            except Exception as e:
                self._halt_apply(idx, e)
                return
            self._last_applied = idx

            # Notify callbacks
            for callback in self._commit_callbacks:
                try:
                    callback(entry)
                except Exception as e:
                    logger.error(f"Commit callback error: {e}")
        self._maybe_auto_snapshot()

    def _halt_apply(self, idx: int, exc: BaseException) -> None:
        """Record an apply failure, stop applying and give up leadership."""
        self._apply_error = (idx, repr(exc))
        logger.error(
            f"Node {self._node_id} apply failed at index {idx}: {exc!r}; "
            f"apply halted until resume_apply()")
        if self._role == NodeRole.LEADER:
            self._set_role(NodeRole.FOLLOWER)
            self._leader_id = None
            self._last_heartbeat = datetime.now()

    def resume_apply(self) -> bool:
        """Clear an apply halt and retry applying committed entries.

        Returns True if applying caught up (no new halt).
        """
        with self._lock:
            if self._apply_error is None:
                return True
            self._apply_error = None
            snap = self._log.get_snapshot()
            if (snap is not None
                    and self._last_applied < snap.metadata.last_included_index):
                # A snapshot installed while halted was not applied yet.
                try:
                    if snap.data is not None:
                        self._apply_fn(snap.data)
                except Exception as e:
                    self._halt_apply(snap.metadata.last_included_index, e)
                    return False
                self._last_applied = snap.metadata.last_included_index
            self._apply_committed_entries()
            return self._apply_error is None

    @property
    def apply_error(self) -> Optional[Tuple[int, str]]:
        """(index, repr(exception)) of the apply failure, or None."""
        return self._apply_error

    def _maybe_auto_snapshot(self) -> None:
        """Snapshot + compact once enough entries were applied (AUD10-1)."""
        if self._snapshot_provider is None:
            return
        threshold = getattr(self._config, 'snapshot_threshold', 0) or 0
        if threshold <= 0:
            return
        if self._last_applied - self._log.snapshot_last_index < threshold:
            return
        try:
            self.create_snapshot(self._snapshot_provider())
        except Exception as e:
            logger.error(f"Node {self._node_id} auto-snapshot failed: {e!r}")

    def _step_down(self, new_term: int) -> None:
        """Step down to follower state with new term."""
        self._current_term = new_term
        self._voted_for = None
        self._set_role(NodeRole.FOLLOWER)
        self._last_heartbeat = datetime.now()
        self._persist_state()

    def _set_role(self, new_role: NodeRole) -> None:
        """Set role and notify callbacks."""
        old_role = self._role
        if old_role != new_role:
            self._role = new_role
            for callback in self._role_change_callbacks:
                try:
                    callback(old_role, new_role)
                except Exception as e:
                    logger.error(f"Role change callback error: {e}")

    @staticmethod
    def _vote_request_to_dict(req: VoteRequest) -> Dict[str, Any]:
        """Serialize a VoteRequest dataclass to a JSON-safe dict."""
        return {
            'term': req.term, 'candidate_id': req.candidate_id,
            'last_log_index': req.last_log_index,
            'last_log_term': req.last_log_term,
        }

    @staticmethod
    def _dict_to_vote_response(d: Dict[str, Any]) -> VoteResponse:
        """Deserialize a dict to a VoteResponse dataclass."""
        return VoteResponse(term=d['term'], vote_granted=d['vote_granted'],
                            voter_id=d.get('voter_id', ''))

    @staticmethod
    def _append_entries_to_dict(req: AppendEntriesRequest) -> Dict[str, Any]:
        """Serialize an AppendEntriesRequest to a JSON-safe dict."""
        entries = []
        for e in (req.entries or []):
            entries.append({
                'term': e.term, 'index': e.index, 'command': e.command,
                'noop': bool(getattr(e, 'noop', False)),
            })
        return {
            'term': req.term, 'leader_id': req.leader_id,
            'prev_log_index': req.prev_log_index,
            'prev_log_term': req.prev_log_term,
            'entries': entries, 'leader_commit': req.leader_commit,
        }

    @staticmethod
    def _dict_to_append_response(d: Dict[str, Any]) -> AppendEntriesResponse:
        """Deserialize a dict to an AppendEntriesResponse dataclass."""
        return AppendEntriesResponse(
            term=d['term'], success=d['success'],
            follower_id=d.get('follower_id', ''),
            match_index=d.get('match_index', 0),
        )

    @staticmethod
    def install_snapshot_to_dict(req: InstallSnapshotRequest) -> Dict[str, Any]:
        """Serialize an InstallSnapshotRequest to a JSON-safe dict."""
        meta = req.snapshot.metadata
        return {
            'term': req.term, 'leader_id': req.leader_id,
            'last_included_index': meta.last_included_index,
            'last_included_term': meta.last_included_term,
            'timestamp': meta.timestamp.isoformat(),
            'member_config': dict(meta.member_config),
            'member_config_new': (dict(meta.member_config_new)
                                  if meta.member_config_new is not None else None),
            'data': req.snapshot.data,
        }

    @staticmethod
    def install_snapshot_from_dict(d: Dict[str, Any]) -> InstallSnapshotRequest:
        """Deserialize an InstallSnapshot dict (server side of the RPC)."""
        meta = SnapshotMetadata(
            last_included_index=int(d['last_included_index']),
            last_included_term=int(d['last_included_term']),
            timestamp=datetime.fromisoformat(d['timestamp'])
            if d.get('timestamp') else datetime.now(),
            member_config=dict(d.get('member_config') or {}),
            member_config_new=(dict(d['member_config_new'])
                               if d.get('member_config_new') is not None else None))
        return InstallSnapshotRequest(
            term=int(d['term']), leader_id=d.get('leader_id', ''),
            snapshot=Snapshot(metadata=meta, data=d.get('data')))

    def _send_install_snapshot(
        self,
        node_id: str,
        request: InstallSnapshotRequest
    ) -> Optional[InstallSnapshotResponse]:
        """Send InstallSnapshot to a lagging follower (AUD10-1)."""
        if self._transport is not None:
            fn = getattr(self._transport, 'install_snapshot', None)
            if fn is None:
                logger.warning(
                    f"Transport has no install_snapshot; follower {node_id} "
                    f"cannot be caught up past the snapshot")
                return None
            try:
                d = fn(node_id, self.install_snapshot_to_dict(request))
                return InstallSnapshotResponse(
                    term=d['term'], success=bool(d['success']),
                    follower_id=d.get('follower_id', node_id))
            except Exception as e:
                logger.error(f"InstallSnapshot to {node_id} failed: {e}")
                return None
        handler = self._rpc_handlers.get(node_id)
        if handler:
            try:
                return handler('install_snapshot', request)
            except Exception as e:
                logger.error(f"InstallSnapshot to {node_id} failed: {e}")
        return None

    def _send_vote_request(
        self,
        node_id: str,
        request: VoteRequest
    ) -> Optional[VoteResponse]:
        """Send vote request to node.

        Uses ``NetworkedRaftTransport`` when available, falling back
        to the in-process handler registry.
        """
        if self._transport is not None:
            try:
                result = self._transport.request_vote(
                    node_id, self._vote_request_to_dict(request))
                return self._dict_to_vote_response(result)
            except Exception as e:
                logger.error(f"Vote request to {node_id} failed: {e}")
                return None

        handler = self._rpc_handlers.get(node_id)
        if handler:
            try:
                return handler('vote_request', request)
            except Exception as e:
                logger.error(f"Vote request to {node_id} failed: {e}")
        return None

    def _send_append_entries(
        self,
        node_id: str,
        request: AppendEntriesRequest
    ) -> Optional[AppendEntriesResponse]:
        """Send append entries to node.

        Uses ``NetworkedRaftTransport`` when available, falling back
        to the in-process handler registry.
        """
        if self._transport is not None:
            try:
                result = self._transport.append_entries(
                    node_id, self._append_entries_to_dict(request))
                return self._dict_to_append_response(result)
            except Exception as e:
                logger.error(f"AppendEntries to {node_id} failed: {e}")
                return None

        handler = self._rpc_handlers.get(node_id)
        if handler:
            try:
                return handler('append_entries', request)
            except Exception as e:
                logger.error(f"AppendEntries to {node_id} failed: {e}")
        return None

    def get_log_entries(self, start: int = 1, end: Optional[int] = None) -> List[LogEntry]:
        """Get log entries in range."""
        with self._lock:
            entries = self._log.get_entries_from(start)
            if end is not None:
                entries = [e for e in entries if e.index <= end]
            return entries

    def force_become_leader(self) -> None:
        """Force this node to become leader (for testing)."""
        with self._lock:
            self._current_term += 1
            self._voted_for = self._node_id
            self._persist_state()
            self._set_role(NodeRole.CANDIDATE)
            self._become_leader(self._current_term, noop=False)

    def simulate_heartbeat(self, leader_id: str, term: int) -> None:
        """Simulate receiving a heartbeat (for testing)."""
        request = AppendEntriesRequest(
            term=term,
            leader_id=leader_id,
            prev_log_index=0,
            prev_log_term=0,
            entries=[],
            leader_commit=0
        )
        self.handle_append_entries(request)

    # --- Snapshot / Log Compaction ---

    def create_snapshot(self, state_data: Any = None) -> Optional[Snapshot]:
        """
        Create a snapshot of the current committed state and compact the log.

        Args:
            state_data: Serializable state machine data to include.

        Returns:
            The created Snapshot, or None if nothing to snapshot.

        Raises:
            ValueError: state_data is not JSON-safe (nothing is changed).
        """
        with self._lock:
            # The snapshot covers what the state machine has applied.
            snap_index = min(self._last_applied, self._commit_index)
            if snap_index == 0 or snap_index <= self._log.snapshot_last_index:
                return None
            _validate_json_value(state_data, "snapshot state")

            # Ensure the log's commit index is in sync with the node's
            self._log.commit_to(self._commit_index)

            # Member config as of snap_index (AUD23-HA-2)
            member_config, member_new = self._config_at(snap_index)

            metadata = SnapshotMetadata(
                last_included_index=snap_index,
                last_included_term=self._log.get_term_at(snap_index),
                member_config=member_config,
                member_config_new=member_new
            )

            snapshot = Snapshot(
                metadata=metadata,
                data=state_data
            )

            if self._log.compact_to(
                snap_index,
                metadata.last_included_term,
                snapshot
            ):
                # Snapshot must be durable before the log drops entries.
                self._persist_snapshot(snapshot)
            self._persist_log()

            logger.debug(
                f"Node {self._node_id} created snapshot at index "
                f"{metadata.last_included_index}, term {metadata.last_included_term}"
            )

            return snapshot

    def handle_install_snapshot(
        self,
        request: InstallSnapshotRequest
    ) -> InstallSnapshotResponse:
        """
        Handle InstallSnapshot RPC from the leader.

        Used when a follower is too far behind to catch up via log entries.

        Args:
            request: The install snapshot request.

        Returns:
            InstallSnapshotResponse indicating success.
        """
        with self._lock:
            if request.term < self._current_term:
                return InstallSnapshotResponse(
                    term=self._current_term,
                    success=False,
                    follower_id=self._node_id
                )

            if request.term > self._current_term:
                self._step_down(request.term)

            self._last_heartbeat = datetime.now()
            self._leader_id = request.leader_id

            snapshot = request.snapshot
            idx = snapshot.metadata.last_included_index
            # Stale snapshot: already covered by our snapshot or committed
            # log. Accept as a no-op; never roll state back.
            if (idx <= self._log.snapshot_last_index
                    or idx <= self._commit_index):
                return InstallSnapshotResponse(
                    term=self._current_term,
                    success=True,
                    follower_id=self._node_id
                )
            self._log.install_snapshot(snapshot)
            # Snapshot must be durable before the log drops entries.
            self._persist_snapshot(snapshot)
            self._persist_log()
            self._recompute_config()

            # Apply snapshot state to state machine (not while halted;
            # resume_apply() applies it then).
            if self._apply_error is None:
                try:
                    if snapshot.data is not None:
                        self._apply_fn(snapshot.data)
                    self._last_applied = max(self._last_applied, idx)
                except Exception as e:
                    self._halt_apply(idx, e)
            self._commit_index = max(
                self._commit_index,
                snapshot.metadata.last_included_index
            )

            logger.debug(
                f"Node {self._node_id} installed snapshot at index "
                f"{snapshot.metadata.last_included_index}"
            )

            return InstallSnapshotResponse(
                term=self._current_term,
                success=True,
                follower_id=self._node_id
            )

    def get_snapshot(self) -> Optional[Snapshot]:
        """Get the current snapshot from this node's log."""
        return self._log.get_snapshot()

    # --- Membership Changes ---

    def get_member_ids(self) -> List[str]:
        """Get current member node IDs."""
        with self._lock:
            return list(self._config.nodes.keys())


class MultiRaftManager(IMultiRaftManager):
    """
    Manages multiple independent Raft groups.

    Each group has its own log, leader election, and replication.
    Typically used with one group per shard or partition.
    """

    def __init__(
        self,
        node_id: str,
        address: str,
        port: int,
        base_config: Optional[ClusterConfig] = None
    ):
        self._node_id = node_id
        self._address = address
        self._port = port
        self._base_config = base_config

        # group_id -> RaftNode
        self._groups: Dict[str, RaftNode] = {}
        # group_id -> MembershipChange tracking
        self._membership_changes: Dict[str, MembershipChange] = {}
        # group_id -> state machine apply function
        self._apply_fns: Dict[str, Callable[[Any], Any]] = {}

        self._lock = threading.RLock()

    def create_group(
        self,
        group_id: str,
        node_ids: List[str],
        state_machine_apply: Optional[Callable[[Any], Any]] = None
    ) -> bool:
        """
        Create a new Raft group.

        Args:
            group_id: Unique identifier for the group.
            node_ids: Initial member node IDs.
            state_machine_apply: Callback to apply committed commands.

        Returns:
            True if the group was created successfully.
        """
        with self._lock:
            if group_id in self._groups:
                return False

            # Build a ClusterConfig for this group
            config = ClusterConfig(
                cluster_id=f"{group_id}",
                heartbeat_interval_ms=(
                    self._base_config.heartbeat_interval_ms
                    if self._base_config else 150
                ),
                election_timeout_min_ms=(
                    self._base_config.election_timeout_min_ms
                    if self._base_config else 300
                ),
                election_timeout_max_ms=(
                    self._base_config.election_timeout_max_ms
                    if self._base_config else 500
                ),
            )

            # Add member nodes
            for nid in node_ids:
                config.nodes[nid] = NodeInfo(
                    node_id=nid,
                    address=self._address,
                    port=self._port,
                    role=NodeRole.FOLLOWER,
                    state=NodeState.HEALTHY,
                    last_heartbeat=datetime.now()
                )

            apply_fn = state_machine_apply or (lambda x: x)
            self._apply_fns[group_id] = apply_fn

            node = RaftNode(
                node_id=self._node_id,
                cluster_config=config,
                state_machine_apply=apply_fn
            )

            self._groups[group_id] = node
            self._membership_changes[group_id] = MembershipChange()

            logger.debug(
                f"Created Raft group '{group_id}' with members {node_ids}"
            )

            return True

    def remove_group(self, group_id: str) -> bool:
        """
        Remove a Raft group and stop its node.

        Args:
            group_id: The group to remove.

        Returns:
            True if the group was removed.
        """
        with self._lock:
            if group_id not in self._groups:
                return False

            node = self._groups.pop(group_id)
            node.stop()
            self._membership_changes.pop(group_id, None)
            self._apply_fns.pop(group_id, None)

            logger.debug(f"Removed Raft group '{group_id}'")
            return True

    def get_group(self, group_id: str) -> Optional[RaftNode]:
        """
        Get the RaftNode for a specific group.

        Args:
            group_id: The group to look up.

        Returns:
            The RaftNode, or None if not found.
        """
        with self._lock:
            return self._groups.get(group_id)

    def submit_command(self, group_id: str, command: Any) -> Tuple[int, int]:
        """
        Submit a command to the specified group's leader.

        Args:
            group_id: Target Raft group.
            command: The command to replicate.

        Returns:
            (term, index) if leader, (-1, -1) otherwise.
        """
        with self._lock:
            node = self._groups.get(group_id)
        if not node:
            return (-1, -1)
        # Submit outside the manager lock (AUD10-2).
        return node.submit_command(command)

    def get_group_leader(self, group_id: str) -> Optional[str]:
        """
        Get the current leader of a group.

        Args:
            group_id: The group to query.

        Returns:
            Leader node ID, or None.
        """
        with self._lock:
            node = self._groups.get(group_id)
            if not node:
                return None
            return node.leader_id

    def get_all_leaders(self) -> Dict[str, Optional[str]]:
        """
        Get leaders of all groups.

        Returns:
            Mapping of group_id to leader node_id (or None).
        """
        with self._lock:
            return {
                gid: node.leader_id
                for gid, node in self._groups.items()
            }

    @staticmethod
    def _submit_cfg(node: RaftNode, command: Dict[str, Any]) -> Tuple[int, int]:
        """Submit a config command with the reserved-command permit."""
        prev = getattr(_CFG_TLS, 'ok', False)
        _CFG_TLS.ok = True
        try:
            return node.submit_command(command)
        finally:
            _CFG_TLS.ok = prev

    @staticmethod
    def _wait_committed(node: RaftNode, term: int, index: int,
                        deadline: float) -> bool:
        """Drive replication until ``index`` (of ``term``) commits.

        False on timeout, loss of leadership or if the entry was replaced."""
        while True:
            with node._lock:
                if node._log.get_term_at(index) != term:
                    return False
                if node._commit_index >= index:
                    return True
                if node._role != NodeRole.LEADER or node._current_term != term:
                    return False
            if time.monotonic() >= deadline:
                return False
            node._replicate_to_followers()
            with node._lock:
                if node._commit_index >= index and node._log.get_term_at(index) == term:
                    return True
            time.sleep(0.005)

    def _change_members(self, group_id: str, node_id: str,
                        endpoint: Optional[str], timeout_s: float) -> bool:
        """Joint consensus: commit C_old,new, then commit C_new."""
        adding = endpoint is not None
        with self._lock:
            node = self._groups.get(group_id)
            if not node or not node.is_leader:
                return False
            change = self._membership_changes.get(group_id)
            if change and change.phase != MembershipChangePhase.NONE:
                with node._lock:
                    settled = (node._joint_new is None
                               and node._config_index <= node._commit_index
                               and not node._mgr_driving)
                if not settled:
                    return False  # Another change is in progress
                # The pending change finished (or was abandoned) in the log.
                self._membership_changes[group_id] = MembershipChange()
            with node._lock:
                if (node._joint_new is not None
                        or node._config_index > node._commit_index
                        or node._mgr_driving):
                    return False
                old_members = node._nodes_to_members(node._config.nodes)
            if adding:
                if node_id in old_members:
                    return False  # Already a member
                new_members = dict(old_members)
                new_members[node_id] = endpoint
            else:
                if node_id not in old_members:
                    return False  # Not a member
                new_members = {k: v for k, v in old_members.items() if k != node_id}
            change = MembershipChange(
                phase=MembershipChangePhase.JOINT,
                old_members=old_members,
                new_members=new_members,
            )
            self._membership_changes[group_id] = change  # reserve the slot
            node._mgr_driving = True

        def _release() -> None:
            with self._lock:
                if self._membership_changes.get(group_id) is change:
                    self._membership_changes[group_id] = MembershipChange()

        deadline = time.monotonic() + max(0.0, float(timeout_s))
        try:
            term, index = self._submit_cfg(node, {
                '_type': CONFIG_TYPE,
                '_phase': 'joint',
                '_old_members': old_members,
                '_new_members': new_members,
            })
            if term == -1:
                _release()
                return False
            with self._lock:
                change.change_index = index
            if not self._wait_committed(node, term, index, deadline):
                # Joint config not committed in time: the change stays
                # pending (JOINT) in the log; a leader finishes it later.
                return False
            term2, index2 = self._submit_cfg(node, {
                '_type': CONFIG_TYPE,
                '_phase': 'new',
                '_members': new_members,
            })
            if term2 == -1 or index2 == -1:
                # Leader stepped down: C_new was not accepted.
                return False
            with self._lock:
                change.change_index = index2
            if not self._wait_committed(node, term2, index2, deadline):
                return False
        except BaseException:
            with node._lock:
                pending = node._joint_new is not None
            if not pending:
                _release()
            raise
        finally:
            with node._lock:
                node._mgr_driving = False
                # AUD23-HA-2-F1: the joint entry may have committed after
                # _wait_committed gave up but while _mgr_driving still made
                # _after_commit skip it; finish it now with C_new.
                node._after_commit()

        with self._lock:
            change.phase = MembershipChangePhase.COMMITTED
            change.change_index = index2
        logger.debug(
            f"Group '{group_id}': {'added' if adding else 'removed'} member "
            f"{node_id} via joint consensus (indices {index}, {index2})"
        )
        _release()
        return True

    def add_member(self, group_id: str, node_id: str, endpoint: str,
                   timeout_s: float = 2.0) -> bool:
        """
        Add a member to a Raft group using joint consensus.

        Phase 1: log the joint config C_old,new and wait until it commits
        on a majority of both C_old and C_new. Phase 2: log C_new and wait
        until it commits. Commands are submitted outside the manager lock
        (AUD10-17); configs take effect when appended (AUD23-HA-2).

        Args:
            group_id: Target group.
            node_id: New member node ID.
            endpoint: Network endpoint (address:port) for the new member.
            timeout_s: Overall wait for both config entries to commit.

        Returns:
            True only once C_new has committed. False if this node is not
            leader, a change is pending, or the deadline passed (a timed
            out change stays pending in the log).
        """
        return self._change_members(group_id, node_id, endpoint, timeout_s)

    def remove_member(self, group_id: str, node_id: str,
                      timeout_s: float = 2.0) -> bool:
        """
        Remove a member from a Raft group using joint consensus.

        Same protocol as ``add_member``. A leader that is not in C_new
        steps down once C_new commits.

        Returns:
            True only once C_new has committed.
        """
        return self._change_members(group_id, node_id, None, timeout_s)

    def create_snapshot(self, group_id: str) -> Optional[Snapshot]:
        """
        Create a snapshot for a group, compacting the log.

        Args:
            group_id: Target group.

        Returns:
            The created Snapshot, or None on failure.
        """
        with self._lock:
            node = self._groups.get(group_id)
            if not node:
                return None

            # Collect state data via the apply function if available
            state_data = {
                'group_id': group_id,
                'node_id': self._node_id,
                'commit_index': node._commit_index,
            }

            return node.create_snapshot(state_data=state_data)

    def install_snapshot(self, group_id: str, snapshot: Snapshot) -> bool:
        """
        Install a snapshot on this node for a group.

        Args:
            group_id: Target group.
            snapshot: The snapshot to install.

        Returns:
            True if successfully installed.
        """
        with self._lock:
            node = self._groups.get(group_id)
            if not node:
                return False

            request = InstallSnapshotRequest(
                term=node.current_term,
                leader_id=node.leader_id or "",
                snapshot=snapshot
            )

            response = node.handle_install_snapshot(request)
            return response.success

    def get_group_ids(self) -> List[str]:
        """Get all managed group IDs."""
        with self._lock:
            return list(self._groups.keys())

    def get_group_state(self, group_id: str) -> Optional[Dict[str, Any]]:
        """
        Get the state of a Raft group.

        Args:
            group_id: Target group.

        Returns:
            State dict, or None if group not found.
        """
        with self._lock:
            node = self._groups.get(group_id)
            if not node:
                return None

            state = node.get_state()
            state['group_id'] = group_id
            state['members'] = node.get_member_ids()

            change = self._membership_changes.get(group_id)
            if change:
                state['membership_change_phase'] = change.phase.value

            snapshot = node.get_snapshot()
            if snapshot:
                state['snapshot_last_index'] = snapshot.metadata.last_included_index
                state['snapshot_last_term'] = snapshot.metadata.last_included_term

            return state

    def start_all(self) -> None:
        """Start all Raft group nodes."""
        with self._lock:
            for node in self._groups.values():
                node.start()

    def stop_all(self) -> None:
        """Stop all Raft group nodes."""
        with self._lock:
            for node in self._groups.values():
                node.stop()

    def get_stats(self) -> Dict[str, Any]:
        """Get statistics across all Raft groups."""
        with self._lock:
            leaders = self.get_all_leaders()
            return {
                'node_id': self._node_id,
                'total_groups': len(self._groups),
                'groups': list(self._groups.keys()),
                'leaders': leaders,
                'groups_leading': sum(
                    1 for lid in leaders.values()
                    if lid == self._node_id
                ),
            }
