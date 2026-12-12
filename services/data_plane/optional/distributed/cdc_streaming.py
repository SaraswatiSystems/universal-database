# WAL-based Change Data Capture (CDC) Streaming
# Phase 23 — Priority 16c
#
# Captures data changes from the WAL and streams them to subscribers
# in real-time.

import json
import logging
import os
import threading
import time
import zlib
from collections import deque
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Callable, Deque, Dict, List, Optional, Set, Tuple

from services.data_plane.core.storage.engines.column_store import durable_io

logger = logging.getLogger(__name__)


class CDCEventType(Enum):
    """Types of CDC events."""
    INSERT = "INSERT"
    UPDATE = "UPDATE"
    DELETE = "DELETE"
    SCHEMA_CHANGE = "SCHEMA_CHANGE"
    CHECKPOINT = "CHECKPOINT"


@dataclass
class CDCEvent:
    """A single change data capture event."""
    lsn: int  # Log Sequence Number
    event_type: CDCEventType
    table: str
    timestamp: float = field(default_factory=time.time)
    old_row: Optional[Dict[str, Any]] = None
    new_row: Optional[Dict[str, Any]] = None
    metadata: Dict[str, Any] = field(default_factory=dict)


class CDCLogCorruptError(Exception):
    """The event log is damaged before its end (valid frames follow a bad one).

    Truncating would silently discard committed events, so the publisher
    refuses to open. Restore the log from a backup or move it aside.
    """


class CDCGapError(Exception):
    """Raised when a consumer's position precedes the oldest retained event.

    Events after ``position`` and up to ``truncated_through`` were dropped by
    retention and can never be delivered. Call ``CDCStreamPublisher.seek``
    to acknowledge the loss and continue.
    """

    def __init__(self, subscription_id: Optional[str], position: int,
                 truncated_through: int):
        self.subscription_id = subscription_id
        self.position = position
        self.truncated_through = truncated_through
        super().__init__(
            f"CDC gap for {subscription_id!r}: position {position} but events "
            f"through LSN {truncated_through} were dropped by retention "
            f"(oldest retained LSN {truncated_through + 1})")


@dataclass
class CDCSubscription:
    """A CDC subscription tracking consumer position.

    ``last_lsn`` is the committed offset (persisted, resumed on reopen);
    ``read_lsn`` is the in-memory read cursor used by ``poll``.
    """
    subscription_id: str
    tables: Set[str]  # Tables to subscribe to (empty = all)
    callback: Optional[Callable[[CDCEvent], None]] = None
    last_lsn: int = 0
    created_at: float = field(default_factory=time.time)
    events_delivered: int = 0
    active: bool = True
    auto_commit: bool = True
    read_lsn: int = 0
    callback_failures: int = 0
    error: Optional[str] = None


class CDCStreamPublisher:
    """Publishes CDC events from WAL entries to subscribers.

    Delivery semantics:
        * ``auto_commit=True`` (default, backward compatible): ``poll``
          commits the offset as it returns events -- AT-MOST-ONCE. A consumer
          crash after ``poll`` loses those events.
        * ``auto_commit=False``: ``poll`` only advances an in-memory read
          cursor; the consumer calls ``ack``/``commit_offset`` after
          processing -- AT-LEAST-ONCE. After a reopen (or ``rewind``) delivery
          resumes after the committed offset.
        * Callbacks are retried ``max_callback_retries`` times; on final
          failure the subscription enters an error state (``error`` set,
          callbacks stop, ``callback_failures`` counted) until
          ``clear_error``. The offset is committed only after success.

    Retention keeps the newest ``max_buffer_size`` events. A consumer whose
    position is older than the oldest retained event gets ``CDCGapError``;
    nothing is skipped silently.

    Args:
        max_buffer_size: Number of events retained (memory and disk).
        data_dir: Optional directory for a CRC-framed event log and
            persisted subscription offsets.
        sync: fsync each append / offset write (data_dir only).
        max_callback_retries: Extra attempts after a callback raises.
        repair: On mid-log corruption, move the damaged suffix to
            ``cdc_events.log.corrupt.<ts>`` and record the lost LSNs
            instead of raising ``CDCLogCorruptError``.
    """

    _LOG = 'cdc_events.log'
    _OFFSETS = 'cdc_offsets.json'

    def __init__(self, max_buffer_size: int = 10000,
                 data_dir: Optional[str] = None, sync: bool = True,
                 max_callback_retries: int = 2, repair: bool = False):
        if max_buffer_size < 1:
            raise ValueError("max_buffer_size must be >= 1")
        self._max_buffer_size = max_buffer_size
        self._buffer: Deque[CDCEvent] = deque()
        self._subscriptions: Dict[str, CDCSubscription] = {}
        self._current_lsn: int = 0
        self._truncated_through: int = 0
        self._lost: List[Tuple[int, int]] = []
        self._repair = repair
        self._lock = threading.RLock()
        self._notify = threading.Condition(self._lock)
        self._data_dir = data_dir
        self._sync = sync
        self._max_callback_retries = max(0, max_callback_retries)
        self._log_file = None
        self._log_records = 0
        self._saved_offsets: Dict[str, Dict[str, Any]] = {}
        self._stats: Dict[str, int] = {
            'events_published': 0,
            'events_delivered': 0,
            'subscriptions_created': 0,
            'events_dropped': 0,
            'callback_failures': 0,
            'gaps_detected': 0,
        }
        if data_dir is not None:
            self._open_dir()

    # -- persistence -------------------------------------------------------

    def _open_dir(self) -> None:
        os.makedirs(self._data_dir, exist_ok=True)
        durable_io.cleanup_tmp(self._data_dir, sync=self._sync)
        meta: Dict[str, Any] = {}
        opath = os.path.join(self._data_dir, self._OFFSETS)
        if os.path.exists(opath):
            with open(opath, 'r', encoding='utf-8') as f:
                meta = json.load(f)
        self._saved_offsets = meta.get('subscriptions', {})
        self._truncated_through = int(meta.get('truncated_through', 0))
        self._current_lsn = int(meta.get('current_lsn', 0))
        self._lost = [(int(x), int(y)) for x, y in meta.get('lost', [])]
        path = os.path.join(self._data_dir, self._LOG)
        records, good_end = durable_io.scan_log(path)
        damage = self._classify_damage(path, records, good_end)
        last_valid = records[-1][0] if records else 0
        changed = False
        if damage is not None and damage[0] == 'mid':
            _, first_bad, next_valid, max_seen = damage
            if not self._repair:
                raise CDCLogCorruptError(
                    f"CDC event log {path!r} is corrupt at byte {good_end} "
                    f"(after LSN {last_valid}): LSN {first_bad} is damaged "
                    f"and intact frames follow (next valid LSN {next_valid});"
                    f" refusing to open because truncating would discard "
                    f"committed events. Reopen with repair=True to move the "
                    f"damaged suffix aside")
            with open(path, 'rb') as fh:
                fh.seek(good_end)
                suffix = fh.read()
            aside = f"{path}.corrupt.{time.time_ns()}"
            durable_io.atomic_write_bytes(aside, suffix, sync=self._sync)
            hi = max(max_seen, self._current_lsn)
            logger.error("CDC log repaired: moved damaged suffix to %s; "
                         "LSNs %d-%d lost", aside, first_bad, hi)
            self._add_lost(first_bad, hi)
            self._current_lsn = hi
            changed = True
        f, records, _ = durable_io.open_log_truncated(path, sync=self._sync)
        self._log_file = f
        self._log_records = len(records)
        for seq, obj in records:
            self._buffer.append(self._decode(seq, obj))
        # Tail loss is derived from the log itself: a torn or bad-CRC final
        # frame is LSN last_valid + 1 (offsets.json is only written on
        # ack/close, so its current_lsn may be stale). Any higher persisted
        # current_lsn widens the range.
        floor = max([last_valid, self._truncated_through]
                    + [h for _l, h in self._lost])
        hi = self._current_lsn
        if damage is not None and damage[0] == 'tail':
            hi = max([hi] + damage[1])
        if hi > floor:
            logger.error("CDC log lost LSNs %d-%d at open", floor + 1, hi)
            self._add_lost(floor + 1, hi)
            changed = True
        # Never reuse an LSN: next = max(log, lost ranges, persisted) + 1.
        self._current_lsn = max([self._current_lsn, hi, last_valid]
                                + [h for _l, h in self._lost])
        if self._buffer:
            self._truncated_through = max(self._truncated_through,
                                          self._buffer[0].lsn - 1)
        elif not self._lost:
            self._truncated_through = max(self._truncated_through,
                                          self._current_lsn)
        for sid, rec in self._saved_offsets.items():
            if int(rec.get('last_lsn', 0)) > self._current_lsn:
                rec['last_lsn'] = self._current_lsn
                changed = True
        self._trim_locked()
        if changed:
            self._save_offsets_locked()

    def _add_lost(self, lo: int, hi: int) -> None:
        if hi >= lo:
            self._lost.append((lo, hi))
            self._lost.sort()

    @staticmethod
    def _classify_damage(path: str, records: List[Any],
                         good_end: int) -> Optional[Tuple]:
        """Classify bytes after the last valid frame.

        Returns:
            None (no damage); ``('tail', lost_lsns)`` for a torn frame or a
            complete final frame with a bad CRC (``lost_lsns`` holds the
            frame's LSN when its header is readable); or
            ``('mid', first_bad, next_valid, max_seen)`` when intact frames
            follow the damage.
        """
        try:
            with open(path, 'rb') as fh:
                data = fh.read()
        except FileNotFoundError:
            return None
        n = len(data)
        if good_end >= n:
            return None
        hdr = durable_io._HDR
        last_seq = records[-1][0] if records else 0
        later: List[int] = []
        pos = good_end + 1
        while pos <= n - hdr.size:
            length, crc, seq = hdr.unpack_from(data, pos)
            end = pos + hdr.size + length
            if seq > last_seq and end <= n and zlib.crc32(
                    durable_io._SEQ.pack(seq) + data[pos + hdr.size:end]) == crc:
                later.append(seq)
                pos = end
                continue
            pos += 1
        if later:
            return ('mid', last_seq + 1, min(later), max(later))
        # LSNs are sequential, so a damaged or torn final frame is exactly
        # LSN last_seq + 1 whether or not its header (which carries the LSN)
        # is readable.
        return ('tail', [last_seq + 1])

    @staticmethod
    def _encode(e: CDCEvent) -> Dict[str, Any]:
        return {'t': e.event_type.value, 'tb': e.table, 'ts': e.timestamp,
                'o': e.old_row, 'n': e.new_row, 'm': e.metadata}

    @staticmethod
    def _decode(seq: int, d: Dict[str, Any]) -> CDCEvent:
        return CDCEvent(lsn=seq, event_type=CDCEventType(d['t']),
                        table=d['tb'], timestamp=d['ts'], old_row=d['o'],
                        new_row=d['n'], metadata=d.get('m') or {})

    def _save_offsets_locked(self) -> None:
        if self._data_dir is None:
            return
        subs = dict(self._saved_offsets)
        for sid, s in self._subscriptions.items():
            subs[sid] = {'last_lsn': s.last_lsn, 'tables': sorted(s.tables)}
        self._saved_offsets = subs
        data = json.dumps({'current_lsn': self._current_lsn,
                           'truncated_through': self._truncated_through,
                           'lost': [list(r) for r in self._lost],
                           'subscriptions': subs}).encode('utf-8')
        durable_io.atomic_write_bytes(
            os.path.join(self._data_dir, self._OFFSETS), data, sync=self._sync)

    def _trim_locked(self) -> None:
        """Enforce retention in memory; compact the log when it doubles."""
        while len(self._buffer) > self._max_buffer_size:
            dropped = self._buffer.popleft()
            self._truncated_through = dropped.lsn
            self._stats['events_dropped'] += 1
        self._lost = [r for r in self._lost if r[1] > self._truncated_through]
        if (self._log_file is not None
                and self._log_records > 2 * self._max_buffer_size):
            # Offsets first so truncated_through is durable before the
            # older events disappear from the log.
            self._save_offsets_locked()
            path = os.path.join(self._data_dir, self._LOG)
            data = b''.join(durable_io.encode_record(e.lsn, self._encode(e))
                            for e in self._buffer)
            self._log_file.close()
            durable_io.atomic_write_bytes(path, data, sync=self._sync)
            self._log_file = open(path, 'ab')
            self._log_records = len(self._buffer)

    def close(self) -> None:
        """Flush offsets and close the event log."""
        with self._lock:
            if self._log_file is not None:
                self._save_offsets_locked()
                self._log_file.close()
                self._log_file = None

    # -- publishing --------------------------------------------------------

    def publish_from_wal(self, wal_entry: Dict[str, Any]) -> CDCEvent:
        """Convert a WAL entry into a CDC event and publish it.

        Args:
            wal_entry: Dict with 'operation' ('insert'/'update'/'delete'),
                'table', and optional 'data'/'old_data'/'new_data'.

        Returns:
            The published CDCEvent.
        """
        op = wal_entry.get('operation', '').upper()
        if op == 'INSERT':
            event_type, old_row = CDCEventType.INSERT, None
            new_row = wal_entry.get('data') or wal_entry.get('new_data')
        elif op == 'UPDATE':
            event_type = CDCEventType.UPDATE
            old_row = wal_entry.get('old_data')
            new_row = wal_entry.get('data') or wal_entry.get('new_data')
        elif op == 'DELETE':
            event_type = CDCEventType.DELETE
            old_row = wal_entry.get('data') or wal_entry.get('old_data')
            new_row = None
        elif op == 'SCHEMA_CHANGE':
            event_type, old_row, new_row = CDCEventType.SCHEMA_CHANGE, None, None
        else:
            event_type, old_row, new_row = CDCEventType.CHECKPOINT, None, None
        return self._publish(event_type, wal_entry.get('table', ''),
                             old_row, new_row, wal_entry.get('metadata', {}))

    def publish_event(self, event_type: CDCEventType, table: str,
                      old_row: Optional[Dict[str, Any]] = None,
                      new_row: Optional[Dict[str, Any]] = None) -> CDCEvent:
        """Directly publish a CDC event.

        Args:
            event_type: Type of change.
            table: Affected table.
            old_row: Previous row state.
            new_row: New row state.

        Returns:
            The published CDCEvent.
        """
        return self._publish(event_type, table, old_row, new_row, {})

    def _publish(self, event_type: CDCEventType, table: str,
                 old_row: Optional[Dict[str, Any]],
                 new_row: Optional[Dict[str, Any]],
                 metadata: Dict[str, Any]) -> CDCEvent:
        # LSN allocation, durable append and buffer append happen under one
        # lock so buffer/log order always equals LSN order.
        with self._notify:
            lsn = self._current_lsn + 1
            event = CDCEvent(lsn=lsn, event_type=event_type, table=table,
                             old_row=old_row, new_row=new_row,
                             metadata=metadata or {})
            if self._log_file is not None:
                durable_io.append_records(
                    self._log_file, [(lsn, self._encode(event))],
                    sync=self._sync)
                self._log_records += 1
            self._current_lsn = lsn
            self._buffer.append(event)
            self._stats['events_published'] += 1
            self._trim_locked()
            self._notify.notify_all()
        self._deliver_to_callbacks(event)
        return event

    # -- subscriptions -----------------------------------------------------

    def subscribe(self, subscription_id: str,
                  tables: Optional[Set[str]] = None,
                  callback: Optional[Callable[[CDCEvent], None]] = None,
                  from_lsn: Optional[int] = None,
                  auto_commit: bool = True) -> CDCSubscription:
        """Create a CDC subscription.

        Args:
            subscription_id: Unique subscription identifier.
            tables: Set of tables to subscribe to (None = all).
            callback: Optional callback invoked on each matching event.
            from_lsn: Start after this LSN. None resumes from the persisted
                committed offset (0 if none).
            auto_commit: True = at-most-once (poll commits); False =
                at-least-once (call ``ack``).

        Returns:
            The created subscription.
        """
        with self._lock:
            saved = self._saved_offsets.get(subscription_id)
            if from_lsn is None:
                from_lsn = int(saved['last_lsn']) if saved else 0
            if tables is None and saved:
                tables = set(saved.get('tables', []))
            sub = CDCSubscription(
                subscription_id=subscription_id,
                tables=set(tables or ()),
                callback=callback,
                last_lsn=from_lsn,
                read_lsn=from_lsn,
                auto_commit=auto_commit,
            )
            self._subscriptions[subscription_id] = sub
            self._stats['subscriptions_created'] += 1
            self._save_offsets_locked()
            return sub

    def unsubscribe(self, subscription_id: str) -> bool:
        """Remove a subscription (and its persisted offset)."""
        with self._lock:
            if subscription_id in self._subscriptions:
                self._subscriptions[subscription_id].active = False
                del self._subscriptions[subscription_id]
                self._saved_offsets.pop(subscription_id, None)
                self._save_offsets_locked()
                return True
            return False

    def ack(self, subscription_id: str, lsn: int) -> int:
        """Commit the offset: every event with LSN <= ``lsn`` is processed.

        Returns:
            The committed offset (monotonic; never moves backwards).

        Raises:
            KeyError: Unknown subscription.
            ValueError: ``lsn`` beyond the highest LSN delivered to this
                subscriber (its read cursor) -- acking it would skip
                undelivered events.
        """
        with self._lock:
            sub = self._subscriptions.get(subscription_id)
            if sub is None:
                raise KeyError(f"Unknown subscription {subscription_id!r}")
            if lsn > sub.read_lsn:
                raise ValueError(
                    f"Cannot ack LSN {lsn} for {subscription_id!r}: highest "
                    f"delivered LSN is {sub.read_lsn}")
            if lsn > sub.last_lsn:
                sub.last_lsn = lsn
                self._save_offsets_locked()
            return sub.last_lsn

    commit_offset = ack

    def rewind(self, subscription_id: str) -> int:
        """Reset the read cursor to the committed offset (redeliver unacked)."""
        with self._lock:
            sub = self._subscriptions[subscription_id]
            sub.read_lsn = sub.last_lsn
            return sub.last_lsn

    def seek(self, subscription_id: str, lsn: int) -> None:
        """Move both cursors to ``lsn`` (e.g. to accept a reported gap)."""
        with self._lock:
            sub = self._subscriptions[subscription_id]
            sub.last_lsn = sub.read_lsn = lsn
            self._save_offsets_locked()

    def clear_error(self, subscription_id: str) -> None:
        """Leave the callback error state; delivery resumes on next publish."""
        with self._lock:
            self._subscriptions[subscription_id].error = None

    # -- consuming ---------------------------------------------------------

    def poll(self, subscription_id: str,
             max_events: int = 100,
             timeout_ms: int = 0) -> List[CDCEvent]:
        """Poll for events after the subscriber's read cursor.

        With ``auto_commit`` the offset is committed (at-most-once);
        otherwise call ``ack`` after processing (at-least-once).

        Raises:
            CDCGapError: Events after the cursor were dropped by retention.
        """
        with self._notify:
            sub = self._subscriptions.get(subscription_id)
            if sub is None:
                return []
            self._check_gap(subscription_id, sub.read_lsn)
            events = self._get_events_since(sub.read_lsn, sub.tables,
                                            max_events)
            if not events and timeout_ms > 0:
                self._notify.wait(timeout=timeout_ms / 1000.0)
                self._check_gap(subscription_id, sub.read_lsn)
                events = self._get_events_since(sub.read_lsn, sub.tables,
                                                max_events)
            if events:
                sub.read_lsn = events[-1].lsn
                sub.events_delivered += len(events)
                self._stats['events_delivered'] += len(events)
                if sub.auto_commit:
                    sub.last_lsn = sub.read_lsn
                    self._save_offsets_locked()
            return events

    def get_events_since(self, lsn: int,
                         tables: Optional[Set[str]] = None,
                         limit: int = 100) -> List[CDCEvent]:
        """Get events after ``lsn`` (exclusive).

        Raises:
            CDCGapError: Events after ``lsn`` were dropped by retention.
        """
        with self._lock:
            self._check_gap(None, lsn)
            return self._get_events_since(lsn, tables or set(), limit)

    def get_current_lsn(self) -> int:
        """Get the current (latest) LSN."""
        with self._lock:
            return self._current_lsn

    def get_oldest_lsn(self) -> int:
        """Oldest LSN still retained (current+1 when nothing retained)."""
        with self._lock:
            return self._truncated_through + 1

    # -- stats -------------------------------------------------------------

    def get_stats(self) -> Dict[str, Any]:
        """Get CDC streaming statistics."""
        with self._lock:
            return {
                **self._stats,
                'current_lsn': self._current_lsn,
                'oldest_lsn': self._truncated_through + 1,
                'buffer_size': len(self._buffer),
                'max_buffer_size': self._max_buffer_size,
                'active_subscriptions': sum(
                    1 for s in self._subscriptions.values() if s.active
                ),
            }

    def get_subscription_info(self, subscription_id: str) -> Optional[Dict[str, Any]]:
        """Get info about a subscription."""
        with self._lock:
            sub = self._subscriptions.get(subscription_id)
            if sub is None:
                return None
            return {
                'subscription_id': sub.subscription_id,
                'tables': list(sub.tables),
                'last_lsn': sub.last_lsn,
                'read_lsn': sub.read_lsn,
                'lag': self._current_lsn - sub.last_lsn,
                'events_delivered': sub.events_delivered,
                'active': sub.active,
                'auto_commit': sub.auto_commit,
                'callback_failures': sub.callback_failures,
                'error': sub.error,
                'created_at': sub.created_at,
            }

    # -- private -----------------------------------------------------------

    def _check_gap(self, subscription_id: Optional[str], lsn: int) -> None:
        if lsn < self._truncated_through:
            self._stats['gaps_detected'] += 1
            raise CDCGapError(subscription_id, lsn, self._truncated_through)
        for lo, hi in self._lost:
            if lo <= lsn + 1 <= hi:
                self._stats['gaps_detected'] += 1
                raise CDCGapError(subscription_id, lsn, hi)

    def _get_events_since(self, lsn: int, tables: Set[str],
                          limit: int) -> List[CDCEvent]:
        """Get events from buffer since lsn (must hold lock)."""
        result = []
        for event in self._buffer:
            if event.lsn <= lsn:
                continue
            if any(lsn < lo <= event.lsn for lo, _hi in self._lost):
                break  # hole: the caller must see CDCGapError first
            if tables and event.table not in tables:
                continue
            result.append(event)
            if len(result) >= limit:
                break
        return result

    def _deliver_to_callbacks(self, event: CDCEvent) -> None:
        """Deliver event to callback subscribers with retry / error state."""
        with self._lock:
            subs = [s for s in self._subscriptions.values()
                    if s.active and s.callback is not None and s.error is None
                    and (not s.tables or event.table in s.tables)]
        for sub in subs:
            last_exc: Optional[BaseException] = None
            for _ in range(self._max_callback_retries + 1):
                try:
                    sub.callback(event)
                    last_exc = None
                    break
                except Exception as exc:  # counted and surfaced below
                    last_exc = exc
                    with self._lock:
                        sub.callback_failures += 1
                        self._stats['callback_failures'] += 1
            with self._lock:
                if last_exc is not None:
                    sub.error = f"LSN {event.lsn}: {last_exc!r}"
                    logger.error("CDC subscription %s entered error state: %s",
                                 sub.subscription_id, sub.error)
                    continue
                sub.events_delivered += 1
                self._stats['events_delivered'] += 1
                # Callbacks may finish out of LSN order; never move either
                # cursor backwards (poll order stays monotonic).
                sub.read_lsn = max(sub.read_lsn, event.lsn)
                if event.lsn > sub.last_lsn:
                    sub.last_lsn = event.lsn
                    self._save_offsets_locked()
