"""Auth-failure lockout (NET-6).

In-memory, thread-safe failure tracker keyed by username and by client IP.
After ``max_user_failures`` (or ``max_ip_failures``) failures within
``window`` seconds the key is locked for a cooldown that doubles on each
successive lockout (``base_cooldown`` .. ``max_cooldown``). A successful auth
resets the username key. Unknown usernames are tracked exactly like known
ones. Both maps are bounded (``max_entries`` each, oldest evicted) so random
usernames cannot exhaust memory. The handler answers a locked attempt with
the normal "Invalid credentials" failure, so the lockout is no oracle.
"""

import heapq
import itertools
import logging
import threading
import time
from collections import OrderedDict
from typing import Callable, Optional

logger = logging.getLogger(__name__)


class _Entry:
    __slots__ = ("failures", "first", "locked_until", "level", "seq")

    def __init__(self, now: float) -> None:
        self.seq = 0
        self.failures = 0
        self.first = now
        self.locked_until = 0.0
        self.level = 0


class AuthFailureLimiter:
    """Per-user and per-IP consecutive-failure lockout."""

    def __init__(self, max_user_failures: int = 5, max_ip_failures: int = 20,
                 window: float = 900.0, base_cooldown: float = 30.0,
                 max_cooldown: float = 900.0, max_entries: int = 10000,
                 clock: Optional[Callable[[], float]] = None) -> None:
        if min(max_user_failures, max_ip_failures, max_entries) < 1:
            raise ValueError("limiter thresholds and max_entries must be >= 1")
        if window <= 0 or base_cooldown <= 0 or max_cooldown < base_cooldown:
            raise ValueError("invalid limiter window/cooldown")
        self.max_user_failures = max_user_failures
        self.max_ip_failures = max_ip_failures
        self.window = window
        self.base_cooldown = base_cooldown
        self.max_cooldown = max_cooldown
        self.max_entries = max_entries
        self._clock = clock or time.monotonic
        self._lock = threading.Lock()
        self._users: "OrderedDict[str, _Entry]" = OrderedDict()
        self._ips: "OrderedDict[str, _Entry]" = OrderedDict()
        # Eviction indexes, per table (lazy deletion, O(log n) per op):
        # LRU heap of (touch seq, key, entry) and lock heap of
        # (locked_until, seq, key, entry). A heap item is live only while
        # the table still maps key -> that entry and the field matches.
        self._seq = itertools.count()
        self._lru = {id(self._users): [], id(self._ips): []}
        self._lockq = {id(self._users): [], id(self._ips): []}

    def __len__(self) -> int:
        with self._lock:
            return len(self._users) + len(self._ips)

    def is_locked(self, user: Optional[str], ip: Optional[str]) -> bool:
        """True when either the user key or the IP key is in cooldown."""
        now = self._clock()
        with self._lock:
            for table, key in ((self._users, user), (self._ips, ip)):
                e = table.get(key) if key is not None else None
                if e is not None and e.locked_until > now:
                    return True
        return False

    def record_failure(self, user: Optional[str], ip: Optional[str]) -> None:
        """Count one failed attempt against both keys."""
        now = self._clock()
        with self._lock:
            if user is not None:
                self._bump(self._users, "user", user, self.max_user_failures, now)
            if ip is not None:
                self._bump(self._ips, "ip", ip, self.max_ip_failures, now)

    def record_success(self, user: Optional[str]) -> None:
        """Reset the username key (the IP key keeps its count)."""
        with self._lock:
            self._users.pop(user, None)

    def _touch(self, table: "OrderedDict[str, _Entry]", key: str, e: _Entry) -> None:
        e.seq = next(self._seq)
        lru = self._lru[id(table)]
        heapq.heappush(lru, (e.seq, key, e))
        if len(lru) > 2 * len(table) + 64:
            # Compact stale items; amortised O(1) per touch.
            lru[:] = [it for it in lru if table.get(it[1]) is it[2] and it[2].seq == it[0]]
            heapq.heapify(lru)
            lq = self._lockq[id(table)]
            lq[:] = [it for it in lq if table.get(it[2]) is it[3]
                     and it[3].locked_until == it[0]]
            heapq.heapify(lq)

    def _evict_one(self, table: "OrderedDict[str, _Entry]", key: str, now: float) -> bool:
        """Evict one entry other than ``key``; False if every other entry is
        locked and the table is still under the 4x hard ceiling."""
        lru, lq = self._lru[id(table)], self._lockq[id(table)]
        # Locks that have expired become evictable again in touch order.
        while lq and lq[0][0] <= now:
            lu, _, k, e = heapq.heappop(lq)
            if table.get(k) is e and e.locked_until == lu:
                heapq.heappush(lru, (e.seq, k, e))
        skipped = []
        victim = None
        while lru:
            item = heapq.heappop(lru)
            seq, k, e = item
            if table.get(k) is not e or e.seq != seq:
                continue  # stale
            if e.locked_until > now:
                continue  # re-queued from the lock heap when it expires
            if k == key:
                skipped.append(item)
                continue
            victim = k
            break
        for item in skipped:
            heapq.heappush(lru, item)
        if victim is None:
            if len(table) <= self.max_entries * 4:
                return False
            # Every entry is locked: drop the lock that expires soonest
            # (never the current key).
            skipped = []
            while lq:
                item = heapq.heappop(lq)
                lu, _, k, e = item
                if table.get(k) is not e or e.locked_until != lu:
                    continue
                if k == key:
                    skipped.append(item)
                    continue
                victim = k
                break
            for item in skipped:
                heapq.heappush(lq, item)
            if victim is None:
                return False
        del table[victim]
        return True

    def _bump(self, table: "OrderedDict[str, _Entry]", kind: str, key: str,
              limit: int, now: float) -> None:
        e = table.get(key)
        if e is None:
            e = _Entry(now)
            table[key] = e
            self._touch(table, key, e)
            # Evict the oldest *unlocked* entry first so a username flood
            # cannot push a locked victim out and silently unlock it.
            while len(table) > self.max_entries:
                if not self._evict_one(table, key, now):
                    break
        else:
            table.move_to_end(key)
            self._touch(table, key, e)
        if e.locked_until > now:
            return  # attempts during cooldown neither extend nor escalate it
        if now - e.first > self.window:
            e.failures, e.first = 0, now
        e.failures += 1
        if e.failures >= limit:
            cooldown = min(self.max_cooldown, self.base_cooldown * (2 ** e.level))
            e.level += 1
            e.locked_until = now + cooldown
            heapq.heappush(self._lockq[id(table)],
                           (e.locked_until, next(self._seq), key, e))
            e.failures, e.first = 0, now
            # No password material: only key type, key and cooldown.
            logger.warning("auth lockout: %s=%r locked for %.0fs after %d failures",
                           kind, key[:128], cooldown, limit)
