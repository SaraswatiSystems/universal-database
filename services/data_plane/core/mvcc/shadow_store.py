"""Shadow version store: MVCC phase 1 (docs/design/MVCC_WIRING.md section 2).

Storage keeps exactly one physical row per rid: the latest written image,
uncommitted ones included. This store keeps the *before-images* of writes
keyed ``(table, rid)`` with the writer that made them and the writer's commit
timestamp, so a snapshot reader can substitute the newest visible image.

One registry owns writer liveness, snapshots and GC (FAILED_ATTEMPTS
"MVCC v2 GC"): a writer is pending from its first :meth:`record` until
:meth:`commit` / :meth:`abort`. :meth:`abort` physically removes the writer's
entries (FAILED_ATTEMPTS "MVCC v1"). GC keys on the writer's COMMIT timestamp,
never on a delete time (FAILED_ATTEMPTS "MVCC GC deleted_ts"), and never
reclaims a pending writer's entry.

In memory only: after a crash the undo journal undoes every pending txn and
no snapshot survives, so the store starts empty.

Callers (the engine) guarantee that :meth:`record` and the storage write it
describes happen under the same per-table latch that snapshot readers hold
while scanning, and that writers of one table are serialized (table X locks),
so a rid's chain is ordered by commit time.
"""

import threading
import time
from typing import Any, Dict, Hashable, Iterable, List, Optional, Tuple

#: Before-image of an insert: the row did not exist.
MISSING = object()

_PENDING = None  # commit ts of a writer that has not committed


class ShadowVersionStore:
    """Before-images of rid-table writes plus writer/snapshot liveness."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._clock = 0
        # table -> rid -> [(writer, before_image | MISSING), ...] oldest first
        self._chains: Dict[str, Dict[int, List[Tuple[Hashable, Any]]]] = {}
        # writer -> commit ts (None while pending)
        self._writers: Dict[Hashable, Optional[int]] = {}
        # writer -> {table: [rid, ...]}
        self._writes: Dict[Hashable, Dict[str, List[int]]] = {}
        # snapshot id -> ts
        self._snaps: Dict[int, int] = {}
        # snapshot id -> time.monotonic() at registration (size/age gauge)
        self._snap_t0: Dict[int, float] = {}
        self._snap_seq = 0
        self.reclaimed = 0

    # -- writers ---------------------------------------------------------
    def record(self, table: str, writer: Hashable,
               pairs: Iterable[Tuple[int, Any]]) -> None:
        """Remember the before-image of each ``(rid, before)`` ``writer`` is about
        to overwrite (``MISSING`` for an insert). Only a writer's first write to a
        rid is kept: later ones would shadow its own original before-image.
        ``before`` must be a private copy (the store never copies it)."""
        with self._lock:
            if self._writers.get(writer, _PENDING) is not _PENDING:
                raise RuntimeError(f"writer {writer!r} already committed")
            self._writers[writer] = _PENDING
            chains = self._chains.setdefault(table, {})
            mine = self._writes.setdefault(writer, {}).setdefault(table, [])
            for rid, before in pairs:
                chain = chains.get(rid)
                if chain is None:
                    chains[rid] = [(writer, before)]
                elif chain[-1][0] != writer:
                    chain.append((writer, before))
                else:
                    continue
                mine.append(rid)

    def is_pending(self, writer: Hashable) -> bool:
        """True while ``writer`` has recorded writes and not committed/aborted."""
        with self._lock:
            return writer in self._writers and self._writers[writer] is _PENDING

    def commit(self, writer: Hashable) -> Optional[int]:
        """Stamp ``writer``'s versions with a fresh commit ts (no-op for an unknown
        writer). Returns the ts. Runs GC when some entry may be reclaimable."""
        with self._lock:
            if writer not in self._writers:
                return None
            self._clock += 1
            ts = self._writers[writer] = self._clock
            self._gc_locked()
            return ts

    def abort(self, writer: Hashable) -> int:
        """Physically remove ``writer``'s entries (call AFTER storage was restored
        to the before-images). Returns the number removed."""
        with self._lock:
            if writer not in self._writers:
                return 0
            del self._writers[writer]
            n = 0
            for table, rids in self._writes.pop(writer, {}).items():
                chains = self._chains.get(table, {})
                for rid in rids:
                    chain = chains.get(rid)
                    if not chain:
                        continue
                    kept = [e for e in chain if e[0] != writer]
                    n += len(chain) - len(kept)
                    if kept:
                        chains[rid] = kept
                    else:
                        del chains[rid]
                if not chains:
                    self._chains.pop(table, None)
            return n

    # -- snapshots -------------------------------------------------------
    def snapshot(self) -> Tuple[int, int]:
        """Register a live snapshot; returns ``(snapshot_id, ts)``. A writer is
        visible to it iff it committed with commit ts <= ts."""
        with self._lock:
            self._snap_seq += 1
            self._snaps[self._snap_seq] = self._clock
            self._snap_t0[self._snap_seq] = time.monotonic()
            return self._snap_seq, self._clock

    def release(self, snap_id: int) -> None:
        """End a snapshot (idempotent) and reclaim what only it needed."""
        with self._lock:
            self._snap_t0.pop(snap_id, None)
            if self._snaps.pop(snap_id, None) is not None:
                self._gc_locked()

    def has_versions(self, table: str) -> bool:
        """True if ``table`` has any shadow entry (fast-path check)."""
        return bool(self._chains.get(table))

    def resolve(self, table: str, ts: int,
                rows: Iterable[Tuple[int, Dict[str, Any]]]) -> List[Dict[str, Any]]:
        """Rows of ``table`` visible at ``ts`` from the current storage image
        ``rows`` (``[(rid, row), ..]``). Returned dicts may be storage rows or
        stored before-images: the caller copies them."""
        with self._lock:
            chains = self._chains.get(table)
            if not chains:
                return [r for _rid, r in rows]
            writers = self._writers
            out = []
            seen = set()
            for rid, row in rows:
                chain = chains.get(rid)
                if chain is None:
                    out.append(row)
                    continue
                seen.add(rid)
                v = self._resolve_chain(chain, row, ts, writers)
                if v is not MISSING:
                    out.append(v)
            for rid, chain in chains.items():  # physically gone, maybe still visible
                if rid not in seen:
                    v = self._resolve_chain(chain, MISSING, ts, writers)
                    if v is not MISSING:
                        out.append(v)
            return out

    @staticmethod
    def _resolve_chain(chain: List[Tuple[Hashable, Any]], cur: Any, ts: int,
                       writers: Dict[Hashable, Optional[int]]) -> Any:
        for writer, before in reversed(chain):
            cts = writers.get(writer, _PENDING)
            if cts is not _PENDING and cts <= ts:
                return cur
            cur = before
        return cur

    # -- GC --------------------------------------------------------------
    def gc(self) -> int:
        """Reclaim entries no live snapshot needs; returns the number removed."""
        with self._lock:
            return self._gc_locked()

    def _gc_locked(self) -> int:
        horizon = min(self._snaps.values()) if self._snaps else None
        done = [w for w, cts in self._writers.items()
                if cts is not _PENDING and (horizon is None or cts <= horizon)]
        n = 0
        for w in done:
            # Visible to every live (and future) snapshot: resolution stops at
            # it, so its entry is never consulted again.
            del self._writers[w]
            for table, rids in self._writes.pop(w, {}).items():
                chains = self._chains.get(table, {})
                for rid in rids:
                    chain = chains.get(rid)
                    if not chain:
                        continue
                    kept = [e for e in chain if e[0] != w]
                    n += len(chain) - len(kept)
                    if kept:
                        chains[rid] = kept
                    else:
                        del chains[rid]
                if not chains:
                    self._chains.pop(table, None)
        self.reclaimed += n
        return n

    def clear_table(self, table: str) -> None:
        """Forget ``table``'s entries (DROP TABLE)."""
        with self._lock:
            self._chains.pop(table, None)
            for tables in self._writes.values():
                tables.pop(table, None)

    def stats(self) -> Dict[str, Any]:
        """Gauge: entries, pending/committed writers, live snapshots, and the
        store size a long-running snapshot pins (``writers``,
        ``oldest_snapshot_age_s``: seconds, 0.0 with no live snapshot)."""
        with self._lock:
            oldest = min(self._snap_t0.values()) if self._snap_t0 else None
            return {
                'writers': len(self._writers),
                'oldest_snapshot_age_s': (time.monotonic() - oldest) if oldest is not None else 0.0,
                'entries': sum(len(c) for t in self._chains.values() for c in t.values()),
                'tables': len(self._chains),
                'pending_writers': sum(1 for v in self._writers.values() if v is _PENDING),
                'committed_retained': sum(1 for v in self._writers.values()
                                          if v is not _PENDING),
                'live_snapshots': len(self._snaps),
                'reclaimed': self.reclaimed,
            }
