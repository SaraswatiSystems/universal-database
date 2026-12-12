# Storage-side row identities (rids) for the row-store engines.
#
# Every physical row in a row-store table (file, lsm, btree, memory) has a
# random 64-bit rid that the engine keeps OUTSIDE the user row: in the
# storage frame / log record next to the row (persisted atomically with it)
# or in a side map, and strips at the storage boundary, so rids never reach
# select, SQL, indexes, constraints, CSV, CDC, backups or feeds.
#
# The facade's durable txn undo journal records rids, so crash recovery and
# rollback act on exactly the txn's own physical rows (never on value
# equality). A caller that must know a new row's rid before the write (the
# journal is fsynced first) pushes it with :func:`push`; the engine's next
# insert into that table on this thread takes it with :func:`take`.

import os
import threading
from typing import Dict, List, Optional

#: Key under which file/lsm engines keep the rid inside their storage frame.
#: Stripped by every read path; user data may not supply it.
RID_KEY = '__rid__'

_local = threading.local()


def new_rid() -> int:
    """A fresh random non-zero rid (64 random bits masked to 63, so it fits
    signed 64-bit fields such as binary pages' struct 'q')."""
    while True:
        rid = int.from_bytes(os.urandom(8), 'big') & 0x7FFFFFFFFFFFFFFF
        if rid:
            return rid


def _queue() -> Dict[str, List[int]]:
    q = getattr(_local, 'q', None)
    if q is None:
        q = _local.q = {}
    return q


def push(table: str, rids: List[int]) -> None:
    """Queue rids for this thread's next inserts into ``table`` (FIFO)."""
    _queue().setdefault(table, []).extend(rids)


def take(table: str) -> int:
    """The queued rid for this thread's next insert into ``table``, else a new one."""
    q = getattr(_local, 'q', None)
    if q:
        pending = q.get(table)
        if pending:
            rid = pending.pop(0)
            if not pending:
                del q[table]
            return rid
    return new_rid()


def take_pending(table: str) -> Optional[int]:
    """The queued rid for this thread's next insert into ``table``, or None."""
    q = getattr(_local, 'q', None)
    if q:
        pending = q.get(table)
        if pending:
            rid = pending.pop(0)
            if not pending:
                del q[table]
            return rid
    return None


def clear(table: Optional[str] = None) -> None:
    """Drop rids queued on this thread (all tables when ``table`` is None)."""
    q = getattr(_local, 'q', None)
    if q:
        if table is None:
            q.clear()
        else:
            q.pop(table, None)
