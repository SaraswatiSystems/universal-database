"""Copy-on-write pager (TODO.md Priority 0b step 3, phase P1 + P3 commit + P4 freelist).

One file, ``<dir>/data.cow``, of fixed PAGE_SIZE (4 KiB) pages:

    page 0  meta A ┐ the live meta is the VALID one (magic + crc32) with the higher txn_id;
    page 1  meta B ┘ a commit writes the OTHER one (index = new_txn % 2) — LMDB double-meta.
    page 2… data / freelist pages. A reachable page is never overwritten.

Meta layout (little-endian, then zero padding):
    magic  8s  b"COWPAGE1"
    ver    I   1 (old files, read-only compatible) or 2 (written now)
    txn    Q   last committed transaction id
    root   Q   root page number of the caller's structure (0 = none)
    free   Q   first freelist page (0 = empty)
    pages  Q   page_count (file length in pages that the committed state uses)
  v2 only:
    nchk   I   number of page numbers that follow (0 = data was synced before this meta: nothing to verify)
    dcrc   I   crc32 over (pgno u64 || 4 KiB page image) of those pages, in ascending pgno order
    pgno   Q * nchk   every page this commit wrote
    crc    I   crc32 of every field above

Commit protocol (``WriteTxn.commit``). ONE-SYNC path (every txn writing <= MAX_CHECKED pages, i.e. every
single put): each step is followed by an optional fault-injection point:
    1 pwrite every new page (caller pages + the rewritten freelist)   -> "after_pwrite"
    2 pwrite the alternate meta page, carrying dcrc + the page list    -> "after_meta_write"
    3 fdatasync(data file)                                             -> "after_meta_sync"
    4 publish the new meta in memory
Large txns (> MAX_CHECKED pages) use the TWO-SYNC path: pwrite pages, fdatasync ("after_data_sync"),
pwrite meta with nchk=0, fdatasync — the meta is then only reachable on disk after its data is durable.

Why one sync is crash-safe (power loss may persist any subset of the un-synced writes, in any order, and
may tear a page):
  * Open picks the valid meta (magic + crc) with the highest txn whose listed pages re-checksum to dcrc;
    a torn/lost meta fails crc, a meta that reached disk before its data fails dcrc -> the other meta wins.
  * The fallback state (txn T-1) is intact: its meta + pages were made durable by T-1's own fdatasync,
    and txn T only overwrites pages that were FREE in T-1 (freed by a commit <= T-1, so reachable only in
    states < T-1). T never touches T-1's meta slot (it writes slot T % 2).
  * Only the newest txn can be un-durable: commit returns after its fdatasync, and open fdatasyncs the
    file once after choosing a meta, so a state accepted from the page cache after a process crash is made
    durable before txn T+1 may reuse pages that T-1 still referenced.
Process death without power loss keeps everything written, so a crash after step 2 opens the new state.

Exclusive open: ``<dir>/data.cow.lock`` is flock(LOCK_EX | LOCK_NB)-ed for the pager's lifetime. A second
Pager/CowTree on the same directory — another process or this one — raises ``CowLocked`` instead of two
writers corrupting each other. The lock dies with the fd (close or process exit); the file itself stays.

close() with held snapshots: every snapshot is invalidated; any later read on it raises CowError (it never
returns pages that a reopened instance may already have reused).

Freelist (copy-on-write too): a chain of pages, each ``b"FREE" | count u32 | next u64`` then ``count`` entries
``(pgno u64, freed_txn u64)``. A page freed by commit T was reachable in every state < T, so it is REUSABLE only
when T <= the oldest held snapshot's txn (or T <= the committed txn when no snapshot is held). The previous
freelist pages are themselves freed by every commit, tagged FL_BIT|T: snapshots never read freelist pages, so
those are reusable as soon as T is committed. Nothing leaks. Cost note (P1): each commit rewrites the whole
freelist — O(free entries); a per-txn free B-tree (LMDB's FREE_DBI) is the P2 refinement.

Reads go through an mmap (ACCESS_READ) that is remapped only when the file grows; old map objects are not
closed explicitly, so a reader holding a view keeps a valid mapping. One writer at a time (a lock); readers
never take it. Fault injection: pass ``fault=callable(step)`` or set ``SOV_COW_FAULT=<step>`` to ``os._exit(77)``
right after that step (tests use a child process).
"""
from __future__ import annotations

import fcntl
import mmap
import os
import struct
import threading
import zlib
from typing import Callable, Dict, Iterable, List, Optional, Tuple

from ..engines.column_store.durable_io import fsync_dir

PAGE_SIZE = 4096
MAGIC = b"COWPAGE1"
_META = struct.Struct("<8sIQQQQ")
_CRC = struct.Struct("<I")
_FREE_HDR = struct.Struct("<4sIQ")
_FREE_ENT = struct.Struct("<QQ")
FREE_MAGIC = b"FREE"
FREE_PER_PAGE = (PAGE_SIZE - _FREE_HDR.size) // _FREE_ENT.size
FIRST_DATA_PAGE = 2
# Tag bit: a page that held the FREELIST (not data). Snapshot readers never read freelist pages, so such a
# page only has to survive until the commit that freed it is durable — reusable once its txn <= committed,
# whatever snapshots are held. Without this, a held snapshot made every commit's old freelist pages pile up
# (quadratic freelist growth).
FL_BIT = 1 << 63
STEPS = ("after_pwrite", "after_meta_write", "after_meta_sync")                 # one-sync commit
STEPS_TWO_SYNC = ("after_pwrite", "after_data_sync", "after_meta_write", "after_meta_sync")
VERSION_V1 = 1
VERSION = 2
_META2 = struct.Struct("<II")
MAX_CHECKED = (PAGE_SIZE - _META.size - _META2.size - _CRC.size) // 8   # pages verifiable from one meta
LOCK_NAME = "data.cow.lock"


class CowError(Exception):
    """Misuse of the pager (bad page number, writing a reachable page, …)."""


class CorruptMeta(CowError):
    """Neither meta page is valid."""


class CowLocked(CowError):
    """Another Pager (this or another process) already has the directory open."""


def page_crc(items) -> int:
    """crc32 over (pgno u64 || full page image) for (pgno, image) pairs in ascending pgno order."""
    c = 0
    for pg, img in items:
        c = zlib.crc32(img, zlib.crc32(struct.pack("<Q", pg), c))
    return c & 0xFFFFFFFF


class Meta:
    __slots__ = ("txn", "root", "free", "pages", "checked", "dcrc")

    def __init__(self, txn: int, root: int, free: int, pages: int,
                 checked: Tuple[int, ...] = (), dcrc: int = 0):
        self.txn, self.root, self.free, self.pages = txn, root, free, pages
        self.checked, self.dcrc = tuple(checked), dcrc      # pages to verify on open (one-sync commit)

    def encode(self) -> bytes:
        if len(self.checked) > MAX_CHECKED:
            raise CowError("too many checked pages for one meta")
        body = (_META.pack(MAGIC, VERSION, self.txn, self.root, self.free, self.pages)
                + _META2.pack(len(self.checked), self.dcrc)
                + struct.pack(f"<{len(self.checked)}Q", *self.checked))
        raw = body + _CRC.pack(zlib.crc32(body) & 0xFFFFFFFF)
        return raw + b"\0" * (PAGE_SIZE - len(raw))

    @classmethod
    def decode(cls, raw: bytes) -> Optional["Meta"]:
        if len(raw) < _META.size + _CRC.size:
            return None
        magic, ver, txn, root, free, pages = _META.unpack_from(raw, 0)
        if magic != MAGIC or pages < FIRST_DATA_PAGE:
            return None
        if ver == VERSION_V1:
            end, checked, dcrc = _META.size, (), 0
        elif ver == VERSION:
            n, dcrc = _META2.unpack_from(raw, _META.size)
            if n > MAX_CHECKED:
                return None
            end = _META.size + _META2.size + 8 * n
            checked = struct.unpack_from(f"<{n}Q", raw, _META.size + _META2.size)
        else:
            return None
        (crc,) = _CRC.unpack_from(raw, end)
        if zlib.crc32(raw[:end]) & 0xFFFFFFFF != crc:
            return None
        return cls(txn, root, free, pages, checked, dcrc)

    def __repr__(self) -> str:
        return f"Meta(txn={self.txn}, root={self.root}, free={self.free}, pages={self.pages})"


class Snapshot:
    """A held, consistent view: the root as of ``txn``. Its pages stay valid until ``release()``."""

    def __init__(self, pager: "Pager", meta: Meta):
        self._pager, self.txn, self.root, self.page_count = pager, meta.txn, meta.root, meta.pages
        self._released = False

    def check(self) -> None:
        """Raise CowError unless this snapshot is still readable (not released, pager not closed)."""
        if self._released:
            raise CowError("snapshot released" + (" (pager closed)" if self._pager._closed else ""))

    def read(self, pgno: int) -> bytes:
        self.check()
        if not FIRST_DATA_PAGE <= pgno < self.page_count:
            raise CowError(f"page {pgno} outside snapshot (pages={self.page_count})")
        data = self._pager._read(pgno)
        self.check()       # close() may have run concurrently: never hand out bytes read after it
        return data

    def release(self) -> None:
        if not self._released:
            self._released = True
            self._pager._release(self)

    def __enter__(self) -> "Snapshot":
        return self

    def __exit__(self, *exc) -> None:
        self.release()


class Pager:
    def __init__(self, directory: str, fault: Optional[Callable[[str], None]] = None):
        self.dir = directory
        self.path = os.path.join(directory, "data.cow")
        self._fault = fault
        self._env_fault = os.environ.get("SOV_COW_FAULT", "")
        self._wlock = threading.Lock()
        self._rlock = threading.Lock()          # snapshot table + mmap swap
        self._readers: Dict[int, int] = {}      # id(snapshot) -> txn
        self._snaps: Dict[int, Snapshot] = {}   # id(snapshot) -> snapshot (invalidated by close)
        self._closed = True                     # until fully open
        os.makedirs(directory, exist_ok=True)
        self._lock_fd = os.open(os.path.join(directory, LOCK_NAME), os.O_RDWR | os.O_CREAT, 0o644)
        try:
            fcntl.flock(self._lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            os.close(self._lock_fd)
            raise CowLocked(f"{directory}: already open by another Pager/CowTree (lock {LOCK_NAME} held)") from None
        self._fd = -1
        try:
            new = not os.path.exists(self.path)
            self._fd = os.open(self.path, os.O_RDWR | os.O_CREAT, 0o644)
            if new or os.fstat(self._fd).st_size < 2 * PAGE_SIZE:
                self._format()
            self._map: Optional[mmap.mmap] = None
            self._mapped_pages = 0
            self.meta = self._load_meta()
            os.fdatasync(self._fd)              # the chosen state is durable before any commit reuses pages
            self._free: List[Tuple[int, int]] = self._load_freelist(self.meta)
        except BaseException:
            if self._fd >= 0:
                os.close(self._fd)
            os.close(self._lock_fd)             # releases the flock
            raise
        self._closed = False

    # ------------------------------------------------------------------ setup
    def _format(self) -> None:
        os.ftruncate(self._fd, 0)
        os.pwrite(self._fd, Meta(0, 0, 0, FIRST_DATA_PAGE).encode(), 0)
        os.pwrite(self._fd, b"\0" * PAGE_SIZE, PAGE_SIZE)            # meta B: invalid until first commit
        os.fsync(self._fd)
        fsync_dir(self.dir)

    def _load_meta(self) -> Meta:
        a = Meta.decode(os.pread(self._fd, PAGE_SIZE, 0))
        b = Meta.decode(os.pread(self._fd, PAGE_SIZE, PAGE_SIZE))
        cands = sorted((m for m in (a, b) if m is not None), key=lambda m: m.txn, reverse=True)
        if not cands:
            raise CorruptMeta(f"{self.path}: both meta pages invalid")
        for m in cands:
            if self._pages_durable(m):
                return m
        raise CorruptMeta(f"{self.path}: no meta whose pages verify")

    def _pages_durable(self, m: Meta) -> bool:
        """A one-sync meta is trusted only if every page it wrote re-checksums to its dcrc."""
        if not m.checked:
            return True
        size = os.fstat(self._fd).st_size
        if size < m.pages * PAGE_SIZE:
            return False
        return page_crc((pg, os.pread(self._fd, PAGE_SIZE, pg * PAGE_SIZE)) for pg in m.checked) == m.dcrc

    def _load_freelist(self, meta: Meta) -> List[Tuple[int, int]]:
        out: List[Tuple[int, int]] = []
        pg, seen = meta.free, set()
        while pg:
            if pg in seen or not FIRST_DATA_PAGE <= pg < meta.pages:
                raise CowError(f"freelist chain broken at page {pg}")
            seen.add(pg)
            raw = os.pread(self._fd, PAGE_SIZE, pg * PAGE_SIZE)
            magic, count, nxt = _FREE_HDR.unpack_from(raw, 0)
            if magic != FREE_MAGIC or count > FREE_PER_PAGE:
                raise CowError(f"bad freelist page {pg}")
            vals = struct.unpack_from(f"<{2 * count}Q", raw, _FREE_HDR.size)
            out.extend(zip(vals[0::2], vals[1::2]))
            pg = nxt
        return out

    def _freelist_pages(self, meta: Meta) -> List[int]:
        pages, pg = [], meta.free
        while pg:
            pages.append(pg)
            raw = os.pread(self._fd, PAGE_SIZE, pg * PAGE_SIZE)
            pg = _FREE_HDR.unpack_from(raw, 0)[2]
        return pages

    # ------------------------------------------------------------------ reads
    def _ensure_map(self, pages: int) -> mmap.mmap:
        with self._rlock:
            if self._closed:
                raise CowError("pager closed")
            if self._map is None or self._mapped_pages < pages:
                size = os.fstat(self._fd).st_size
                want = max(pages * PAGE_SIZE, size)
                if size < want:
                    raise CowError("file shorter than committed page_count")
                # Do not close the old map: readers may still hold views into it.
                self._map = mmap.mmap(self._fd, want, access=mmap.ACCESS_READ)
                self._mapped_pages = want // PAGE_SIZE
            return self._map

    def _read(self, pgno: int) -> bytes:
        m = self._ensure_map(pgno + 1)
        off = pgno * PAGE_SIZE
        return m[off:off + PAGE_SIZE]

    def read(self, pgno: int) -> bytes:
        """Read a page of the CURRENT committed state."""
        if self._closed:
            raise CowError("pager closed")
        if not FIRST_DATA_PAGE <= pgno < self.meta.pages:
            raise CowError(f"page {pgno} out of range (pages={self.meta.pages})")
        return self._read(pgno)

    @property
    def root(self) -> int:
        return self.meta.root

    # -------------------------------------------------------------- snapshots
    def snapshot(self) -> Snapshot:
        with self._rlock:
            if self._closed:
                raise CowError("pager closed")
            snap = Snapshot(self, self.meta)
            self._readers[id(snap)] = snap.txn
            self._snaps[id(snap)] = snap
            return snap

    def _release(self, snap: Snapshot) -> None:
        with self._rlock:
            self._readers.pop(id(snap), None)
            self._snaps.pop(id(snap), None)

    @property
    def held_snapshots(self) -> int:
        with self._rlock:
            return len(self._snaps)

    def _reuse_bound(self) -> int:
        with self._rlock:
            return min(self._readers.values()) if self._readers else self.meta.txn

    def free_entries(self) -> List[Tuple[int, int]]:
        return list(self._free)

    # ----------------------------------------------------------------- writes
    def begin(self) -> "WriteTxn":
        if self._closed:
            raise CowError("pager closed")
        self._wlock.acquire()
        if self._closed:
            self._wlock.release()
            raise CowError("pager closed")
        return WriteTxn(self)

    def _step(self, name: str) -> None:
        if self._fault is not None:
            self._fault(name)
        if self._env_fault == name:
            os._exit(77)

    def close(self) -> None:
        """Close the file and drop the directory lock. Held snapshots are INVALIDATED: a later read on one
        raises CowError (after close, a reopened instance may reuse the pages it referenced)."""
        if self._closed:
            return
        acquired = self._wlock.acquire(timeout=30)       # don't close under a committing writer
        try:
            with self._rlock:
                self._closed = True
                for snap in self._snaps.values():
                    snap._released = True
                self._snaps.clear()
                self._readers.clear()
                self._map = None                          # old map objects are dropped with their views
                self._mapped_pages = 0
            os.close(self._fd)
            os.close(self._lock_fd)                       # releases the flock
        finally:
            if acquired:
                self._wlock.release()

    def __enter__(self) -> "Pager":
        return self

    def __exit__(self, *exc) -> None:
        self.close()


class WriteTxn:
    """The single write transaction. Allocate pages, write ONLY those, free old ones, set the root, commit."""

    def __init__(self, pager: Pager):
        self.p = pager
        self.base = pager.meta
        self.txn = self.base.txn + 1
        self._page_count = self.base.pages
        bound, committed = pager._reuse_bound(), self.base.txn

        def reusable(tag: int) -> bool:
            return (tag & ~FL_BIT) <= committed if tag & FL_BIT else tag <= bound

        self._free_avail = sorted(e for e in pager._free if reusable(e[1]))
        self._free_held = [e for e in pager._free if not reusable(e[1])]
        self._writes: Dict[int, bytes] = {}
        self._freed: List[int] = []
        self._root = self.base.root
        self._done = False

    def alloc(self) -> int:
        self._check()
        if self._free_avail:
            pg = self._free_avail.pop(0)[0]
        else:
            pg = self._page_count
            self._page_count += 1
        self._writes[pg] = b""
        return pg

    def write(self, pgno: int, data: bytes) -> None:
        self._check()
        if pgno not in self._writes:
            raise CowError(f"page {pgno} was not allocated in this transaction (reachable pages are immutable)")
        if len(data) > PAGE_SIZE:
            raise CowError(f"payload {len(data)} > page size {PAGE_SIZE}")
        self._writes[pgno] = bytes(data)

    def free(self, pgno: int) -> None:
        """Release a page reachable in the base state; reusable once no snapshot can see it."""
        self._check()
        if pgno in self._writes:                      # allocated and dropped in the same txn
            del self._writes[pgno]
            self._free_avail.append((pgno, 0))
            self._free_avail.sort()
            return
        if not FIRST_DATA_PAGE <= pgno < self.base.pages:
            raise CowError(f"cannot free page {pgno}")
        self._freed.append(pgno)

    def set_root(self, pgno: int) -> None:
        self._check()
        self._root = pgno

    def pending(self, pgno: int) -> Optional[bytes]:
        """Bytes written to ``pgno`` in this txn (b"" if allocated but not yet written), or None."""
        return self._writes.get(pgno)

    def read(self, pgno: int) -> bytes:
        """Read as this txn sees it: its own (unpadded) pending bytes, else the base committed page."""
        self._check()
        data = self._writes.get(pgno)
        if data is not None:
            return data
        if not FIRST_DATA_PAGE <= pgno < self.base.pages:
            raise CowError(f"page {pgno} out of range (pages={self.base.pages})")
        return self.p._read(pgno)

    def abort(self) -> None:
        if not self._done:
            self._done = True
            self.p._wlock.release()

    def commit(self) -> Meta:
        self._check()
        p = self.p
        try:
            # Freelist = still-free entries + newly freed + the old freelist pages, all COW.
            old_fl = p._freelist_pages(self.base)
            new_free_tail = ([(pg, self.txn) for pg in self._freed]
                             + [(pg, self.txn | FL_BIT) for pg in old_fl])
            fl_pages: List[int] = []
            while True:
                # Allocating a freelist page may consume a reusable entry, so recompute until stable.
                # (A trailing freelist page may end up partly or fully empty; it is still chained and
                # freed by the next commit, so nothing leaks.)
                entries = sorted(self._free_avail) + self._free_held + new_free_tail
                need = (len(entries) + FREE_PER_PAGE - 1) // FREE_PER_PAGE
                if len(fl_pages) >= need:
                    break
                fl_pages.append(self.alloc())
            for i, pg in enumerate(fl_pages):
                chunk = entries[i * FREE_PER_PAGE:(i + 1) * FREE_PER_PAGE]
                nxt = fl_pages[i + 1] if i + 1 < len(fl_pages) else 0
                flat = [v for e in chunk for v in e]
                raw = _FREE_HDR.pack(FREE_MAGIC, len(chunk), nxt) + struct.pack(f"<{len(flat)}Q", *flat)
                self._writes[pg] = raw
            fd = p._fd
            order = sorted(self._writes)
            images = [(pg, self._writes[pg] + b"\0" * (PAGE_SIZE - len(self._writes[pg]))) for pg in order]
            one_sync = len(images) <= MAX_CHECKED
            if one_sync:
                new_meta = Meta(self.txn, self._root, fl_pages[0] if fl_pages else 0, self._page_count,
                                order, page_crc(images))
            else:
                new_meta = Meta(self.txn, self._root, fl_pages[0] if fl_pages else 0, self._page_count)

            # 1 pwrite pages
            for pg, img in images:
                os.pwrite(fd, img, pg * PAGE_SIZE)
            if os.fstat(fd).st_size < self._page_count * PAGE_SIZE:
                os.ftruncate(fd, self._page_count * PAGE_SIZE)
            p._step("after_pwrite")
            if not one_sync:
                # large txn: data durable before a meta that references it (meta has nothing to verify)
                os.fdatasync(fd)
                p._step("after_data_sync")
            # 2 alternate meta
            os.pwrite(fd, new_meta.encode(), (self.txn % 2) * PAGE_SIZE)
            p._step("after_meta_write")
            # 3 one fdatasync covers pages + meta (open verifies dcrc, so a meta without its pages is rejected)
            os.fdatasync(fd)
            p._step("after_meta_sync")
            # 4 publish
            with p._rlock:
                p.meta = new_meta
            p._free = entries
            self._done = True
            return new_meta
        finally:
            if not self._done:
                self._done = True
            p._wlock.release()

    def _check(self) -> None:
        if self._done:
            raise CowError("transaction finished")
