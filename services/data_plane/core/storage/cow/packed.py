"""PackedPager: compressed 512 B-sector extents under the COW pager (format v3). OPT-IN, default OFF.

Enabled only by ``CowTree(dir, compress="zstd1")`` or ``SOV_COW_COMPRESS=zstd1`` for a NEW directory.
With the flag off, new and v1/v2 directories use the unchanged ``pager.Pager`` (format v2); an
existing v3 directory always opens here. Codec: zstd level 1 (needs the ``zstandard`` package; when
it is missing this module refuses with CowError, never falls back to another format).

Logical 4 KiB pgnos (what the tree sees) map to physical extents through a COW radix page-map reached
only from meta v3. dcrc (blake2b, not CRC32: see ext_dcrc) covers the physical bytes of every extent
a commit wrote; every extent also carries its own ecrc, checked BEFORE a bounded decompress (output
capped at one page). Allocation is 4 KiB-block granular and the file stays 4 KiB aligned, so a commit
never writes into a block that holds a sector live in its fallback state (K12e3 c4/c5 findings).
Ported from the K12e3 c5 prototype (ai_platform memory/campaign_k12e3_db_pages.md).
"""
from __future__ import annotations

import fcntl
import hashlib
import mmap
import os
import struct
import threading
import zlib
from typing import Callable, Dict, List, Optional, Tuple

from .pager import (PAGE_SIZE, MAGIC, CowError, CorruptMeta, CowLocked, LOCK_NAME, FL_BIT, _META, _CRC,
                    fsync_dir)
from . import pager as _plain

SECTOR = 512
BASE = 2 * PAGE_SIZE
VERSION3 = 3
FIRST_DATA_PAGE = 2
_M3 = struct.Struct("<IBBHQII")            # map_root height codec rsv sectors_used nchk dcrc
_CHK = struct.Struct("<IHH")               # sector nsec kind
MAX_CHECKED3 = (PAGE_SIZE - _META.size - _M3.size - _CRC.size) // 8     # 503
_EXH = struct.Struct("<2sBBHHI")           # magic codec nsec clen rsv ecrc  (12 B)
EXT_MAGIC = b"PZ"
NODE_NSEC = PAGE_SIZE // SECTOR            # 8
FANOUT = 511
_ENT = struct.Struct("<IBBH")              # sector nsec codec clen
_FLH = struct.Struct("<4sII")              # magic count next_sector
_FLE = struct.Struct("<QQ")
FL_PER = (PAGE_SIZE - _FLH.size - 4) // _FLE.size    # 255
SEC_BIT = 1 << 62
KIND_DATA, KIND_MAP, KIND_FREE = 0, 1, 2
CODECS = {"raw": 0, "zstd1": 2}       # ids 1 (zlib1) and 3 (lz4) were prototype-only
STEPS = _plain.STEPS
STEPS_TWO_SYNC = _plain.STEPS_TWO_SYNC

# --- mutant switches (tests only) -----------------------------------------------------------------
MUT_DURABLE_TRUE = False      # M1
MUT_DCRC_HEADER_ONLY = False  # M2 (dcrc does not cover the full physical extent)
MUT_REUSE_PLUS1 = False       # M3 (c3, gross: hands out one freed run many times; kept for the record)
MUT_REUSE_FALLBACK = False    # M3 (c4): reuse, correctly consumed, sectors freed by the IN-FLIGHT txn
                              # (live in the fallback state T, dead in T+1). Breaks ONLY the fallback.
MUT_SKIP_ECRC = False         # M4
MUT_SHARE_BLOCK = False       # M6 (c5): pre-H1c sector-granular allocator (shares 4 KiB blocks across txns)
MUT_REUSE_SOURCE = False      # M7 (c9): compact_dense phase A packs evacuated extents INTO their own source
MUT_COMPACT_IGNORE_READER = False  # M8 (c11): relocate_high (compaction only) ignores the reuse bound of held readers
                              # sectors (freed by the same txn) when no snapshot is held. Correct with no
                              # crash; a torn commit overwrites T-1-live data.


def compact_settings():
    """(enabled, every, factor) from SOV_COW_COMPACT (default OFF). "1"/"on" = factor 3; a number > 1 is
    the factor (compact when sectors_used > factor * live sectors). SOV_COW_COMPACT_EVERY = commits
    between checks (default 64)."""
    v = os.environ.get("SOV_COW_COMPACT", "").strip().lower()
    if v in ("", "0", "off", "false", "no"):
        return False, 0, 0.0
    factor = 3.0
    if v not in ("1", "on", "true", "yes"):
        try:
            factor = float(v)
        except ValueError:
            raise CowError(f"SOV_COW_COMPACT={v!r}: expected 1 or a factor > 1") from None
        if factor <= 1.0:
            raise CowError(f"SOV_COW_COMPACT={v!r}: factor must be > 1")
    every = int(os.environ.get("SOV_COW_COMPACT_EVERY", "64") or 64)
    return True, max(1, every), factor


def _zstd():
    try:
        import zstandard
    except ImportError:
        raise CowError("COW compression zstd1 needs the 'zstandard' package (pip install zstandard==0.25.0); "
                       "refusing to open/create a compressed store without it") from None
    return zstandard


def _codec(cid: int):
    if cid == 0:
        return None, None
    if cid != 2:
        raise CowError(f"unsupported COW codec id {cid} (only zstd1 is supported)")
    zstandard = _zstd()
    c = zstandard.ZstdCompressor(level=1)   # used only under the pager's write lock
    tls = threading.local()                  # zstd contexts are NOT thread-safe; readers run concurrently (c6)

    def decomp(b: bytes) -> bytes:
        d = getattr(tls, "d", None)
        if d is None:
            d = tls.d = zstandard.ZstdDecompressor()
        # Bounded: a bit-flipped frame may claim a huge content size (c4 saw MemoryError). Never let it
        # allocate more than one page.
        try:
            n = zstandard.frame_content_size(b)
            if n not in (-1, PAGE_SIZE):
                raise CowError(f"zstd frame claims {n} bytes, expected {PAGE_SIZE}")
            return d.decompress(b, max_output_size=PAGE_SIZE)
        except zstandard.ZstdError as e:
            raise CowError(f"zstd decompress failed: {e}") from None
    return c.compress, decomp


def check_compress(compress) -> None:
    if compress not in CODECS or compress == "raw":
        raise CowError(f"unsupported COW compression {compress!r} (supported: 'zstd1')")
    _codec(CODECS[compress])


def ext_crc(pgno, codec, nsec, clen, payload) -> int:
    return zlib.crc32(payload, zlib.crc32(struct.pack("<QBBH", pgno, codec, nsec, clen))) & 0xFFFFFFFF


def node_seal(sector: int, kind: int, body: bytes) -> bytes:
    body = body + b"\0" * (PAGE_SIZE - 4 - len(body))
    return body + _CRC.pack(zlib.crc32(body, zlib.crc32(struct.pack("<IB", sector, kind))) & 0xFFFFFFFF)


MUT_DCRC_CRC32 = False        # c3 bug kept as a mutant: CRC32 chain is blind to self-sealed nodes


def ext_dcrc(items) -> int:
    """Digest over (sector || physical bytes) of every extent a commit wrote.

    NOT CRC32 (c3 finding): map/freelist nodes end in their own CRC32 seal, and crc32(X || seal(X)) is the
    same constant for every X of a given length (CRC residue property), so a CRC32 chain cannot tell a
    lost new node from a stale valid node at the same sector. blake2b is not affine, so seals cannot cancel.
    """
    if MUT_DCRC_CRC32:
        c = 0
        for sec, raw in items:
            c = zlib.crc32(raw, zlib.crc32(struct.pack("<I", sec), c))
        return c & 0xFFFFFFFF
    h = hashlib.blake2b(digest_size=4)
    for sec, raw in items:
        if MUT_DCRC_HEADER_ONLY:
            raw = raw[:SECTOR]
        h.update(struct.pack("<I", sec))
        h.update(raw)
    return int.from_bytes(h.digest(), "little")


class Meta3:
    __slots__ = ("txn", "root", "free", "pages", "map_root", "height", "codec", "sectors_used", "checked", "dcrc")

    def __init__(self, txn, root, free, pages, map_root, height, codec, sectors_used, checked=(), dcrc=0):
        self.txn, self.root, self.free, self.pages = txn, root, free, pages
        self.map_root, self.height, self.codec, self.sectors_used = map_root, height, codec, sectors_used
        self.checked, self.dcrc = tuple(checked), dcrc

    def encode(self) -> bytes:
        if len(self.checked) > MAX_CHECKED3:
            raise CowError("too many checked extents for one meta")
        body = (_META.pack(MAGIC, VERSION3, self.txn, self.root, self.free, self.pages)
                + _M3.pack(self.map_root, self.height, self.codec, 0, self.sectors_used, len(self.checked), self.dcrc)
                + b"".join(_CHK.pack(*c) for c in self.checked))
        raw = body + _CRC.pack(zlib.crc32(body) & 0xFFFFFFFF)
        return raw + b"\0" * (PAGE_SIZE - len(raw))

    @classmethod
    def decode(cls, raw: bytes):
        if len(raw) < PAGE_SIZE:
            return None
        magic, ver, txn, root, free, pages = _META.unpack_from(raw, 0)
        if magic != MAGIC or ver != VERSION3 or pages < FIRST_DATA_PAGE:
            return None
        mr, h, codec, _r, su, n, dcrc = _M3.unpack_from(raw, _META.size)
        if n > MAX_CHECKED3:
            return None
        off = _META.size + _M3.size
        chk = [_CHK.unpack_from(raw, off + 8 * i) for i in range(n)]
        end = off + 8 * n
        if zlib.crc32(raw[:end]) & 0xFFFFFFFF != _CRC.unpack_from(raw, end)[0]:
            return None
        return cls(txn, root, free, pages, mr, h, codec, su, chk, dcrc)

    def __repr__(self):
        return f"Meta3(txn={self.txn}, pages={self.pages}, sectors={self.sectors_used}, nchk={len(self.checked)})"


def is_v3(directory: str) -> Optional[bool]:
    """True if the dir holds a v3 file, False if v1/v2, None if no/empty file."""
    path = os.path.join(directory, "data.cow")
    if not os.path.exists(path) or os.path.getsize(path) == 0:
        return None
    with open(path, "rb") as f:
        a, b = f.read(PAGE_SIZE), f.read(PAGE_SIZE)
    if len(a) + len(b) < 2 * PAGE_SIZE:
        # (f, c4) a file shorter than the two meta slots holds no committed txn (format = ftruncate,
        # pwrite both slots, fsync). It keeps the format its first slot names: a v3 prefix stays v3
        # (re-formatted as v3 by PackedPager, codec from the prefix), anything else is new/empty.
        if a[:8] == MAGIC and len(a) >= 12 and struct.unpack_from("<I", a, 8)[0] == VERSION3:
            return True
        return None
    for raw in (a, b):
        if raw[:8] == MAGIC and struct.unpack_from("<I", raw, 8)[0] == VERSION3:
            return True
    return False


def open_pager(directory, fault=None, compress=None):
    if compress:
        check_compress(compress)
    v = is_v3(directory)
    if v is True:
        return PackedPager(directory, fault=fault, compress=compress)
    if v is False:
        if compress:
            raise CowError("compress= on an existing v1/v2 directory (no in-place migration)")
        return _plain.Pager(directory, fault=fault)
    if compress:
        return PackedPager(directory, fault=fault, compress=compress)
    return _plain.Pager(directory, fault=fault)


class Snapshot3:
    def __init__(self, pager, meta):
        self._pager, self.meta, self.txn, self.root, self.page_count = pager, meta, meta.txn, meta.root, meta.pages
        self._released = False

    def check(self):
        if self._released:
            raise CowError("snapshot released")

    def read(self, pgno):
        self.check()
        if not FIRST_DATA_PAGE <= pgno < self.page_count:
            raise CowError(f"page {pgno} outside snapshot")
        d = self._pager._read_via(self.meta, pgno)
        self.check()
        return d

    def release(self):
        if not self._released:
            self._released = True
            self._pager._release(self)

    def __enter__(self):
        return self

    def __exit__(self, *e):
        self.release()


class PackedPager:
    def __init__(self, directory, fault=None, compress="zstd1"):
        if compress:
            check_compress(compress)
        self.dir, self.path = directory, os.path.join(directory, "data.cow")
        self._fault, self._env_fault = fault, os.environ.get("SOV_COW_FAULT", "")
        self._wlock, self._rlock = threading.Lock(), threading.Lock()
        self._readers: Dict[int, int] = {}
        self._snaps: Dict[int, Snapshot3] = {}
        self._ncache: Dict[int, bytes] = {}
        self._closed, self._opening = True, True
        self._wkinds: Dict[int, int] = {}          # offset -> kind of last commit's writes (test shim only)
        os.makedirs(directory, exist_ok=True)
        self._lock_fd = os.open(os.path.join(directory, LOCK_NAME), os.O_RDWR | os.O_CREAT, 0o644)
        try:
            fcntl.flock(self._lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            os.close(self._lock_fd)
            raise CowLocked(f"{directory}: already open") from None
        self._fd = -1
        try:
            new = not os.path.exists(self.path)
            self._fd = os.open(self.path, os.O_RDWR | os.O_CREAT, 0o644)
            if new or os.fstat(self._fd).st_size < 2 * PAGE_SIZE:
                cid = CODECS[compress] if compress else 2
                if not compress:            # (f) short v3 file: keep the codec its prefix names
                    head = os.pread(self._fd, _META.size + _M3.size, 0)
                    if len(head) == _META.size + _M3.size and head[:8] == MAGIC:
                        c = _M3.unpack_from(head, _META.size)[2]
                        cid = c if c in CODECS.values() else cid
                self._format(cid)
            self._map, self._mapped = None, 0
            self.meta = self._load_meta()
            os.fdatasync(self._fd)
            self._comp, self._decomp = _codec(self.meta.codec)
            self._lfree, self._sfree = self._load_freelist(self.meta)
        except BaseException:
            if self._fd >= 0:
                os.close(self._fd)
            os.close(self._lock_fd)
            raise
        finally:
            self._opening = False
        self._closed = False

    def _format(self, codec):
        os.ftruncate(self._fd, 0)
        os.pwrite(self._fd, Meta3(0, 0, 0, FIRST_DATA_PAGE, 0, 0, codec, 1).encode(), 0)
        os.pwrite(self._fd, b"\0" * PAGE_SIZE, PAGE_SIZE)
        os.fsync(self._fd)
        fsync_dir(self.dir)

    def _load_meta(self):
        cands = [m for m in (Meta3.decode(os.pread(self._fd, PAGE_SIZE, 0)),
                             Meta3.decode(os.pread(self._fd, PAGE_SIZE, PAGE_SIZE))) if m is not None]
        cands.sort(key=lambda m: m.txn, reverse=True)
        if not cands:
            raise CorruptMeta(f"{self.path}: both meta pages invalid")
        for m in cands:
            if self._extents_durable(m):
                return m
        raise CorruptMeta(f"{self.path}: no meta whose extents verify")

    def _extents_durable(self, m) -> bool:
        if MUT_DURABLE_TRUE or not m.checked:
            return True
        items = []
        for sec, nsec, _k in sorted(m.checked):
            raw = os.pread(self._fd, nsec * SECTOR, BASE + sec * SECTOR)
            if len(raw) != nsec * SECTOR:
                return False
            items.append((sec, raw))
        return ext_dcrc(items) == m.dcrc

    # ------------------------------------------------------------------ physical reads
    def _raw(self, sec, nsec) -> bytes:
        off, ln = BASE + sec * SECTOR, nsec * SECTOR
        with self._rlock:
            if self._closed and not self._opening:
                raise CowError("pager closed")
            if self._map is None or self._mapped < off + ln:
                size = os.fstat(self._fd).st_size
                if size < off + ln:
                    raise CowError(f"extent {sec}+{nsec} beyond end of file")
                self._map, self._mapped = mmap.mmap(self._fd, size, access=mmap.ACCESS_READ), size
            m = self._map
        return m[off:off + ln]

    def _node(self, sec, kind) -> bytes:
        n = self._ncache.get(sec)
        if n is not None:
            return n
        raw = self._raw(sec, NODE_NSEC)
        if zlib.crc32(raw[:-4], zlib.crc32(struct.pack("<IB", sec, kind))) & 0xFFFFFFFF != _CRC.unpack_from(raw, PAGE_SIZE - 4)[0]:
            raise CowError(f"bad {'map' if kind == KIND_MAP else 'freelist'} node at sector {sec}")
        self._ncache[sec] = raw
        return raw

    def _lookup(self, meta, pgno):
        if not meta.height or pgno >= FANOUT ** meta.height:
            raise CowError(f"page {pgno} unmapped")
        sec = meta.map_root
        for lvl in range(meta.height - 1, -1, -1):
            e = _ENT.unpack_from(self._node(sec, KIND_MAP), ((pgno // FANOUT ** lvl) % FANOUT) * 8)
            if e[1] == 0:
                raise CowError(f"page {pgno} unmapped")
            if lvl == 0:
                return e
            sec = e[0]

    def _read_via(self, meta, pgno) -> bytes:
        sec, nsec, codec, clen = self._lookup(meta, pgno)
        raw = self._raw(sec, nsec)
        magic, c2, n2, cl2, _r, ecrc = _EXH.unpack_from(raw, 0)
        if magic != EXT_MAGIC or n2 != nsec or c2 != codec or cl2 != clen:
            raise CowError(f"torn/stale extent header for page {pgno} at sector {sec}")
        payload = raw[_EXH.size:_EXH.size + clen]
        if not MUT_SKIP_ECRC and ext_crc(pgno, codec, nsec, clen, payload) != ecrc:
            raise CowError(f"extent crc mismatch for page {pgno} at sector {sec}")
        if codec == 0:
            return bytes(payload)
        out = self._decomp(payload)
        if len(out) != PAGE_SIZE:
            raise CowError("bad decompressed size")
        return out

    def read(self, pgno):
        if self._closed:
            raise CowError("pager closed")
        if not FIRST_DATA_PAGE <= pgno < self.meta.pages:
            raise CowError(f"page {pgno} out of range")
        return self._read_via(self.meta, pgno)

    def _load_freelist(self, meta):
        lf, sf, sec, seen = [], [], meta.free, set()
        while sec:
            if sec in seen or sec + NODE_NSEC > meta.sectors_used:
                raise CowError(f"freelist chain broken at sector {sec}")
            seen.add(sec)
            raw = self._node(sec, KIND_FREE)
            magic, count, nxt = _FLH.unpack_from(raw, 0)
            if magic != b"FREE" or count > FL_PER:
                raise CowError("bad freelist node")
            for i in range(count):
                a, tag = _FLE.unpack_from(raw, _FLH.size + 16 * i)
                if a & SEC_BIT:
                    sf.append((a & 0xFFFFFFFF, (a >> 32) & 0xFFFF, tag))
                else:
                    lf.append((a, tag))
            sec = nxt
        return lf, sf

    def _fl_nodes(self, meta):
        out, sec = [], meta.free
        while sec:
            out.append(sec)
            sec = _FLH.unpack_from(self._node(sec, KIND_FREE), 0)[2]
        return out

    @property
    def root(self):
        return self.meta.root

    def snapshot(self):
        with self._rlock:
            if self._closed:
                raise CowError("pager closed")
            s = Snapshot3(self, self.meta)
            self._readers[id(s)], self._snaps[id(s)] = s.txn, s
            return s

    def _release(self, s):
        with self._rlock:
            self._readers.pop(id(s), None)
            self._snaps.pop(id(s), None)

    @property
    def held_snapshots(self):
        return len(self._snaps)

    def _reuse_bound(self):
        with self._rlock:
            b = min(self._readers.values()) if self._readers else self.meta.txn
        return b + 1 if MUT_REUSE_PLUS1 else b

    def free_entries(self):
        return list(self._lfree)

    def free_sectors(self):
        return sum(n for _s, n, _t in self._sfree)

    def begin(self):
        if self._closed:
            raise CowError("pager closed")
        self._wlock.acquire()
        if self._closed:
            self._wlock.release()
            raise CowError("pager closed")
        return WriteTxn3(self)

    def _step(self, name):
        if self._fault is not None:
            self._fault(name)
        if self._env_fault == name:
            os._exit(77)

    def compact(self):
        """One COW commit relocating data extents into lower reusable holes (no frontier growth)."""
        w = self.begin()
        try:
            w.relocate_high()
        except BaseException:
            w.abort()
            raise
        return w.commit()

    # -- dense compaction (K12e3 c8-c10, opt-in) ---------------------------------------------------
    # Small one-page commits plus the H1c block rule leave ~1 live extent per 4 KiB block (c8 walk:
    # 13% live). compact_dense packs them using ONLY ordinary COW commits (same sync protocol, dcrc,
    # block rule and reuse bound), so it needs no format or recovery change:
    #   A evacuate: copy every live data extent in a sparse block to the FRONTIER, freed at T;
    #   B pack down: relocate_high() into the now wholly-free low blocks (only past the reuse bound, so
    #     held snapshots pin what they can see), and re-put one entry of every high map leaf so the
    #     COW map update rewrites it low (c9 fix b);
    #   C trim: an empty commit; the reusable tail is truncated.
    # B and C run even when A moved nothing (c9 fix a: frontier extents a released reader pinned).
    def live_sectors(self) -> int:
        return self.meta.sectors_used - self.free_sectors()

    def compact_dense(self):
        """Three COW commits. Returns (moved_A, moved_B, sectors_used_after)."""
        w = self.begin()
        try:
            a = w._evacuate()
        except BaseException:
            w.abort()
            raise
        if a:
            w.commit()
        else:
            w.abort()
        w = self.begin()
        try:
            w.relocate_high()
            bm = len(w._moves) + w._touch_high_leaves()
        except BaseException:
            w.abort()
            raise
        if not a and not bm:
            w.abort()
            return 0, 0, self.meta.sectors_used
        w.commit()
        self.begin().commit()
        return a, bm, self.meta.sectors_used

    def maybe_compact_dense(self, factor=3.0, min_blocks=64):
        """compact_dense if the file is > min_blocks blocks and > factor x its live sectors."""
        used = self.meta.sectors_used
        if used > min_blocks * NODE_NSEC and used > factor * self.live_sectors():
            return self.compact_dense()
        return None

    def close(self):
        if self._closed:
            return
        acq = self._wlock.acquire(timeout=30)
        try:
            with self._rlock:
                self._closed = True
                for s in self._snaps.values():
                    s._released = True
                self._snaps.clear()
                self._readers.clear()
                self._map = None
            os.close(self._fd)
            os.close(self._lock_fd)
        finally:
            if acq:
                self._wlock.release()

    def __enter__(self):
        return self

    def __exit__(self, *e):
        self.close()


class WriteTxn3:
    def __init__(self, p: PackedPager):
        self.p, self.base = p, p.meta
        self.txn = self.base.txn + 1
        self._page_count = self.base.pages
        bound, committed = p._reuse_bound(), self.base.txn

        def reusable(tag):
            return (tag & ~FL_BIT) <= committed if tag & FL_BIT else tag <= bound

        self._lavail = sorted(e for e in p._lfree if reusable(e[1]))
        self._lheld = [e for e in p._lfree if not reusable(e[1])]
        runs = sorted((s, n) for s, n, t in p._sfree if reusable(t))
        merged: List[List[int]] = []
        for s, n in runs:
            if merged and merged[-1][0] + merged[-1][1] == s:
                merged[-1][1] += n
            else:
                merged.append([s, n])
        self._sused = self.base.sectors_used
        if merged and merged[-1][0] + merged[-1][1] == self._sused:     # trim a reusable tail
            self._sused = merged.pop()[0]
        # (H1c, c5) block-granular: a commit writes only into 4 KiB blocks holding NO sector live in its
        # fallback state. Reusable runs are clipped to whole free blocks; the clipped remainders stay on
        # the freelist (tag 0) and become usable once their block is wholly free. The frontier starts on
        # a fresh block; the skipped tail of the previous commit's last block is recorded as free.
        self._sfrag: List[Tuple[int, int, int]] = []
        avail = []
        if not MUT_SHARE_BLOCK:
            for s, n in merged:
                a, e = -(-s // NODE_NSEC) * NODE_NSEC, (s + n) // NODE_NSEC * NODE_NSEC
                if e > a:
                    avail.append((a, e - a, 0))
                    if a > s:
                        self._sfrag.append((s, a - s, 0))
                    if s + n > e:
                        self._sfrag.append((e, s + n - e, 0))
                else:
                    self._sfrag.append((s, n, 0))
            fr = -(-self._sused // NODE_NSEC) * NODE_NSEC
            if fr > self._sused:
                self._sfrag.append((self._sused, fr - self._sused, 0))
                self._sused = fr
        else:
            avail = [(s, n, 0) for s, n in merged]
        self._savail = avail
        self._sheld = [e for e in p._sfree if not reusable(e[2])]
        self._sfreed: List[Tuple[int, int, int]] = []
        self._writes: Dict[int, bytes] = {}
        self._moves: Dict[int, Tuple[bytes, tuple]] = {}
        self._touch: Dict[int, bytes] = {}         # compact_dense: map entries re-put unchanged
        self._freed: List[int] = []
        self._root = self.base.root
        self._done = False

    def _check(self):
        if self._done:
            raise CowError("transaction finished")

    def alloc(self):
        self._check()
        if self._lavail:
            pg = self._lavail.pop(0)[0]
        else:
            pg = self._page_count
            self._page_count += 1
        self._writes[pg] = b""
        return pg

    def write(self, pgno, data):
        self._check()
        if pgno not in self._writes:
            raise CowError(f"page {pgno} was not allocated in this transaction")
        if len(data) > PAGE_SIZE:
            raise CowError("payload > page size")
        self._writes[pgno] = bytes(data)

    def free(self, pgno):
        self._check()
        if pgno in self._writes:
            del self._writes[pgno]
            self._lavail.append((pgno, 0))
            self._lavail.sort()
            return
        if not FIRST_DATA_PAGE <= pgno < self.base.pages:
            raise CowError(f"cannot free page {pgno}")
        self._freed.append(pgno)

    def set_root(self, pgno):
        self._check()
        self._root = pgno

    def pending(self, pgno):
        return self._writes.get(pgno)

    def read(self, pgno):
        self._check()
        d = self._writes.get(pgno)
        if d is not None:
            return d
        if not FIRST_DATA_PAGE <= pgno < self.base.pages:
            raise CowError("page out of range")
        return self.p._read_via(self.base, pgno)

    def abort(self):
        if not self._done:
            self._done = True
            self.p._wlock.release()

    # -- sectors
    def _alloc_sec(self, n, extend=True):
        if MUT_REUSE_PLUS1 and self._sfreed:     # M3': reuse sectors still live in T-1 (freed by THIS txn)
            for s, c, _t in self._sfreed:
                if c >= n:
                    return s
        if MUT_REUSE_FALLBACK:
            for i, (s, c, t) in enumerate(self._sfreed):
                if c >= n:
                    if c == n:
                        self._sfreed.pop(i)
                    else:
                        self._sfreed[i] = (s + n, c - n, t)
                    return s
        for i, (s, c, _t) in enumerate(self._savail):
            if c >= n:
                if c == n:
                    self._savail.pop(i)
                else:
                    self._savail[i] = (s + n, c - n, 0)
                return s
        if not extend:
            return None
        s = self._sused
        self._sused += n
        return s

    def relocate_high(self):
        """Move each live data extent to the lowest reusable hole below it."""
        b = self.base
        if not b.height:
            return
        live = []
        for pg in range(FIRST_DATA_PAGE, b.pages):
            try:
                live.append((self.p._lookup(b, pg), pg))
            except CowError:
                pass
        live.sort(reverse=True)
        if MUT_COMPACT_IGNORE_READER:      # M8: sectors freed after a held reader's txn become reusable
            committed = self.base.txn
            self._savail = sorted(self._savail + [(s, n, 0) for s, n, t in self.p._sfree
                                                  if not t & FL_BIT and t <= committed])
        for (sec, nsec, codec, clen), pg in live:
            if pg in self._writes or pg in self._freed:
                continue
            new = self._alloc_sec(nsec, extend=False)
            if new is None:
                continue
            if new > sec:          # no lower hole: give it back
                self._savail.append((new, nsec, 0))
                self._savail.sort()
                continue
            self._moves[pg] = (self.p._raw(sec, nsec), (new, nsec, codec, clen))
            self._sfreed.append((sec, nsec, self.txn))

    # -- dense compaction helpers (see PackedPager.compact_dense)
    def _live(self):
        b, out = self.base, []
        if not b.height:
            return out
        for pg in range(FIRST_DATA_PAGE, b.pages):
            try:
                out.append((self.p._lookup(b, pg), pg))
            except CowError:
                pass
        return out

    def _evacuate(self):
        live = self._live()
        occ: Dict[int, int] = {}
        for (s, n, _c, _l), _pg in live:
            for x in range(s, s + n):
                occ[x // NODE_NSEC] = occ.get(x // NODE_NSEC, 0) + 1
        srcs = [(e, pg) for e, pg in sorted(live)
                if occ[e[0] // NODE_NSEC] < NODE_NSEC and pg not in self._writes and pg not in self._freed]
        if MUT_REUSE_SOURCE and not self.p._readers:
            return self._evac_into_sources(srcs)
        for (s, n, codec, clen), pg in srcs:
            new = self._sused
            self._sused += n
            self._moves[pg] = (self.p._raw(s, n), (new, n, codec, clen))
            self._sfreed.append((s, n, self.txn))
        return len(srcs)

    def _evac_into_sources(self, srcs):      # M7 only
        runs: List[List[int]] = []
        for (s, n, _c, _l), _pg in srcs:
            if runs and runs[-1][0] + runs[-1][1] == s:
                runs[-1][1] += n
            else:
                runs.append([s, n])
        used = set()
        ri, cur = 0, (runs[0][0] if runs else 0)
        for (s, n, codec, clen), pg in srcs:
            while ri < len(runs) and cur + n > runs[ri][0] + runs[ri][1]:
                ri += 1
                if ri < len(runs):
                    cur = runs[ri][0]
            if ri < len(runs):
                new = cur
                cur += n
                used.update(range(new, new + n))
            else:
                new = self._sused
                self._sused += n
            self._moves[pg] = (self.p._raw(s, n), (new, n, codec, clen))
        for (s, n, _c, _l), _pg in srcs:
            for x in range(s, s + n):
                if x not in used:
                    self._sfreed.append((x, 1, self.txn))
        return len(srcs)

    def _map_leaves(self):
        p, b, out = self.p, self.base, []

        def walk(sec, lvl, base):
            if lvl == 0:
                out.append((sec, base))
                return
            node = p._node(sec, KIND_MAP)
            for i in range(FANOUT):
                e = _ENT.unpack_from(node, i * 8)
                if e[1]:
                    walk(e[0], lvl - 1, base + i * FANOUT ** lvl)
        if b.height:
            walk(b.map_root, b.height - 1, 0)
        return out

    def _touch_high_leaves(self):
        """Re-put one unchanged entry of every map leaf above the live region (c9 fix b)."""
        p, b = self.p, self.base
        lo = min((x[1][0] for x in self._moves.values()), default=0)
        for sec, base in self._map_leaves():
            if sec < max(lo, 1) or sec < (b.sectors_used - p.free_sectors()):
                continue
            pg = max(base, FIRST_DATA_PAGE)
            if pg >= b.pages or pg in self._moves or pg in self._writes or pg in self._freed:
                continue
            node = p._node(sec, KIND_MAP)
            self._touch[pg] = bytes(node[(pg % FANOUT) * 8:(pg % FANOUT) * 8 + 8])
        return len(self._touch)

    # -- map
    def _map_update(self, ups: Dict[int, bytes], new_h: int):
        p, b = self.p, self.base
        node_writes = []
        root = b.map_root if b.height else 0
        h = b.height
        virt = {}
        while h < new_h:                 # grow: old root becomes child 0 of a new (virtual) root
            if root:
                key = ("v", len(virt))
                virt[key] = root
                root = key
            h += 1

        def body_of(sec):
            if not sec:
                return bytearray(FANOUT * 8)
            if isinstance(sec, tuple):
                nb = bytearray(FANOUT * 8)
                nb[0:8] = _ENT.pack(virt[sec], NODE_NSEC, 0, 0)
                return nb
            self._sfreed.append((sec, NODE_NSEC, self.txn))
            return bytearray(p._node(sec, KIND_MAP)[:FANOUT * 8])

        def upd(sec, lvl, items):
            node = body_of(sec)
            if lvl == 0:
                for pg, ent in items:
                    i = (pg % FANOUT) * 8
                    node[i:i + 8] = ent
            else:
                span, groups = FANOUT ** lvl, {}
                for pg, ent in items:
                    groups.setdefault((pg // span) % FANOUT, []).append((pg, ent))
                for idx, g in groups.items():
                    e = _ENT.unpack_from(node, idx * 8)
                    child = e[0] if e[1] else 0
                    node[idx * 8:idx * 8 + 8] = _ENT.pack(upd(child, lvl - 1, g), NODE_NSEC, 0, 0)
            ns = self._alloc_sec(NODE_NSEC)
            node_writes.append((ns, NODE_NSEC, KIND_MAP, node_seal(ns, KIND_MAP, bytes(node))))
            return ns

        if not ups:
            return b.map_root, b.height, node_writes
        return upd(root, h - 1, sorted(ups.items())), h, node_writes

    def commit(self):
        self._check()
        p, b = self.p, self.base
        try:
            ext = []                    # (sector, nsec, kind, bytes)
            ups: Dict[int, bytes] = {}
            if MUT_REUSE_FALLBACK:          # expose freed page extents before data allocation
                for pg in self._freed:
                    s, n, _c, _l = p._lookup(b, pg)
                    self._sfreed.append((s, n, self.txn))
                    ups[pg] = b"\0" * 8
            for pg in sorted(self._writes):
                img = self._writes[pg]
                img = img + b"\0" * (PAGE_SIZE - len(img))
                codec = b.codec
                pay = p._comp(img) if p._comp else img
                if len(pay) >= PAGE_SIZE - _EXH.size:
                    codec, pay = 0, img
                clen = len(pay)
                nsec = (_EXH.size + clen + SECTOR - 1) // SECTOR
                sec = self._alloc_sec(nsec)
                raw = _EXH.pack(EXT_MAGIC, codec, nsec, clen, 0, ext_crc(pg, codec, nsec, clen, pay)) + pay
                ext.append((sec, nsec, KIND_DATA, raw + b"\0" * (nsec * SECTOR - len(raw))))
                ups[pg] = _ENT.pack(sec, nsec, codec, clen)
            for pg, (raw, (sec, nsec, codec, clen)) in self._moves.items():
                ext.append((sec, nsec, KIND_DATA, raw))
                ups[pg] = _ENT.pack(sec, nsec, codec, clen)
            for pg in ([] if MUT_REUSE_FALLBACK else self._freed):
                s, n, _c, _l = p._lookup(b, pg)
                self._sfreed.append((s, n, self.txn))
                ups[pg] = b"\0" * 8
            new_h = b.height
            while FANOUT ** new_h < self._page_count:
                new_h += 1
            if self._touch:
                ups = {**self._touch, **ups}
            map_root, height, mw = self._map_update(ups, new_h)
            ext += mw
            # freelist (COW), recompute until stable
            new_l = [(pg, self.txn) for pg in self._freed]
            old_fl = [(s, NODE_NSEC, self.txn | FL_BIT) for s in p._fl_nodes(b)]
            fl: List[int] = []
            while True:
                lent = sorted(self._lavail) + self._lheld + new_l
                sent = sorted(self._savail + self._sfrag) + self._sheld + self._sfreed + old_fl
                need = (len(lent) + len(sent) + FL_PER - 1) // FL_PER
                if len(fl) >= need:
                    break
                fl.append(self._alloc_sec(NODE_NSEC))
            flat = [(pg, t) for pg, t in lent] + [(SEC_BIT | (n << 32) | s, t) for s, n, t in sent]
            for i, s in enumerate(fl):
                chunk = flat[i * FL_PER:(i + 1) * FL_PER]
                nxt = fl[i + 1] if i + 1 < len(fl) else 0
                body = _FLH.pack(b"FREE", len(chunk), nxt) + b"".join(_FLE.pack(a, t) for a, t in chunk)
                ext.append((s, NODE_NSEC, KIND_FREE, node_seal(s, KIND_FREE, body)))
            ext.sort()
            one_sync = len(ext) <= MAX_CHECKED3
            chk = [(s, n, k) for s, n, k, _r in ext] if one_sync else []
            meta = Meta3(self.txn, self._root, fl[0] if fl else 0, self._page_count, map_root, height,
                         b.codec, self._sused, chk, ext_dcrc((s, r) for s, _n, _k, r in ext) if one_sync else 0)
            self.nchk_real = len(ext)
            self._pub = (meta, lent, sent, ext)
            fd = p._fd
            p._wkinds = {BASE + s * SECTOR: k for s, _n, k, _r in ext}
            for s, n, _k, raw in ext:                 # evict cached nodes these sectors overwrite
                for k in [k for k in p._ncache if s - NODE_NSEC < k < s + n]:
                    del p._ncache[k]
            # (H1c) keep the FILE 4 KiB-aligned: a write past a partial EOF block makes the fs zero (and
            # rewrite) that block's tail, which holds fallback-live sectors. Pre-extend to a block boundary.
            aend = BASE + (-(-self._sused // NODE_NSEC) * NODE_NSEC) * SECTOR
            if not MUT_SHARE_BLOCK and os.fstat(fd).st_size < aend:
                os.ftruncate(fd, aend)
            for s, _n, _k, raw in ext:
                os.pwrite(fd, raw, BASE + s * SECTOR)
            p._step("after_pwrite")
            if not one_sync:
                os.fdatasync(fd)
                p._step("after_data_sync")
            os.pwrite(fd, meta.encode(), (self.txn % 2) * PAGE_SIZE)
            p._step("after_meta_write")
            os.fdatasync(fd)
            p._step("after_meta_sync")
            with p._rlock:
                p.meta = meta
            p._lfree = lent
            p._sfree = sent
            end = BASE + (self._sused if MUT_SHARE_BLOCK else -(-self._sused // NODE_NSEC) * NODE_NSEC) * SECTOR
            if os.fstat(fd).st_size > end and not p._snaps:
                with p._rlock:
                    p._map, p._mapped = None, 0
                os.ftruncate(fd, end)
            self._done = True
            return meta
        finally:
            self._done = True
            p._wlock.release()
