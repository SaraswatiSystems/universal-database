"""Copy-on-write B+tree on the P1 pager (H2 / Priority 0b step 3, phase 2).

Every write copies the root->leaf path into freshly ``alloc()``'d pages, ``free()``s the replaced
pages, ``set_root()``s the new root and commits (the pager's double-meta swap makes it atomic and
durable). Committed pages are never modified, so a held ``Snapshot`` is a complete, frozen tree.

Page formats (4 KiB, little-endian), common header ``<BHQ`` = (type, n, reserved):
    LEAF   (type 1): n entries  [klen:H][key][flag:B] then flag 0: [vlen:H][value]
                                                         flag 1: [first_overflow_pg:Q][vlen:I]
    BRANCH (type 2): n keys, n+1 children: (n+1) x [child_pg:Q][subtree_count:Q], then n x [klen:H][key]
    OVERFLOW        : [next_pg:Q][data...]   (chain; total length lives in the leaf entry)
The header's ``reserved`` Q is where a next-leaf pointer would go. It is deliberately 0: under COW a
sibling pointer forces copying every leaf to the left on each write (that is why LMDB has none);
``range()`` walks a root-to-leaf cursor stack instead, which costs the same per key.

Branch children carry subtree counts, so ``len()`` is O(1) (root sum) and survives reopen.

Concurrency: one writer (the pager's write lock). Readers on other threads must use ``view()``
(a pinned snapshot); plain ``get``/``range`` read the live root and are for the writer's thread.
A directory can be open in only one CowTree/Pager at a time (``CowLocked``, see pager.py). ``close()``
invalidates views still held: their reads raise CowError instead of returning reused pages.
Decoded pages are cached by page number; safe because a committed page is immutable until it is
freed, and a freed page cannot be reused while any snapshot can see it.
"""
from __future__ import annotations

import os
import struct
from bisect import bisect_left, bisect_right
from contextlib import contextmanager
from typing import Callable, Iterator, List, Optional, Tuple

from .pager import PAGE_SIZE, CowError, Pager

LEAF, BRANCH = 1, 2
_HDR = struct.Struct("<BHQ")
HDR = _HDR.size                       # 11
CAP = PAGE_SIZE - HDR                 # usable bytes per node page
MAX_KEY = 512
INLINE_MAX = PAGE_SIZE // 4           # values longer than this go to overflow pages
OVF_DATA = PAGE_SIZE - 8
MIN_FILL = CAP // 4                   # below this a node is merged / rebalanced with a sibling
_H, _B, _Q, _QI, _QQ = (struct.Struct(f) for f in ("<H", "<B", "<Q", "<QI", "<QQ"))


# ------------------------------------------------------------------ key codec (order-preserving)
def encode_key(x) -> bytes:
    """int (signed 64-bit) < str < bytes; within a type, byte order == natural order."""
    if isinstance(x, bool):
        raise TypeError("bool keys are ambiguous; use int")
    if isinstance(x, int):
        if not -(1 << 63) <= x < (1 << 63):
            raise OverflowError("int key outside signed 64-bit")
        return b"\x01" + ((x + (1 << 63)).to_bytes(8, "big"))
    if isinstance(x, str):
        return b"\x02" + x.encode("utf-8")
    if isinstance(x, (bytes, bytearray)):
        return b"\x03" + bytes(x)
    raise TypeError(f"unsupported key type {type(x).__name__}")


def decode_key(b: bytes):
    t, body = b[0], b[1:]
    if t == 1:
        return int.from_bytes(body, "big") - (1 << 63)
    if t == 2:
        return body.decode("utf-8")
    if t == 3:
        return body
    raise ValueError("not an encode_key() key")


# ------------------------------------------------------------------ node codec
# leaf   = (LEAF, keys, vals)          val: bytes, or (overflow_pg, length)
# branch = (BRANCH, keys, kids, counts)

def _val_size(v) -> int:
    return 12 if isinstance(v, tuple) else 2 + len(v)


def _node_size(node) -> int:
    if node[0] == LEAF:
        return sum(3 + len(k) for k in node[1]) + sum(_val_size(v) for v in node[2])
    return 16 * len(node[2]) + sum(2 + len(k) for k in node[1])


def _count(node) -> int:
    return len(node[1]) if node[0] == LEAF else sum(node[3])


def _encode(node) -> bytes:
    out = [_HDR.pack(node[0], len(node[1]), 0)]
    if node[0] == LEAF:
        for k, v in zip(node[1], node[2]):
            out.append(_H.pack(len(k)))
            out.append(k)
            if isinstance(v, tuple):
                out.append(b"\x01")
                out.append(_QI.pack(*v))
            else:
                out.append(b"\x00")
                out.append(_H.pack(len(v)))
                out.append(v)
    else:
        for c, n in zip(node[2], node[3]):
            out.append(_QQ.pack(c, n))
        for k in node[1]:
            out.append(_H.pack(len(k)))
            out.append(k)
    raw = b"".join(out)
    if len(raw) > PAGE_SIZE:
        raise CowError(f"node encodes to {len(raw)} bytes")
    return raw


def _decode(raw: bytes):
    typ, n, _ = _HDR.unpack_from(raw, 0)
    off = HDR
    keys: List[bytes] = []
    if typ == LEAF:
        vals: list = []
        for _ in range(n):
            kl = raw[off] | (raw[off + 1] << 8)
            off += 2
            keys.append(raw[off:off + kl])
            off += kl
            flag = raw[off]
            off += 1
            if flag:
                vals.append(_QI.unpack_from(raw, off))
                off += 12
            else:
                vl = raw[off] | (raw[off + 1] << 8)
                off += 2
                vals.append(raw[off:off + vl])
                off += vl
        return (LEAF, keys, vals)
    if typ == BRANCH:
        flat = struct.unpack_from(f"<{2 * (n + 1)}Q", raw, off)
        off += 16 * (n + 1)
        for _ in range(n):
            kl = raw[off] | (raw[off + 1] << 8)
            off += 2
            keys.append(raw[off:off + kl])
            off += kl
        return (BRANCH, keys, list(flat[0::2]), list(flat[1::2]))
    raise CowError(f"page type {typ} is not a tree node")


def _split(node) -> List[Tuple[Optional[bytes], tuple]]:
    """[(separator, node)], first separator None; every piece fits CAP (recursive byte-midpoint split)."""
    if _node_size(node) <= CAP:
        return [(None, node)]
    if node[0] == LEAF:
        keys, vals = node[1], node[2]
        half, acc, m = _node_size(node) // 2, 0, 0
        while m < len(keys) - 1:
            acc += 3 + len(keys[m]) + _val_size(vals[m])
            m += 1
            if acc >= half:
                break
        left, right, sep = (LEAF, keys[:m], vals[:m]), (LEAF, keys[m:], vals[m:]), keys[m]
    else:
        keys, kids, cnts = node[1], node[2], node[3]
        if len(keys) < 3:
            raise CowError("branch too small to split (keys too large)")
        half, acc, m = _node_size(node) // 2, 16, 0
        while m < len(keys) - 2:
            acc += 18 + len(keys[m])
            if acc >= half:
                break
            m += 1
        m = max(m, 1)
        sep = keys[m]
        left = (BRANCH, keys[:m], kids[:m + 1], cnts[:m + 1])
        right = (BRANCH, keys[m + 1:], kids[m + 1:], cnts[m + 1:])
    lp, rp = _split(left), _split(right)
    rp[0] = (sep, rp[0][1])
    return lp + rp


# ------------------------------------------------------------------ read side
class _Reader:
    """Read-only traversal over a root, with a page loader."""

    def __init__(self, load: Callable[[int], tuple], read_raw: Callable[[int], bytes]):
        self._load, self._raw = load, read_raw

    def _get(self, root: int, key: bytes, default=None):
        if not root:
            return default
        load = self._load
        node = load(root)
        while node[0] == BRANCH:
            node = load(node[2][bisect_right(node[1], key)])
        keys = node[1]
        i = bisect_left(keys, key)
        if i < len(keys) and keys[i] == key:
            v = node[2][i]
            return self._overflow(v) if isinstance(v, tuple) else v
        return default

    def _overflow(self, v) -> bytes:
        pg, length = v
        parts, left = [], length
        while left > 0:
            raw = self._raw(pg)
            take = min(left, OVF_DATA)
            parts.append(raw[8:8 + take])
            left -= take
            pg = _Q.unpack_from(raw, 0)[0]
        return b"".join(parts)

    def _range(self, root: int, lo: Optional[bytes], hi: Optional[bytes],
               reverse: bool = False) -> Iterator[Tuple[bytes, bytes]]:
        if not root:
            return
        load = self._load
        stack: list = []
        node = load(root)
        while node[0] == BRANCH:
            if reverse:
                i = len(node[2]) - 1 if hi is None else bisect_left(node[1], hi)
            else:
                i = 0 if lo is None else bisect_right(node[1], lo)
            stack.append((node, i))
            node = load(node[2][i])
        while True:
            keys, vals = node[1], node[2]
            if reverse:
                j = len(keys) - 1 if hi is None else bisect_left(keys, hi) - 1
                while j >= 0:
                    k = keys[j]
                    if lo is not None and k < lo:
                        return
                    v = vals[j]
                    yield k, (self._overflow(v) if isinstance(v, tuple) else v)
                    j -= 1
            else:
                j = 0 if lo is None else bisect_left(keys, lo)
                n = len(keys)
                while j < n:
                    k = keys[j]
                    if hi is not None and k >= hi:
                        return
                    v = vals[j]
                    yield k, (self._overflow(v) if isinstance(v, tuple) else v)
                    j += 1
            # advance the cursor stack to the next leaf
            while stack:
                parent, i = stack.pop()
                i = i - 1 if reverse else i + 1
                if 0 <= i < len(parent[2]):
                    stack.append((parent, i))
                    node = load(parent[2][i])
                    while node[0] == BRANCH:
                        i2 = len(node[2]) - 1 if reverse else 0
                        stack.append((node, i2))
                        node = load(node[2][i2])
                    break
            else:
                return

    def _len(self, root: int) -> int:
        return _count(self._load(root)) if root else 0


class TreeView(_Reader):
    """A frozen tree on a held snapshot. Unaffected by later writes. Release it (or use ``with``)."""

    def __init__(self, tree: "CowTree"):
        self._snap = tree.pager.snapshot()
        self.root, self.txn = self._snap.root, self._snap.txn
        cache, read, check = tree._cache, self._snap.read, self._snap.check

        def load(pg):
            check()                 # released, or its pager closed: never serve (even cached) nodes
            n = cache.get(pg)
            if n is None:
                n = _decode(read(pg))
                cache[pg] = n
            return n
        super().__init__(load, read)

    def get(self, key: bytes, default=None):
        self._snap.check()
        return self._get(self.root, key, default)

    def range(self, lo=None, hi=None, reverse=False):
        check = self._snap.check
        check()
        for item in self._range(self.root, lo, hi, reverse):
            check()
            yield item

    def __len__(self):
        self._snap.check()
        return self._len(self.root)

    def __contains__(self, key):
        self._snap.check()
        return self._get(self.root, key, _MISSING) is not _MISSING

    def release(self):
        self._snap.release()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.release()


_MISSING = object()


# ------------------------------------------------------------------ the tree
class CowTree(_Reader):
    """Ordered bytes->bytes map. ``put``/``delete`` commit durably each call; ``with t.batch():`` = one commit."""

    CACHE_MAX = 200_000

    def __init__(self, directory_or_pager, fault=None, compress=None):
        from .packed import PackedPager, is_v3, open_pager
        if isinstance(directory_or_pager, (Pager, PackedPager)):
            self.pager, self._own = directory_or_pager, False
        else:
            # Opt-in page compression (K12e3): compress= or SOV_COW_COMPRESS=zstd1 formats a NEW
            # directory as v3. Unset (the default) leaves new and v1/v2 directories on the plain Pager.
            # The env flag applies to new directories only; an explicit compress= on a v1/v2 one raises.
            if not compress and is_v3(directory_or_pager) is None:
                compress = os.environ.get("SOV_COW_COMPRESS", "") or None
            self.pager, self._own = open_pager(directory_or_pager, fault=fault, compress=compress), True
        # Opt-in dense compaction (K12e3 c10): SOV_COW_COMPACT on a packed (v3) pager checks every
        # SOV_COW_COMPACT_EVERY commits and at compact(); default OFF leaves the commit path unchanged.
        from .packed import compact_settings
        on, every, factor = compact_settings() if isinstance(self.pager, PackedPager) else (False, 0, 0.0)
        self._cmp_every, self._cmp_factor, self._cmp_n = (every, factor, 0) if on else (0, 0.0, 0)
        self.compact_errors, self.compact_last_error = 0, ""
        self._cache: dict = {}
        self._w = None                # open WriteTxn
        self._wroot = 0
        self._dirty: set = set()      # pages allocated (and writable) in the open txn
        self._unencoded: set = set()  # dirty node pages whose bytes are produced at commit
        self._depth = 0
        super().__init__(self._load, self._read_raw)

    # -- page access
    def _read_raw(self, pg: int) -> bytes:
        if self._w is None:
            return self.pager.read(pg)
        return self._w.read(pg)                    # this txn's pending bytes, else the base page

    def _load(self, pg: int):
        n = self._cache.get(pg)
        if n is None:
            if pg in self._dirty:
                raise CowError(f"dirty page {pg} missing from cache")
            n = _decode(self._read_raw(pg))
            if len(self._cache) >= self.CACHE_MAX:
                self._trim()
            self._cache[pg] = n
        return n

    def _trim(self):
        self._cache = {pg: n for pg, n in self._cache.items() if pg in self._dirty}

    @property
    def root(self) -> int:
        return self._wroot if self._w is not None else self.pager.root

    # -- reads (live root; for the writer thread — other threads use view())
    def get(self, key: bytes, default=None):
        return self._get(self.root, key, default)

    def __contains__(self, key):
        return self._get(self.root, key, _MISSING) is not _MISSING

    def range(self, lo: Optional[bytes] = None, hi: Optional[bytes] = None, reverse: bool = False):
        """(key, value) for lo <= key < hi in key order (None = open end)."""
        return self._range(self.root, lo, hi, reverse)

    def items(self):
        return self._range(self.root, None, None)

    def __len__(self):
        return self._len(self.root)

    def view(self) -> TreeView:
        return TreeView(self)

    # -- transactions
    @contextmanager
    def batch(self):
        """Group commit: every put/delete inside is one atomic, durable commit at exit."""
        outer = self._w is None
        if outer:
            self._begin()
        self._depth += 1
        try:
            yield self
        except BaseException:
            self._depth -= 1
            if outer:
                self._abort()
            raise
        self._depth -= 1
        if outer:
            self._commit()

    def _begin(self):
        self._w = self.pager.begin()
        self._wroot = self._w.base.root
        self._dirty, self._unencoded = set(), set()

    def _commit(self):
        w = self._w
        try:
            for pg in self._unencoded:
                w.write(pg, _encode(self._cache[pg]))
            w.set_root(self._wroot)
            w.commit()
        except BaseException:
            self._cache.clear()
            raise
        finally:
            self._w, self._dirty, self._unencoded = None, set(), set()
        if self._cmp_every:
            self._cmp_n += 1
            if self._cmp_n % self._cmp_every == 0:
                # The write above is already durable: a compaction failure (I/O error, ENOSPC, bug) must
                # never surface as a failed put (a caller would retry and duplicate). Its commits are
                # ordinary COW commits, so a torn one leaves the last good meta; count it and go on.
                try:
                    self.pager.maybe_compact_dense(self._cmp_factor)
                except Exception as e:  # noqa: BLE001
                    self.compact_errors += 1
                    self.compact_last_error = repr(e)

    def compact(self):
        """Checkpoint hook: dense-compact a packed pager when SOV_COW_COMPACT is on; else a no-op."""
        if self._cmp_every and self._w is None:
            return self.pager.maybe_compact_dense(self._cmp_factor)
        return None

    def _abort(self):
        self._w.abort()
        self._w, self._dirty, self._unencoded = None, set(), set()
        self._cache.clear()          # dirty entries held uncommitted content for reusable page numbers

    @contextmanager
    def _txn(self):
        if self._w is not None:
            yield
            return
        self._begin()
        try:
            yield
        except BaseException:
            self._abort()
            raise
        self._commit()

    # -- page writes
    def _alloc(self) -> int:
        pg = self._w.alloc()
        self._cache.pop(pg, None)
        self._dirty.add(pg)
        return pg

    def _free(self, pg: int):
        self._w.free(pg)
        self._cache.pop(pg, None)
        self._dirty.discard(pg)
        self._unencoded.discard(pg)

    def _store(self, node, old: int) -> int:
        if old in self._dirty:
            pg = old
        else:
            pg = self._alloc()
            if old:
                self._free(old)
        self._cache[pg] = node
        self._unencoded.add(pg)          # encoded once at commit, however often a batch rewrites it
        return pg

    def _place(self, node, old: int) -> List[Tuple[Optional[bytes], int, int]]:
        out = []
        for i, (sep, piece) in enumerate(_split(node)):
            pg = self._store(piece, old) if i == 0 else self._store(piece, 0)
            out.append((sep, pg, _count(piece)))
        return out

    def _write_overflow(self, value: bytes) -> Tuple[int, int]:
        chunks = [value[i:i + OVF_DATA] for i in range(0, len(value), OVF_DATA)]
        pgs = [self._alloc() for _ in chunks]
        for i, (pg, c) in enumerate(zip(pgs, chunks)):
            self._w.write(pg, _Q.pack(pgs[i + 1] if i + 1 < len(pgs) else 0) + c)
        return pgs[0], len(value)

    # -- mutations
    def put(self, key: bytes, value: bytes) -> None:
        key, value = bytes(key), bytes(value)
        if not key or len(key) > MAX_KEY:
            raise ValueError(f"key length must be 1..{MAX_KEY}")
        with self._txn():
            v = self._write_overflow(value) if len(value) > INLINE_MAX else value
            if not self._wroot:
                self._wroot = self._store((LEAF, [key], [v]), 0)
                return
            pieces = self._ins(self._wroot, key, v)
            self._set_root(pieces)

    def delete(self, key: bytes) -> bool:
        key = bytes(key)
        if self._get(self.root, key, _MISSING) is _MISSING:
            return False
        with self._txn():
            pieces, _ = self._del(self._wroot, key)
            self._set_root(pieces)
        return True

    def _set_root(self, pieces):
        while len(pieces) > 1:
            node = (BRANCH, [p[0] for p in pieces[1:]], [p[1] for p in pieces], [p[2] for p in pieces])
            pieces = self._place(node, 0)
        if not pieces:
            self._wroot = 0
            return
        pg = pieces[0][1]
        node = self._load(pg)
        while node[0] == BRANCH and len(node[2]) == 1:      # collapse single-child roots
            child = node[2][0]
            self._free(pg)
            pg, node = child, self._load(child)
        if node[0] == LEAF and not node[1]:
            self._free(pg)
            pg = 0
        self._wroot = pg

    def _ins(self, pg: int, key: bytes, v):
        node = self._load(pg)
        if node[0] == LEAF:
            keys, vals = list(node[1]), list(node[2])
            i = bisect_left(keys, key)
            if i < len(keys) and keys[i] == key:
                old = vals[i]
                if isinstance(old, tuple):
                    self._drop_overflow(old)
                vals[i] = v
            else:
                keys.insert(i, key)
                vals.insert(i, v)
            return self._place((LEAF, keys, vals), pg)
        i = bisect_right(node[1], key)
        sub = self._ins(node[2][i], key, v)
        keys, kids, cnts = list(node[1]), list(node[2]), list(node[3])
        kids[i:i + 1] = [p[1] for p in sub]
        cnts[i:i + 1] = [p[2] for p in sub]
        keys[i:i] = [p[0] for p in sub[1:]]
        return self._place((BRANCH, keys, kids, cnts), pg)

    def _drop_overflow(self, v):
        pg, left = v
        while left > 0:
            nxt = _Q.unpack_from(self._read_raw(pg), 0)[0]
            self._free(pg)
            left -= OVF_DATA
            pg = nxt

    def _del(self, pg: int, key: bytes):
        """Returns (pieces, underfull)."""
        node = self._load(pg)
        if node[0] == LEAF:
            keys, vals = list(node[1]), list(node[2])
            i = bisect_left(keys, key)
            old = vals[i]
            if isinstance(old, tuple):
                self._drop_overflow(old)
            del keys[i], vals[i]
            new = (LEAF, keys, vals)
            return self._place(new, pg), _node_size(new) < MIN_FILL
        i = bisect_right(node[1], key)
        sub, under = self._del(node[2][i], key)
        keys, kids, cnts = list(node[1]), list(node[2]), list(node[3])
        if not sub and keys:
            del keys[i - 1 if i > 0 else 0]
        kids[i:i + 1] = [p[1] for p in sub]
        cnts[i:i + 1] = [p[2] for p in sub]
        keys[i:i] = [p[0] for p in sub[1:]]
        if under and len(kids) > 1:
            j = i if i + 1 < len(kids) else i - 1          # merge kids[j] and kids[j+1]
            a, b = self._load(kids[j]), self._load(kids[j + 1])
            if a[0] == LEAF:
                merged = (LEAF, a[1] + b[1], a[2] + b[2])
            else:
                merged = (BRANCH, a[1] + [keys[j]] + b[1], a[2] + b[2], a[3] + b[3])
            pa, pb = kids[j], kids[j + 1]
            self._free(pb)
            if not merged[1] and merged[0] == LEAF:
                self._free(pa)
                res = []
            else:
                res = self._place(merged, pa)
            kids[j:j + 2] = [p[1] for p in res]
            cnts[j:j + 2] = [p[2] for p in res]
            keys[j:j + 1] = [p[0] for p in res[1:]]
        if not kids:
            self._free(pg)
            return [], True
        new = (BRANCH, keys, kids, cnts)
        return self._place(new, pg), _node_size(new) < MIN_FILL

    # -- misc
    def stats(self) -> dict:
        depth, node = 0, (self._load(self.root) if self.root else None)
        while node is not None:
            depth += 1
            node = self._load(node[2][0]) if node[0] == BRANCH else None
        return {"entries": len(self), "depth": depth, "pages": self.pager.meta.pages,
                "free_entries": len(self.pager.free_entries())}

    def close(self):
        if self._w is not None:
            self._abort()
        if self._own:
            self.pager.close()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()
