"""Data plane sharding service implementation.

Provides hash-based, range-based, and consistent hash partitioning
strategies with shard metadata management, operation routing,
rebalancing, and monitoring capabilities.
"""

import bisect
import copy
import functools
import re
import hashlib
import threading
import time
from typing import Any, Callable, Dict, List, Optional, Tuple

from services.data_plane.optional.sharding.interfaces import (
    IShardingService,
    ShardingStrategy,
    ShardStatus,
)


class _ConsistentHashRing:
    """Consistent hash ring for distributing keys across shards.

    Uses virtual nodes to improve distribution uniformity. Each physical
    shard is mapped to multiple positions on the hash ring.
    """

    def __init__(self, num_virtual_nodes: int = 128):
        """Initialize the consistent hash ring.

        Args:
            num_virtual_nodes: Number of virtual nodes per physical shard.
        """
        self._num_virtual_nodes = num_virtual_nodes
        self._ring: List[int] = []  # Sorted list of hash positions
        self._ring_map: Dict[int, str] = {}  # hash position -> shard_id
        self._shard_positions: Dict[str, List[int]] = {}  # shard_id -> [positions]

    def add_node(self, shard_id: str) -> None:
        """Add a shard to the hash ring.

        Args:
            shard_id: The shard identifier to add.
        """
        positions = []
        for i in range(self._num_virtual_nodes):
            vnode_key = f"{shard_id}:vnode:{i}"
            hash_val = self._hash(vnode_key)
            positions.append(hash_val)
            self._ring_map[hash_val] = shard_id
            bisect.insort(self._ring, hash_val)
        self._shard_positions[shard_id] = positions

    def remove_node(self, shard_id: str) -> None:
        """Remove a shard from the hash ring.

        Args:
            shard_id: The shard identifier to remove.
        """
        positions = self._shard_positions.pop(shard_id, [])
        for pos in positions:
            self._ring_map.pop(pos, None)
            idx = bisect.bisect_left(self._ring, pos)
            if idx < len(self._ring) and self._ring[idx] == pos:
                self._ring.pop(idx)

    def get_node(self, key: str, accept: Optional[Callable[[str], bool]] = None) -> Optional[str]:
        """Get the shard responsible for a key.

        Args:
            key: The key to look up.
            accept: Optional predicate; nodes failing it are skipped
                (walks clockwise to the next accepted node).

        Returns:
            Shard ID or None if no (accepted) node is on the ring.
        """
        if not self._ring:
            return None

        hash_val = self._hash(canonical_key_text(key))
        n = len(self._ring)
        start = bisect.bisect_right(self._ring, hash_val)
        for step in range(n):
            node = self._ring_map[self._ring[(start + step) % n]]
            if accept is None or accept(node):
                return node
        return None

    @staticmethod
    def _hash(key: str) -> int:
        """Compute a hash value for the given key.

        Args:
            key: String to hash.

        Returns:
            Integer hash value.
        """
        # Stable across processes (unlike built-in hash()).
        return int(hashlib.md5(key.encode()).hexdigest(), 16)


MAX_SHARD_ID_LEN = 128
MAX_ENDPOINT_LEN = 512
MAX_OPERATION_LEN = 32
DEFAULT_MAX_RECORDS = 1_000_000
_PRINTABLE_RE = re.compile(r"^[\x21-\x7e]+$")


def _validate_shard_id(shard_id: Any, what: str = "shard_id") -> None:
    """Raise ValueError unless shard_id is a short printable str (no echo)."""
    if not isinstance(shard_id, str):
        raise ValueError(f"{what} must be a str, got {type(shard_id).__name__}")
    if not 1 <= len(shard_id) <= MAX_SHARD_ID_LEN or not _PRINTABLE_RE.match(shard_id):
        raise ValueError(
            f"{what} must be 1-{MAX_SHARD_ID_LEN} printable non-space ASCII characters")


def _validate_endpoint(endpoint: Any) -> None:
    """Raise ValueError unless endpoint is a short printable str (no echo)."""
    if not isinstance(endpoint, str):
        raise ValueError(f"endpoint must be a str, got {type(endpoint).__name__}")
    if not 1 <= len(endpoint) <= MAX_ENDPOINT_LEN or not _PRINTABLE_RE.match(endpoint):
        raise ValueError(
            f"endpoint must be 1-{MAX_ENDPOINT_LEN} printable non-space ASCII characters")


def _validate_key(key: Any) -> None:
    """Raise ValueError if key cannot be used as a shard key (no echo).

    NaN is refused (AUD32-4/5): NaN != NaN, so a NaN key can never be found
    again, and it has no place in a range."""
    try:
        hash(key)
    except TypeError:
        raise ValueError(
            f"Sharding key must be hashable, got {type(key).__name__}") from None
    if _contains_nan(key):
        raise ValueError("Sharding key must not be NaN")


def _contains_nan(key: Any) -> bool:
    if isinstance(key, float):
        return key != key
    if isinstance(key, tuple):
        return any(_contains_nan(k) for k in key)
    return False


def _canon_num(v: Any) -> Any:
    """bool -> int, integral float (incl. -0.0) -> int; else unchanged."""
    if isinstance(v, bool):
        return int(v)
    if isinstance(v, float) and v.is_integer():
        return int(v)
    return v


def canonical_key_text(key: Any) -> str:
    """Text hashed to place a key on the ring (AUD32-4).

    Keys that compare equal in Python (and so share one slot in the shard
    record maps) hash identically: ``1``, ``True`` and ``1.0`` give ``'1'``,
    ``-0.0`` and ``0`` give ``'0'``; tuples are canonicalised element-wise
    (``(True,)`` == ``(1,)``). For ints and strs the text equals ``str(key)``,
    so their placement is unchanged; note ``1`` and ``'1'`` both give ``'1'``
    and share a ring position (they were already colliding and stay that way;
    they are still different records).
    """
    if isinstance(key, tuple):
        inner = ", ".join(repr(k) if isinstance(k, str) else canonical_key_text(k)
                          for k in key)
        return "(" + inner + ("," if len(key) == 1 else "") + ")"
    return str(_canon_num(key))


def _sid_label(shard_id: Any) -> str:
    """Quote a shard id for an error message only if it is a valid id."""
    try:
        _validate_shard_id(shard_id)
    except ValueError:
        return "<invalid shard id>"
    return repr(shard_id)


def _locked(fn: Callable) -> Callable:
    """Run a method under the service's re-entrant lock."""
    @functools.wraps(fn)
    def wrapper(self: "DataPlaneShardingService", *args: Any, **kwargs: Any) -> Any:
        with self._lock:
            return fn(self, *args, **kwargs)
    return wrapper


class DataPlaneShardingService(IShardingService):
    """Full data plane sharding service implementation.

    Supports hash-based, range-based, and consistent hash partitioning
    strategies. Maintains shard metadata including ranges, endpoints, and
    status. Provides key routing, dynamic shard management, rebalancing,
    and monitoring.
    """

    def __init__(self, strategy: str = "hash",
                 num_virtual_nodes: int = 128,
                 max_records: int = DEFAULT_MAX_RECORDS):
        """Initialize the sharding service.

        Args:
            strategy: Partitioning strategy - 'hash', 'range', or 'consistent_hash'.
            num_virtual_nodes: Virtual nodes per shard for consistent hashing.
            max_records: Cap on rows held across all shards (in-memory
                store); inserting a new key past it raises ValueError.

        Raises:
            ValueError: If strategy is not recognized.
        """
        if isinstance(max_records, bool) or not isinstance(max_records, int) \
                or max_records < 1:
            raise ValueError("max_records must be a positive int")
        strategy_map = {
            "hash": ShardingStrategy.HASH,
            "range": ShardingStrategy.RANGE,
            "consistent_hash": ShardingStrategy.CONSISTENT_HASH,
        }
        if not isinstance(strategy, str) or strategy not in strategy_map:
            raise ValueError(
                "Unknown sharding strategy. "
                f"Must be one of: {list(strategy_map.keys())}"
            )

        # One RLock guards routing, writes, map changes and data moves;
        # rebalance holds it for the whole move so no write can interleave.
        self._lock = threading.RLock()
        self._strategy: ShardingStrategy = strategy_map[strategy]
        self._shards: Dict[str, Dict[str, Any]] = {}
        self._shard_list: List[str] = []  # Ordered list for hash strategy
        self._hash_ring: Optional[_ConsistentHashRing] = None
        self._num_virtual_nodes = num_virtual_nodes

        # Per-shard record store: shard_id -> {key: row-or-None}
        # The shard map and this store are in-memory only (not persisted).
        self._data: Dict[str, Dict[Any, Any]] = {}
        self._max_records = max_records
        self._total_records = 0
        # Routing redirects left by migrate_shard: source -> target.
        self._redirects: Dict[str, str] = {}
        # Cached range shard ids sorted by range_start (None = stale).
        self._ranges_cache: Optional[List[str]] = None
        # True once a write has been routed through route_operation. The
        # engine facade does not route table DML here (AR-6), so a facade
        # rebalance/split_shard moves no table data.
        self._routing_wired: bool = False

        # Both hash strategies use the ring so adding a node moves ~1/N keys
        # (modulo placement remapped ~75% of keys going 3 -> 4 shards).
        if self._strategy in (ShardingStrategy.HASH, ShardingStrategy.CONSISTENT_HASH):
            self._hash_ring = _ConsistentHashRing(num_virtual_nodes=num_virtual_nodes)

        # Statistics
        self._stats: Dict[str, Any] = {
            "total_lookups": 0,
            "total_routes": 0,
            "shard_distribution": {},
            "operations": {"read": 0, "write": 0, "delete": 0, "other": 0},
            "created_at": time.time(),
        }

    # ------------------------------------------------------------------
    # Shard Management
    # ------------------------------------------------------------------

    @_locked
    def add_shard(self, shard_id: str, endpoint: str,
                  range_start: Optional[Any] = None,
                  range_end: Optional[Any] = None) -> None:
        """Add a new shard to the cluster.

        Args:
            shard_id: Unique shard identifier.
            endpoint: Network endpoint for the shard.
            range_start: Start of key range (required for range strategy).
            range_end: End of key range (required for range strategy).

        Raises:
            ValueError: If shard_id already exists or range params are
                missing for range strategy.
        """
        _validate_shard_id(shard_id)
        _validate_endpoint(endpoint)
        if shard_id in self._shards:
            raise ValueError(f"Shard '{shard_id}' already exists")

        if self._strategy == ShardingStrategy.RANGE:
            self._validate_new_range(range_start, range_end)

        metadata: Dict[str, Any] = {
            "endpoint": endpoint,
            "status": ShardStatus.ACTIVE,
            "range_start": range_start,
            "range_end": range_end,
            "records": 0,
            "created_at": time.time(),
            "last_accessed": None,
        }

        self._shards[shard_id] = metadata
        self._shard_list.append(shard_id)
        self._data[shard_id] = {}
        self._stats["shard_distribution"][shard_id] = 0
        self._ranges_cache = None

        # Update consistent hash ring if applicable
        if self._hash_ring is not None:
            self._hash_ring.add_node(shard_id)

    @_locked
    def remove_shard(self, shard_id: str) -> bool:
        """Remove a shard from the cluster.

        Args:
            shard_id: Shard identifier to remove.

        Returns:
            True if shard was removed, False if not found.

        Raises:
            ValueError: If the shard still holds rows (including the last
                shard: removing it would orphan data). An empty last shard
                may be removed; routing then returns routed=False.
        """
        if shard_id not in self._shards:
            return False

        if self._strategy == ShardingStrategy.RANGE:
            ordered = self._sorted_ranges()
            if len(ordered) > 2 and shard_id not in (ordered[0], ordered[-1]):
                raise ValueError(
                    f"Removing interior range shard '{shard_id}' would leave a gap"
                )
        if shard_id in self._redirects:
            # AUD10-12 r2: a migrated source still owns its key range in the
            # range map / hash ring; only the redirect sends those keys to
            # the target. Removing it would drop the redirect and orphan the
            # target's rows, so refuse (remove the target's data first or
            # keep the source as a routing stub).
            raise ValueError(
                f"Shard {shard_id!r} was migrated to "
                f"{self._redirects[shard_id]!r} and still routes its keys "
                "there; it cannot be removed"
            )
        if self._data.get(shard_id):
            raise ValueError(
                f"Shard {shard_id!r} still holds {len(self._data[shard_id])} "
                "record(s); move them before removing it"
            )

        del self._shards[shard_id]
        self._ranges_cache = None
        self._data.pop(shard_id, None)
        self._redirects.pop(shard_id, None)
        for src in [s for s, t in self._redirects.items() if t == shard_id]:
            del self._redirects[src]
        if shard_id in self._shard_list:
            self._shard_list.remove(shard_id)
        self._stats["shard_distribution"].pop(shard_id, None)

        if self._hash_ring is not None:
            self._hash_ring.remove_node(shard_id)

        return True

    @_locked
    def get_all_shards(self) -> List[str]:
        """Get all shard IDs in the cluster.

        Returns:
            List of shard IDs.
        """
        return list(self._shard_list)

    @_locked
    def get_shard_info(self, shard_id: str) -> Optional[Dict[str, Any]]:
        """Get detailed metadata for a shard.

        Args:
            shard_id: Shard identifier.

        Returns:
            Dictionary with shard metadata, or None if not found.
        """
        meta = self._shards.get(shard_id)
        if meta is None:
            return None
        return {
            "shard_id": shard_id,
            "endpoint": meta["endpoint"],
            "status": meta["status"].value,
            "range_start": meta["range_start"],
            "range_end": meta["range_end"],
            "records": meta["records"],
            "created_at": meta["created_at"],
            "last_accessed": meta["last_accessed"],
            "lookups": self._stats["shard_distribution"].get(shard_id, 0),
            "redirected_to": self._redirects.get(shard_id),
        }

    @_locked
    def set_shard_status(self, shard_id: str, status: ShardStatus) -> bool:
        """Update the status of a shard.

        Args:
            shard_id: Shard identifier.
            status: New status value.

        Returns:
            True if status was updated, False if shard not found.
        """
        if shard_id not in self._shards:
            return False
        self._shards[shard_id]["status"] = status
        return True

    # ------------------------------------------------------------------
    # Key Routing
    # ------------------------------------------------------------------

    @_locked
    def get_shard(self, key: Any) -> Optional[str]:
        """Route a key to the appropriate shard.

        Uses the configured strategy (hash, range, or consistent_hash)
        to determine which shard owns the given key.

        Args:
            key: The key to route.

        Returns:
            Shard ID the key maps to, or None if no shard found.
        """
        _validate_key(key)
        if not self._shards:
            return None

        # Only route to active shards
        active_shards = [
            sid for sid, meta in self._shards.items()
            if meta["status"] == ShardStatus.ACTIVE
        ]
        if not active_shards:
            return None

        shard_id: Optional[str] = None

        shard_id = self._owner(key, active_only=True)

        if shard_id is not None:
            self._record_lookup(shard_id)

        return shard_id

    def _owner(self, key: Any, active_only: bool = False) -> Optional[str]:
        """Compute the owning shard of a key under the current layout.

        Args:
            key: Key to route.
            active_only: If True, only ACTIVE shards are eligible (hash
                strategies walk to the next active node; range returns None).

        Returns:
            Shard ID or None.
        """
        def ok(sid: str) -> bool:
            return (not active_only
                    or self._shards[sid]["status"] == ShardStatus.ACTIVE)

        if self._strategy == ShardingStrategy.RANGE:
            sid = self._route_range(key)
            if sid is None:
                return None
            sid = self._resolve(sid)
            return sid if ok(sid) else None
        if self._hash_ring is None:
            return None
        node = self._hash_ring.get_node(
            key, accept=lambda s: ok(self._resolve(s)))
        return None if node is None else self._resolve(node)

    def _resolve(self, shard_id: str) -> str:
        """Follow migrate_shard redirects (kept acyclic, depth <= 1)."""
        return self._redirects.get(shard_id, shard_id)

    # -- range layout helpers ------------------------------------------

    def _sorted_ranges(self) -> List[str]:
        """Range shard IDs sorted by range_start (None start first).

        Cached; every change to the shard set or a range bound must set
        ``self._ranges_cache = None``. Returns a fresh list.
        """
        if self._ranges_cache is None:
            self._ranges_cache = sorted(
                self._shards,
                key=lambda sid: (self._shards[sid]["range_start"] is not None,
                                 self._shards[sid]["range_start"]),
            )
        return list(self._ranges_cache)

    def _validate_new_range(self, start: Any, end: Any) -> None:
        """Ensure a new range keeps the layout sorted, disjoint and contiguous.

        A None bound means unbounded. The new range must be non-empty and
        attach exactly to the low or high edge of the existing layout.

        Raises:
            ValueError: On empty, overlapping or gapped ranges, or a bool /
                NaN bound (AUD32-5: such keys are refused by routing).
        """
        for bound in (start, end):
            if isinstance(bound, bool) or (isinstance(bound, float) and bound != bound):
                raise ValueError("Range bounds must not be bool or NaN")
        try:
            empty = start is not None and end is not None and not start < end
        except TypeError:
            raise ValueError(
                f"Range bounds of types {type(start).__name__} and "
                f"{type(end).__name__} are not comparable") from None
        if empty:
            raise ValueError("Empty range: range_start must be < range_end")
        ordered = self._sorted_ranges()
        if not ordered:
            return
        lo = self._shards[ordered[0]]["range_start"]
        hi = self._shards[ordered[-1]]["range_end"]
        # Attach on the high side
        if hi is not None and start is not None and start == hi:
            return
        # Attach on the low side
        if lo is not None and end is not None and end == lo:
            return
        # Classify the failure for a useful message
        overlaps = False
        try:
            for sid in ordered:
                s0 = self._shards[sid]["range_start"]
                e0 = self._shards[sid]["range_end"]
                starts_before_end = e0 is None or start is None or start < e0
                ends_after_start = s0 is None or end is None or s0 < end
                if starts_before_end and ends_after_start:
                    overlaps = True
                    break
        except TypeError:
            raise ValueError(
                "New range bounds are not comparable with the existing "
                "layout's bounds") from None
        kind = "overlaps" if overlaps else "leaves a gap with"
        raise ValueError(
            f"New range {kind} the existing layout; ranges must be sorted, "
            "non-overlapping and contiguous (None = unbounded)"
        )

    @_locked
    def split_shard(self, shard_id: str, new_shard_id: str, endpoint: str,
                    split_key: Any) -> None:
        """Split a range shard at split_key; the upper half goes to a new shard.

        Only the range map changes; call rebalance() to move the data.

        Raises:
            ValueError: If not range strategy, shard unknown, or split_key
                is not strictly inside the shard's range.
        """
        if self._strategy != ShardingStrategy.RANGE:
            raise ValueError("split_shard requires the range strategy")
        _validate_shard_id(new_shard_id, "new_shard_id")
        _validate_endpoint(endpoint)
        _validate_key(split_key)
        if shard_id not in self._shards:
            raise ValueError(f"Shard {_sid_label(shard_id)} does not exist")
        if new_shard_id in self._shards:
            raise ValueError(f"Shard '{new_shard_id}' already exists")
        if shard_id in self._redirects:
            raise ValueError(
                f"Shard {shard_id!r} was migrated; split its target instead")
        meta = self._shards[shard_id]
        s0, e0 = meta["range_start"], meta["range_end"]
        if split_key is None:
            raise ValueError("split_key must not be None")
        if isinstance(split_key, bool):
            raise ValueError("split_key must not be a bool")
        try:
            outside = (s0 is not None and not s0 < split_key) or \
                (e0 is not None and not split_key < e0)
        except TypeError:
            raise ValueError(
                f"split_key ({type(split_key).__name__}) is not comparable "
                "with the shard's range bounds") from None
        if outside:
            raise ValueError("split_key is not strictly inside the shard's range")
        self._ranges_cache = None
        meta["range_end"] = split_key
        self._shards[new_shard_id] = {
            "endpoint": endpoint, "status": ShardStatus.ACTIVE,
            "range_start": split_key, "range_end": e0, "records": 0,
            "created_at": time.time(), "last_accessed": None,
        }
        self._shard_list.append(new_shard_id)
        self._data[new_shard_id] = {}
        self._stats["shard_distribution"][new_shard_id] = 0

    def _route_range(self, key: Any) -> Optional[str]:
        """Route using range boundaries (None bound = unbounded).

        Args:
            key: Key to route.

        Returns:
            Shard ID or None (only possible outside an edge-bounded layout).

        Raises:
            ValueError: If the key is None, a bool, NaN, or not comparable with the
                range bounds (for example a str key against int bounds).
        """
        if key is None:
            raise ValueError("Range sharding key must not be None")
        if isinstance(key, bool):
            raise ValueError("Range sharding key must not be a bool")
        if isinstance(key, float) and key != key:
            raise ValueError("Range sharding key must not be NaN")
        for shard_id in self._sorted_ranges():
            meta = self._shards[shard_id]
            for bound in (meta["range_start"], meta["range_end"]):
                if bound is None:
                    continue
                try:
                    bound <= key
                    key < bound
                except TypeError:
                    raise ValueError(
                        f"Range sharding key of type {type(key).__name__} is not "
                        f"comparable with range bound of type "
                        f"{type(bound).__name__} of shard '{shard_id}'"
                    ) from None
        for shard_id in self._sorted_ranges():
            meta = self._shards[shard_id]
            r_start = meta["range_start"]
            r_end = meta["range_end"]
            if (r_start is None or r_start <= key) and (r_end is None or key < r_end):
                return shard_id
        return None

    def _record_lookup(self, shard_id: str) -> None:
        """Record a lookup in statistics.

        Args:
            shard_id: Shard that was looked up.
        """
        self._stats["total_lookups"] += 1
        self._stats["shard_distribution"][shard_id] = (
            self._stats["shard_distribution"].get(shard_id, 0) + 1
        )
        if shard_id in self._shards:
            self._shards[shard_id]["last_accessed"] = time.time()

    # ------------------------------------------------------------------
    # Operation Routing
    # ------------------------------------------------------------------

    @_locked
    def route_operation(self, operation: str, key: Any,
                        data: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        """Route a database operation to the correct shard.

        Determines the target shard for the operation and returns
        routing information including the shard endpoint.

        Args:
            operation: Operation type (e.g., 'read', 'write', 'delete').
            key: The key for routing.
            data: Optional data payload for the operation.

        Returns:
            Dictionary with routing information:
                - shard_id: Target shard ID (or None).
                - endpoint: Target endpoint (or None).
                - operation: The operation type.
                - key: The routing key.
                - routed: Whether routing succeeded.
        """
        if not isinstance(operation, str) or not 1 <= len(operation) <= MAX_OPERATION_LEN:
            raise ValueError(
                f"operation must be a str of 1-{MAX_OPERATION_LEN} characters")
        _validate_key(key)
        if data is not None:
            data = copy.deepcopy(data)  # never alias the caller's object
        shard_id = self.get_shard(key)

        # Track operation type
        op_key = ("write" if operation in ("write", "insert", "update", "upsert")
                  else operation if operation in ("read", "delete") else "other")
        self._stats["operations"][op_key] += 1
        self._stats["total_routes"] += 1

        if shard_id is None:
            return {
                "shard_id": None,
                "endpoint": None,
                "operation": operation,
                "key": key,
                "routed": False,
            }

        meta = self._shards[shard_id]

        # Track records by key: an update of an existing key is not a new record.
        if operation in ("write", "insert", "update", "upsert"):
            self._routing_wired = True
            loc = self._locate(key)
            if loc is not None and loc != shard_id:
                # Key still lives on its old shard (pre-rebalance); update in place.
                shard_id, meta = loc, self._shards[loc]
            store = self._data[shard_id]
            if key in store:
                if data is not None:
                    store[key] = data
            else:
                if self._total_records >= self._max_records:
                    raise ValueError(
                        f"Sharding store is full ({self._max_records} records)")
                store[key] = data
                self._total_records += 1
            meta["records"] = len(store)
        elif operation == "delete":
            loc = self._locate(key)
            if loc is not None:
                if key in self._data[loc]:
                    del self._data[loc][key]
                    self._total_records -= 1
                self._shards[loc]["records"] = len(self._data[loc])

        return {
            "shard_id": shard_id,
            "endpoint": meta["endpoint"],
            "operation": operation,
            "key": key,
            "routed": True,
        }

    # ------------------------------------------------------------------
    # Rebalancing
    # ------------------------------------------------------------------

    def _locate(self, key: Any) -> Optional[str]:
        """Find the shard currently holding key (owner first, then scan)."""
        owner = self._owner(key)
        if owner is not None and key in self._data.get(owner, {}):
            return owner
        for sid, store in self._data.items():
            if key in store:
                return sid
        return None

    @_locked
    def get_record(self, key: Any) -> Any:
        """Return the row stored for key, or None if absent."""
        _validate_key(key)
        sid = self._locate(key)
        return None if sid is None else copy.deepcopy(self._data[sid][key])

    @_locked
    def get_shard_records(self, shard_id: str) -> Dict[Any, Any]:
        """Return a deep copy of the {key: row} map held by one shard."""
        return copy.deepcopy(self._data.get(shard_id, {}))

    def _copy_row(self, target: str, key: Any, row: Any) -> None:
        """Copy one row to a target shard (hook point for real transport)."""
        self._data[target][key] = row

    def _delete_row(self, source: str, key: Any) -> None:
        """Delete one row from a source shard."""
        del self._data[source][key]

    @_locked
    def rebalance(self) -> Dict[str, Any]:
        """Move every misplaced row to the shard that owns it now.

        Protocol: copy all misplaced rows to their targets, switch the
        placement (owner lookups now resolve on the target), then delete
        from the sources. On any error the whole operation is rolled back
        so the old layout is intact, and the error is re-raised. Only the
        shards involved are marked REBALANCING during the move.

        If no write has ever been routed through this service (the engine
        facade does not route table DML here yet), nothing can move: the
        result has ``status`` "routing_not_wired", ``rebalanced`` False and
        ``moved`` 0, and never claims rows are on their owning shard.

        Returns:
            Dictionary with strategy, shards, status ("rebalanced",
            "no_moves" or "routing_not_wired"), rebalanced, moved,
            migrations ([{from_shard, to_shard, records}]) and message.

        Raises:
            RuntimeError: If the move failed (after rollback).
        """
        if not self._routing_wired:
            return {
                "strategy": self._strategy.value, "shards": len(self._shards),
                "status": "routing_not_wired",
                "rebalanced": False, "moved": 0, "migrations": [],
                "message": ("Shard routing is not wired for table data; "
                            "no rows were moved"),
            }
        moves: List[Tuple[Any, str, str]] = []
        for sid, store in self._data.items():
            for key in store:
                # Only ACTIVE shards may receive rows; a key whose owner is
                # inactive (range) stays where it is.
                owner = self._owner(key, active_only=True)
                if owner is not None and owner != sid:
                    moves.append((key, sid, owner))

        involved = sorted({m[1] for m in moves} | {m[2] for m in moves})
        if not moves:
            return {
                "strategy": self._strategy.value, "shards": len(self._shards),
                "status": "no_moves",
                "rebalanced": False, "moved": 0, "migrations": [],
                "message": "All routed rows already on their owning shard",
            }

        statuses = {sid: self._shards[sid]["status"] for sid in involved}
        for sid in involved:
            self._shards[sid]["status"] = ShardStatus.REBALANCING
        copied: List[Tuple[Any, str, str, bool, Any]] = []
        deleted: List[Tuple[Any, str, Any]] = []
        try:
            for key, src, dst in moves:          # 1. copy
                had = key in self._data[dst]
                prev = self._data[dst].get(key)
                self._copy_row(dst, key, self._data[src][key])
                copied.append((key, src, dst, had, prev))
            # 2. switch: _locate prefers the owner, so reads now hit the target.
            for key, src, dst in moves:          # 3. delete from source
                row = self._data[src][key]
                self._delete_row(src, key)
                deleted.append((key, src, row))
        except Exception as exc:
            # Undo exactly what this move did (the lock is held for the whole
            # move, so no accepted write can be lost by the undo).
            for key, src, row in reversed(deleted):
                self._data[src][key] = row
            for key, src, dst, had, prev in reversed(copied):
                if had:
                    self._data[dst][key] = prev
                else:
                    self._data[dst].pop(key, None)
            raise RuntimeError(f"rebalance failed and was rolled back: {exc}") from exc
        finally:
            for sid, st in statuses.items():
                self._shards[sid]["status"] = st
            for sid in self._shards:
                self._shards[sid]["records"] = len(self._data[sid])

        counts: Dict[Tuple[str, str], int] = {}
        for _, src, dst in moves:
            counts[(src, dst)] = counts.get((src, dst), 0) + 1
        migrations = [{"from_shard": a, "to_shard": b, "records": n}
                      for (a, b), n in sorted(counts.items())]
        return {
            "strategy": self._strategy.value, "shards": len(self._shards),
            "status": "rebalanced",
            "rebalanced": True, "moved": len(moves), "migrations": migrations,
            "message": f"Moved {len(moves)} row(s) across {len(involved)} shards",
        }

    # ------------------------------------------------------------------
    # Statistics and Monitoring
    # ------------------------------------------------------------------

    @_locked
    def get_stats(self) -> Dict[str, Any]:
        """Get sharding statistics and monitoring data.

        Returns:
            Dictionary containing:
                - strategy: Sharding strategy name.
                - total_shards: Number of shards.
                - active_shards: Number of active shards.
                - total_lookups: Total key lookups performed.
                - total_routes: Total operations routed.
                - shard_distribution: Lookup counts per shard.
                - operations: Counts by operation type.
                - shards: Per-shard details.
                - uptime_seconds: Time since service creation.
        """
        now = time.time()
        active_count = sum(
            1 for meta in self._shards.values()
            if meta["status"] == ShardStatus.ACTIVE
        )
        total_records = sum(
            meta["records"] for meta in self._shards.values()
        )

        shard_details: Dict[str, Dict[str, Any]] = {}
        for sid, meta in self._shards.items():
            detail: Dict[str, Any] = {
                "endpoint": meta["endpoint"],
                "status": meta["status"].value,
                "records": meta["records"],
                "created_at": meta["created_at"],
                "last_accessed": meta["last_accessed"],
                "lookups": self._stats["shard_distribution"].get(sid, 0),
            }
            if self._strategy == ShardingStrategy.RANGE:
                detail["range"] = (meta["range_start"], meta["range_end"])
            shard_details[sid] = detail

        return {
            "strategy": self._strategy.value,
            "total_shards": len(self._shards),
            "active_shards": active_count,
            "total_lookups": self._stats["total_lookups"],
            "total_routes": self._stats["total_routes"],
            "total_records": total_records,
            "shard_distribution": dict(self._stats["shard_distribution"]),
            "operations": dict(self._stats["operations"]),
            "shards": shard_details,
            "uptime_seconds": round(now - self._stats["created_at"], 2),
        }


class HashShardingService(DataPlaneShardingService):
    """Hash-based sharding service.

    Convenience subclass that pre-configures the data plane sharding
    service with the hash partitioning strategy.
    """

    def __init__(self):
        """Initialize hash sharding service."""
        super().__init__(strategy="hash")


class RangeShardingService(DataPlaneShardingService):
    """Range-based sharding service.

    Convenience subclass that pre-configures the data plane sharding
    service with the range partitioning strategy.
    """

    def __init__(self):
        """Initialize range sharding service."""
        super().__init__(strategy="range")


class ConsistentHashShardingService(DataPlaneShardingService):
    """Consistent hash sharding service.

    Convenience subclass that pre-configures the data plane sharding
    service with the consistent hash partitioning strategy using
    virtual nodes for uniform distribution.
    """

    def __init__(self, num_virtual_nodes: int = 128):
        """Initialize consistent hash sharding service.

        Args:
            num_virtual_nodes: Virtual nodes per physical shard.
        """
        super().__init__(strategy="consistent_hash",
                         num_virtual_nodes=num_virtual_nodes)
