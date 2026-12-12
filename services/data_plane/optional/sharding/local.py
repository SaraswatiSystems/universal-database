"""Enhanced data plane sharding service with advanced features.

Extends the base DataPlaneShardingService with auto shard splitting,
geo-aware sharding, shard-aware joins, and synchronous shard migration.
"""

import copy
import hashlib
import time
import uuid
from typing import Any, Dict, List, Optional, Tuple

from services.data_plane.optional.sharding.service import (
    DataPlaneShardingService as _BaseDataPlaneShardingService,
    _sid_label,
    _validate_key,
    _validate_shard_id,
    canonical_key_text,
)
from services.data_plane.optional.sharding.interfaces import (
    ShardingStrategy,
    ShardStatus,
)


class DataPlaneShardingService(_BaseDataPlaneShardingService):
    """Data plane sharding service with advanced capabilities.

    Extends the base sharding service with:
      - Auto shard splitting when a shard exceeds a record threshold.
      - Geo-aware sharding for routing keys to region-local shards.
      - Shard-aware join planning for co-located and remote joins.
      - Synchronous shard migration (copy, verify, redirect, delete).
    """

    def __init__(self, strategy: Any = "hash",
                 num_virtual_nodes: int = 150,
                 transport: Optional[Any] = None,
                 max_records: int = 1_000_000):
        """Initialize the enhanced sharding service.

        Args:
            strategy: Partitioning strategy. Accepts a string ('hash',
                'range', 'consistent_hash') or a ShardingStrategy enum value.
            num_virtual_nodes: Virtual nodes per shard for consistent hashing.
            transport: Optional ``NetworkedShardTransport`` for real
                network I/O.  When ``None``, uses in-process simulation.

        Raises:
            ValueError: If strategy is not recognized.
        """
        # Accept both enum and string values for the strategy parameter
        if isinstance(strategy, ShardingStrategy):
            strategy_str = strategy.value
        else:
            strategy_str = str(strategy)

        super().__init__(strategy=strategy_str,
                         num_virtual_nodes=num_virtual_nodes,
                         max_records=max_records)

        # Optional networked transport layer
        self._transport = transport

        # Geo-aware sharding: shard_id -> region string
        self._regions: Dict[str, str] = {}

        # Zero-downtime migration tracking: migration_id -> migration state
        self._migrations: Dict[str, Dict[str, Any]] = {}

    # ------------------------------------------------------------------
    # Transport-aware shard management
    # ------------------------------------------------------------------

    def add_shard(self, shard_id: str, endpoint: str,
                  range_start: Optional[Any] = None,
                  range_end: Optional[Any] = None) -> None:
        """Add a new shard, connecting via transport if available.

        When a transport is configured and the endpoint contains a
        ``host:port`` pair, this method also connects the transport
        to the remote shard node.

        Args:
            shard_id: Unique shard identifier.
            endpoint: Network endpoint for the shard.
            range_start: Start of key range (range strategy).
            range_end: End of key range (range strategy).
        """
        super().add_shard(shard_id, endpoint,
                          range_start=range_start, range_end=range_end)

        if self._transport is not None and ':' in endpoint:
            try:
                host, port_str = endpoint.rsplit(':', 1)
                port = int(port_str)
                self._transport.add_shard(shard_id, host, port)
            except (ValueError, ConnectionError):
                pass  # Fall back to simulation if connection fails

    def remove_shard(self, shard_id: str) -> bool:
        """Remove a shard and disconnect its transport.

        Args:
            shard_id: Shard identifier to remove.

        Returns:
            True if shard was removed, False if not found.
        """
        if self._transport is not None and shard_id in self._shards:
            try:
                self._transport.remove_shard(shard_id)
            except (ValueError, ConnectionError):
                pass
        return super().remove_shard(shard_id)

    # ------------------------------------------------------------------
    # Auto Shard Splitting
    # ------------------------------------------------------------------

    def auto_split(self, shard_id: str, threshold: int = 10000) -> Dict[str, Any]:
        """Split a shard that holds more than ``threshold`` records.

        Range strategy: the shard's range is split at the numeric midpoint
        of its bounds; a new shard ``<shard_id>_b`` takes the upper half and
        the rows whose key falls in it are moved there. Hash strategies: a
        new shard ``<shard_id>_split`` joins the ring and every row the ring
        now assigns to it is moved there.

        Rows move with copy, verify, then delete. On any failure the new
        shard, the range change and every moved row are rolled back and the
        error is raised; the layout is left as it was.

        Args:
            shard_id: Identifier of the shard to evaluate for splitting.
            threshold: Record count above which a split is triggered.

        Returns:
            Dictionary with ``original``, ``new_shards`` (empty when no split
            was needed), ``records_migrated`` (rows actually moved) and, for
            range splits, ``split_point``.

        Raises:
            ValueError: Unknown shard, bad threshold, the new shard id
                already exists, or (range) a bound is None/non-numeric or
                the range is too narrow to split.
            RuntimeError: The data move failed (after rollback).
        """
        if isinstance(threshold, bool) or not isinstance(threshold, int) or threshold < 0:
            raise ValueError("threshold must be a non-negative int")
        with self._lock:
            if not isinstance(shard_id, str) or shard_id not in self._shards:
                raise ValueError(f"Shard {_sid_label(shard_id)} does not exist")
            meta = self._shards[shard_id]
            record_count = len(self._data[shard_id])
            if record_count <= threshold:
                return {
                    "original": shard_id,
                    "new_shards": [],
                    "records_migrated": 0,
                    "message": (
                        f"Shard '{shard_id}' has {record_count} records, "
                        f"below threshold {threshold}; no split needed"
                    ),
                }
            if self._strategy == ShardingStrategy.RANGE:
                return self._split_range_shard(shard_id, meta)
            return self._split_hash_shard(shard_id, meta)

    @staticmethod
    def _numeric_midpoint(start: Any, end: Any) -> Any:
        """Midpoint strictly inside (start, end) for numeric bounds.

        Raises:
            ValueError: If a bound is None, not int/float, or the range is
                too narrow to hold a strict midpoint.
        """
        for b in (start, end):
            if b is None:
                raise ValueError(
                    "auto_split needs finite range bounds; use split_shard "
                    "with an explicit split_key for an unbounded range")
            if isinstance(b, bool) or not isinstance(b, (int, float)):
                raise ValueError(
                    f"auto_split cannot compute a midpoint for bounds of type "
                    f"{type(b).__name__}; use split_shard with an explicit split_key")
        if isinstance(start, int) and isinstance(end, int):
            mid: Any = (start + end) // 2
        else:
            mid = (start + end) / 2
        if not start < mid < end:
            raise ValueError("Shard range is too narrow to split")
        return mid

    def _move_rows(self, moves: List[Tuple[Any, str, str]]) -> None:
        """Copy, verify, then delete rows; undo everything on failure.

        Args:
            moves: (key, source_shard, target_shard) triples.

        Raises:
            RuntimeError: On any failure, after the move was undone.
        """
        copied: List[Tuple[Any, str]] = []
        deleted: List[Tuple[Any, str, Any]] = []
        try:
            for key, src, dst in moves:
                if key in self._data[dst]:
                    raise ValueError("target shard already holds a moved key")
                self._copy_row(dst, key, self._data[src][key])
                copied.append((key, dst))
            for key, src, dst in moves:
                if key not in self._data[dst]:
                    raise RuntimeError("copy verification failed")
            for key, src, dst in moves:
                row = self._data[src][key]
                self._delete_row(src, key)
                deleted.append((key, src, row))
        except Exception as exc:
            for key, src, row in reversed(deleted):
                self._data[src][key] = row
            for key, dst in reversed(copied):
                self._data[dst].pop(key, None)
            raise RuntimeError(
                f"row move failed and was rolled back ({type(exc).__name__})") from exc
        finally:
            for sid in {m[1] for m in moves} | {m[2] for m in moves}:
                if sid in self._shards:
                    self._shards[sid]["records"] = len(self._data[sid])

    def _split_range_shard(self, shard_id: str,
                           meta: Dict[str, Any]) -> Dict[str, Any]:
        """Split a range shard at the numeric midpoint and move the upper rows.

        Called with the lock held.
        """
        range_start = meta["range_start"]
        range_end = meta["range_end"]
        midpoint = self._numeric_midpoint(range_start, range_end)
        new_shard_id = f"{shard_id}_b"
        _validate_shard_id(new_shard_id, "new shard id")
        if new_shard_id in self._shards:
            raise ValueError(f"Shard '{new_shard_id}' already exists")
        endpoint = meta["endpoint"]
        region = self._regions.get(shard_id)

        # split_shard validates everything first, then creates the new shard
        # and shrinks range_end together; undo both on any later failure.
        self.split_shard(shard_id, new_shard_id, endpoint, midpoint)
        moves: List[Tuple[Any, str, str]] = []
        try:
            # AUD10-12/13 r3: decide by resolved routing ownership, not raw
            # key value. A shard that is a migrate_shard redirect target
            # also holds rows of the redirected shard's range; those keys
            # still route to this shard and must stay.
            moves = [(k, shard_id, new_shard_id) for k in self._data[shard_id]
                     if self._owner(k) == new_shard_id]
            self._move_rows(moves)
        except Exception:
            self._data.pop(new_shard_id, None)
            self._shards.pop(new_shard_id, None)
            if new_shard_id in self._shard_list:
                self._shard_list.remove(new_shard_id)
            self._stats["shard_distribution"].pop(new_shard_id, None)
            meta["range_end"] = range_end
            self._ranges_cache = None
            raise
        if region is not None:
            self._regions[new_shard_id] = region
        return {
            "original": shard_id,
            "new_shards": [shard_id, new_shard_id],
            "records_migrated": len(moves),
            "split_point": midpoint,
        }

    def _split_hash_shard(self, shard_id: str,
                          meta: Dict[str, Any]) -> Dict[str, Any]:
        """Add a companion shard to the ring and move the rows it now owns.

        Called with the lock held.
        """
        new_id = f"{shard_id}_split"
        _validate_shard_id(new_id, "new shard id")
        if new_id in self._shards:
            raise ValueError(f"Shard '{new_id}' already exists")
        region = self._regions.get(shard_id)
        self.add_shard(new_id, meta["endpoint"])
        try:
            moves = []
            for sid, store in self._data.items():
                if sid == new_id:
                    continue
                for key in store:
                    if self._owner(key, active_only=True) == new_id:
                        moves.append((key, sid, new_id))
            self._move_rows(moves)
        except Exception:
            self.remove_shard(new_id)
            raise
        if region is not None:
            self._regions[new_id] = region
        return {
            "original": shard_id,
            "new_shards": [shard_id, new_id],
            "records_migrated": len(moves),
        }

    # ------------------------------------------------------------------
    # Geo-Aware Sharding
    # ------------------------------------------------------------------

    def set_shard_region(self, shard_id: str, region: str) -> None:
        """Assign a geographic region to a shard.

        Args:
            shard_id: Shard identifier.
            region: Region label (e.g. 'us-east', 'eu-west').

        Raises:
            ValueError: If shard_id does not exist.
        """
        if not isinstance(shard_id, str) or shard_id not in self._shards:
            raise ValueError(f"Shard {_sid_label(shard_id)} does not exist")
        self._regions[shard_id] = region

    def get_shards_by_region(self, region: str) -> List[str]:
        """Get all shard IDs assigned to a given region.

        Args:
            region: Region label to look up.

        Returns:
            List of shard IDs in the specified region.
        """
        return [
            sid for sid, reg in self._regions.items()
            if reg == region and sid in self._shards
        ]

    def route_by_region(self, key: Any, preferred_region: str) -> str:
        """Route a key to a shard in the preferred region when possible.

        If shards exist in the preferred region, the key is routed to one
        of them using the configured strategy. If no shard in the
        preferred region can serve the key, the global routing strategy
        is used as a fallback.

        Args:
            key: The key to route.
            preferred_region: The preferred geographic region.

        Returns:
            Shard ID that should handle the key.
        """
        # AUD32-4/5: same key rules as the base router (NaN refused; RANGE
        # also refuses bool), and equal keys (1/True/1.0) hash alike.
        _validate_key(key)
        if self._strategy == ShardingStrategy.RANGE and isinstance(key, bool):
            raise ValueError("bool is not a valid range shard key")
        # Try to find a shard in the preferred region that covers the key
        regional_shards = self.get_shards_by_region(preferred_region)

        if regional_shards:
            if self._strategy == ShardingStrategy.RANGE:
                # For range strategy, find the regional shard whose range
                # contains the key
                for sid in regional_shards:
                    meta = self._shards.get(sid)
                    if meta is None:
                        continue
                    r_start = meta["range_start"]
                    r_end = meta["range_end"]
                    if r_start is not None and r_end is not None:
                        if r_start <= key < r_end:
                            # AUD10-12 r2: follow migrate redirects
                            sid = self._resolve(sid)
                            if self._shards[sid]["status"] != ShardStatus.ACTIVE:
                                break
                            self._record_lookup(sid)
                            return sid
            else:
                # For hash strategies, pick from regional shards using hash
                key_str = canonical_key_text(key)
                hash_value = int(
                    hashlib.md5(key_str.encode()).hexdigest(), 16
                )
                idx = hash_value % len(regional_shards)
                chosen = self._resolve(regional_shards[idx])
                # AUD10-12 r3: never hand out an inactive redirect target;
                # fall back to global routing instead.
                if self._shards[chosen]["status"] == ShardStatus.ACTIVE:
                    self._record_lookup(chosen)
                    return chosen

        # Fallback to global routing
        result = self.get_shard(key)
        if result is not None:
            return result

        # Last resort: first ACTIVE shard that is not a migrated stub
        # (AUD10-12 r3).
        for sid in self.get_all_shards():
            meta = self._shards.get(sid)
            if (meta is not None and sid not in self._redirects
                    and meta["status"] == ShardStatus.ACTIVE):
                return sid
        raise ValueError("No shards available for routing")

    # ------------------------------------------------------------------
    # Shard-Aware Joins
    # ------------------------------------------------------------------

    def shard_aware_join(self, left_table_shards: List[str],
                         right_table_shards: List[str],
                         join_key: str) -> Dict[str, Any]:
        """Plan a join across sharded tables.

        Determines which shard pairs are co-located (share the same key
        range and can be joined locally) and which require remote data
        fetches.

        Args:
            left_table_shards: Shard IDs holding the left table's data.
            right_table_shards: Shard IDs holding the right table's data.
            join_key: The column / key used for the join.

        Returns:
            Join plan dictionary containing:
                - co_located: List of shard pairs that can be joined locally.
                - remote_fetches: List of shard pairs requiring data transfer.
                - join_key: The join key used.
                - strategy: Description of the join strategy.
        """
        co_located: List[Dict[str, Any]] = []
        remote_fetches: List[Dict[str, Any]] = []

        for left_sid in left_table_shards:
            left_meta = self._shards.get(left_sid)
            for right_sid in right_table_shards:
                right_meta = self._shards.get(right_sid)

                if left_meta is None or right_meta is None:
                    continue

                if self._shards_are_co_located(left_sid, left_meta,
                                                right_sid, right_meta):
                    co_located.append({
                        "left_shard": left_sid,
                        "right_shard": right_sid,
                        "type": "local",
                    })
                else:
                    remote_fetches.append({
                        "left_shard": left_sid,
                        "right_shard": right_sid,
                        "type": "remote",
                    })

        strategy = "broadcast"
        if co_located and not remote_fetches:
            strategy = "co_located"
        elif co_located and remote_fetches:
            strategy = "hybrid"

        return {
            "co_located": co_located,
            "remote_fetches": remote_fetches,
            "join_key": join_key,
            "strategy": strategy,
        }

    def _shards_are_co_located(self, left_id: str,
                                left_meta: Dict[str, Any],
                                right_id: str,
                                right_meta: Dict[str, Any]) -> bool:
        """Determine whether two shards are co-located.

        Two shards are considered co-located when they are the same shard
        or, for range sharding, when their key ranges overlap.

        Args:
            left_id: Left shard identifier.
            left_meta: Left shard metadata.
            right_id: Right shard identifier.
            right_meta: Right shard metadata.

        Returns:
            True if the shards are co-located.
        """
        # Same shard is always co-located
        if left_id == right_id:
            return True

        # For range strategy, check if ranges overlap
        if self._strategy == ShardingStrategy.RANGE:
            l_start = left_meta.get("range_start")
            l_end = left_meta.get("range_end")
            r_start = right_meta.get("range_start")
            r_end = right_meta.get("range_end")

            if (l_start is not None and l_end is not None
                    and r_start is not None and r_end is not None):
                # Overlapping ranges are co-located
                return l_start < r_end and r_start < l_end

        # For hash strategy, same endpoint means co-located
        if left_meta.get("endpoint") == right_meta.get("endpoint"):
            return True

        return False

    # ------------------------------------------------------------------
    # Shard-Aware Aggregation
    # ------------------------------------------------------------------

    def shard_aware_aggregate(
        self,
        table_shards: List[str],
        agg_function: str,
        column: str,
        group_by: Optional[str] = None,
        shard_results: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        """Plan and merge a cross-shard aggregation.

        Each shard computes a partial aggregate locally. This method
        merges partial results from all shards into a final result.

        For SUM/COUNT the partials are summed. For MIN/MAX the global
        extremum is selected. For AVG, partial sums and counts are
        combined.

        Args:
            table_shards: Shard IDs holding the table's data.
            agg_function: Aggregation function ('sum', 'avg', 'min',
                'max', 'count', 'count_distinct').
            column: Column to aggregate.
            group_by: Optional column to group by.
            shard_results: Pre-computed per-shard partial results. If
                None, returns a plan describing how to execute.

        Returns:
            Dict with:
                - plan: Description of the aggregation plan.
                - result: Merged result (if shard_results provided).
                - shards_involved: List of shard IDs.
        """
        func = agg_function.lower()
        valid_funcs = ('sum', 'avg', 'min', 'max', 'count', 'count_distinct')
        if func not in valid_funcs:
            raise ValueError(
                f"Unsupported aggregation '{agg_function}'. "
                f"Supported: {valid_funcs}"
            )

        plan = {
            "operation": "SHARD_AGGREGATE",
            "function": func,
            "column": column,
            "group_by": group_by,
            "shards_involved": list(table_shards),
            "strategy": "partial_aggregate_merge",
            "steps": [
                f"1. Send partial {func}({column}) to each shard",
                f"2. Collect partial results from {len(table_shards)} shards",
                f"3. Merge partials using {func} merge logic",
            ],
        }

        if shard_results is None:
            return {"plan": plan, "result": None, "shards_involved": table_shards}

        # Merge partial results
        if group_by:
            merged = self._merge_grouped_aggregates(
                func, shard_results, table_shards
            )
        else:
            merged = self._merge_scalar_aggregate(
                func, shard_results, table_shards
            )

        return {
            "plan": plan,
            "result": merged,
            "shards_involved": table_shards,
        }

    def _merge_scalar_aggregate(
        self,
        func: str,
        shard_results: Dict[str, Any],
        shards: List[str],
    ) -> Any:
        """Merge scalar (non-grouped) partial aggregates from shards."""
        partials = [shard_results[s] for s in shards if s in shard_results]

        if not partials:
            return None

        if func == 'sum':
            return sum(partials)
        elif func == 'count':
            return sum(partials)
        elif func == 'min':
            return min(partials)
        elif func == 'max':
            return max(partials)
        elif func == 'avg':
            # Partials should be (sum, count) tuples
            total_sum = sum(p[0] for p in partials if isinstance(p, (list, tuple)))
            total_count = sum(p[1] for p in partials if isinstance(p, (list, tuple)))
            return total_sum / total_count if total_count > 0 else None
        elif func == 'count_distinct':
            return self._merge_count_distinct(partials)
        return None

    @staticmethod
    def _merge_count_distinct(partials: List[Any]) -> int:
        """Union count_distinct partials (sets/lists of values) and count.

        SHARD-AGG-MIXED: every partial must be a collection of values.
        Pre-counted ints are not part of the shard_aware_aggregate
        contract (a distinct count cannot be merged by summing), so any
        non-collection partial raises ValueError.
        """
        all_values: set = set()
        for p in partials:
            if not isinstance(p, (set, frozenset, list, tuple)):
                raise ValueError("count_distinct partials must be sets of values")
            all_values.update(p)
        return len(all_values)

    def _merge_grouped_aggregates(
        self,
        func: str,
        shard_results: Dict[str, Any],
        shards: List[str],
    ) -> Dict[Any, Any]:
        """Merge grouped partial aggregates from shards.

        Each shard_result value should be a dict of {group_key: partial_value}.
        """
        merged: Dict[Any, list] = {}

        for sid in shards:
            shard_data = shard_results.get(sid)
            if not isinstance(shard_data, dict):
                continue
            for group_key, value in shard_data.items():
                merged.setdefault(group_key, []).append(value)

        result: Dict[Any, Any] = {}
        for group_key, partials in merged.items():
            if func == 'sum' or func == 'count':
                result[group_key] = sum(partials)
            elif func == 'min':
                result[group_key] = min(partials)
            elif func == 'max':
                result[group_key] = max(partials)
            elif func == 'avg':
                total_sum = sum(p[0] for p in partials if isinstance(p, (list, tuple)))
                total_count = sum(p[1] for p in partials if isinstance(p, (list, tuple)))
                result[group_key] = total_sum / total_count if total_count else None
            elif func == 'count_distinct':
                # AUD10-TESTS-1 / SHARD-AGG-MIXED: same helper as scalar.
                result[group_key] = self._merge_count_distinct(partials)

        return result

    # ------------------------------------------------------------------
    # Zero-Downtime Shard Migration
    # ------------------------------------------------------------------

    def migrate_shard(self, source_id: str,
                      target_id: str) -> Dict[str, Any]:
        """Move every row of ``source_id`` to ``target_id`` and redirect routing.

        Runs synchronously under the service lock: copy all rows to the
        target (through the transport too, when one is configured), verify
        the counts, flip routing so keys owned by the source resolve to the
        target, then delete the rows from the source. Any failure undoes
        the copies and leaves routing unchanged, records the migration as
        ``failed`` and raises. The redirect lives in memory with the rest
        of the shard map.

        Args:
            source_id: Shard to migrate data from.
            target_id: Shard to migrate data to (must be ACTIVE).

        Returns:
            Dictionary with migration_id, source, target, status
            ("complete"), progress (1.0), records_to_migrate and
            records_migrated.

        Raises:
            ValueError: Unknown shard, source == target, target not ACTIVE,
                or the target already holds one of the source's keys.
            RuntimeError: The move failed (after rollback).
        """
        with self._lock:
            for sid, what in ((source_id, "Source"), (target_id, "Target")):
                if not isinstance(sid, str) or sid not in self._shards:
                    raise ValueError(f"{what} shard {_sid_label(sid)} does not exist")
            if source_id == target_id:
                raise ValueError("migrate_shard: source and target are the same shard")
            if self._shards[target_id]["status"] != ShardStatus.ACTIVE:
                raise ValueError(f"Target shard '{target_id}' is not ACTIVE")
            if self._redirects.get(target_id, source_id) != source_id:
                # AUD10-12 r3: popping the target's redirect would strand
                # the rows it was migrated to. Migrating straight back
                # (target redirects to source) is allowed and flips it.
                raise ValueError(
                    f"Target shard '{target_id}' was migrated; migrate to its "
                    f"target instead")
            src_store = self._data[source_id]
            dst_store = self._data[target_id]
            keys = list(src_store)
            n = len(keys)
            if any(k in dst_store for k in keys):
                raise ValueError("Target shard already holds keys of the source shard")

            migration_id = str(uuid.uuid4())
            migration: Dict[str, Any] = {
                "migration_id": migration_id,
                "source": source_id,
                "target": target_id,
                "status": "migrating",
                "progress": 0.0,
                "records_to_migrate": n,
                "records_migrated": 0,
                "started_at": time.time(),
                "completed_at": None,
                "error": None,
            }
            self._remember_migration(migration)

            before_dst = len(dst_store)
            old_redirects = dict(self._redirects)
            copied: List[Any] = []
            try:
                # 1. copy
                if self._transport is not None:
                    payload = [{"key": k, "row": copy.deepcopy(src_store[k])}
                               for k in keys]
                    self._transport.migrate_data(source_id, target_id, payload)
                for k in keys:
                    self._copy_row(target_id, k, src_store[k])
                    copied.append(k)
                # 2. verify
                if len(dst_store) != before_dst + n or \
                        any(k not in dst_store for k in keys):
                    raise RuntimeError("row count verification failed")
                # 3. flip routing
                for s_, t_ in list(self._redirects.items()):
                    if t_ == source_id:
                        self._redirects[s_] = target_id
                self._redirects.pop(target_id, None)
                self._redirects[source_id] = target_id
                # 4. delete source rows
                for k in keys:
                    self._delete_row(source_id, k)
            except Exception as exc:
                self._redirects.clear()
                self._redirects.update(old_redirects)
                for k in keys:
                    if k not in src_store and k in dst_store:
                        src_store[k] = dst_store[k]
                for k in copied:
                    dst_store.pop(k, None)
                migration["status"] = "failed"
                migration["error"] = type(exc).__name__
                migration["completed_at"] = time.time()
                raise RuntimeError(
                    f"migrate_shard failed and was rolled back ({type(exc).__name__})"
                ) from exc
            finally:
                self._shards[source_id]["records"] = len(src_store)
                self._shards[target_id]["records"] = len(dst_store)

            migration["status"] = "complete"
            migration["progress"] = 1.0
            migration["records_migrated"] = n
            migration["completed_at"] = time.time()
            return {
                "migration_id": migration_id,
                "source": source_id,
                "target": target_id,
                "status": "complete",
                "progress": 1.0,
                "records_to_migrate": n,
                "records_migrated": n,
            }

    _MAX_MIGRATIONS = 1000

    def _remember_migration(self, migration: Dict[str, Any]) -> None:
        """Track a migration, keeping only the most recent ones."""
        self._migrations[migration["migration_id"]] = migration
        while len(self._migrations) > self._MAX_MIGRATIONS:
            self._migrations.pop(next(iter(self._migrations)))

    def get_migration_status(self, migration_id: str) -> Dict[str, Any]:
        """Get the current status of a shard migration.

        Args:
            migration_id: The migration identifier returned by migrate_shard.

        Returns:
            Dictionary with migration status:
                - migration_id: The migration identifier.
                - source: Source shard ID.
                - target: Target shard ID.
                - status: Current phase (planning, migrating, catching_up,
                  complete).
                - progress: Float between 0.0 and 1.0.
                - records_to_migrate: Total records planned.
                - records_migrated: Records moved so far.
                - started_at: Timestamp when migration started.
                - completed_at: Timestamp when migration completed, or None.

        Raises:
            ValueError: If migration_id does not exist.
        """
        migration = self._migrations.get(migration_id)
        if migration is None:
            raise ValueError("Migration does not exist")
        return dict(migration)

    # ------------------------------------------------------------------
    # Phase 23 — Priority 13b: Partition Pruning
    # ------------------------------------------------------------------

    def partition_prune(self, table_name: str, shard_key: str,
                        predicates: List[Dict[str, Any]]) -> List[str]:
        """Prune shards that cannot contain matching rows.

        For range-sharded tables, compares predicate ranges against each
        shard's key range.  For hash-sharded tables, computes which
        shards match equality predicates on the shard key.

        Args:
            table_name: Name of the sharded table.
            shard_key: Column used as the shard key.
            predicates: List of predicate dicts, each with 'column',
                'operator' ('=', '>', '<', '>=', '<=', 'between', 'in'),
                and 'value'.

        Returns:
            List of shard IDs that could contain matching rows.
        """
        all_shards = self.get_all_shards()
        if not all_shards:
            return []

        # Only consider predicates on the shard key
        relevant = [p for p in predicates if p.get('column') == shard_key]
        if not relevant:
            return all_shards  # No pruning possible

        if self._strategy == ShardingStrategy.RANGE:
            return self._prune_range(all_shards, relevant)
        else:
            return self._prune_hash(all_shards, relevant)

    def _prune_range(self, shards: List[str],
                     predicates: List[Dict[str, Any]]) -> List[str]:
        """Prune range shards using predicate bounds.

        A matching shard that was migrated (``migrate_shard``) is replaced
        by its redirect target, so the result names where rows live.
        """
        result: List[str] = []
        for sid in shards:
            meta = self._shards.get(sid)
            if meta is None:
                continue
            r_start = meta.get('range_start')
            r_end = meta.get('range_end')
            if (r_start is None or r_end is None
                    or self._range_matches(r_start, r_end, predicates)):
                tgt = self._resolve(sid)
                if tgt not in result:
                    result.append(tgt)
        return result

    def _range_matches(self, r_start: Any, r_end: Any,
                       predicates: List[Dict[str, Any]]) -> bool:
        """Check if a shard range could satisfy ALL predicates."""
        for pred in predicates:
            op = pred.get('operator', '=')
            val = pred.get('value')

            if op == '=' and not (r_start <= val < r_end):
                return False
            elif op == '>' and not (r_end > val + 1 if isinstance(val, int) else r_end > val):
                return False
            elif op == '>=' and not (r_end > val):
                return False
            elif op == '<' and not (r_start < val):
                return False
            elif op == '<=' and not (r_start <= val):
                return False
            elif op == 'between':
                lo, hi = val
                if r_start >= hi or r_end <= lo:
                    return False
            elif op == 'in':
                if not any(r_start <= v < r_end for v in val):
                    return False
        return True

    def _prune_hash(self, shards: List[str],
                    predicates: List[Dict[str, Any]]) -> List[str]:
        """Prune hash shards using equality predicates."""
        eq_values = []
        in_values = []
        for pred in predicates:
            op = pred.get('operator', '=')
            if op == '=':
                eq_values.append(pred['value'])
            elif op == 'in':
                in_values.extend(pred['value'])

        if not eq_values and not in_values:
            return shards  # Non-equality predicates can't prune hash shards

        candidate_values = eq_values + in_values
        matched = set()
        for val in candidate_values:
            shard_id = self.get_shard(val)
            if shard_id and shard_id in self._shards:
                matched.add(shard_id)
        return [s for s in shards if s in matched]
