# Key-Value API Service

import copy
import fnmatch
import math
import threading
import time
from typing import Any, Callable, Dict, List, Optional
from services.data_plane.optional.query.interface import QueryService


class KVService(QueryService):
    """Simple key-value store API service."""

    def __init__(self, storage_service, catalog_service, execution_service,
                 clock: Optional[Callable[[], float]] = None):
        self._storage = storage_service
        self._catalog = catalog_service
        self._execution = execution_service
        # Injectable for tests; expiry times are absolute clock() seconds.
        self.clock: Callable[[], float] = clock or time.time
        # AUD30-7: keys() hides expired keys on every call, but the physical
        # purge of the whole ``__ttl`` table runs at most once per
        # ``purge_interval_s`` (clock seconds) per table.
        self.purge_interval_s: float = 1.0
        self._last_purge: Dict[str, float] = {}
        # AUD30F-2/3: one KVService per engine (engine/registry.py), so a
        # per-instance lock serialises every read-modify-write (find then
        # insert/update) and the lazy table creation. Re-entrant because
        # expire -> exists/delete, put -> _set_expiry/ensure, mput -> put and
        # keys/scan -> purge_expired nest. KV bypasses txn/2PL locks, so this
        # lock is never held while waiting on a user txn lock.
        self._lock = threading.RLock()

    # ---- Key validation (AUD30-6) -----------------------------------------
    MAX_KEY_LEN = 4096
    MAX_SCAN_LIMIT = 100_000

    @classmethod
    def _check_key(cls, key: Any) -> None:
        """Keys must be a non-empty str of at most MAX_KEY_LEN chars, no NUL.

        Checked on writes (put/mput) and on scan bounds. Reads of an invalid
        key simply find nothing. Values are not type-checked here: callers
        store str, int, float, bool, None, list, dict and dates (the ``value``
        column is declared str but stored untyped); the storage layer's
        encoder and size caps (size_caps.py) remain the authority.
        """
        if not isinstance(key, str):
            raise ValueError(f"KV key must be a str, got {type(key).__name__}")
        if not key:
            raise ValueError("KV key must be non-empty")
        if len(key) > cls.MAX_KEY_LEN:
            raise ValueError(f"KV key longer than {cls.MAX_KEY_LEN} characters")
        if '\x00' in key:
            raise ValueError("KV key must not contain NUL")

    # ---- Point access by key (KV-INDEX, 2026-11-14) ------------------------
    # get/put/delete used to run ``execution.select(table, {'key': k})``, an
    # unindexed scan, so every op was O(n) and a bulk load O(n^2). Storage
    # backends that keep an equality index (LSM row storage: a derived
    # ``key -> row`` map rebuilt by one scan on first use, so it always
    # matches what was recovered on reopen/crash) answer these as point ops.
    # Backends without one (``eq_*`` missing or returning None) keep the scan.
    #
    # TS-1-F5 (checked 2026-11-15): KV tables are exempt from the facade
    # write pipeline by design, and the eq_* path does not change that. The
    # scan fallback (execution.update/delete) also goes straight to
    # storage.update/delete, so kv_put/kv_delete never ran the txn undo
    # journal, triggers, CDC/feeds or facade secondary indexes. Each KV op
    # is a single autocommit storage write, crash-atomic through the storage
    # WAL (eq_* log rid-addressed WAL entries before the data write), so no
    # undo journal is needed. Triggers, CDC, feeds and facade indexes on
    # ``kv_store`` / ``<t>__ttl`` are unsupported; use a regular table for
    # those. Security checks run in the facade (kv_put/kv_delete) first.

    def _find(self, table: str, key: str) -> List[Dict[str, Any]]:
        self._catalog.get_schema(table)
        fn = getattr(self._storage, 'eq_lookup', None)
        if callable(fn):
            rows = fn(table, 'key', key)
            if rows is not None:
                return rows
        return self._execution.select(table, {'key': key})

    def _update_key(self, table: str, key: str, data: Dict[str, Any]) -> int:
        self._catalog.get_schema(table)
        fn = getattr(self._storage, 'eq_update', None)
        if callable(fn):
            n = fn(table, 'key', key, data)
            if n is not None:
                return n
        return self._execution.update(table, {'key': key}, data)

    def _delete_key(self, table: str, key: str) -> int:
        self._catalog.get_schema(table)
        fn = getattr(self._storage, 'eq_delete', None)
        if callable(fn):
            n = fn(table, 'key', key)
            if n is not None:
                return n
        return self._execution.delete(table, {'key': key})

    # ---- TTL (F9) ---------------------------------------------------------
    # Expiry lives in a side table ``<table>__ttl`` {key, expires_at} created on first
    # use, so existing ``kv_store`` tables keep their schema. Expired keys are removed
    # lazily on read and in bulk by :meth:`purge_expired`.

    @staticmethod
    def _ttl_table(table: str) -> str:
        return f"{table}__ttl"

    def _ttl_exists(self, table: str) -> bool:
        try:
            self._catalog.get_schema(self._ttl_table(table))
            return True
        except KeyError:
            return False

    def _ensure_ttl_table(self, table: str) -> None:
        with self._lock:
            if not self._ttl_exists(table):
                self._create_table(self._ttl_table(table),
                                   {'key': str, 'expires_at': float})

    def _create_table(self, name: str, schema: Dict[str, type]) -> None:
        """Create in storage first, then register in the catalog (AUD30F-3).

        A table visible in the catalog is therefore always usable in storage;
        the reverse order let a concurrent reader find the schema and hit
        ``KeyError 'Unknown table'``. Caller holds ``self._lock``.
        """
        exists = getattr(self._storage, 'table_exists', None)
        if not (callable(exists) and exists(name)):
            self._storage.create_table(name, schema)
        self._catalog.register_table(name, schema)

    def _expires_at(self, key: str, table: str) -> Optional[float]:
        if not self._ttl_exists(table):
            return None
        rows = self._find(self._ttl_table(table), key)
        return rows[0]['expires_at'] if rows else None

    def _set_expiry(self, key: str, expires_at: Optional[float], table: str) -> None:
        with self._lock:
            self._set_expiry_locked(key, expires_at, table)

    def _set_expiry_locked(self, key: str, expires_at: Optional[float], table: str) -> None:
        if expires_at is None:
            if self._ttl_exists(table):
                self._delete_key(self._ttl_table(table), key)
            return
        self._ensure_ttl_table(table)
        tt = self._ttl_table(table)
        if self._find(tt, key):
            self._update_key(tt, key, {'expires_at': float(expires_at)})
        else:
            self._execution.insert(tt, {'key': key, 'expires_at': float(expires_at)})

    def _expire_if_due(self, key: str, table: str) -> bool:
        """Delete ``key`` if its TTL has passed. Returns True if it was expired."""
        exp = self._expires_at(key, table)
        if exp is not None and exp <= self.clock():
            # AUD30-2: value first, then the ttl row. A failure between the
            # two leaves an orphan ttl row, which is harmless (no value to
            # expose) and is removed on the next read/put of the key.
            self._delete_key(table, key)
            self._delete_key(self._ttl_table(table), key)
            return True
        return False

    def _drop_orphan_ttl(self, key: str, table: str) -> None:
        """Remove a ``__ttl`` row whose value row is gone (AUD30-2)."""
        if self._ttl_exists(table) and self._find(self._ttl_table(table), key):
            self._delete_key(self._ttl_table(table), key)

    def expire(self, key: str, ttl: Optional[float], default_table: str = 'kv_store') -> bool:
        """Set (``ttl`` seconds from now) or clear (``ttl=None``) a key's expiry.

        Returns False if the key doesn't exist.
        """
        if ttl is not None and (isinstance(ttl, bool) or not isinstance(ttl, (int, float))
                                or math.isnan(ttl)):
            raise ValueError("ttl must be a number (seconds) or None")
        if ttl is not None and math.isinf(ttl):
            raise ValueError("ttl must be finite; use ttl=None for no expiry")
        with self._lock:
            if not self.exists(key, default_table):
                return False
            if ttl is not None and ttl <= 0:
                self.delete(key, default_table)
                return True
            self._set_expiry(key, None if ttl is None else self.clock() + ttl,
                             default_table)
            return True

    def ttl(self, key: str, default_table: str = 'kv_store') -> Optional[float]:
        """Seconds until expiry; None if the key has no TTL; -2.0 if the key is missing."""
        with self._lock:
            if not self.exists(key, default_table):
                return -2.0
            exp = self._expires_at(key, default_table)
            return None if exp is None else max(0.0, exp - self.clock())

    def purge_expired(self, default_table: str = 'kv_store') -> int:
        """Delete every expired key (the maintenance sweep). Returns the number removed."""
        with self._lock:
            return self._purge_expired_locked(default_table)

    def _purge_expired_locked(self, default_table: str) -> int:
        if not self._ttl_exists(default_table):
            return 0
        now = self.clock()
        tt = self._ttl_table(default_table)
        due = [r['key'] for r in self._execution.select(tt, None) if r['expires_at'] <= now]
        for key in due:
            self._delete_key(default_table, key)
            self._delete_key(tt, key)
        self._last_purge[default_table] = now
        return len(due)

    def _due_keys(self, table: str) -> set:
        """Keys whose TTL has passed; purges them at most once per interval."""
        if not self._ttl_exists(table):
            return set()
        now = self.clock()
        last = self._last_purge.get(table)
        if last is None or now - last >= self.purge_interval_s or now < last:
            self.purge_expired(table)
            return set()
        tt = self._ttl_table(table)
        return {r['key'] for r in self._execution.select(tt, None) if r['expires_at'] <= now}

    def execute(self, query: str) -> Any:
        """Execute KV command.

        Format: "GET key" | "PUT key value" | "DELETE key" | "EXISTS key" | "KEYS pattern"

        Args:
            query: KV command string

        Returns:
            Command result
        """
        plan = self.parse(query)
        operation = plan['operation']

        if operation == 'GET':
            return self.get(plan['key'])
        elif operation == 'PUT':
            return self.put(plan['key'], plan['value'])
        elif operation == 'DELETE':
            return self.delete(plan['key'])
        elif operation == 'EXISTS':
            return self.exists(plan['key'])
        elif operation == 'KEYS':
            return self.keys(plan.get('pattern', '*'))
        else:
            raise ValueError(f"Unknown operation: {operation}")

    def parse(self, query: str) -> Dict[str, Any]:
        """Parse KV command."""
        parts = query.strip().split(maxsplit=2)
        if not parts:
            raise ValueError("Empty command")

        operation = parts[0].upper()

        if operation == 'GET':
            if len(parts) != 2:
                raise ValueError("GET requires key")
            return {'operation': 'GET', 'key': parts[1]}

        elif operation == 'PUT':
            if len(parts) != 3:
                raise ValueError("PUT requires key and value")
            return {'operation': 'PUT', 'key': parts[1], 'value': parts[2]}

        elif operation == 'DELETE' or operation == 'DEL':
            if len(parts) != 2:
                raise ValueError("DELETE requires key")
            return {'operation': 'DELETE', 'key': parts[1]}

        elif operation == 'EXISTS':
            if len(parts) != 2:
                raise ValueError("EXISTS requires key")
            return {'operation': 'EXISTS', 'key': parts[1]}

        elif operation == 'KEYS':
            pattern = parts[1] if len(parts) == 2 else '*'
            return {'operation': 'KEYS', 'pattern': pattern}

        else:
            raise ValueError(f"Unknown command: {operation}")

    def validate(self, query: str) -> bool:
        """Validate KV command."""
        try:
            self.parse(query)
            return True
        except Exception as e:
            raise ValueError(f"Invalid KV command: {e}")

    def get(self, key: str, default_table: str = 'kv_store') -> Optional[Any]:
        """Get value by key.

        Args:
            key: Key to lookup
            default_table: Table name for KV storage

        Returns:
            Value if found, None otherwise
        """
        with self._lock:
            self._ensure_kv_table(default_table)
            if self._expire_if_due(key, default_table):
                return None
            results = self._find(default_table, key)
            if results:
                # AUD30F-6: never hand out storage's own object.
                return copy.deepcopy(results[0].get('value'))
            if isinstance(key, str) and key:
                self._drop_orphan_ttl(key, default_table)
            return None

    def put(self, key: str, value: Any, default_table: str = 'kv_store',
            ttl: Optional[float] = None) -> bool:
        """Put key-value pair.

        Args:
            key: Key
            value: Value
            default_table: Table name for KV storage
            ttl: Seconds until the key expires (None = no expiry; a plain put
                 without ttl clears any previous expiry, like Redis SET)

        Returns:
            True if successful

        Atomicity (AUD30F-8): the value and the expiry live in two tables and
        are two separate autocommit storage writes; KV bypasses the txn undo
        journal, so they are not one atomic unit. With a ttl the expiry is
        written first, so a crash between the writes fails toward expiry
        (the old value carries the new TTL); if the value write raises, the
        previous TTL is restored. Without a ttl the value is written first,
        then the old expiry cleared. Expiry uses the wall clock
        (``self.clock``, default ``time.time``), so clock jumps move it.
        The value is deep-copied before it is stored (AUD30F-6).
        """
        if ttl is not None and (isinstance(ttl, bool) or not isinstance(ttl, (int, float))
                                or not math.isfinite(ttl) or ttl <= 0):
            raise ValueError("ttl must be a finite number > 0 seconds")
        self._check_key(key)
        value = copy.deepcopy(value)
        with self._lock:
            self._ensure_kv_table(default_table)
            expires_at = None if ttl is None else self.clock() + ttl
            if expires_at is None:
                # AUD30-2: value first, then clear the old expiry. A failure
                # in between leaves the new value with the old TTL.
                self._write_value(key, value, default_table)
                self._set_expiry(key, None, default_table)
                return True
            # AUD30F-8: expiry first, so a crash between writes fails toward
            # expiry. An orphan ttl row (new key, value never written) is
            # harmless and cleaned on read.
            old_exp = self._expires_at(key, default_table)
            self._set_expiry(key, expires_at, default_table)
            try:
                self._write_value(key, value, default_table)
            except BaseException:
                try:
                    self._set_expiry(key, old_exp, default_table)
                except Exception:
                    pass
                raise
            return True

    def _write_value(self, key: str, value: Any, table: str) -> None:
        """Insert or update the value row. Caller holds ``self._lock``."""
        if self._find(table, key):
            self._update_key(table, key, {'value': value})
        else:
            self._execution.insert(table, {'key': key, 'value': value})

    def delete(self, key: str, default_table: str = 'kv_store') -> bool:
        """Delete key-value pair.

        Args:
            key: Key to delete
            default_table: Table name for KV storage

        Returns:
            True if key was deleted, False if not found
        """
        with self._lock:
            self._ensure_kv_table(default_table)
            expired = self._expire_if_due(key, default_table)
            count = self._delete_key(default_table, key)
            if self._ttl_exists(default_table):
                self._delete_key(self._ttl_table(default_table), key)
            return count > 0 and not expired

    def exists(self, key: str, default_table: str = 'kv_store') -> bool:
        """Check if key exists.

        Args:
            key: Key to check
            default_table: Table name for KV storage

        Returns:
            True if key exists
        """
        with self._lock:
            self._ensure_kv_table(default_table)
            if self._expire_if_due(key, default_table):
                return False
            results = self._find(default_table, key)
            if not results and isinstance(key, str) and key:
                self._drop_orphan_ttl(key, default_table)
            return len(results) > 0

    def scan(self, prefix: Optional[str] = None, limit: Optional[int] = None,
             after: Optional[str] = None, default_table: str = 'kv_store') -> Dict[str, Any]:
        """Sorted, paged key listing (AUD30-7).

        Args:
            prefix: Only keys starting with this str (None = all keys).
            limit: Max keys per page, 1..MAX_SCAN_LIMIT (None = MAX_SCAN_LIMIT).
            after: Cursor; return keys strictly greater than this key.
            default_table: Table name for KV storage

        Returns:
            ``{'keys': [...sorted...], 'next': cursor-or-None}``; pass ``next``
            back as ``after`` to get the following page. Expired keys are
            never returned.

        Raises:
            ValueError: bad prefix/after/limit.
        """
        if prefix is not None and not isinstance(prefix, str):
            raise ValueError("prefix must be a str or None")
        if after is not None:
            self._check_key(after)
        if limit is None:
            limit = self.MAX_SCAN_LIMIT
        if isinstance(limit, bool) or not isinstance(limit, int) or not (
                1 <= limit <= self.MAX_SCAN_LIMIT):
            raise ValueError(f"limit must be an int in 1..{self.MAX_SCAN_LIMIT}")
        with self._lock:
            self._ensure_kv_table(default_table)
            due = self._due_keys(default_table)
            rows = self._execution.select(default_table, None)
        ks = sorted(k for k in (r['key'] for r in rows)
                    if isinstance(k, str) and k not in due
                    and (prefix is None or k.startswith(prefix))
                    and (after is None or k > after))
        page = ks[:limit]
        nxt = page[-1] if len(ks) > limit else None
        return {'keys': page, 'next': nxt}

    def keys(self, pattern: str = '*', default_table: str = 'kv_store') -> List[str]:
        """Get all keys matching pattern.

        Args:
            pattern: Glob pattern (* for all, prefix*, *suffix, a?c, [abc])
            default_table: Table name for KV storage

        Returns:
            List of matching keys
        """
        with self._lock:
            self._ensure_kv_table(default_table)
            # AUD30-7: expired keys are always hidden; the full purge is rate
            # limited (purge_interval_s) instead of running on every call.
            due = self._due_keys(default_table)
            all_rows = self._execution.select(default_table, None)
        keys = [row['key'] for row in all_rows if row['key'] not in due]

        # Apply pattern filter
        if pattern == '*':
            return keys
        elif pattern.endswith('*') and not any(c in pattern[:-1] for c in '*?['):
            # Prefix match (fast path)
            prefix = pattern[:-1]
            return [k for k in keys if k.startswith(prefix)]
        elif any(c in pattern for c in '*?['):
            # General glob (Redis KEYS style): *suffix, a*b, a?c, [abc]
            return [k for k in keys if fnmatch.fnmatchcase(k, pattern)]
        else:
            # Exact match
            return [k for k in keys if k == pattern]

    def _ensure_kv_table(self, table_name: str) -> None:
        """Ensure KV table exists."""
        with self._lock:
            try:
                self._catalog.get_schema(table_name)
            except KeyError:
                # AUD30F-3: storage first, then catalog (see _create_table).
                self._create_table(table_name, {'key': str, 'value': str})

    def mget(self, keys: List[str], default_table: str = 'kv_store') -> List[Optional[Any]]:
        """Get multiple values by keys.

        Args:
            keys: List of keys
            default_table: Table name for KV storage

        Returns:
            List of values (None for missing keys)
        """
        return [self.get(k, default_table) for k in keys]

    def mput(self, pairs: Dict[str, Any], default_table: str = 'kv_store') -> int:
        """Put multiple key-value pairs.

        Args:
            pairs: Dictionary of key-value pairs
            default_table: Table name for KV storage

        Returns:
            Number of keys set
        """
        if not isinstance(pairs, dict):
            raise ValueError("mput requires a dict of key -> value")
        for key in pairs:               # AUD30-6: validate all, then write
            self._check_key(key)
        count = 0
        with self._lock:
            for key, value in pairs.items():
                if self.put(key, value, default_table):
                    count += 1
        return count

    def clear(self, default_table: str = 'kv_store') -> int:
        """Clear all keys.

        Args:
            default_table: Table name for KV storage

        Returns:
            Number of keys deleted
        """
        with self._lock:
            self._ensure_kv_table(default_table)
            if self._ttl_exists(default_table):
                self._execution.delete(self._ttl_table(default_table), None)
            return self._execution.delete(default_table, None)
