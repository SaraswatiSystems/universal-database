"""Durable JSON persistence for stored procedures, UDFs and triggers.

Only declarative definitions (names, parameters, PL/SQL bodies, trigger
metadata) are persisted. Python callables (``action_fn``, ``impl_fn``,
``condition_fn``) are NOT persisted: objects defined with them must be
re-created by the application after reopen.

Safety rules (see docs/FAILED_ATTEMPTS.md):
- a corrupt or non-list file raises RuntimeError and is never rewritten;
- definitions that fail to re-apply are reported, warned about, and kept;
- tmp file names are unique per writer and read-modify-write is locked.
"""

import json
import os
import threading
import warnings
from typing import Any, Callable, List, Optional, Tuple
from uuid import uuid4

from services.data_plane.core.procedures.interface import (
    ParameterMode, TriggerEvent, TriggerLevel, TriggerTiming,
)

_ORDER = {'udf': 0, 'proc': 1, 'trigger': 2}


def def_key(d: dict) -> Tuple:
    """Return the identity key of a persisted definition."""
    kind = d.get('kind')
    if kind == 'proc':
        return ('proc', d['name'].lower())
    if kind == 'udf':
        return ('udf', d['name'].lower(), len(d.get('params') or []))
    if kind == 'trigger':
        return ('trigger', d['name'])
    raise ValueError(f"Unknown procedure definition kind: {kind!r}")


class ProceduresStore:
    """Atomic, locked JSON file of procedure/UDF/trigger definitions."""

    def __init__(self, path: Optional[str], sync_mode: str = 'fsync') -> None:
        """Create a store; ``path=None`` makes every method a no-op."""
        self._path = path
        self._sync = sync_mode != 'none'
        self._lock = threading.Lock()
        self._loading = False

    # -- reading -------------------------------------------------------
    def load(self) -> List[dict]:
        """Return all definitions; missing file -> []; corrupt file -> RuntimeError."""
        if not self._path or not os.path.exists(self._path):
            return []
        try:
            with open(self._path) as f:
                defs = json.load(f)
            if not isinstance(defs, list):
                raise ValueError("top-level value is not a list")
        except (OSError, ValueError) as e:
            raise RuntimeError(
                f"Cannot read procedure/function/trigger definitions from {self._path}: "
                f"{e}. The file is corrupt or truncated and has not been modified. "
                f"Restore it from a backup, fix the JSON by hand, or move it aside to "
                f"start without persisted procedures, functions and triggers.") from e
        return [d for d in defs if isinstance(d, dict) and d.get('kind') in _ORDER
                and isinstance(d.get('name'), str)]

    # -- writing -------------------------------------------------------
    def _write(self, defs: List[dict]) -> None:
        path = self._path
        tmp = path + f".{os.getpid()}.{threading.get_ident()}.{uuid4().hex}.tmp"
        try:
            with open(tmp, 'w') as f:
                json.dump(defs, f, indent=2)
                if self._sync:
                    f.flush()
                    os.fsync(f.fileno())
            os.replace(tmp, path)
        except BaseException:
            try:
                os.unlink(tmp)
            except OSError:
                pass
            raise
        if self._sync:
            try:
                fd = os.open(os.path.dirname(os.path.abspath(path)),
                             os.O_RDONLY | getattr(os, 'O_DIRECTORY', 0))
                try:
                    os.fsync(fd)
                finally:
                    os.close(fd)
            except OSError:
                pass

    def record(self, d: dict) -> None:
        """Insert or replace a definition (by key) and write atomically."""
        if not self._path or self._loading:
            return
        key = def_key(d)
        with self._lock:
            defs = [x for x in self.load() if def_key(x) != key]
            defs.append(dict(d))
            self._write(defs)

    def update(self, kind: str, name: str, **fields: Any) -> bool:
        """Set ``fields`` on the stored definition with key ``(kind, name)``.

        Returns False if no such definition is stored (or the store is a no-op).
        """
        if not self._path or self._loading:
            return False
        key = def_key({'kind': kind, 'name': name})
        with self._lock:
            defs = self.load()
            hit = False
            for x in defs:
                if def_key(x) == key:
                    x.update(fields)
                    hit = True
            if hit:
                self._write(defs)
            return hit

    def forget(self, kind: str, name: str, arity: Optional[int] = None) -> bool:
        """Remove a definition; for 'udf' with arity None, remove all overloads."""
        if not self._path:
            return False

        def match(x: dict) -> bool:
            if x.get('kind') != kind:
                return False
            if kind == 'trigger':
                return x['name'] == name
            if x['name'].lower() != name.lower():
                return False
            return kind != 'udf' or arity is None or len(x.get('params') or []) == arity

        with self._lock:
            defs = self.load()
            kept = [x for x in defs if not match(x)]
            if len(kept) == len(defs):
                return False
            self._write(kept)
            return True

    def forget_table(self, table: str) -> List[str]:
        """Remove triggers defined on ``table``; return their names."""
        if not self._path:
            return []
        with self._lock:
            defs = self.load()
            gone = [x['name'] for x in defs
                    if x.get('kind') == 'trigger' and x.get('table') == table]
            if gone:
                self._write([x for x in defs if not (
                    x.get('kind') == 'trigger' and x.get('table') == table)])
            return gone

    # -- re-apply ------------------------------------------------------
    def apply_all(self, procs: Any, funcs: Any, trigs: Any,
                  table_exists: Callable[[str], bool]) -> List[dict]:
        """Re-register persisted defs (udf, proc, trigger); return error records.

        Failed definitions are warned about (RuntimeWarning) and stay in the file.
        """
        if not self._path:
            return []
        defs = sorted(self.load(), key=lambda x: _ORDER[x['kind']])
        errors: List[dict] = []
        self._loading = True
        try:
            for d in defs:
                key = def_key(d)
                try:
                    self._apply_one(d, procs, funcs, trigs, table_exists)
                except Exception as e:  # reported, never silently dropped
                    msg = f"{type(e).__name__}: {e}"
                    errors.append({'key': key, 'error': msg})
                    warnings.warn(f"Persisted definition {key} in {self._path} was not "
                                  f"re-applied ({msg}); it is kept in the file.",
                                  RuntimeWarning, stacklevel=2)
        finally:
            self._loading = False
        return errors

    @staticmethod
    def _apply_one(d: dict, procs: Any, funcs: Any, trigs: Any,
                   table_exists: Callable[[str], bool]) -> None:
        kind = d['kind']
        if kind == 'udf':
            funcs.create_function(d['name'], [(p[0], p[1]) for p in d.get('params') or []],
                                  d.get('return_type') or 'ANY', body=d.get('body') or '')
        elif kind == 'proc':
            params = [(p[0], p[1], ParameterMode[p[2]] if len(p) > 2 else ParameterMode.IN)
                      for p in d.get('params') or []]
            procs.create_procedure(d['name'], params, body=d.get('body') or '')
        else:
            table = d.get('table')
            if not table_exists(table):
                raise LookupError(f"table '{table}' does not exist")
            trigs.create_trigger(
                d['name'], table, TriggerTiming[d['timing']],
                [TriggerEvent[e] for e in d['events']], TriggerLevel[d['level']],
                body=d.get('body') or '', condition=d.get('condition'),
                ordering=int(d.get('ordering', 0)))
            if not d.get('enabled', True):
                t = trigs.get_trigger(d['name'])
                if t is not None:
                    t.enabled = False
