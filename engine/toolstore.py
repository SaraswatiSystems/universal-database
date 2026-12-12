"""Stable Python API for external tools (agent tooling, scripts).

This is the supported surface for programs outside this repository (for
example mylangauge's ``scripts/dev-recall``). Everything here is covered by
the stability rules in ``docs/TOOL_API.md``; nothing else in the engine is.

    from engine.toolstore import open_store

    with open_store("/path/to/dir") as st:            # file storage, single writer
        st.create_table("queue", {"id": "str", "kind": "str"}, key="id")
        st.upsert("queue", {"id": "r1", "kind": "ruling"})
        st.select("queue", {"kind": "ruling"}, order_by="id", limit=10)
        st.kv_put("truth/a.ml", {"label": "pass"})
        ix = st.fts("notes")                          # loads tool_fts/notes.json if present
        ix.add("n1", "allocator reuse raised RSS")
        ix.search("allocator RSS", k=5)
        ix.save()

Errors raised by this module are :class:`ToolStoreError` (``ValueError``
subclass), with the underlying exception chained.
"""

import contextlib
import gc
import hashlib
import json
import math
import os
import re
import tempfile
import threading
import time
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence, Tuple

from engine.database_engine import DatabaseEngine
from services.data_plane.optional.fts.analyzer import StandardAnalyzer
from services.data_plane.optional.fts.fts_index import FTSConfig, FTSIndex
from services.data_plane.optional.fts import persist as _persist
from services.data_plane.optional.fts import limits as _fts_limits

#: Semantic version of this API ("major.minor"). Minor bumps only add things;
#: a major bump may change or remove documented behaviour.
API_VERSION = "1.2"

_NAME_RE = re.compile(r"^[A-Za-z][A-Za-z0-9_]{0,127}$")
_TYPES: Dict[str, type] = {"str": str, "int": int, "float": float, "bool": bool,
                           "dict": dict, "list": list, "bytes": bytes}
_TYPE_NAMES = {v: k for k, v in _TYPES.items()}
_META_FILE = "toolstore_meta.json"
_FTS_DIR = "tool_fts"
_HIDDEN_TABLES = {"kv_store"}
_OPS = ("=", "==", "!=", ">", ">=", "<", "<=", "in", "not_in", "prefix", "contains")
_KEYWORD_STRIP = re.compile(r"[-:()\"*~^+\[\]{}!/\\]")
_KEYWORD_OPS = re.compile(r"\b(AND|OR|NOT|TO)\b")
RRF_K = 60


class ToolStoreError(ValueError):
    """Any failure of the tool API (bad argument, engine error, bad file)."""


def _name(name: Any, what: str) -> str:
    if not isinstance(name, str) or not _NAME_RE.match(name):
        raise ToolStoreError(
            f"invalid {what} name {name!r}: use a letter then letters, digits or _ (max 128)")
    return name


def _schema(schema: Dict[str, Any]) -> Dict[str, str]:
    if not isinstance(schema, dict) or not schema:
        raise ToolStoreError("schema must be a non-empty dict of column -> type")
    out = {}
    for col, t in schema.items():
        _name(col, "column")
        if isinstance(t, type) and t in _TYPE_NAMES:
            t = _TYPE_NAMES[t]
        if t not in _TYPES:
            raise ToolStoreError(f"column {col!r}: unknown type {t!r} (use one of {sorted(_TYPES)})")
        out[col] = t
    return out


def _column(schema: Dict[str, str], col: Any, what: str) -> str:
    """THE check for every argument that names a column (TS-5 round 3).

    Used by where keys, order_by, columns, row keys, key overrides and
    index_table columns, so a typo always raises instead of matching NULL.
    """
    if not isinstance(col, str) or col not in schema:
        raise ToolStoreError(f"unknown {what} column {col!r} (columns: {sorted(schema)})")
    return col


def _columns(schema: Dict[str, str], cols: Any, what: str, allow_empty: bool = False) -> List[str]:
    """A list/tuple of column names, each checked by :func:`_column` (a str is refused)."""
    if not isinstance(cols, (list, tuple)):
        raise ToolStoreError(f"{what} must be a list or tuple of column names, not "
                             f"{type(cols).__name__}")
    if not cols and not allow_empty:
        raise ToolStoreError(f"{what} must name at least one column")
    return [_column(schema, c, what) for c in cols]


def _count(v: Any, what: str, minimum: int = 0, optional: bool = False) -> Optional[int]:
    """THE check for limit / offset / k / sizes: an int >= minimum, never a bool."""
    if v is None and optional:
        return None
    if type(v) is not int or v < minimum:
        kind = "positive" if minimum == 1 else f"int >= {minimum}" if minimum else "non-negative"
        raise ToolStoreError(f"{what} must be a {kind} int, got {v!r}")
    return v


_ORDERED_OPS = (">", ">=", "<", "<=")


def _typed(t: str, v: Any) -> bool:
    """Strict type test: bool is never int/float, float is never int, no str coercion."""
    if t == "int":
        return type(v) is int
    if t == "float":
        return type(v) in (int, float)  # an int is a valid float value; a bool is not
    if t == "bool":
        return type(v) is bool
    return isinstance(v, _TYPES[t])


def _value(schema: Dict[str, str], col: str, v: Any, *, op: Optional[str] = None) -> Any:
    """THE check for every VALUE (row cells, get keys, where values, all ops; TS-5 round 4).

    Validates ``v`` against the declared type of ``col`` with strict rules (see
    docs/TOOL_API.md "Value typing"): bool is never int or float, a float is
    never an int, nothing is coerced to str, None only for equality-style use
    (every column is nullable). ``in``/``not_in`` need a list or tuple whose
    every element is checked; ``prefix``/``contains`` need a str on a str
    column; ordered ops need a non-null value on an orderable column.
    """
    t = schema[col]
    if op in ("in", "not_in"):
        if not isinstance(v, (list, tuple)):
            raise ToolStoreError(f"{op!r} on {col!r} needs a list or tuple, not "
                                 f"{type(v).__name__}")
        for e in v:
            _value(schema, col, e)
        return v
    if op in ("prefix", "contains"):
        if t != "str" or not isinstance(v, str):
            raise ToolStoreError(f"{op!r} needs a str value on a str column "
                                 f"({col!r} is {t}, value {type(v).__name__})")
        return v
    if v is None:
        if op in _ORDERED_OPS:
            raise ToolStoreError(f"{op!r} on {col!r} needs a non-null value")
        return v
    if op in _ORDERED_OPS and t in ("dict", "list"):
        raise ToolStoreError(f"{op!r} is not supported on {t} column {col!r}")
    if not _typed(t, v):
        raise ToolStoreError(f"column {col!r} is {t}; value {v!r} "
                             f"({type(v).__name__}) has the wrong type")
    return v


def _flag(v: Any, what: str) -> bool:
    if v is not True and v is not False:
        raise ToolStoreError(f"{what} must be a bool")
    return v


def _atomic_write_json(path: str, obj: Any) -> None:
    d = os.path.dirname(os.path.abspath(path))
    fd, tmp = tempfile.mkstemp(dir=d, prefix=".meta-", suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(obj, f, sort_keys=True, indent=1)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)
    except BaseException:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise
    dfd = os.open(d, os.O_RDONLY)
    try:
        os.fsync(dfd)  # make the rename itself durable
    finally:
        os.close(dfd)


def _match(row: Dict[str, Any], where: Dict[str, Any]) -> bool:
    for col, cond in where.items():
        v = row.get(col)
        if not isinstance(cond, dict):
            if v != cond:
                return False
            continue
        for op, arg in cond.items():
            try:
                if op in ("=", "=="):
                    ok = v == arg
                elif op == "!=":
                    ok = v != arg
                elif op == "in":
                    ok = v in arg
                elif op == "not_in":
                    ok = v not in arg
                elif v is None:
                    ok = False  # ordered/prefix/contains never match NULL
                elif op == ">":
                    ok = v > arg
                elif op == ">=":
                    ok = v >= arg
                elif op == "<":
                    ok = v < arg
                elif op == "<=":
                    ok = v <= arg
                elif op == "prefix":
                    ok = isinstance(v, str) and v.startswith(arg)
                else:  # contains
                    ok = arg in v
            except TypeError:
                ok = False
            if not ok:
                return False
    return True


def _where_query(where: Dict[str, Any]) -> Any:
    """P0b-1: a validated equality-only ``where`` is passed to the engine as a
    dict query (same ``row.get(c) == v`` semantics as :func:`_match`), so it is
    routed through the rid engine's equality index instead of a table scan.
    Anything with an operator stays a lambda; an empty ``where`` matches all."""
    if not where:
        return lambda r: True
    if all(not isinstance(c, dict) for c in where.values()):
        return dict(where)
    return lambda r: _match(r, where)


def _check_where(where: Optional[Dict[str, Any]], schema: Dict[str, str]) -> Dict[str, Any]:
    if where is None:
        return {}
    if not isinstance(where, dict):
        raise ToolStoreError("where must be a dict of column -> value or {op: value}")
    for col, cond in where.items():
        _column(schema, col, "where")  # unknown would match NULL on every row (TS-5)
        if isinstance(cond, dict):
            if not cond:
                raise ToolStoreError(f"empty condition for {col!r}")
            for op, arg in cond.items():
                if op not in _OPS:
                    raise ToolStoreError(f"unknown operator {op!r} (use one of {list(_OPS)})")
                _value(schema, col, arg, op=op)
        else:
            _value(schema, col, cond)
    return where


_METRIC_RE = re.compile(r"^[A-Za-z][A-Za-z0-9_.:-]{0,127}$")
_AGGS = ("count", "sum", "avg", "min", "max")
_CS_TYPES = ("str", "int", "float", "bool")


def _metric(metric: Any) -> str:
    if not isinstance(metric, str) or not _METRIC_RE.match(metric):
        raise ToolStoreError(f"invalid metric name {metric!r}: a letter then letters, "
                             "digits, _ . : - (max 128)")
    return metric


def _finite(v: Any, what: str) -> float:
    """THE check for every time-series number (timestamps, values, bounds)."""
    if type(v) not in (int, float) or not math.isfinite(v):
        raise ToolStoreError(f"{what} must be a finite int or float (not bool), got {v!r}")
    return float(v)


def _tags(tags: Any, what: str = "tags") -> Dict[str, str]:
    """THE check for every tag dict (point tags and tag filters): str -> str."""
    if tags is None:
        return {}
    if not isinstance(tags, dict) or any(
            not isinstance(k, str) or not k or not isinstance(v, str) for k, v in tags.items()):
        raise ToolStoreError(f"{what} must be a dict of non-empty str -> str")
    return dict(tags)


def _ts_point(p: Any) -> Tuple[float, float, Dict[str, str]]:
    if not isinstance(p, dict) or "ts" not in p or "value" not in p \
            or not set(p) <= {"ts", "value", "tags"}:
        raise ToolStoreError(f"each point must be a dict with 'ts', 'value' and optional "
                             f"'tags', got {p!r}")
    return (_finite(p["ts"], "point ts"), _finite(p["value"], "point value"),
            _tags(p.get("tags"), "point tags"))


def _agg_fn(fn: Any) -> str:
    if not isinstance(fn, str) or fn not in _AGGS:
        raise ToolStoreError(f"unknown aggregate {fn!r} (use one of {list(_AGGS)})")
    return fn


def _aggregate(fn: str, vals: List[Any]) -> Any:
    """count -> int; others None on no values; avg is sum/len."""
    if fn == "count":
        return len(vals)
    if not vals:
        return None
    if fn == "sum":
        return sum(vals)
    if fn == "avg":
        return sum(vals) / len(vals)
    return min(vals) if fn == "min" else max(vals)


def _null_first(v: Any) -> Tuple[bool, Any]:
    return (v is not None, v if v is not None else 0)


def keyword_query(text: str) -> str:
    """Turn free text into a plain keyword query (no operators, no field syntax)."""
    return " ".join(_KEYWORD_OPS.sub(" ", _KEYWORD_STRIP.sub(" ", text)).split())


class _CallbackError(Exception):
    """Internal carrier: an exception raised by a caller-supplied callback
    (``embed_fn``). The boundary re-raises the original exception unchanged."""

    def __init__(self, exc: BaseException):
        super().__init__(exc)
        self.exc = exc


def _user_call(fn: Callable, *a: Any) -> Any:
    """Call a caller-supplied callback; its exceptions bypass the boundary."""
    try:
        return fn(*a)
    except Exception as e:  # noqa: BLE001 - re-raised unchanged by _guard
        raise _CallbackError(e) from None


def _guard(f: Callable) -> Callable:
    """Wrap one public callable: argument/internal TypeError, AttributeError,
    KeyError become :class:`ToolStoreError` (chained); exceptions raised by a
    caller-supplied callback propagate unchanged (same type, same object)."""
    import functools
    if getattr(f, "_ts_boundary", False):
        return f

    @functools.wraps(f)
    def inner(*a: Any, **kw: Any) -> Any:
        try:
            return f(*a, **kw)
        except ToolStoreError:
            raise
        except _CallbackError as e:
            raise e.exc.with_traceback(e.exc.__traceback__) from None
        except (TypeError, AttributeError, KeyError) as e:
            raise ToolStoreError(f"bad argument: {type(e).__name__}: {e}") from e
        except OSError as e:          # TS-5 r6: filesystem errors (makedirs, open)
            raise ToolStoreError(f"filesystem error: {type(e).__name__}: {e}") from e
    inner._ts_boundary = True  # type: ignore[attr-defined]
    return inner


def _boundary(cls: type) -> type:
    """Apply :func:`_guard` to every public callable of ``cls``: instance,
    class and static methods and property accessors."""
    for nm, attr in list(vars(cls).items()):
        if nm.startswith("_"):
            continue
        if isinstance(attr, staticmethod):
            setattr(cls, nm, staticmethod(_guard(attr.__func__)))
        elif isinstance(attr, classmethod):
            setattr(cls, nm, classmethod(_guard(attr.__func__)))
        elif isinstance(attr, property):
            setattr(cls, nm, property(*(_guard(g) if g else None
                                        for g in (attr.fget, attr.fset, attr.fdel)),
                                      doc=attr.__doc__))
        elif callable(attr):
            setattr(cls, nm, _guard(attr))
    return cls


def _path_arg(path: Any, what: str = "path", optional: bool = False) -> Optional[str]:
    """A filesystem path: str or os.PathLike of str (never int fd or bytes)."""
    if path is None and optional:
        return None
    if isinstance(path, os.PathLike):
        path = os.fspath(path)
    if not isinstance(path, str) or not path:
        raise ToolStoreError(f"{what} must be a non-empty str or os.PathLike, "
                             f"not {type(path).__name__}")
    return path


def _kv_value(key: str, value: Any) -> Any:
    """Shared kv value check: JSON-serialisable, no NaN/inf, no bytes."""
    try:
        text = json.dumps(value, allow_nan=False)
    except (TypeError, ValueError, RecursionError) as e:
        raise ToolStoreError(f"value of {key!r} is not JSON-serialisable: {e}") from e
    # TS-5 r6: refuse values JSON would silently change (non-str dict keys,
    # tuples, bool/int confusion), so a value reads back identically after reopen.
    if not _json_exact(value, json.loads(text)):
        raise ToolStoreError(
            f"value of {key!r} does not round-trip through JSON "
            "(use str dict keys and lists, not tuples)")
    return value


def _json_exact(a: Any, b: Any) -> bool:
    """True if ``b`` (decoded JSON) equals ``a`` with identical types."""
    if type(a) is not type(b):
        return False
    if isinstance(a, dict):
        return a.keys() == b.keys() and all(_json_exact(a[k], b[k]) for k in a)
    if isinstance(a, list):
        return len(a) == len(b) and all(_json_exact(x, y) for x, y in zip(a, b))
    return a == b


def _fkey(key: Any) -> Optional[bytes]:
    if key is not None and not isinstance(key, bytes):
        raise ToolStoreError("key must be bytes or None")
    return key


def _doc_id(doc_id: Any) -> str:
    if not isinstance(doc_id, str) or not doc_id:
        raise ToolStoreError("doc id must be a non-empty string")
    return doc_id


@contextlib.contextmanager
def _gc_paused():
    """Pause the cyclic GC while building a large index (load/re-sync): the
    many small allocations otherwise trigger repeated full collections,
    which more than doubled a 100k-doc load. Restores the previous state."""
    was = gc.isenabled()
    gc.disable()
    try:
        yield
    finally:
        if was:
            gc.enable()


def _check_doc(d: Dict[str, Any]) -> None:
    """The FTS caps (doc id, text, fields) for one row doc, as ToolStoreError."""
    try:
        _fts_limits.validate_document(d["id"], d["content"], d["fields"], None)
    except ValueError as e:
        raise ToolStoreError(f"row cannot be full-text indexed: {e}") from None


@_boundary
class ToolFTS:
    """A full-text index owned by a :class:`ToolStore` (or standalone).

    BM25, OR-of-terms matching (retrieval style). Thread-safe: any number of
    threads may add, remove, search and save concurrently.
    """

    def __init__(self, index: Optional[FTSIndex] = None, path: Optional[str] = None,
                 store: Optional["ToolStore"] = None, extra: Any = None):
        self._index = index or FTSIndex(FTSConfig(
            analyzer=StandardAnalyzer(), ranker="bm25", default_operator="OR",
            highlight_pre_tag="", highlight_post_tag=""))
        self._path = path
        self._store = store
        self._lock = threading.RLock()
        self._emb: Dict[str, List[float]] = {}
        # hashes used by the last hybrid search; save() keeps only these
        self._emb_live: Optional[set] = None
        self._name: Optional[str] = None
        # G8: False = save() only; True = after every mutating call; N = every N
        self._autosave: Any = False
        self._pending = 0
        # G5 round 2: followed rows skipped on load because they cannot be
        # indexed, as {'table', 'key', 'error'} (reset on every load)
        self.load_errors: List[Dict[str, Any]] = []
        if isinstance(extra, dict) and isinstance(extra.get("embeddings"), dict):
            for h, v in extra["embeddings"].items():
                if isinstance(h, str) and isinstance(v, list) and \
                        all(type(x) in (int, float) for x in v):
                    self._emb[h] = [float(x) for x in v]

    # -- autosave (TOOLSTORE-G8) ---------------------------------------
    def _set_autosave(self, autosave: Any) -> None:
        if autosave is not True and autosave is not False:
            _count(autosave, "autosave", 1)
        if autosave is not False and not self._path:
            raise ToolStoreError("autosave needs an index stored in a store directory")
        with self._lock:
            self._autosave = autosave

    def _mutated(self) -> None:
        """Count one mutating call; save when the autosave policy says so."""
        with self._lock:
            self._pending += 1
            due = self._autosave is True or (
                self._autosave is not False and self._pending >= self._autosave)
        if due:
            self.save()

    def _doc_source_table(self, doc_id: str) -> Any:
        snap = self._index._snapshot_doc(doc_id)
        src = (snap or {}).get("source")
        return src.get("table") if isinstance(src, dict) else None

    # -- documents ---------------------------------------------------
    def add(self, doc_id: str, text: str, fields: Optional[Dict[str, str]] = None,
            metadata: Optional[Dict[str, Any]] = None,
            source: Optional[Dict[str, Any]] = None) -> None:
        """Add or replace one document. ``metadata`` must be JSON (not indexed)."""
        _doc_id(doc_id)
        if not isinstance(text, str):
            raise ToolStoreError("text must be a string")
        if fields is not None and (not isinstance(fields, dict) or any(
                not isinstance(k, str) or not isinstance(v, str) for k, v in fields.items())):
            raise ToolStoreError("fields must be a dict of str -> str")
        try:
            self._index.add_document(doc_id, text, fields, metadata, source)
        except (ValueError, TypeError) as e:
            raise ToolStoreError(str(e)) from e
        self._mutated()

    def add_many(self, docs: Iterable[Dict[str, Any]]) -> int:
        """Add ``[{'id', 'text', 'fields'?, 'metadata'?, 'source'?}]`` all-or-nothing."""
        batch = []
        for d in docs:
            if not isinstance(d, dict) or not isinstance(d.get("id"), str) or not d["id"] \
                    or not isinstance(d.get("text", ""), str):
                raise ToolStoreError("each doc needs a string 'id' and string 'text'")
            batch.append({"id": d["id"], "content": d.get("text", ""), "fields": d.get("fields"),
                          "metadata": d.get("metadata"), "source": d.get("source")})
        n = self._bulk(batch)
        self._mutated()
        return n

    def _bulk(self, batch: List[Dict[str, Any]]) -> int:
        try:
            return self._index.bulk_add(batch, atomic=True) if batch else 0
        except (ValueError, TypeError) as e:
            raise ToolStoreError(str(e)) from e

    def remove(self, doc_id: str) -> bool:
        """Remove a document; False if it was not indexed."""
        _doc_id(doc_id)
        r = self._unindex(doc_id)
        if r:
            self._mutated()
        return r

    def get(self, doc_id: str) -> Optional[Dict[str, Any]]:
        """The stored document ``{'id','text','fields','metadata','source'}`` or None."""
        _doc_id(doc_id)
        with self._index._lock:
            snap = self._index._snapshot_doc(doc_id)
        if snap is None:
            return None
        return {"id": doc_id, "text": snap["content"], "fields": snap["fields"] or {},
                "metadata": snap["metadata"] or {}, "source": snap["source"]}

    def ids(self) -> List[str]:
        """All document ids, sorted."""
        with self._index._lock:
            return sorted(self._index._documents)

    def count(self) -> int:
        """Number of indexed documents."""
        return self._index.count()

    def clear(self) -> None:
        """Remove every document."""
        self._index.clear()
        self._mutated()

    def index_table(self, table: str, columns: Sequence[str], key: Optional[str] = None,
                    where: Optional[Dict[str, Any]] = None, follow: bool = False) -> int:
        """Index the rows of ``table`` (text = ``columns`` joined; doc id = str(key)).

        Each column is also a searchable field; hits carry
        ``source={'table', 'key'}``. Returns the number of rows indexed.

        ``follow=False`` (default): a one-off snapshot (the 1.1 behaviour).

        ``follow=True`` (opt-in, API 1.2): the index then follows the
        table's writes made through this store (insert, insert_many, upsert,
        update, claim, delete): affected keys are re-indexed in the same call,
        so a search right after a write is consistent. The binding is kept in
        the store meta and the table is re-synced whenever the index is
        loaded, so the index survives reopen even without ``save()`` and
        writes made through the raw engine are caught up on the next open
        (only changed, added or removed rows are re-indexed). While followed,
        a write whose row cannot be indexed (doc id or text over the FTS
        caps) is refused before anything is written.
        """
        if self._store is None:
            raise ToolStoreError("index_table needs an index opened from a store")
        _flag(follow, "follow")
        sch = self._store.describe(table)["schema"]
        columns = _columns(sch, columns, "index_table")
        key = self._store._key_arg(table, key)
        where = _check_where(where, sch)
        spec = {"columns": list(columns), "key": key, "where": where}
        if follow:
            try:
                exact = _json_exact(spec, json.loads(json.dumps(spec)))
            except (TypeError, ValueError):
                exact = False
            if not exact:
                raise ToolStoreError("follow needs a JSON-exact where (str keys, lists "
                                     "not tuples, no bytes)")
        with self._store._lock:
            if follow:
                n = self._store._fts_bind(self, table, spec)
            else:
                n = self._bulk([self._row_doc(table, spec, r)
                                for r in self._store.select(table, where or None)])
        self._mutated()
        return n

    @staticmethod
    def _row_doc(table: str, spec: Dict[str, Any], row: Dict[str, Any]) -> Dict[str, Any]:
        key = spec["key"]
        parts = {c: "" if row.get(c) is None else str(row.get(c)) for c in spec["columns"]}
        return {"id": str(row[key]), "content": "\n".join(parts.values()), "fields": parts,
                "metadata": None, "source": {"table": table, "key": row[key]}}

    def _unindex(self, doc_id: str) -> bool:
        """Remove ``doc_id`` touching only its own terms (no vocabulary scan).

        The doc's terms are re-derived from its stored text with the index's
        analyzer, so each posting list it is in is visited once."""
        ix = self._index
        with ix._lock:
            snap = ix._snapshot_doc(doc_id)
            if snap is not None:
                an, body = ix._analyzer, ix._config.default_field
                per: Dict[str, set] = {body: set(an.get_terms_with_positions(snap["content"])[0])}
                every = set(per[body])
                for f, v in (snap["fields"] or {}).items():
                    t = set(an.get_terms_with_positions(str(v))[0])
                    per[f] = per.get(f, set()) | t
                    every |= t
                todo = [(ix._index, every, body)]
                todo += [(ix._field_indexes[f], t, f) for f, t in per.items()
                         if f in ix._field_indexes]
                for inv, terms, fname in todo:
                    with inv._lock:
                        if doc_id not in inv._doc_lengths:
                            continue
                        for tables in (inv._index, inv._field_indexes.get(fname)):
                            if tables is None:
                                continue
                            for t in terms:
                                pl = tables.get(t)
                                if pl is not None and pl.remove_doc(doc_id) \
                                        and pl.doc_frequency == 0:
                                    del tables[t]
                        inv._total_terms -= inv._doc_lengths.pop(doc_id)
                        inv._doc_count -= 1
            # drops the stored doc, source and surface forms; the inverted
            # indexes no longer hold doc_id, so they return without a scan
            ix.remove_document(doc_id)
            return snap is not None

    def _same_doc(self, d: Dict[str, Any]) -> bool:
        snap = self._index._snapshot_doc(d["id"])
        return snap is not None and snap["metadata"] is None and \
            snap["content"] == d["content"] and (snap["fields"] or {}) == d["fields"] and \
            snap["source"] == d["source"]

    def _sync_table(self, table: str, spec: Dict[str, Any]) -> int:
        """Make this index's docs from ``table`` equal the table's rows (G5).

        Only rows whose doc differs from the indexed one (changed text,
        added) are re-indexed and only vanished rows removed, so an
        unchanged reload costs one table scan. Rows that cannot be indexed
        are skipped and recorded in :attr:`load_errors`."""
        rows = self._store.select(table, spec["where"] or None)
        docs = []
        self.load_errors = [e for e in self.load_errors if e["table"] != table]
        for r in rows:
            d = self._row_doc(table, spec, r)
            try:
                _check_doc(d)
            except ToolStoreError as e:
                self.load_errors.append({"table": table, "key": r[spec["key"]], "error": str(e)})
                continue
            docs.append(d)
        live = {d["id"] for d in docs}
        with self._index._lock:
            stale = [i for i in list(self._index._documents)
                     if i not in live and self._doc_source_table(i) == table]
            changed = [d for d in docs if not self._same_doc(d)]
            for i in stale:
                self._unindex(i)
            for d in changed:
                self._unindex(d["id"])
            self._bulk(changed)
        return len(docs)

    def _drop_table_docs(self, table: str) -> None:
        with self._index._lock:
            ids = [d for d in list(self._index._documents) if self._doc_source_table(d) == table]
            for d in ids:
                self._unindex(d)

    def _reindex_keys(self, table: str, spec: Dict[str, Any], keys: Iterable[Any]) -> None:
        """Re-index the rows of ``table`` whose key is in ``keys`` (G5)."""
        docs = []
        for kv in dict.fromkeys(keys):
            row = self._store.get(table, kv)
            if row is not None and _match(row, spec["where"] or {}):
                d = self._row_doc(table, spec, row)
                try:
                    _check_doc(d)
                except ToolStoreError:
                    continue  # refused before the write; only raw writes get here
                docs.append(d)
            if self._doc_source_table(str(kv)) == table:
                self._unindex(str(kv))
        self._bulk(docs)

    # -- search ------------------------------------------------------
    def search(self, query: str, k: int = 10, syntax: str = "keywords",
               fields: Optional[List[str]] = None, snippet_chars: int = 200,
               embed_fn: Optional[Callable[[List[str]], List[List[float]]]] = None,
               query_prefix: str = "", doc_prefix: str = "", embed_chars: int = 1500,
               candidates: int = 60) -> List[Dict[str, Any]]:
        """Top-``k`` hits ``[{'id','score','snippet','metadata','source'}]``, best first.

        ``syntax='keywords'`` (default) strips query operators so any text is a
        plain keyword search; ``'query'`` uses the FTS query language (AND, OR,
        NOT, "phrases", field:term). With ``embed_fn`` the result is the
        Reciprocal Rank Fusion of BM25 and cosine similarity (score = RRF);
        document embeddings are cached by content hash and saved with the index.
        """
        if not isinstance(query, str):
            raise ToolStoreError("query must be a string")
        _count(k, "k", 1)
        _count(snippet_chars, "snippet_chars")
        _count(embed_chars, "embed_chars")
        _count(candidates, "candidates", 1)
        for nm, v in (("query_prefix", query_prefix), ("doc_prefix", doc_prefix)):
            if not isinstance(v, str):
                raise ToolStoreError(f"{nm} must be a string")
        if fields is not None:
            if not isinstance(fields, (list, tuple)) or \
                    any(not isinstance(f, str) or not f for f in fields):
                raise ToolStoreError("fields must be a list of field names")
            with self._index._lock:
                known = set()
                for dd in self._index._documents.values():
                    known.update(dd)
            unknown = [f for f in fields if known and f not in known]
            if unknown:
                raise ToolStoreError(f"unknown search field(s) {unknown} "
                                     f"(fields: {sorted(known)})")
            fields = list(fields)
        if syntax not in ("keywords", "query"):
            raise ToolStoreError("syntax must be 'keywords' or 'query'")
        q = keyword_query(query) if syntax == "keywords" else query
        n = max(k, candidates) if embed_fn else k
        try:
            hits = self._index.search(q, limit=n, fields=fields, highlight=True) if q.strip() else []
        except (ValueError, TypeError) as e:
            raise ToolStoreError(f"bad query: {e}") from e
        by_id = {h.doc_id: h for h in hits}
        if embed_fn is None:
            order = [(h.doc_id, float(h.score)) for h in hits[:k]]
        else:
            vec = self._vector_rank(query, embed_fn, query_prefix, doc_prefix,
                                    embed_chars, n)
            sc: Dict[str, float] = {}
            for lst in ([h.doc_id for h in hits], vec):
                for r, d in enumerate(lst, 1):
                    sc[d] = sc.get(d, 0.0) + 1.0 / (RRF_K + r)
            order = sorted(sc.items(), key=lambda x: (-x[1], x[0]))[:k]
        out = []
        for doc_id, score in order:
            doc = self.get(doc_id)
            if doc is None:
                continue  # removed concurrently
            h = by_id.get(doc_id)
            snip = ""
            if h is not None:
                for parts in h.highlights.values():
                    if parts:
                        snip = parts[0]
                        break
            if not snip:
                snip = doc["text"]
            snip = " ".join(snip.split())[:snippet_chars]
            out.append({"id": doc_id, "score": score, "snippet": snip,
                        "metadata": doc["metadata"],
                        "source": doc["source"] or {"table": None, "key": None}})
        return out

    @staticmethod
    def _ckey(text: str) -> str:
        return hashlib.sha1(text.encode("utf-8", "replace")).hexdigest()

    @staticmethod
    def _unit(v: Sequence[float]) -> List[float]:
        try:
            v = [float(x) for x in v]
        except (TypeError, ValueError):
            raise ToolStoreError("embed_fn must return lists of numbers") from None
        if not all(math.isfinite(x) for x in v):
            raise ToolStoreError("embed_fn returned a non-finite number")
        n = math.sqrt(sum(x * x for x in v)) or 1.0
        return [x / n for x in v]

    def _embed(self, fn, texts: List[str]) -> List[List[float]]:
        vs = _user_call(fn, texts)
        if not isinstance(vs, (list, tuple)) or len(vs) != len(texts):
            raise ToolStoreError("embed_fn must return one vector per text")
        return [self._unit(v) for v in vs]

    def _vector_rank(self, query, fn, qp, dp, chars, n) -> List[str]:
        with self._index._lock:
            texts = {d: v.get(self._index._config.default_field, "")
                     for d, v in self._index._documents.items()}
        keys = {d: self._ckey(dp + t[:chars]) for d, t in texts.items()}
        with self._lock:
            self._emb_live = set(keys.values())
            need = {}
            for d, h in keys.items():
                if h not in self._emb:
                    need.setdefault(h, dp + texts[d][:chars])
        items = list(need.items())
        for i in range(0, len(items), 64):
            chunk = items[i:i + 64]
            vs = self._embed(fn, [t for _, t in chunk])
            with self._lock:
                for (h, _), v in zip(chunk, vs):
                    self._emb[h] = v
        qv = self._embed(fn, [qp + query])[0]
        with self._lock:
            sims = []
            for d, h in keys.items():
                v = self._emb.get(h)
                if v is not None and len(v) == len(qv):
                    sims.append((sum(a * b for a, b in zip(v, qv)), d))
        sims.sort(key=lambda x: (-x[0], x[1]))
        return [d for _, d in sims[:n]]

    # -- persistence -------------------------------------------------
    def save(self, path: Optional[str] = None, key: Optional[bytes] = None) -> int:
        """Save to ``path`` (default: this index's file in the store). Returns doc count."""
        _fkey(key)
        path = _path_arg(path, optional=True) or self._path
        if not path:
            raise ToolStoreError("no path: this index belongs to an in-memory store")
        with self._lock:
            live = self._emb_live
            emb = {h: v for h, v in self._emb.items() if live is None or h in live}
            if path == self._path:
                self._pending = 0
        try:
            return self._index.save(path, key=key,
                                    extra={"api_version": API_VERSION, "embeddings": emb})
        except (_persist.FTSPersistError, OSError) as e:
            raise ToolStoreError(f"cannot save index: {e}") from e

    @classmethod
    def load(cls, path: str, key: Optional[bytes] = None) -> "ToolFTS":
        """Load a standalone index file written by :meth:`save` (fails closed)."""
        path = _path_arg(path)
        _fkey(key)
        try:
            with _gc_paused():
                index, extra = _persist.load(path, key=key)
        except (_persist.FTSPersistError, OSError) as e:
            raise ToolStoreError(f"cannot load index: {e}") from e
        return cls(index, path=None, extra=extra)


def _kv_key(key: Any) -> str:
    if not isinstance(key, str) or not key:
        raise ToolStoreError("key must be a non-empty string")
    return key


@_boundary
class ToolStore:
    """Tables, KV and full-text indexes over one :class:`DatabaseEngine`.

    Use :func:`open_store`. A file-backed store directory is single-writer
    across processes (a second open raises ``ToolStoreError`` until close).
    """

    def __init__(self, path: Optional[str] = None, storage: str = "file"):
        path = _path_arg(path, optional=True)
        self._path = os.path.abspath(path) if path else None
        # Validate before the path=None -> memory override (TS-5 r6).
        if not isinstance(storage, str) or storage not in ("file", "memory", "lsm", "btree"):
            raise ToolStoreError(f"unknown storage {storage!r}")
        if self._path is None:
            storage = "memory"
        self._lock = threading.RLock()
        self._fts: Dict[str, ToolFTS] = {}
        kw: Dict[str, Any] = {"storage_type": "memory" if storage == "memory" else
                              ("lsm" if storage == "lsm" else "file")}
        self._engine_kind = "btree" if storage == "btree" else "row"
        if self._path:
            os.makedirs(self._path, exist_ok=True)
            kw["data_dir"] = self._path
        # TOOLSTORE-G4: the time-series and column-store engines are switched
        # on for every store, so ts_* / cs_* need no flags (the raw engine
        # needs enable_time_series=True / enable_column_store=True).
        kw["enable_time_series"] = True
        kw["enable_column_store"] = True
        self._storage = storage
        try:
            self._db = DatabaseEngine(**kw)
        except Exception as e:  # noqa: BLE001 - DataDirLockedError etc.
            raise ToolStoreError(f"cannot open store: {type(e).__name__}: {e}") from e
        self._meta = {"api_version": API_VERSION, "tables": {}}
        mp = self._meta_path()
        if mp and os.path.exists(mp):
            try:
                with open(mp, encoding="utf-8") as f:
                    m = json.load(f)
                if not isinstance(m, dict) or not isinstance(m.get("tables"), dict):
                    raise ValueError("bad layout")
                self._meta = m
            except (OSError, ValueError) as e:
                self._db.close()
                raise ToolStoreError(f"corrupt {_META_FILE}: {e}") from e
        #: engine tables with no meta entry whose schema could not be adopted
        self.unmanaged: List[str] = []
        try:
            self._reconcile()
        except BaseException:
            self._db.close()
            raise

    def _reconcile(self) -> None:
        """Make the meta agree with the engine catalog after a crash.

        create_table / drop_table write an intent (``state``) to the meta
        before touching the engine, so every crash window is resolved here:
        a ``dropping`` entry finishes its drop, an entry whose engine table is
        missing is removed, a ``creating`` entry whose table exists is
        completed, and an engine table with no entry is adopted (schema from
        the engine catalog, no key) or listed in :attr:`unmanaged`.
        """
        db = self._db
        tables = self._meta["tables"]
        changed = False
        for name in list(tables):
            ent = tables[name]
            exists = self._call(db.table_exists, name)
            if not isinstance(ent, dict) or ent.get("state") == "dropping" or not exists:
                if exists:
                    self._call(db.drop_table, name)
                del tables[name]
                changed = True
            elif "state" in ent:
                del ent["state"]
                self._ensure_key_index(name, ent.get("key"))
                changed = True
        cs_names = set(self._call(db.cs_list_tables))
        for name in self._call(db.list_tables):
            if name in tables or name in cs_names or name in _HIDDEN_TABLES or name.startswith("__") \
                    or not _NAME_RE.match(name):
                continue
            try:
                eng = db.get_schema(name)
                sch = {c: _TYPE_NAMES[t] for c, t in eng.items()}
                _schema(sch)
            except Exception:  # noqa: BLE001 - unknown type / no schema: flag it
                self.unmanaged.append(name)
                continue
            tables[name] = {"schema": sch, "key": None}
            changed = True
        if changed:
            self._save_meta()

    def _ensure_key_index(self, name: str, key: Optional[str]) -> None:
        if key is not None:
            try:
                self.engine.create_index(name, f"tool_{name}_{key}", [key])
            except Exception:  # noqa: BLE001 - index exists / unsupported: scans still work
                pass

    # -- lifecycle ---------------------------------------------------
    def __enter__(self) -> "ToolStore":
        return self

    def __exit__(self, *exc: Any) -> None:
        self.close()

    def close(self) -> None:
        """Close the engine. Indexes opened with ``autosave`` on are saved first
        if they have unsaved changes; others are not (call ``save()``)."""
        db = getattr(self, "_db", None)
        if db is None:
            return
        try:
            for ix in list(getattr(self, "_fts", {}).values()):
                if ix._autosave is not False and ix._pending:
                    ix.save()
        finally:
            self._db = None
            db.close()

    @property
    def engine(self) -> DatabaseEngine:
        """The underlying engine (unstable surface; see docs/TOOL_API.md)."""
        if self._db is None:
            raise ToolStoreError("store is closed")
        return self._db

    def _meta_path(self) -> Optional[str]:
        return os.path.join(self._path, _META_FILE) if self._path else None

    def _save_meta(self) -> None:
        mp = self._meta_path()
        if mp:
            _atomic_write_json(mp, self._meta)

    def _call(self, fn: Callable, *a: Any, **kw: Any) -> Any:
        try:
            return fn(*a, **kw)
        except ToolStoreError:
            raise
        except Exception as e:  # noqa: BLE001
            raise ToolStoreError(f"{type(e).__name__}: {e}") from e

    # -- tables ------------------------------------------------------
    def create_table(self, name: str, schema: Dict[str, Any], key: Optional[str] = None) -> bool:
        """Create ``name`` if missing. True if created, False if it already
        existed with the same schema and key; a different schema raises.

        Types: str, int, float, bool, dict, list, bytes (names or Python types).
        Every column is nullable; ``key`` (optional) is unique and indexed.
        """
        _name(name, "table")
        sch = _schema(schema)
        if key is not None and key not in sch:
            raise ToolStoreError(f"key {key!r} is not a column")
        with self._lock:
            if name in self._call(self.engine.cs_list_tables):
                raise ToolStoreError(f"{name!r} is a column-store table (see cs_create)")
            cur = self._meta["tables"].get(name)
            existed = self._call(self.engine.table_exists, name)
            if cur is not None:
                if cur["schema"] != sch or cur.get("key") != key:
                    raise ToolStoreError(
                        f"table {name!r} exists with a different schema or key")
                if existed:
                    return False
                # meta lists it but the engine lost it: recreate below
            elif existed:
                # engine table this store has no entry for: adopt it if it matches
                try:
                    eng = {c: _TYPE_NAMES.get(t) for c, t in self.engine.get_schema(name).items()}
                except Exception:  # noqa: BLE001
                    eng = None
                if eng != sch:
                    raise ToolStoreError(f"table {name!r} exists in the engine with a "
                                         "different schema")
                self._ensure_key_index(name, key)
                self._meta["tables"][name] = {"schema": sch, "key": key}
                self._save_meta()
                if name in self.unmanaged:
                    self.unmanaged.remove(name)
                return False
            # Intent first, so a crash after the engine create is completed on open.
            self._meta["tables"][name] = {"schema": sch, "key": key, "state": "creating"}
            self._save_meta()
            self._call(self.engine.create_table, name,
                       {c: _TYPES[t] for c, t in sch.items()}, engine=self._engine_kind)
            self._ensure_key_index(name, key)
            self._meta["tables"][name] = {"schema": sch, "key": key}
            self._save_meta()
            return True

    def tables(self) -> List[str]:
        """User tables, sorted."""
        cs_names = set(self._call(self.engine.cs_list_tables))
        return sorted(t for t in self._call(self.engine.list_tables)
                      if t not in _HIDDEN_TABLES and t not in cs_names
                      and not t.startswith("__"))

    def describe(self, table: str) -> Dict[str, Any]:
        """``{'name', 'schema': {col: type}, 'key'}``."""
        m = self._meta["tables"].get(table) if isinstance(table, str) else None
        if m is None:
            raise ToolStoreError(f"unknown table {table!r} (create it with create_table)")
        return {"name": table, "schema": dict(m["schema"]), "key": m.get("key")}

    def drop_table(self, table: str) -> bool:
        """Drop a table; False if it did not exist."""
        if not isinstance(table, str):
            raise ToolStoreError(f"table name must be a str, not {type(table).__name__}")
        with self._lock:
            ent = self._meta["tables"].get(table)
            if ent is None:
                return False
            self._fts_unbind_table(table)
            # Intent first: a crash after the engine drop is finished on open.
            self._meta["tables"][table] = dict(ent, state="dropping")
            self._save_meta()
            if self._call(self.engine.table_exists, table):
                self._call(self.engine.drop_table, table)
            del self._meta["tables"][table]
            self._save_meta()
            return True

    def _full_row(self, table: str, row: Dict[str, Any]) -> Dict[str, Any]:
        sch = self.describe(table)["schema"]
        if not isinstance(row, dict):
            raise ToolStoreError("row must be a dict")
        for c, v in row.items():
            _column(sch, c, f"row of {table!r}")
            _value(sch, c, v)
        return {c: row.get(c) for c in sch}

    def _key_arg(self, table: str, key: Any) -> str:
        """THE check for every ``key=`` argument (get, upsert, index_table).

        The only unique column a store knows is the declared key, so an
        override must equal it; unknown columns and keyless tables raise."""
        d = self.describe(table)
        if key is None:
            if not d["key"]:
                raise ToolStoreError(f"table {table!r} has no key")
            return d["key"]
        _column(d["schema"], key, "key")
        if key != d["key"]:
            raise ToolStoreError(f"key={key!r} is not the declared key of {table!r} "
                                 f"({d['key']!r}); only the declared key is unique")
        return key

    def get(self, table: str, key_value: Any, key: Optional[str] = None) -> Optional[Dict[str, Any]]:
        """The row whose key column equals ``key_value``, or None (point lookup).

        ``key=`` must be the declared key; a None ``key_value`` raises."""
        key = self._key_arg(table, key)
        if key_value is None:
            raise ToolStoreError("get needs a non-null key value")
        _value(self.describe(table)["schema"], key, key_value)
        rows = self._eq_rows(table, key, key_value)
        if len(rows) > 1:
            raise ToolStoreError(f"{len(rows)} rows have {key}={key_value!r} in {table!r}")
        return rows[0] if rows else None

    def _eq_rows(self, table: str, col: str, value: Any) -> List[Dict[str, Any]]:
        db = self.engine
        fn = getattr(db, "eq_lookup", None)
        if callable(fn):
            try:
                rows = fn(table, col, value)
                if rows is not None:
                    return rows
            except Exception:  # noqa: BLE001 - fall back to a scan
                pass
        st = getattr(getattr(db, "_registry", None), "storage", None)
        fn = getattr(st, "eq_lookup", None)
        gate = getattr(db, "_read_gate", None)
        if callable(fn) and callable(gate):
            try:
                with gate((table,)):
                    rows = fn(table, col, value)
                if rows is not None:
                    return [dict(r) for r in rows]
            except Exception:  # noqa: BLE001
                pass
        return self._call(db.select, table, {col: value})

    def insert(self, table: str, row: Dict[str, Any]) -> None:
        """Insert one row (missing columns are NULL). Duplicate key raises."""
        self.insert_many(table, [row])

    def insert_many(self, table: str, rows: Iterable[Dict[str, Any]]) -> int:
        """Insert rows; validated first, then written. Returns the count."""
        key = self.describe(table)["key"]
        full = [self._full_row(table, r) for r in rows]
        with self._lock:
            if key:
                seen = set()
                for r in full:
                    kv = r[key]
                    if kv is None:
                        raise ToolStoreError(f"key column {key!r} must not be null")
                    if kv in seen or self.get(table, kv):
                        raise ToolStoreError(f"duplicate key {key}={kv!r} in {table!r}")
                    seen.add(kv)
                self._follow_check(table, full)
            try:
                # TOOLSTORE-G2: storage fsyncs grouped, issued before return.
                with self._batch():
                    if len(full) > 1 and hasattr(self.engine, "insert_batch"):
                        self._call(self.engine.insert_batch, table, full)
                    else:
                        for r in full:
                            self._call(self.engine.insert, table, r)
            finally:
                if key:
                    self._follow_after(table, [r[key] for r in full])
        return len(full)

    def upsert(self, table: str, row: Dict[str, Any], key: Optional[str] = None) -> str:
        """Insert, or update the columns given in ``row`` of the row with the same key.

        Returns ``'inserted'`` or ``'updated'``.
        """
        key = self._key_arg(table, key)
        self._full_row(table, row)
        if key not in row or row[key] is None:
            raise ToolStoreError("upsert needs the key column in the row")
        with self._lock:
            cur = self.get(table, row[key], key)
            self._follow_check(table, [dict(cur, **row) if cur else self._full_row(table, row)])
            try:
                if cur:
                    changes = {c: v for c, v in row.items() if c != key}
                    if changes:
                        self._call(self.engine.update, table, {key: row[key]}, changes)
                    return "updated"
                self._call(self.engine.insert, table, self._full_row(table, row))
                return "inserted"
            finally:
                self._follow_after(table, [row[key]])

    def select(self, table: str, where: Optional[Dict[str, Any]] = None,
               order_by: Optional[str] = None, desc: bool = False,
               limit: Optional[int] = None, offset: int = 0,
               columns: Optional[List[str]] = None) -> List[Dict[str, Any]]:
        """Rows matching ``where``: ``{col: value}`` equality or ``{col: {op: value}}``
        with ops ``= != > >= < <= in not_in prefix contains`` (all ANDed).
        NULLs sort first ascending (last descending)."""
        sch = self.describe(table)["schema"]
        where = _check_where(where, sch)
        if order_by is not None:
            _column(sch, order_by, "order_by")
        if columns is not None:
            columns = _columns(sch, columns, "columns")
        _flag(desc, "desc")
        _count(limit, "limit", optional=True)
        _count(offset, "offset")
        plain = {c: v for c, v in where.items() if not isinstance(v, dict)}
        key = self._meta["tables"][table].get("key")
        if key and key in plain:
            rows = [r for r in self._eq_rows(table, key, plain[key]) if _match(r, where)]
        elif where:
            rows = self._call(self.engine.select, table, lambda r: _match(r, where))
        else:
            rows = self._call(self.engine.select, table)
        if order_by is not None:
            nulls = [r for r in rows if r.get(order_by) is None]
            vals = [r for r in rows if r.get(order_by) is not None]
            try:
                vals.sort(key=lambda r: r[order_by], reverse=desc)
            except TypeError as e:
                raise ToolStoreError(f"cannot order by {order_by!r}: {e}") from e
            rows = vals + nulls if desc else nulls + vals
        rows = rows[offset:]
        if limit is not None:
            rows = rows[:limit]
        if columns:
            rows = [{c: r.get(c) for c in columns} for r in rows]
        return rows

    def count(self, table: str, where: Optional[Dict[str, Any]] = None) -> int:
        """Number of rows matching ``where``."""
        return len(self.select(table, where))

    def delete(self, table: str, where: Optional[Dict[str, Any]] = None,
               all: bool = False) -> int:  # noqa: A002 - documented keyword
        """Delete matching rows. Returns the count.

        An empty or missing ``where`` raises unless ``all=True`` (deletes every
        row); ``all=True`` with a non-empty ``where`` also raises.
        """
        where = _check_where(where, self.describe(table)["schema"])
        _flag(all, "all")
        if not where and not all:
            raise ToolStoreError("delete without where needs all=True")
        if where and all:
            raise ToolStoreError("pass either where or all=True, not both")
        with self._lock:
            q = _where_query(where)
            keys = self._follow_keys(table, q)
            try:
                return int(self._call(self.engine.delete, table, q) or 0)
            finally:
                self._follow_after(table, keys)

    def _set_arg(self, table: str, changes: Any) -> Dict[str, Any]:
        """THE check for every ``set`` dict (update, claim): known non-key
        columns with values of the declared type."""
        d = self.describe(table)
        if not isinstance(changes, dict) or not changes:
            raise ToolStoreError("set must be a non-empty dict of column -> value")
        for c, v in changes.items():
            _column(d["schema"], c, "set")
            if c == d["key"]:
                raise ToolStoreError(f"update cannot change the key column {c!r} "
                                     "(delete and insert instead)")
            _value(d["schema"], c, v)
        return dict(changes)

    def update(self, table: str, where: Optional[Dict[str, Any]],
               set: Dict[str, Any], *, all: bool = False) -> int:  # noqa: A002
        """Set the columns in ``set`` on every row matching ``where``; returns
        the number of rows updated.

        One statement: the match and the write run under the store lock and
        the engine table write lock, so a concurrent writer cannot slip in
        between (use it for compare-and-set; see :meth:`claim`). ``where`` is
        validated like :meth:`select`; an empty or missing ``where`` raises
        unless ``all=True``. The key column cannot be changed.
        """
        where = _check_where(where, self.describe(table)["schema"])
        _flag(all, "all")
        if not where and not all:
            raise ToolStoreError("update without where needs all=True")
        if where and all:
            raise ToolStoreError("pass either where or all=True, not both")
        changes = self._set_arg(table, set)
        with self._lock:
            q = _where_query(where)
            if self._follow_bound(table):
                self._follow_check(table, [dict(r, **changes) for r in
                                           self._call(self.engine.select, table, q)])
            keys = self._follow_keys(table, q)
            try:
                return int(self._call(self.engine.update, table, q, changes) or 0)
            finally:
                self._follow_after(table, keys)

    def claim(self, table: str, key: Any, owner: Any, *, owner_col: str = "owner",
              expect: Any = None) -> bool:
        """Atomic compare-and-set: set ``owner_col`` to ``owner`` on the row
        whose key is ``key`` only if its current value equals ``expect``
        (default None = unclaimed). True if this call changed it; False if
        the row is missing or held by someone else. ``owner=None`` with
        ``expect=<me>`` releases a claim.
        """
        d = self.describe(table)
        kcol = self._key_arg(table, None)
        if key is None:
            raise ToolStoreError("claim needs a non-null key value")
        _value(d["schema"], kcol, key)
        _column(d["schema"], owner_col, "owner_col")
        if owner_col == kcol:
            raise ToolStoreError("owner_col cannot be the key column")
        _value(d["schema"], owner_col, owner)
        _value(d["schema"], owner_col, expect)
        return self.update(table, {kcol: key, owner_col: expect}, {owner_col: owner}) == 1

    # -- key/value ---------------------------------------------------
    def kv_get(self, key: str, default: Any = None) -> Any:
        """Value of ``key`` or ``default``."""
        _kv_key(key)
        if not self._call(self.engine.kv_exists, key):
            return default
        return self._call(self.engine.kv_get, key)

    def kv_put(self, key: str, value: Any, ttl: Optional[float] = None) -> None:
        """Set ``key`` (JSON-like value). ``ttl`` seconds, None = never expires."""
        _kv_key(key)
        _kv_value(key, value)
        with self._lock:
            self._call(self.engine.kv_put, key, value, ttl=ttl)

    def kv_put_many(self, items: Dict[str, Any]) -> int:
        """Set many keys; returns the count.

        All-or-nothing (one engine txn), durable on return."""
        if not isinstance(items, dict):
            raise ToolStoreError("items must be a dict")
        for k, v in items.items():
            _kv_key(k)  # validate all before writing any
            _kv_value(k, v)
        if not items:
            return 0
        db = self.engine
        with self._lock:
            # G7: one engine txn, so a crash (even SIGKILL) leaves all or none.
            # Existence is read first (kv_exists also creates kv_store and
            # drops expired keys); a plain put clears any TTL, like kv_put.
            exists = {k: bool(self._call(db.kv_exists, k)) for k in items}
            has_ttl = bool(self._call(db.table_exists, "kv_store__ttl"))
            with self._batch():
                self._kv_put_many_txn(db, items, exists, has_ttl)
        return len(items)

    def _batch(self):
        """Grouped-fsync context for bulk writes.

        TOOLSTORE-G1-ATOM: safe for txns, because ``commit_transaction``
        fsyncs this thread's deferred storage writes (``sync_batch_pending``)
        before the txn's journal commit line. Every deferred fsync is issued
        when the batch exits, before the bulk call returns."""
        batch = getattr(self.engine, "batch", None)
        return batch() if callable(batch) else contextlib.nullcontext()

    def _kv_put_many_txn(self, db: Any, items: Dict[str, Any],
                         exists: Dict[str, bool], has_ttl: bool) -> None:
        """Body of :meth:`kv_put_many`: every write in one txn."""
        tx = self._call(db.begin_transaction)
        try:
            new_rows = []
            for k, v in items.items():
                if exists[k]:
                    self._call(db.update, "kv_store", {"key": k}, {"value": v}, txn_id=tx)
                else:
                    new_rows.append({"key": k, "value": v})
            if new_rows:  # TOOLSTORE-G1-ENG: one journal fsync per 500 new keys
                self._call(db.insert_batch, "kv_store", new_rows, txn_id=tx)
            if has_ttl:
                ks = set(items)
                self._call(db.delete, "kv_store__ttl",
                           lambda r: r.get("key") in ks, txn_id=tx)
            self._call(db.commit_transaction, tx)
        except BaseException:
            try:
                db.rollback_transaction(tx)
            except Exception:  # noqa: BLE001 - committed or already gone
                pass
            raise

    def kv_delete(self, key: str) -> bool:
        """Delete ``key``; False if missing."""
        _kv_key(key)
        with self._lock:
            return bool(self._call(self.engine.kv_delete, key))

    def kv_scan(self, prefix: str = "", limit: Optional[int] = None) -> List[Tuple[str, Any]]:
        """``[(key, value)]`` for keys starting with ``prefix`` (literal), sorted by key."""
        if not isinstance(prefix, str):
            raise ToolStoreError("prefix must be a string")
        _count(limit, "limit", optional=True)
        keys = sorted(k for k in self._call(self.engine.kv_keys, "*")
                      if isinstance(k, str) and k.startswith(prefix))
        if limit is not None:
            keys = keys[:limit]
        out = []
        for k in keys:
            if self._call(self.engine.kv_exists, k):
                out.append((k, self._call(self.engine.kv_get, k)))
        return out

    # -- time series (TOOLSTORE-G4) -----------------------------------
    def ts_write(self, metric: str, points: Sequence[Dict[str, Any]]) -> int:
        """Append ``[{'ts': number, 'value': number, 'tags'?: {str: str}}]`` to
        ``metric``; all points are validated before any is written. Returns
        the count. Timestamps and values are stored as floats."""
        _metric(metric)
        if not isinstance(points, (list, tuple)):
            raise ToolStoreError("points must be a list of point dicts")
        batch = [_ts_point(p) for p in points]
        if batch:
            with self._lock:
                self._call(self.engine.ts_write_batch, metric, batch)
        return len(batch)

    def ts_range(self, metric: str, start: float, end: float,
                 tags: Optional[Dict[str, str]] = None) -> List[Dict[str, Any]]:
        """Points with ``start <= ts <= end`` (inclusive), oldest first, as
        ``[{'ts', 'value', 'tags'}]``; ``tags`` keeps points whose tags
        include every given pair. An unknown metric gives []."""
        _metric(metric)
        lo, hi = _finite(start, "start"), _finite(end, "end")
        if lo > hi:
            raise ToolStoreError(f"start {start!r} is after end {end!r}")
        flt = _tags(tags, "tags filter")
        pts = self._call(self.engine.ts_read_range, metric, lo, hi, flt or None)
        return [{"ts": float(t), "value": float(v), "tags": dict(tg or {})}
                for t, v, tg in pts]

    def ts_agg(self, metric: str, fn: str, start: float, end: float,
               tags: Optional[Dict[str, str]] = None,
               group_by_tag: Optional[str] = None) -> Any:
        """Aggregate the values of :meth:`ts_range`: ``fn`` is count, sum, avg,
        min or max. Returns a number (count: int; others None when no point
        matches), or with ``group_by_tag`` a dict ``{tag value: result}`` over
        the points that carry that tag (points without it are skipped)."""
        _agg_fn(fn)
        if group_by_tag is not None and (not isinstance(group_by_tag, str) or not group_by_tag):
            raise ToolStoreError("group_by_tag must be a non-empty str")
        pts = self.ts_range(metric, start, end, tags)
        if group_by_tag is None:
            return _aggregate(fn, [p["value"] for p in pts])
        groups: Dict[str, List[float]] = {}
        for p in pts:
            g = p["tags"].get(group_by_tag)
            if g is not None:
                groups.setdefault(g, []).append(p["value"])
        return {g: _aggregate(fn, vs) for g, vs in sorted(groups.items())}

    def ts_metrics(self) -> List[str]:
        """Metric names, sorted."""
        return sorted(self._call(self.engine.ts_list_metrics))

    # -- column store (TOOLSTORE-G4) ----------------------------------
    def _cs_names(self) -> List[str]:
        return list(self._call(self.engine.cs_list_tables))

    def _cs_schema(self, table: Any) -> Dict[str, str]:
        if not isinstance(table, str) or table not in self._cs_names():
            raise ToolStoreError(f"unknown column-store table {table!r} (create it with "
                                 "cs_create)")
        cs = self.engine._registry.column_store_engine
        eng = self._call(cs.get_schema, table) or {}
        out = {}
        for c, t in eng.items():
            nm = _TYPE_NAMES.get(t)
            if nm not in _CS_TYPES:
                raise ToolStoreError(f"column-store table {table!r} has unsupported column "
                                     f"{c!r} ({t!r})")
            out[c] = nm
        return out

    def cs_tables(self) -> List[str]:
        """Column-store tables, sorted (not listed by :meth:`tables`)."""
        return sorted(self._cs_names())

    def cs_create(self, table: str, schema: Dict[str, Any]) -> bool:
        """Create a column-store table (types: str int float bool; all
        nullable). True if created, False if it exists with the same schema;
        a different schema, or a name used by a row table, raises."""
        _name(table, "table")
        sch = _schema(schema)
        bad = {c: t for c, t in sch.items() if t not in _CS_TYPES}
        if bad:
            raise ToolStoreError(f"column-store types are {list(_CS_TYPES)}; got {bad}")
        with self._lock:
            if table in self._cs_names():
                if self._cs_schema(table) != sch:
                    raise ToolStoreError(f"column-store table {table!r} exists with a "
                                         "different schema")
                return False
            if table in self._meta["tables"] or self._call(self.engine.table_exists, table):
                raise ToolStoreError(f"{table!r} is already a row table")
            if self._path and self._storage == "btree":
                raise ToolStoreError("column-store tables are not persisted on 'btree' "
                                     "storage; use 'file' or 'lsm'")
            self._call(self.engine.cs_create_table, table, {c: _TYPES[t] for c, t in sch.items()})
            return True

    def cs_insert(self, table: str, rows: Sequence[Dict[str, Any]]) -> int:
        """Append rows (missing columns are NULL); all are validated before
        any is written. Int values in float columns are stored as float."""
        if not isinstance(rows, (list, tuple)):
            raise ToolStoreError("rows must be a list of dicts")
        with self._lock:
            sch = self._cs_schema(table)
            full = []
            for r in rows:
                if not isinstance(r, dict):
                    raise ToolStoreError("each row must be a dict")
                for c, v in r.items():
                    _column(sch, c, f"row of {table!r}")
                    _value(sch, c, v)
                    if sch[c] == "float" and v is not None and not math.isfinite(v):
                        raise ToolStoreError(f"column {c!r}: non-finite float {v!r}")
                full.append({c: (float(r[c]) if sch[c] == "float" and r.get(c) is not None
                                 else r.get(c)) for c in sch})
            if full:
                self._call(self.engine.cs_insert_batch, table, full)
            return len(full)

    def cs_scan(self, table: str, where: Optional[Dict[str, Any]] = None,
                columns: Optional[List[str]] = None) -> List[Dict[str, Any]]:
        """Rows in insertion order matching ``where`` (same operators as
        :meth:`select`), optionally projected to ``columns``."""
        sch = self._cs_schema(table)
        where = _check_where(where, sch)
        if columns is not None:
            columns = _columns(sch, columns, "columns")
        rows = self._call(self.engine.cs_scan, table)
        rows = [dict(r) for r in rows if not where or _match(r, where)]
        if columns:
            rows = [{c: r.get(c) for c in columns} for r in rows]
        return rows

    def cs_groupby(self, table: str, by: Any, agg: Dict[str, Sequence[str]],
                   where: Optional[Dict[str, Any]] = None) -> List[Dict[str, Any]]:
        """Group rows matching ``where`` by column(s) ``by`` (a name or list)
        and aggregate: ``agg = {out_name: [fn, column]}`` with fn count, sum,
        avg, min, max (``['count', '*']`` counts rows). NULL values are
        skipped (count(col) counts non-NULL); sum/avg need an int or float
        column. One row per group ``{by..., out...}``, sorted by the group
        key with NULL first."""
        sch = self._cs_schema(table)
        by = _columns(sch, [by] if isinstance(by, str) else by, "by")
        if not isinstance(agg, dict) or not agg:
            raise ToolStoreError("agg must be a non-empty dict of out_name -> [fn, column]")
        specs = []
        for out, spec in agg.items():
            _name(out, "output column")
            if out in by:
                raise ToolStoreError(f"output name {out!r} clashes with a group-by column")
            if not isinstance(spec, (list, tuple)) or len(spec) != 2:
                raise ToolStoreError(f"agg {out!r} must be [fn, column]")
            fn, col = _agg_fn(spec[0]), spec[1]
            if col == "*":
                if fn != "count":
                    raise ToolStoreError(f"'*' only works with count (agg {out!r})")
            else:
                _column(sch, col, f"agg {out!r}")
                if fn in ("sum", "avg") and sch[col] not in ("int", "float"):
                    raise ToolStoreError(f"{fn} needs an int or float column; {col!r} is "
                                         f"{sch[col]}")
            specs.append((out, fn, col))
        rows = self.cs_scan(table, where)
        groups: Dict[Tuple[Any, ...], List[Dict[str, Any]]] = {}
        for r in rows:
            groups.setdefault(tuple(r.get(c) for c in by), []).append(r)
        out_rows = []
        for gk in sorted(groups, key=lambda k: tuple(_null_first(v) for v in k)):
            g = groups[gk]
            res = dict(zip(by, gk))
            for out, fn, col in specs:
                if col == "*":
                    res[out] = len(g)
                else:
                    res[out] = _aggregate(fn, [r[col] for r in g if r.get(col) is not None])
            out_rows.append(res)
        return out_rows

    # -- full-text follow (TOOLSTORE-G5) -------------------------------
    def _follow_map(self) -> Dict[str, Dict[str, Any]]:
        fm = self._meta.get("fts_follow")
        if not isinstance(fm, dict):
            fm = self._meta["fts_follow"] = {}
        return fm

    def _fts_bind(self, ix: "ToolFTS", table: str, spec: Dict[str, Any]) -> int:
        self._follow_map().setdefault(ix._name, {})[table] = spec
        self._save_meta()
        return ix._sync_table(table, spec)

    def _fts_unbind_table(self, table: str) -> None:
        fm = self._follow_map()
        names = [n for n, b in fm.items() if isinstance(b, dict) and table in b]
        for n in names:
            ix = self.fts(n)
            ix._drop_table_docs(table)
            del fm[n][table]
            ix._mutated()
            if ix._path and ix._autosave is False:
                ix.save()  # the unloaded copy must not resurrect the docs
        if names:
            self._save_meta()

    def _follow_bound(self, table: str) -> List[Dict[str, Any]]:
        """Specs of every index (loaded or not) that follows ``table``."""
        return [b[table] for b in self._follow_map().values()
                if isinstance(b, dict) and isinstance(b.get(table), dict)]

    def _follow_check(self, table: str, rows: List[Dict[str, Any]]) -> None:
        """Refuse, before any write, rows a following index cannot index."""
        for spec in self._follow_bound(table):
            for r in rows:
                if r.get(spec["key"]) is not None and _match(r, spec["where"] or {}):
                    _check_doc(ToolFTS._row_doc(table, spec, r))

    def _follow_specs(self, table: str) -> List[Tuple["ToolFTS", Dict[str, Any]]]:
        out = []
        for n, b in self._follow_map().items():
            ix = self._fts.get(n)
            if ix is not None and isinstance(b, dict) and isinstance(b.get(table), dict):
                out.append((ix, b[table]))
        return out

    def _follow_keys(self, table: str, q: Any) -> List[Any]:
        """Keys of rows matching ``q`` (only when a loaded index follows ``table``)."""
        if not self._follow_specs(table):
            return []
        key = self._meta["tables"][table].get("key")
        return [r[key] for r in self._call(self.engine.select, table, q)] if key else []

    def _follow_after(self, table: str, keys: List[Any]) -> None:
        if not keys:
            return
        for ix, spec in self._follow_specs(table):
            ix._reindex_keys(table, spec, keys)
            ix._mutated()

    def _follow_load(self, ix: "ToolFTS") -> None:
        """Re-sync every table ``ix`` follows (on load), dropping dead bindings."""
        b = self._follow_map().get(ix._name)
        ix.load_errors = []
        if not isinstance(b, dict):
            return
        for table, spec in list(b.items()):
            if table in self._meta["tables"] and isinstance(spec, dict):
                ix._sync_table(table, spec)
            else:
                ix._drop_table_docs(table)
                del b[table]
                self._save_meta()

    # -- full-text ---------------------------------------------------
    def _fts_path(self, name: str) -> Optional[str]:
        if not self._path:
            return None
        return os.path.join(self._path, _FTS_DIR, name + ".json")

    def fts(self, name: str, create: bool = True, autosave: Any = None) -> ToolFTS:
        """The index ``name``: cached, else loaded from ``<dir>/tool_fts/<name>.json``,
        else created (``create=False`` raises instead).

        ``autosave`` (API 1.2): False = saved only by ``save()``; True = saved
        after every mutating call; an int N = saved every N mutating calls.
        Either way on sets it, and :meth:`close` saves pending changes. None
        keeps the current setting (False for a newly opened index); the
        setting is per open, not stored. Loading re-syncs followed tables.
        """
        _name(name, "index")
        _flag(create, "create")
        with self._lock:
            ix = self._fts.get(name)
            if ix is None:
                p = self._fts_path(name)
                if p and os.path.exists(p):
                    ix = ToolFTS.load(p)
                    ix._path, ix._store = p, self
                elif create or name in self._follow_map():
                    if p:
                        os.makedirs(os.path.dirname(p), exist_ok=True)
                    ix = ToolFTS(path=p, store=self)
                else:
                    raise ToolStoreError(f"no full-text index {name!r}")
                ix._name = name
                if autosave is not None:
                    ix._set_autosave(autosave)
                with _gc_paused():
                    self._follow_load(ix)
                self._fts[name] = ix
            elif autosave is not None:
                ix._set_autosave(autosave)
            return ix

    def fts_names(self) -> List[str]:
        """Indexes open in this store or saved in its directory, sorted."""
        names = set(self._fts)
        if self._path and os.path.isdir(os.path.join(self._path, _FTS_DIR)):
            for f in os.listdir(os.path.join(self._path, _FTS_DIR)):
                if f.endswith(".json") and _NAME_RE.match(f[:-5]):
                    names.add(f[:-5])
        return sorted(names)

    def fts_import(self, name: str, path: str, key: Optional[bytes] = None,
                   replace: bool = False) -> ToolFTS:
        """Load an exported index file as index ``name`` and save it into the store."""
        _name(name, "index")
        _flag(replace, "replace")
        path = _path_arg(path)
        _fkey(key)
        with self._lock:
            if not replace and name in self.fts_names():
                raise ToolStoreError(f"index {name!r} exists (pass replace=True)")
            ix = ToolFTS.load(path, key=key)
            ix._path, ix._store, ix._name = self._fts_path(name), self, name
            if self._follow_map().pop(name, None) is not None:
                self._save_meta()  # an imported index does not inherit bindings
            self._fts[name] = ix
            if ix._path:
                os.makedirs(os.path.dirname(ix._path), exist_ok=True)
                ix.save()
            return ix

    def fts_drop(self, name: str) -> bool:
        """Forget an index and delete its file; False if unknown."""
        _name(name, "index")
        with self._lock:
            had = self._fts.pop(name, None) is not None
            if self._follow_map().pop(name, None) is not None:
                self._save_meta()
            p = self._fts_path(name)
            if p and os.path.exists(p):
                os.unlink(p)
                had = True
            return had


def open_store(path: Optional[str] = None, storage: str = "file",
               wait: float = 0) -> ToolStore:
    """Open (creating if needed) a store. ``path=None`` = in-memory.

    ``storage``: 'file' (default), 'lsm', 'btree' (file engine, B+tree tables)
    or 'memory'. Use as a context manager so the directory lock is released.
    ``wait`` (API 1.2): seconds to keep retrying while another process holds
    the directory (backoff 20 ms doubling to 250 ms, same as ``dbtool --wait``);
    0 = fail at once.
    """
    if type(wait) not in (int, float) or not math.isfinite(wait) or wait < 0:
        raise ToolStoreError(f"wait must be a finite number of seconds >= 0, got {wait!r}")
    from engine.dir_lock import DataDirLockedError
    deadline = time.monotonic() + wait
    delay = 0.02
    while True:
        try:
            return ToolStore(path, storage)
        except ToolStoreError as e:
            left = deadline - time.monotonic()
            if not isinstance(e.__cause__, DataDirLockedError) or left <= 0:
                raise
            time.sleep(min(delay, left))
            delay = min(delay * 2, 0.25)


keyword_query = _guard(keyword_query)
open_store = _guard(open_store)

__all__ = ["API_VERSION", "ToolStoreError", "ToolStore", "ToolFTS", "open_store",
           "keyword_query", "RRF_K"]
