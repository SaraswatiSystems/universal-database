"""UI2-7g / UI2-7f pure helpers: knowledge-graph neighbourhood, vector map and
semantic-cache stats shaping for the Web UI AI workbench.

Pure stdlib, no engine access. The gateway filters inputs for the viewer
before calling these; the caps here are re-checked as defense in depth.
Every error is a ValueError with a fixed message that never echoes input.
"""

import json
import math
import re
from typing import Any, Dict, Iterable, List, Optional

MAX_NODES = 60
MAX_EDGES = 4 * MAX_NODES  # 240, matches ui/views/ai_graph.js
MAX_ENTITY_ID_CHARS = 512
MAX_STR_CHARS = 2000
MIN_DEPTH, MAX_DEPTH = 1, 3
VECTORMAP_MIN_SAMPLE, VECTORMAP_MAX_SAMPLE = 1, 2000
VECTORMAP_DEFAULT_SAMPLE = 500
VECTORMAP_BYTE_CAP = 256 * 1024
MAX_LABEL_CHARS = 200
MAX_KEY_CHARS = 512

NEIGHBOURHOOD_FIELDS = frozenset({"id", "depth", "limit", "relation"})
VECTORMAP_FIELDS = frozenset({"index", "sample", "label_col"})
ENTITY_FIELDS = ("id", "kind", "name", "qualname", "path", "line", "end_line",
                 "signature", "docstring")
_ENTITY_INT_FIELDS = frozenset({"line", "end_line"})
CACHE_STAT_FIELDS = ("hits", "misses", "evictions", "expired", "stale", "entries",
                     "namespaces", "hit_rate", "threshold", "max_entries", "ttl_s")

_IDENT_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,127}\Z")
_RELATION_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,63}\Z")
_INT_RE = re.compile(r"[0-9]{1,6}\Z")
NEIGHBOURHOOD_BYTE_CAP = 256 * 1024


def serialize(obj: Any) -> bytes:
    """The exact serializer the byte caps are measured with.

    Compact separators, UTF-8, ensure_ascii=False, allow_nan=False. Routes
    must emit shaped results with this function for the caps to hold.
    """
    return json.dumps(obj, separators=(",", ":"), ensure_ascii=False,
                      allow_nan=False).encode("utf-8")


def _is_int(v: Any) -> bool:
    return isinstance(v, int) and not isinstance(v, bool) and abs(v) < 2 ** 53


def _is_finite_num(v: Any) -> bool:
    return (isinstance(v, (int, float)) and not isinstance(v, bool)
            and math.isfinite(v))


def _parse_int(raw: Any, lo: int, hi: int, msg: str) -> int:
    if _is_int(raw):
        n = raw
    elif isinstance(raw, str) and _INT_RE.match(raw):
        n = int(raw)
    else:
        raise ValueError(msg)
    if not lo <= n <= hi:
        raise ValueError(msg)
    return n


def _check_fields(args: Any, allowed: frozenset) -> Dict[str, Any]:
    if not isinstance(args, dict):
        raise ValueError("arguments must be an object")
    for k in args:
        if not isinstance(k, str) or k not in allowed:
            raise ValueError("unknown argument")
    return args


# --------------------------------------------------------------------------- graph

def validate_neighbourhood(args: Any) -> Dict[str, Any]:
    """Validate neighbourhood query args.

    Returns {"id", "depth", "limit", "relation"}; raises ValueError (fixed text).
    """
    a = _check_fields(args, NEIGHBOURHOOD_FIELDS)
    eid = a.get("id")
    if not isinstance(eid, str) or not eid or len(eid) > MAX_ENTITY_ID_CHARS:
        raise ValueError("invalid entity id")
    depth = _parse_int(a.get("depth", 1), MIN_DEPTH, MAX_DEPTH, "invalid depth")
    limit = _parse_int(a.get("limit", MAX_EDGES), 1, MAX_EDGES, "invalid limit")
    rel = a.get("relation")
    if rel is not None and (not isinstance(rel, str) or not _RELATION_RE.match(rel)):
        raise ValueError("invalid relation filter")
    return {"id": eid, "depth": depth, "limit": limit, "relation": rel}


def _get(obj: Any, key: str) -> Any:
    if isinstance(obj, dict):
        return obj.get(key)
    return getattr(obj, key, None)


def _clean_entity(e: Any) -> Optional[Dict[str, Any]]:
    eid = _get(e, "id")
    if not isinstance(eid, str) or not eid or len(eid) > MAX_ENTITY_ID_CHARS:
        return None
    out: Dict[str, Any] = {}
    for f in ENTITY_FIELDS:
        v = _get(e, f)
        if f in _ENTITY_INT_FIELDS:
            out[f] = v if _is_int(v) else None
        elif isinstance(v, str):
            out[f] = v[:MAX_STR_CHARS]
        else:
            out[f] = None
    out["id"] = eid
    return out


def _clean_relation(r: Any) -> Optional[Dict[str, Any]]:
    s, t, k = _get(r, "source"), _get(r, "target"), _get(r, "kind")
    if not (isinstance(s, str) and isinstance(t, str)):
        return None
    line = _get(r, "line")
    return {"source": s, "target": t,
            "kind": k[:MAX_STR_CHARS] if isinstance(k, str) else "",
            "line": line if _is_int(line) else None,
            "resolved": _get(r, "resolved") is True}


def shape_neighbourhood(centre: Any, entities: Optional[Iterable[Any]],
                        relations: Optional[Iterable[Any]],
                        limit: int = MAX_EDGES, relation: Optional[str] = None,
                        byte_cap: int = NEIGHBOURHOOD_BYTE_CAP) -> Dict[str, Any]:
    """Shape a neighbourhood into {entity, entities, relations, truncated}.

    The centre is always first in `entities`; other entities are sorted by id
    and capped so the node total is <= MAX_NODES. Relations whose endpoints
    are not both returned nodes are dropped; duplicates (source, target, kind)
    are removed; edges are sorted and capped at min(limit, MAX_EDGES).
    `relation` keeps only edges of that kind. Entities sharing an id keep the
    one with the smallest canonical serialization. The result's serialize()
    size stays <= byte_cap (max 256 KB); nodes then edges are dropped from the
    end of the sorted order, and `truncated` is set, when it bites.
    """
    c = _clean_entity(centre)
    if c is None:
        raise ValueError("invalid centre entity")
    lim = limit if _is_int(limit) and 1 <= limit <= MAX_EDGES else MAX_EDGES
    others: Dict[str, Dict[str, Any]] = {}
    for e in entities or ():
        ce = _clean_entity(e)
        if ce is None or ce["id"] == c["id"]:
            continue
        prev = others.get(ce["id"])
        if prev is None or serialize(ce) < serialize(prev):
            others[ce["id"]] = ce
    ids = sorted(others)
    truncated = len(ids) > MAX_NODES - 1
    cap = byte_cap if _is_int(byte_cap) and 0 < byte_cap <= NEIGHBOURHOOD_BYTE_CAP \
        else NEIGHBOURHOOD_BYTE_CAP
    # Envelope with centre twice and "truncated":false (longest flag spelling).
    used = len(serialize({"entity": c, "entities": [c], "relations": [],
                          "truncated": False}))
    if used > cap:
        raise ValueError("centre entity too large")
    nodes = [c]
    for i in ids[:MAX_NODES - 1]:
        n = len(serialize(others[i])) + 1
        if used + n > cap:
            truncated = True
            break
        used += n
        nodes.append(others[i])
    keep = {n["id"] for n in nodes}
    edges: Dict[tuple, Dict[str, Any]] = {}
    for r in relations or ():
        cr = _clean_relation(r)
        if cr is None or cr["source"] not in keep or cr["target"] not in keep:
            continue
        if relation is not None and cr["kind"] != relation:
            continue
        key = (cr["source"], cr["target"], cr["kind"])
        prev = edges.get(key)
        if prev is None or _edge_sort(cr) < _edge_sort(prev):
            edges[key] = cr
    ordered = sorted(edges.values(), key=_edge_sort)
    if len(ordered) > lim:
        truncated = True
        ordered = ordered[:lim]
    final: List[Dict[str, Any]] = []
    for r in ordered:
        n = len(serialize(r)) + 1
        if used + n > cap:
            truncated = True
            break
        used += n
        final.append(r)
    ordered = final
    return {"entity": c, "entities": nodes, "relations": ordered,
            "truncated": truncated}


def _edge_sort(r: Dict[str, Any]) -> tuple:
    line = r["line"]
    return (r["source"], r["target"], r["kind"], line is None,
            line if line is not None else 0, not r["resolved"])


# ----------------------------------------------------------------------- vectormap

def validate_vectormap(args: Any) -> Dict[str, Any]:
    """Validate vector-map args: index (identifier), sample 1..2000, label_col."""
    a = _check_fields(args, VECTORMAP_FIELDS)
    idx = a.get("index")
    if not isinstance(idx, str) or not _IDENT_RE.match(idx):
        raise ValueError("invalid index")
    sample = _parse_int(a.get("sample", VECTORMAP_DEFAULT_SAMPLE),
                        VECTORMAP_MIN_SAMPLE, VECTORMAP_MAX_SAMPLE, "invalid sample")
    lc = a.get("label_col")
    if lc == "":
        lc = None
    if lc is not None and (not isinstance(lc, str) or not _IDENT_RE.match(lc)):
        raise ValueError("invalid label column")
    return {"index": idx, "sample": sample, "label_col": lc}


def _point(p: Any, label_ok: bool) -> Optional[Dict[str, Any]]:
    if isinstance(p, (list, tuple)):
        if len(p) < 2:
            return None
        x, y = p[0], p[1]
        key = p[2] if len(p) > 2 else None
        label = p[3] if len(p) > 3 else None
    elif isinstance(p, dict):
        x, y, key, label = p.get("x"), p.get("y"), p.get("key"), p.get("label")
    else:
        return None
    if not (_is_finite_num(x) and _is_finite_num(y)):
        return None
    out: Dict[str, Any] = {"x": float(x), "y": float(y)}
    if isinstance(key, str):
        out["key"] = key[:MAX_KEY_CHARS]
    elif _is_int(key):
        out["key"] = key
    if label_ok:
        if isinstance(label, str):
            out["label"] = label[:MAX_LABEL_CHARS]
        elif _is_finite_num(label):
            out["label"] = str(label)[:MAX_LABEL_CHARS]
    return out


def shape_vectormap(points: Optional[Iterable[Any]], label_ok: bool,
                    byte_cap: int = VECTORMAP_BYTE_CAP) -> Dict[str, Any]:
    """Shape 2-D points into {points, labels, truncated}.

    Non-finite points are dropped; labels are kept only when label_ok is True;
    at most VECTORMAP_MAX_SAMPLE points are kept; the serialize() size of the
    result stays <= byte_cap. `truncated` says the result is
    partial without saying how many points were withheld.
    """
    cap = byte_cap if _is_int(byte_cap) and 0 < byte_cap <= VECTORMAP_BYTE_CAP \
        else VECTORMAP_BYTE_CAP
    lab = label_ok is True
    out: List[Dict[str, Any]] = []
    used = len(serialize({"points": [], "labels": lab, "truncated": False}))
    truncated = False
    for p in points or ():
        if len(out) >= VECTORMAP_MAX_SAMPLE:
            truncated = True
            break
        sp = _point(p, lab)
        if sp is None:
            truncated = True
            continue
        n = len(serialize(sp)) + (1 if out else 0)
        if used + n > cap:
            truncated = True
            break
        used += n
        out.append(sp)
    return {"points": out, "labels": lab, "truncated": truncated}


# ------------------------------------------------------------------ semantic cache

def shape_cache_stats(stats: Any) -> Dict[str, Any]:
    """Return only numeric counters from SemanticCache.stats(); never cached text.

    `namespaces` given as a collection becomes its size (names are withheld).
    """
    s = stats if isinstance(stats, dict) else {}
    out: Dict[str, Any] = {}
    for f in CACHE_STAT_FIELDS:
        v = s.get(f)
        if f == "namespaces" and isinstance(v, (list, tuple, set, frozenset, dict)):
            v = len(v)
        if _is_finite_num(v):
            out[f] = v
    return out
