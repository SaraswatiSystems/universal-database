"""RAG playground helpers for the Web UI (Web UI v2 Phase 7, item UI2-7a).

Pure module: no gateway, engine, storage or network access. Two functions:

* ``validate_retrieve(body, index_info)`` checks a ``POST /ui-api/ai/retrieve``
  body against a closed whitelist and hard bounds (decision 2 in
  docs/design/WEB_UI_V2.md section 7 / section 11) and returns a normalised
  request dict. Anything unknown, out of range or non-finite raises
  ``ValueError`` with a short fixed message (never echoing the input).
* ``fuse(fts_hits, vec_hits, rrf_k, weights)`` fuses the two ranked hit lists
  with the AI layer's Reciprocal Rank Fusion
  (``services.data_plane.optional.ai.retrieval.reciprocal_rank_fusion``) and
  returns per-hit fts score/rank, vector score/rank and fused score/rank
  (decision 3). Ties on fused score are ordered by id, exactly as the AI layer
  does, so output is deterministic.

The caller (UI2-7b) runs the actual searches under the viewer identity and
computes ``filtered_count``; this module only validates and fuses.
"""

import math
import random
import time
from typing import Any, Callable, Dict, List, Optional, Sequence

from services.data_plane.optional.ai.retrieval import (
    DEFAULT_RRF_K,
    reciprocal_rank_fusion,
)

MAX_QUERY_CHARS = 2000
MIN_K, MAX_K, DEFAULT_K = 1, 50, 10
MIN_RRF_K, MAX_RRF_K = 1, 1000
MAX_WEIGHT = 10.0
MAX_DIM = 4096
MAX_ID_CHARS = 512
MAX_HITS_PER_SOURCE = 1000
MODES = ("fts", "vector", "hybrid")
SOURCES = ("fts", "vector")
ALLOWED_KEYS = frozenset({
    "index", "query", "vector", "like_doc", "k", "mode", "weights", "rrf_k",
    "metric",
})


def _is_int(v: Any) -> bool:
    return isinstance(v, int) and not isinstance(v, bool)


def _is_num(v: Any) -> bool:
    return isinstance(v, (int, float)) and not isinstance(v, bool)


def _check_weights(raw: Any) -> Dict[str, float]:
    """Validate hybrid weights: dict over SOURCES, finite, 0..MAX_WEIGHT."""
    if raw is None:
        return {"fts": 1.0, "vector": 1.0}
    if not isinstance(raw, dict):
        raise ValueError("weights must be an object")
    if set(raw) - set(SOURCES):
        raise ValueError("unknown weight source")
    out: Dict[str, float] = {}
    for src in SOURCES:
        w = raw.get(src, 1.0)
        if not _is_num(w) or not math.isfinite(w) or w < 0 or w > MAX_WEIGHT:
            raise ValueError("weight out of range")
        out[src] = float(w)
    if out["fts"] == 0 and out["vector"] == 0:
        raise ValueError("weights must not all be zero")
    return out


def _check_rrf_k(raw: Any) -> int:
    if raw is None:
        return DEFAULT_RRF_K
    if not _is_int(raw) or raw < MIN_RRF_K or raw > MAX_RRF_K:
        raise ValueError("rrf_k out of range")
    return raw


def _check_vector(raw: Any, dim: Optional[int]) -> List[float]:
    if not isinstance(raw, list) or not raw:
        raise ValueError("vector must be a non-empty array")
    if len(raw) > MAX_DIM:
        raise ValueError("vector too long")
    out: List[float] = []
    for x in raw:
        if not _is_num(x) or not math.isfinite(x):
            raise ValueError("vector values must be finite numbers")
        out.append(float(x))
    if dim is None:
        raise ValueError("index has no vector dimension")
    if len(out) != dim:
        raise ValueError("vector dimension mismatch")
    return out


def validate_retrieve(body: Any, index_info: Dict[str, Any]) -> Dict[str, Any]:
    """Validate and normalise a retrieve request.

    Args:
        body: Decoded JSON request body.
        index_info: Facts about the target index from the gateway:
            ``dim`` (int or None), ``metrics`` (list of allowed metric names),
            ``fts`` / ``vector`` (bool availability), ``embedder`` (bool, a
            deterministic demo embedder exists so text can become a vector).

    Returns:
        Dict with keys index, query, vector, like_doc, k, mode, weights,
        rrf_k, metric (all present; unused ones None).

    Raises:
        ValueError: on any unknown key, wrong type or out-of-bounds value.
    """
    if not isinstance(body, dict):
        raise ValueError("body must be an object")
    if set(body) - ALLOWED_KEYS:
        raise ValueError("unknown field")
    info = index_info or {}

    mode = body.get("mode", "hybrid")
    if mode not in MODES:
        raise ValueError("mode must be fts, vector or hybrid")

    k = body.get("k", DEFAULT_K)
    if not _is_int(k) or k < MIN_K or k > MAX_K:
        raise ValueError("k out of range")

    index = body.get("index")
    if index is not None and (not isinstance(index, str) or not index
                              or len(index) > MAX_ID_CHARS):
        raise ValueError("index must be a short string")

    query = body.get("query", "")
    if query is None:
        query = ""
    if not isinstance(query, str):
        raise ValueError("query must be a string")
    if len(query) > MAX_QUERY_CHARS:
        raise ValueError("query too long")

    vector = None
    if body.get("vector") is not None:
        vector = _check_vector(body["vector"], info.get("dim"))
    like_doc = body.get("like_doc")
    if like_doc is not None:
        if _is_int(like_doc):
            like_doc = str(like_doc)
        if not isinstance(like_doc, str) or not like_doc \
                or len(like_doc) > MAX_ID_CHARS:
            raise ValueError("like_doc must be a short id")
    if vector is not None and like_doc is not None:
        raise ValueError("give vector or like_doc, not both")

    metric = body.get("metric")
    if metric is not None:
        if not isinstance(metric, str) or metric not in (info.get("metrics") or ()):
            raise ValueError("metric not supported by index")

    uses_fts = mode in ("fts", "hybrid")
    uses_vec = mode in ("vector", "hybrid")
    if uses_fts:
        if not info.get("fts", True):
            raise ValueError("full-text search not available")
        if not query.strip():
            raise ValueError("query required")
    if uses_vec:
        if not info.get("vector", True):
            raise ValueError("vector search not available")
        if vector is None and like_doc is None and not (
                info.get("embedder") and query.strip()):
            raise ValueError("vector or like_doc required")

    weights = _check_weights(body.get("weights")) if mode == "hybrid" \
        else ({"fts": 1.0, "vector": 0.0} if mode == "fts"
              else {"fts": 0.0, "vector": 1.0})
    if mode != "hybrid" and body.get("weights") is not None:
        _check_weights(body["weights"])
    rrf_k = _check_rrf_k(body.get("rrf_k"))

    return {"index": index, "query": query, "vector": vector,
            "like_doc": like_doc, "k": k, "mode": mode, "weights": weights,
            "rrf_k": rrf_k, "metric": metric}


def _normalise_hits(hits: Optional[Sequence[Any]]) -> List[Dict[str, Any]]:
    """Accept dicts with ``id`` + ``score`` (extra keys kept) or (id, score)
    pairs, best first. Ids become strings; a repeated id keeps its first
    (best) position."""
    if hits is None:
        return []
    if len(hits) > MAX_HITS_PER_SOURCE:
        raise ValueError("too many hits")
    out: List[Dict[str, Any]] = []
    seen = set()
    for h in hits:
        if isinstance(h, dict):
            hid, score, extra = h.get("id"), h.get("score"), h
        elif isinstance(h, (tuple, list)) and len(h) == 2:
            hid, score, extra = h[0], h[1], {}
        else:
            raise ValueError("hit must be {id, score} or (id, score)")
        if _is_int(hid):
            hid = str(hid)
        if not isinstance(hid, str) or not hid:
            raise ValueError("hit id must be a string")
        if score is not None and (not _is_num(score) or not math.isfinite(score)):
            raise ValueError("hit score must be finite")
        if hid in seen:
            continue
        seen.add(hid)
        out.append({"id": hid, "score": score, "extra": extra})
    return out


def fuse(fts_hits: Optional[Sequence[Any]], vec_hits: Optional[Sequence[Any]],
         rrf_k: int = DEFAULT_RRF_K,
         weights: Optional[Dict[str, float]] = None) -> List[Dict[str, Any]]:
    """Fuse FTS and vector hits with the AI layer's RRF.

    Args:
        fts_hits: FTS hits best first (dicts with id/score or pairs).
        vec_hits: Vector hits best first, same shape.
        rrf_k: RRF damping constant, MIN_RRF_K..MAX_RRF_K.
        weights: {"fts": w, "vector": w}; validated like the request.

    Returns:
        List of dicts best first: id, fts_rank, fts_score, vector_rank,
        vector_score, fused_score, fused_rank, plus the first source's
        passthrough fields (e.g. table, key, text). Ranks absent from a
        source are None. A source with weight 0 still reports its ranks but
        contributes 0 to the fused score.
    """
    rrf_k = _check_rrf_k(rrf_k)
    w = _check_weights(weights) if weights is not None else \
        {"fts": 1.0, "vector": 1.0}
    lists = {"fts": _normalise_hits(fts_hits),
             "vector": _normalise_hits(vec_hits)}
    fused = reciprocal_rank_fusion(
        {src: [(h["id"], h["score"]) for h in lst] for src, lst in lists.items()},
        k=rrf_k, weights=w)
    extras: Dict[str, Dict[str, Any]] = {}
    for src in SOURCES:
        for h in lists[src]:
            extras.setdefault(h["id"], h["extra"])
    out: List[Dict[str, Any]] = []
    for pos, doc in enumerate(fused):
        row = {k2: v for k2, v in extras.get(doc.doc_id, {}).items()
               if k2 not in ("id", "score", "rank")}
        row.update({
            "id": doc.doc_id,
            "fts_rank": doc.ranks.get("fts"),
            "fts_score": doc.raw_scores.get("fts"),
            "vector_rank": doc.ranks.get("vector"),
            "vector_score": doc.raw_scores.get("vector"),
            "fused_score": doc.score,
            "fused_rank": pos + 1,
        })
        out.append(row)
    return out


MAX_TEXT_CHARS = 500


def check_vector_norm(vector: Sequence[float], metric: Optional[str] = None) -> float:
    """Return the L2 norm of ``vector``; refuse a non-finite norm (overflow).

    Raises:
        ValueError: the squared norm overflows (e.g. 1e200 components), or the
            norm is zero under the cosine metric (direction undefined).
    """
    total = 0.0
    for x in vector:
        total += float(x) * float(x)
    if not math.isfinite(total):
        raise ValueError("vector norm not finite")
    norm = math.sqrt(total)
    if metric == "cosine" and norm == 0.0:
        raise ValueError("vector norm must be non-zero")
    return norm


def build_text(row: Optional[Dict[str, Any]], cols: Sequence[str],
               cap: int = MAX_TEXT_CHARS) -> str:
    """Join the non-null values of ``cols`` (in order) from ``row``, capped.

    The caller passes only columns the viewer may see unmasked; values that
    are not plain scalars (lists, dicts, masked objects) are skipped.
    """
    if not isinstance(row, dict):
        return ""
    parts: List[str] = []
    for c in cols:
        v = row.get(c)
        if v is None or isinstance(v, bool) or not isinstance(v, (str, int, float)):
            continue
        parts.append(str(v))
    return " ".join(parts)[:max(0, int(cap))]


# --- UI2-7f: vector map projection -------------------------------------------

PCA_MAX_POINTS = 2000
PCA_MAX_POINTS_LIMIT = 10000
PCA_DEFAULT_DEADLINE_S = 2.0
PCA_MAX_DEADLINE_S = 30.0
PCA_DEFAULT_ITERS = 200
PCA_MAX_ITERS = 1000
PCA_SEED = 0x7F2D
PCA_CHECK_EVERY = 64  # rows between deadline checks
_PCA_REL_TOL = 1e-12  # relative to the (scaled) data, which has max |x| == 1


class PCADeadlineExceeded(TimeoutError):
    """pca2 ran past its deadline; no partial result is returned."""


def _scaled_norm(v: List[float]) -> float:
    """L2 norm without overflow/underflow (scale by the max magnitude)."""
    m = max((abs(a) for a in v), default=0.0)
    if m == 0.0 or not math.isfinite(m):
        return m
    return m * math.sqrt(sum((a / m) * (a / m) for a in v))


def _pca_load(vectors: Any, max_points: int,
              check: Callable[[], None]) -> List[List[float]]:
    """Validate and convert to one list of float rows (the only copy)."""
    if not isinstance(vectors, (list, tuple)):
        raise ValueError("vectors must be a list")
    if not vectors:
        raise ValueError("vectors must not be empty")
    rows: List[List[float]] = []
    dim: Optional[int] = None
    for i, raw in enumerate(vectors[:max_points]):
        if i % PCA_CHECK_EVERY == 0:
            check()
        if not isinstance(raw, (list, tuple)):
            raise ValueError("each vector must be a list")
        if dim is None:
            dim = len(raw)
            if dim < 1 or dim > MAX_DIM:
                raise ValueError("vector dimension out of range")
        elif len(raw) != dim:
            raise ValueError("ragged vectors")
        row: List[float] = []
        for x in raw:
            if not _is_num(x):
                raise ValueError("vector values must be numbers")
            try:
                f = float(x)
            except OverflowError:
                raise ValueError("vector values must be finite") from None
            if not math.isfinite(f):
                raise ValueError("vector values must be finite")
            row.append(f)
        rows.append(row)
    return rows


def _pca_component(x: List[List[float]], dim: int, rng: random.Random,
                   ortho: List[List[float]], iters: int, tol: float,
                   check: Callable[[], None]) -> List[float]:
    """Top eigenvector of X^T X / n orthogonal to ``ortho`` (power iteration).

    ``x`` is centred and scaled so max |x| == 1; ``tol`` is absolute on that
    scale, so it is relative to the original data.
    """
    n = len(x)

    def project_out(v: List[float]) -> List[float]:
        for u in ortho:
            d = sum(a * b for a, b in zip(v, u))
            v = [a - d * b for a, b in zip(v, u)]
        return v

    def cov_mul(v: List[float]) -> List[float]:
        out = [0.0] * dim
        for i, row in enumerate(x):
            if i % PCA_CHECK_EVERY == 0:
                check()
            s = sum(a * b for a, b in zip(row, v))
            if s:
                for j in range(dim):
                    out[j] += s * row[j]
        return [o / n for o in out]

    v = project_out([rng.gauss(0.0, 1.0) for _ in range(dim)])
    norm = _scaled_norm(v)
    if norm <= 1e-9:
        return [0.0] * dim
    v = [a / norm for a in v]
    for _ in range(iters):
        check()
        w = project_out(cov_mul(v))
        norm = _scaled_norm(w)
        if not math.isfinite(norm):
            raise ValueError("vector values overflow")
        if norm <= tol:
            return [0.0] * dim  # no variance left in the remaining subspace
        w = [a / norm for a in w]
        delta = max(abs(a - b) for a, b in zip(w, v))
        v = w
        if delta < 1e-10:
            break
    # Deterministic sign: largest-magnitude coordinate is positive.
    big = max(range(dim), key=lambda j: (abs(v[j]), -j))
    if v[big] < 0:
        v = [-a for a in v]
    return v


def pca2(vectors: Any, max_points: int = PCA_MAX_POINTS,
         deadline_s: float = PCA_DEFAULT_DEADLINE_S,
         iterations: int = PCA_DEFAULT_ITERS, seed: int = PCA_SEED,
         clock: Callable[[], float] = time.monotonic) -> Dict[str, Any]:
    """Project ``vectors`` to 2-D with deterministic power-iteration PCA.

    Only the first ``max_points`` rows are used (``truncated`` reports it).
    The starting vectors come from ``random.Random(seed)`` so equal input
    gives equal output; component signs are fixed (largest |coord| > 0).
    Data is centred and scaled internally (max |x| == 1), so tolerances are
    relative and tiny or huge magnitudes work. A component with no variance
    is all zeros (its coordinates are 0). The deadline is checked every
    ``PCA_CHECK_EVERY`` rows in every pass.

    Returns:
        {"points": [[x, y], ...], "components": [c1, c2], "mean": [...],
         "explained_variance": [v1, v2], "total_variance": t,
         "n": used rows, "dim": d, "truncated": bool}
    Raises:
        ValueError: empty, ragged, non-list, non-numeric, NaN/inf/huge input,
            bad dim, overflowing variance, or out-of-range parameters (fixed
            messages, no echo).
        PCADeadlineExceeded: the deadline passed before completion.
    """
    if not _is_int(max_points) or not 1 <= max_points <= PCA_MAX_POINTS_LIMIT:
        raise ValueError("max_points out of range")
    if not _is_num(deadline_s) or not math.isfinite(deadline_s) \
            or not 0 < deadline_s <= PCA_MAX_DEADLINE_S:
        raise ValueError("deadline out of range")
    if not _is_int(iterations) or not 1 <= iterations <= PCA_MAX_ITERS:
        raise ValueError("iterations out of range")
    if not _is_int(seed):
        raise ValueError("seed must be an integer")
    end = clock() + float(deadline_s)

    def check() -> None:
        if clock() > end:
            raise PCADeadlineExceeded("pca deadline exceeded")

    truncated = isinstance(vectors, (list, tuple)) and len(vectors) > max_points
    x = _pca_load(vectors, max_points, check)
    n, dim = len(x), len(x[0])
    # Mean as sum(a / n) so it cannot overflow for values near the float max.
    mean = [0.0] * dim
    for i, r in enumerate(x):
        if i % PCA_CHECK_EVERY == 0:
            check()
        for j in range(dim):
            mean[j] += r[j] / n
    # Centre in place; track the largest magnitude for scaling.
    scale = 0.0
    for i, r in enumerate(x):
        if i % PCA_CHECK_EVERY == 0:
            check()
        for j in range(dim):
            d = r[j] - mean[j]
            if not math.isfinite(d):
                raise ValueError("vector values overflow")
            r[j] = d
            if abs(d) > scale:
                scale = abs(d)
    if scale > 0.0:
        for i, r in enumerate(x):
            if i % PCA_CHECK_EVERY == 0:
                check()
            for j in range(dim):
                r[j] /= scale
    total_s = sum(a * a for r in x for a in r) / n  # <= dim, finite
    tol = _PCA_REL_TOL * max(total_s, 1e-300)
    rng = random.Random(seed)
    comps: List[List[float]] = []
    for _ in range(2):
        if len(comps) >= dim or scale == 0.0:
            comps.append([0.0] * dim)
            continue
        comps.append(_pca_component(x, dim, rng, [c for c in comps if any(c)],
                                    iterations, tol, check))
    pts_s = []
    for i, r in enumerate(x):
        if i % PCA_CHECK_EVERY == 0:
            check()
        pts_s.append([sum(a * b for a, b in zip(r, c)) for c in comps])
    var_s = [sum(p[k] * p[k] for p in pts_s) / n for k in range(2)]
    s2 = scale * scale
    total = total_s * s2
    var = [v * s2 for v in var_s]
    if not math.isfinite(s2) or not math.isfinite(total):
        raise ValueError("vector values overflow")
    points = [[a * scale for a in p] for p in pts_s]
    return {"points": points, "components": comps, "mean": mean,
            "explained_variance": var, "total_variance": total,
            "n": n, "dim": dim, "truncated": truncated}
