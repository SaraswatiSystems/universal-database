"""Retrieval eval helpers for the Web UI (Web UI v2 Phase 7, item UI2-7d).

Pure module: no gateway, engine, storage or network imports. It validates
``eval_set`` asset bodies and computes recall@k, MRR and nDCG@k for an
``eval_run`` (decision 4 in docs/design/WEB_UI_V2.md section 7).

Definitions (standard, documented here so callers and tests agree):

* ``retrieved`` is de-duplicated first (first occurrence wins), so a
  repeated id never counts twice and never occupies two ranks.
* recall@k = |relevant ∩ top-k| / |relevant|. The denominator is the full
  relevant set, including ids the runner never saw.
* MRR (per case) = 1 / rank of the first relevant hit (1-based), else 0.
  ``evaluate`` reports MRR@k (only the top k ranks count).
* nDCG@k = DCG@k / IDCG@k with DCG = sum(grade_i / log2(i + 1)) for 1-based
  rank i; IDCG uses the relevant grades sorted descending, cut at k.
  Binary relevance is grade 1.
* An EMPTY relevant set raises ``ValueError`` in every metric: the metrics are
  undefined, and ``validate_case`` refuses such cases, so it never reaches a run.

Visibility and unknown ids (decision 4, docs/TODO.md UI2-7): ``evaluate``
only sees what ``retrieve_fn`` returns, and the caller must pass the
VIEWER-scoped retriever (RLS/ACL/mask applied), so no metric can depend on a
document hidden from the viewer. A relevant id never returned in ANY case's
results of the run is UNKNOWN (missing, hidden from the viewer, or never
retrieved; the run cannot tell which and never says). Unknown ids count as
unknown, NOT as misses: per case they are removed from the recall
denominator and from nDCG's ideal set (MRR is unaffected). A case whose
relevant ids are all unknown is excluded from the means and flagged
``unknown_only``. Unknown ids are reported in ``unknown_ids``; they came from
the viewer's own eval set, so reporting them reveals nothing new. The
standalone metric functions are plain textbook metrics over what they are given.

All errors are ``ValueError`` with short fixed messages that never echo input.
"""

import math
from typing import Any, Callable, Dict, List, Optional, Sequence, Union

MAX_CASES = 200
MAX_RELEVANT = 50
MAX_QUERY_CHARS = 2000
MAX_ID_CHARS = 512
MAX_DESCRIPTION_CHARS = 2000
MAX_DIM = 4096
MIN_K = 1
MAX_K = 50
DEFAULT_K = 10
MAX_GRADE = 10.0
MAX_UNKNOWN_IDS = 1000
CASE_KEYS = frozenset({"query", "vector", "relevant_ids", "grades"})
EVAL_SET_KEYS = frozenset({"cases", "k", "description"})

DocId = Union[str, int]


def _is_int(v: Any) -> bool:
    return isinstance(v, int) and not isinstance(v, bool)


def _is_num(v: Any) -> bool:
    return isinstance(v, (int, float)) and not isinstance(v, bool)


def _check_id(v: Any) -> DocId:
    if _is_int(v):
        return v
    if isinstance(v, str) and v and len(v) <= MAX_ID_CHARS:
        return v
    raise ValueError("relevant id must be a short string or integer")


def _check_k(k: Any) -> int:
    if not _is_int(k) or k < MIN_K or k > MAX_K:
        raise ValueError("k out of range")
    return k


def validate_case(case: Any) -> Dict[str, Any]:
    """Validate one eval case.

    Args:
        case: ``{query: str, vector?: [finite floats], relevant_ids: [id],
            grades?: [finite numbers in (0, 10]] parallel to relevant_ids}``.

    Returns:
        Normalised dict {query, vector, relevant_ids, grades}; ids de-duplicated
        (first occurrence and its grade win), grades default to 1.0.

    Raises:
        ValueError: unknown field, wrong type, empty/too many ids, non-finite.
    """
    if not isinstance(case, dict):
        raise ValueError("case must be an object")
    if set(case) - CASE_KEYS:
        raise ValueError("unknown field")
    query = case.get("query", "")
    if query is None:
        query = ""
    if not isinstance(query, str) or len(query) > MAX_QUERY_CHARS:
        raise ValueError("query must be a string of at most 2000 chars")
    vector = case.get("vector")
    if vector is not None:
        if (not isinstance(vector, list) or not vector
                or len(vector) > MAX_DIM):
            raise ValueError("vector must be a non-empty array")
        if not all(_is_num(x) and math.isfinite(x) for x in vector):
            raise ValueError("vector values must be finite numbers")
        vector = [float(x) for x in vector]
    if not query and vector is None:
        raise ValueError("case needs a query or a vector")
    ids = case.get("relevant_ids")
    if not isinstance(ids, list) or not ids:
        raise ValueError("relevant_ids must be a non-empty array")
    if len(ids) > MAX_RELEVANT:
        raise ValueError("too many relevant_ids")
    grades = case.get("grades")
    if grades is None:
        grades = [1.0] * len(ids)
    elif not isinstance(grades, list) or len(grades) != len(ids):
        raise ValueError("grades must parallel relevant_ids")
    out_ids: List[DocId] = []
    out_grades: List[float] = []
    seen = set()
    for raw_id, g in zip(ids, grades):
        doc_id = _check_id(raw_id)
        if not _is_num(g) or not math.isfinite(g) or g <= 0 or g > MAX_GRADE:
            raise ValueError("grade must be a finite number in (0, 10]")
        if doc_id in seen:
            continue
        seen.add(doc_id)
        out_ids.append(doc_id)
        out_grades.append(float(g))
    return {"query": query, "vector": vector,
            "relevant_ids": out_ids, "grades": out_grades}


def validate_eval_set(body: Any) -> Dict[str, Any]:
    """Validate an ``eval_set`` body {cases[1..200], k 1..50, description?}.

    Raises:
        ValueError: unknown field, case cap exceeded, bad k or bad case.
    """
    if not isinstance(body, dict):
        raise ValueError("body must be an object")
    if set(body) - EVAL_SET_KEYS:
        raise ValueError("unknown field")
    cases = body.get("cases")
    if not isinstance(cases, list) or not cases:
        raise ValueError("cases must be a non-empty array")
    if len(cases) > MAX_CASES:
        raise ValueError("too many cases")
    k = _check_k(body.get("k", DEFAULT_K))
    desc = body.get("description", "")
    if desc is None:
        desc = ""
    if not isinstance(desc, str) or len(desc) > MAX_DESCRIPTION_CHARS:
        raise ValueError("description must be a short string")
    return {"cases": [validate_case(c) for c in cases], "k": k,
            "description": desc}


def _dedupe(retrieved: Sequence[Any]) -> List[Any]:
    out, seen = [], set()
    for r in retrieved:
        if r not in seen:
            seen.add(r)
            out.append(r)
    return out


def _check_metric_k(k: Any) -> int:
    if not _is_int(k) or k < 1:
        raise ValueError("k must be an integer >= 1")
    return k


def recall_at_k(retrieved: Sequence[Any], relevant: Sequence[Any],
                k: int) -> float:
    """|relevant ∩ dedup(retrieved)[:k]| / |relevant|; empty relevant raises."""
    k = _check_metric_k(k)
    rel = set(relevant)
    if not rel:
        raise ValueError("relevant set is empty")
    top = _dedupe(retrieved)[:k]
    return sum(1 for r in top if r in rel) / len(rel)


def mrr(retrieved: Sequence[Any], relevant: Sequence[Any]) -> float:
    """Reciprocal rank of the first relevant hit (0.0 if none)."""
    rel = set(relevant)
    if not rel:
        raise ValueError("relevant set is empty")
    for i, r in enumerate(_dedupe(retrieved), start=1):
        if r in rel:
            return 1.0 / i
    return 0.0


def ndcg_at_k(retrieved: Sequence[Any], relevant_grades: Dict[Any, float],
              k: int) -> float:
    """nDCG@k with gain = grade and discount log2(rank + 1).

    Args:
        relevant_grades: {doc_id: grade > 0, finite}.
    """
    k = _check_metric_k(k)
    if not isinstance(relevant_grades, dict) or not relevant_grades:
        raise ValueError("relevant set is empty")
    for g in relevant_grades.values():
        if not _is_num(g) or not math.isfinite(g) or g <= 0:
            raise ValueError("grade must be a finite positive number")
    dcg = 0.0
    for i, r in enumerate(_dedupe(retrieved)[:k], start=1):
        g = relevant_grades.get(r)
        if g:
            dcg += g / math.log2(i + 1)
    ideal = sorted(relevant_grades.values(), reverse=True)[:k]
    idcg = sum(g / math.log2(i + 1) for i, g in enumerate(ideal, start=1))
    return dcg / idcg


def _hit_id(h: Any) -> Any:
    if isinstance(h, dict):
        return h.get("id")
    return h


def evaluate(cases: Sequence[Dict[str, Any]],
             retrieve_fn: Callable[[Dict[str, Any], int], Sequence[Any]],
             k: int) -> Dict[str, Any]:
    """Run every case through the VIEWER-scoped ``retrieve_fn`` and score it.

    Args:
        cases: raw or validated cases (each is re-validated).
        retrieve_fn: ``fn(case, k) -> [id | {"id": ...}]`` ranked best first;
            must run as the viewer so hidden docs never appear.
        k: cutoff 1..50.

    Returns:
        ``{k, metrics, cases, unknown_ids}`` only (keys within the eval_run
        allowlist; the caller adds eval_set_id, at, runner). metrics =
        {recall_at_k, mrr, ndcg_at_k (means over scored cases, None if none),
        cases, scored_cases, unknown_only_cases, unknown_ids_truncated};
        each case = {index, retrieved, unknown_count, unknown_only,
        recall_at_k, mrr, ndcg_at_k} (metrics None when unknown_only).
    """
    k = _check_k(k)
    if not isinstance(cases, (list, tuple)) or not cases:
        raise ValueError("cases must be a non-empty array")
    if len(cases) > MAX_CASES:
        raise ValueError("too many cases")
    norm = [validate_case(c) for c in cases]
    seen_any = set()
    all_ids = []
    for c in norm:
        ids = []
        for h in retrieve_fn(c, k) or []:
            try:
                ids.append(_check_id(_hit_id(h)))
            except ValueError:
                continue
        ids = _dedupe(ids)
        seen_any.update(ids)
        all_ids.append(ids)
    unknown: List[DocId] = []
    useen = set()
    per_case = []
    for i, (c, ids) in enumerate(zip(norm, all_ids)):
        grades = {r: g for r, g in zip(c["relevant_ids"], c["grades"])
                  if r in seen_any}
        for r in c["relevant_ids"]:
            if r not in seen_any and r not in useen:
                useen.add(r)
                unknown.append(r)
        entry = {"index": i, "retrieved": ids[:k],
                 "unknown_count": len(c["relevant_ids"]) - len(grades)}
        if not grades:
            entry.update(unknown_only=True, recall_at_k=None, mrr=None,
                         ndcg_at_k=None)
        else:
            known = list(grades)
            entry.update(unknown_only=False,
                         recall_at_k=recall_at_k(ids, known, k),
                         mrr=mrr(ids[:k], known),
                         ndcg_at_k=ndcg_at_k(ids, grades, k))
        per_case.append(entry)
    scored = [p for p in per_case if not p["unknown_only"]]
    n = len(scored)

    def _mean(key: str) -> Optional[float]:
        return sum(p[key] for p in scored) / n if n else None

    metrics = {
        "recall_at_k": _mean("recall_at_k"),
        "mrr": _mean("mrr"),
        "ndcg_at_k": _mean("ndcg_at_k"),
        "cases": len(per_case),
        "scored_cases": n,
        "unknown_only_cases": len(per_case) - n,
        "unknown_ids_truncated": len(unknown) > MAX_UNKNOWN_IDS,
    }
    return {"k": k, "metrics": metrics, "cases": per_case,
            "unknown_ids": unknown[:MAX_UNKNOWN_IDS]}
