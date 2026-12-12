"""
Semantic Cache - Phase 25 (AI/LLM layer)

Caches model responses by meaning rather than by exact string.

An exact-match cache is nearly useless in front of an LLM: "how do I rotate the
join token?" and "what's the way to change the join token?" are the same
question and would both miss. Embedding the query and matching on cosine
similarity turns a ~0% hit rate into a useful one.

The tradeoff is that a semantic cache can return a *wrong* answer, which an
exact cache never can. Two questions can sit above the similarity threshold and
still have different answers ("how do I enable X" vs "how do I disable X" are
lexically and semantically close). That makes `threshold` a correctness knob,
not a tuning knob — start high (0.95) and lower it only with evidence.
"""

import hashlib
import threading
import weakref
import time
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Optional, Tuple


DEFAULT_THRESHOLD = 0.95


_UNSET = object()


def cosine_similarity(a: List[float], b: List[float]) -> float:
    dot = sum(x * y for x, y in zip(a, b))
    na = sum(x * x for x in a) ** 0.5
    nb = sum(y * y for y in b) ** 0.5
    if na == 0 or nb == 0:
        return 0.0
    return dot / (na * nb)


@dataclass
class CacheEntry:
    """One cached question/answer pair."""

    key: str
    query: str
    response: Any
    vector: List[float]
    created_at: float
    expires_at: Optional[float] = None
    hits: int = 0
    generation: Optional[int] = None
    metadata: Dict[str, Any] = field(default_factory=dict)

    def is_expired(self, now: Optional[float] = None) -> bool:
        if self.expires_at is None:
            return False
        return (now if now is not None else time.time()) >= self.expires_at


@dataclass
class CacheHit:
    """A hit, carrying the similarity so callers can log or second-guess it."""

    response: Any
    similarity: float
    entry: CacheEntry


class SemanticCache:
    """Similarity-based response cache.

    Args:
        embed_fn: Maps texts to vectors. Injected, so this module needs no model.
        threshold: Minimum cosine similarity to count as a hit. High by default;
            a false hit returns a confidently wrong answer.
        ttl: Default lifetime in seconds. None means entries never expire.
        max_entries: Capacity. The least recently useful entry is evicted first.
        namespace_fn: Derives a partition key from the metadata passed to
            `get`/`put` — use it to keep tenants, models, or prompt versions
            from sharing cache entries.
        retriever: Optional object with a `generation` attribute (e.g. a
            `HybridRetriever`). Entries stored under an older corpus generation
            are treated as misses, so answers grounded in a changed corpus are
            not replayed.
        generation_fn: Alternative to `retriever`: a zero-arg callable that
            returns the current corpus generation.
    """

    def __init__(
        self,
        embed_fn: Callable[[List[str]], List[List[float]]],
        threshold: float = DEFAULT_THRESHOLD,
        ttl: Optional[float] = None,
        max_entries: int = 10_000,
        namespace_fn: Optional[Callable[[Dict[str, Any]], str]] = None,
        retriever: Any = None,
        generation_fn: Optional[Callable[[], Any]] = None,
    ):
        if not 0.0 < threshold <= 1.0:
            raise ValueError("threshold must be in (0, 1]")
        if max_entries <= 0:
            raise ValueError("max_entries must be positive")

        self._embed = embed_fn
        self.threshold = threshold
        self.ttl = ttl
        self.max_entries = max_entries
        self._namespace_fn = namespace_fn
        # namespace -> {key: entry}
        self._entries: Dict[str, Dict[str, CacheEntry]] = {}
        self._stats = {"hits": 0, "misses": 0, "evictions": 0, "expired": 0,
                       "stale": 0}
        self._lock = threading.RLock()
        self._generation_fn = generation_fn
        if retriever is not None:
            self.bind(retriever)

    def bind(self, retriever: Any) -> None:
        """Invalidate entries whenever `retriever.generation` changes.

        Only a weak reference is held; once the retriever is collected the
        generation becomes None (entries from a live generation go stale).
        """
        ref = weakref.ref(retriever)

        def _gen() -> Any:
            r = ref()
            return getattr(r, "generation", None) if r is not None else None

        self._generation_fn = _gen

    def generation(self) -> Any:
        """Current corpus generation. Capture this BEFORE computing an answer
        and pass it to `put(..., generation=gen)`."""
        return self._generation()

    def get_or_compute(self, query: str, fn: Callable[[], Any],
                       metadata: Optional[Dict[str, Any]] = None,
                       ttl: Optional[float] = None) -> Any:
        """Return a cached response, or compute it with `fn()` and cache it
        under the generation captured before `fn` ran."""
        hit = self.get(query, metadata=metadata)
        if hit is not None:
            return hit.response
        gen = self.generation()
        response = fn()
        self.put(query, response, metadata=metadata, ttl=ttl, generation=gen)
        return response

    def _generation(self) -> Any:
        return self._generation_fn() if self._generation_fn is not None else None

    def _is_stale(self, entry: CacheEntry, generation: Any) -> bool:
        return self._generation_fn is not None and entry.generation != generation

    # ------------------------------------------------------------------ helpers

    def _namespace(self, metadata: Optional[Dict[str, Any]]) -> str:
        if self._namespace_fn is None:
            return ""
        return self._namespace_fn(metadata or {})

    @staticmethod
    def _key(query: str) -> str:
        # Stable across processes (unlike salted `hash()`); collisions are
        # guarded by comparing the stored query on lookup and store.
        return hashlib.sha256(SemanticCache._norm(query).encode("utf-8")).hexdigest()

    @staticmethod
    def _norm(query: str) -> str:
        return query.strip().lower()

    # ------------------------------------------------------------------ reading

    def get(
        self,
        query: str,
        metadata: Optional[Dict[str, Any]] = None,
        threshold: Optional[float] = None,
        vector: Optional[List[float]] = None,
    ) -> Optional[CacheHit]:
        """Return the most similar non-expired entry above the threshold.

        `vector` lets a caller supply the query embedding it already has —
        necessary when the embedder is async, and useful to avoid embedding the
        same text twice across a lookup and a subsequent store.
        """
        namespace = self._namespace(metadata)
        with self._lock:
            if not self._entries.get(namespace):
                self._stats["misses"] += 1
                return None
        if vector is None:
            exact_possible = False
            with self._lock:
                e = self._entries.get(namespace, {}).get(self._key(query))
                exact_possible = e is not None
            if not exact_possible:
                vector = self._embed([query])[0]
        with self._lock:
            return self._get_locked(namespace, query, threshold, vector)

    def _get_locked(self, namespace, query, threshold, vector):
        bucket = self._entries.get(namespace)
        if not bucket:
            self._stats["misses"] += 1
            return None
        now = time.time()
        generation = self._generation()
        limit = self.threshold if threshold is None else threshold

        # Exact text is both the cheapest and the safest hit; take it without
        # spending an embedding call.
        exact = bucket.get(self._key(query))
        if exact is not None and self._is_stale(exact, generation):
            bucket.pop(exact.key, None)
            self._stats["stale"] += 1
            exact = None
        if (exact is not None and not exact.is_expired(now)
                and self._norm(exact.query) == self._norm(query)):
            exact.hits += 1
            self._stats["hits"] += 1
            return CacheHit(response=exact.response, similarity=1.0, entry=exact)

        if vector is None:
            # Exact key existed but was expired/colliding; embed outside the
            # lock would be nicer, but this path is rare.
            vector = self._embed([query])[0]
        best: Optional[CacheEntry] = None
        best_score = 0.0
        stale: List[str] = []

        for key, entry in bucket.items():
            if entry.is_expired(now):
                stale.append(key)
                continue
            if self._is_stale(entry, generation):
                stale.append(key)
                continue
            score = cosine_similarity(vector, entry.vector)
            if score > best_score:
                best, best_score = entry, score

        for key in stale:
            bucket.pop(key, None)
            self._stats["expired"] += 1

        if best is not None and best_score >= limit:
            best.hits += 1
            self._stats["hits"] += 1
            return CacheHit(response=best.response, similarity=best_score, entry=best)

        self._stats["misses"] += 1
        return None

    # ------------------------------------------------------------------ writing

    def put(
        self,
        query: str,
        response: Any,
        metadata: Optional[Dict[str, Any]] = None,
        ttl: Optional[float] = None,
        vector: Optional[List[float]] = None,
        generation: Any = _UNSET,
    ) -> Optional[CacheEntry]:
        """Store a response. Re-storing the same query refreshes it in place.

        `generation` should be the value of `generation()` captured before the
        response was computed. If it no longer matches the current generation
        the response is stale: nothing is stored and None is returned.
        Omitting it uses the current generation (legacy behaviour).
        """
        namespace = self._namespace(metadata)
        if vector is None:
            vector = self._embed([query])[0]
        with self._lock:
            current = self._generation()
            if generation is _UNSET:
                generation = current
            elif self._generation_fn is not None and generation != current:
                self._stats["stale"] += 1
                return None
            return self._put_locked(namespace, query, response, metadata, ttl,
                                    vector, generation)

    def _put_locked(self, namespace, query, response, metadata, ttl, vector,
                    generation=None):
        bucket = self._entries.setdefault(namespace, {})

        lifetime = self.ttl if ttl is None else ttl
        now = time.time()
        entry = CacheEntry(
            key=self._key(query),
            query=query,
            response=response,
            vector=vector,
            created_at=now,
            expires_at=(now + lifetime) if lifetime else None,
            metadata=dict(metadata) if metadata else {},
            generation=generation,
        )
        existing = bucket.get(entry.key)
        if existing is not None and self._norm(existing.query) != self._norm(query):
            # Digest collision between different queries: never let one
            # overwrite (and later answer for) the other.
            return entry
        bucket[entry.key] = entry

        if len(bucket) > self.max_entries:
            self._evict(bucket)
        return entry

    def _evict(self, bucket: Dict[str, CacheEntry]) -> None:
        """Drop expired entries first, then the least useful.

        "Least useful" is fewest hits, oldest first — an entry nothing has ever
        matched is a better eviction candidate than a popular one.
        """
        now = time.time()
        for key in [k for k, e in bucket.items() if e.is_expired(now)]:
            bucket.pop(key, None)
            self._stats["expired"] += 1

        while len(bucket) > self.max_entries:
            victim = min(bucket.values(), key=lambda e: (e.hits, e.created_at))
            bucket.pop(victim.key, None)
            self._stats["evictions"] += 1

    # ---------------------------------------------------------------- lifecycle

    def invalidate(self, query: str, metadata: Optional[Dict[str, Any]] = None) -> bool:
        with self._lock:
            bucket = self._entries.get(self._namespace(metadata))
            if not bucket:
                return False
            entry = bucket.get(self._key(query))
            if entry is None or self._norm(entry.query) != self._norm(query):
                return False
            del bucket[entry.key]
            return True

    def clear(self, metadata: Optional[Dict[str, Any]] = None) -> None:
        """Clear one namespace, or everything when no metadata is given."""
        with self._lock:
            if metadata is None and self._namespace_fn is None:
                self._entries.clear()
            else:
                self._entries.pop(self._namespace(metadata), None)

    def purge_expired(self) -> int:
        now = time.time()
        removed = 0
        with self._lock:
            generation = self._generation()
            for bucket in self._entries.values():
                for key in [k for k, e in bucket.items()
                            if e.is_expired(now) or self._is_stale(e, generation)]:
                    bucket.pop(key, None)
                    removed += 1
            self._stats["expired"] += removed
        return removed

    # --------------------------------------------------------------- inspection

    def size(self) -> int:
        with self._lock:
            return sum(len(b) for b in self._entries.values())

    def stats(self) -> Dict[str, Any]:
        with self._lock:
            snapshot = dict(self._stats)
        total = snapshot["hits"] + snapshot["misses"]
        return {
            **snapshot,
            "entries": self.size(),
            "namespaces": len(self._entries),
            "hit_rate": (snapshot["hits"] / total) if total else 0.0,
            "threshold": self.threshold,
        }
