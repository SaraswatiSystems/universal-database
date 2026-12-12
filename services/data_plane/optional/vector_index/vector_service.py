"""Vector Index Service - Similarity search with brute-force and ANN algorithms."""

import copy
import json
import math
import os
import struct
import tempfile
import heapq
import operator
import random
import threading
import time
from typing import Any, Dict, List, Optional, Tuple
from abc import ABC, abstractmethod


class VectorIndexInterface(ABC):
    """Abstract interface for Vector Index service."""

    @abstractmethod
    def add_vector(self, vector_id: str, vector: List[float], metadata: Optional[Dict] = None) -> None:
        """Add a vector to the index."""
        pass

    @abstractmethod
    def search(self, query_vector: List[float], k: int, filters: Optional[Dict] = None) -> List[Dict[str, Any]]:
        """Search for k nearest neighbors."""
        pass

    @abstractmethod
    def delete_vector(self, vector_id: str) -> bool:
        """Delete a vector from the index."""
        pass

    @abstractmethod
    def get_vector(self, vector_id: str) -> Optional[Dict[str, Any]]:
        """Get a vector by ID."""
        pass

    @abstractmethod
    def save_to_disk(self, filepath: str) -> None:
        """Serialize vectors and metadata to a file on disk.

        The file format is:

        1. JSON header line (terminated by newline) containing dimension,
           metric, stats, and the number of stored vectors.
        2. For each vector:
           a. 4-byte big-endian uint32 with the byte-length of its JSON
              metadata blob (which includes vector_id, metadata, added_at).
           b. The JSON metadata blob (UTF-8).
           c. ``dimension`` double-precision floats (8 bytes each, big-endian).

        Args:
            filepath: Path to the output file
        """
        pass

    @abstractmethod
    def load_from_disk(self, filepath: str) -> None:
        """Deserialize and restore state from a file on disk.

        Replaces the current in-memory index contents with whatever was
        stored in the file.

        Args:
            filepath: Path to the input file

        Raises:
            FileNotFoundError: If *filepath* does not exist
            ValueError: If the file is corrupt or incompatible
        """
        pass


def validate_vector(vector: Any, dimension: int, metric: str = 'euclidean',
                    what: str = "Vector") -> List[float]:
    """Validate a vector for an index of ``dimension`` / ``metric`` (AUD4-2).

    Pure check, no state. Returns the vector as a new list of floats.

    Raises:
        ValueError: ``vector`` is not a list/tuple of real numbers (bool and
            str are refused), has the wrong dimension, has a NaN or infinite
            component, or is a zero vector under the cosine metric.
    """
    # list/tuple, plus sized array-likes (array.array, numpy) with numeric
    # items; str/bytes, dicts, sets and generators are refused.
    if isinstance(vector, (str, bytes, bytearray, dict, set, frozenset)) or \
            not (isinstance(vector, (list, tuple)) or
                 (hasattr(vector, '__len__') and hasattr(vector, '__getitem__'))):
        raise ValueError(f"{what} must be a sequence of numbers")
    vec: List[float] = []
    for x in vector:
        if hasattr(x, 'item') and not isinstance(x, (int, float)):
            try:
                x = x.item()  # numpy scalar
            except Exception:
                raise ValueError(f"{what} must be a sequence of numbers") from None
        if isinstance(x, bool) or not isinstance(x, (int, float)):
            raise ValueError(f"{what} must be a sequence of numbers")
        try:
            f = float(x)
        except OverflowError:  # int too large for a float
            raise ValueError(f"{what} contains NaN or infinite values") from None
        if not math.isfinite(f):
            raise ValueError(f"{what} contains NaN or infinite values")
        vec.append(f)
    if len(vec) != dimension:
        raise ValueError(f"{what} dimension mismatch: expected {dimension}, got {len(vec)}")
    # AUD24-VEC-3: math.hypot scales internally, so the norm neither
    # overflows (1e200) nor underflows (1e-200) where a naive sum of
    # squares would. A norm that is not finite is refused for every metric.
    norm = math.hypot(*vec)
    if not math.isfinite(norm):
        raise ValueError(f"{what} norm is not finite (magnitude too large)")
    if metric == 'cosine' and norm == 0.0:
        raise ValueError(f"{what} is a zero vector; cosine similarity is undefined")
    return vec


def validate_vector_id(vector_id: Any) -> str:
    """Vector ids must be ``str`` (AUD24-VEC-12); anything else is ValueError."""
    if not isinstance(vector_id, str):
        raise ValueError(f"vector_id must be a str, got {type(vector_id).__name__}")
    return vector_id


def _copy_metadata(metadata: Any) -> Dict[str, Any]:
    """Validate and deep-copy metadata through JSON (AUD24-VEC-12).

    Metadata must be None or a dict that ``json.dumps`` accepts, so a later
    save can never fail on it. Returns a deep copy.
    """
    if metadata is None:
        return {}
    if not isinstance(metadata, dict):
        raise ValueError("metadata must be a dict or None")
    try:
        json.dumps(metadata)
    except (TypeError, ValueError, RecursionError) as e:
        raise ValueError(f"metadata must be JSON-serialisable: {e}") from None
    return copy.deepcopy(metadata)


_sumprod = getattr(math, 'sumprod', None) or (lambda a, b: sum(map(operator.mul, a, b)))


def _max_abs(v: List[float]) -> float:
    return max(map(abs, v)) if v else 0.0


def cosine_similarity(v1: List[float], v2: List[float]) -> float:
    """Calculate cosine similarity between two vectors."""
    if len(v1) != len(v2):
        raise ValueError("Vectors must have the same dimension")

    # Overflow/underflow safe (AUD24-VEC-3): hypot scales internally; the
    # fast path is used only when the product and denominator are normal.
    magnitude1 = math.hypot(*v1)
    magnitude2 = math.hypot(*v2)
    if magnitude1 == 0 or magnitude2 == 0:
        raise ValueError("Cosine similarity is undefined for a zero vector")
    denom = magnitude1 * magnitude2
    dp = _sumprod(v1, v2)
    if math.isfinite(dp) and math.isfinite(denom) and denom >= 1e-150:
        sim = dp / denom
    else:
        sim = _sumprod([a / magnitude1 for a in v1], [b / magnitude2 for b in v2])
    return max(-1.0, min(1.0, sim))


def euclidean_distance(v1: List[float], v2: List[float]) -> float:
    """Calculate Euclidean distance between two vectors."""
    if len(v1) != len(v2):
        raise ValueError("Vectors must have the same dimension")

    # math.dist scales internally (no overflow/underflow of the squares).
    return math.dist(v1, v2)



def dot_product(v1: List[float], v2: List[float]) -> float:
    """Calculate the dot product of two vectors."""
    if len(v1) != len(v2):
        raise ValueError("Vectors must have the same dimension")
    d = _sumprod(v1, v2)
    if math.isfinite(d) and (d != 0.0 or not any(v1) or not any(v2)):
        return d
    # Overflow (inf - inf = nan) or full underflow: scale by max-abs.
    m1, m2 = _max_abs(v1), _max_abs(v2)
    s = _sumprod([a / m1 for a in v1], [b / m2 for b in v2])
    if s == 0.0:
        return 0.0
    return (s * m1) * m2  # +-inf when the true value exceeds float range

class _BaseVectorIndex(VectorIndexInterface):
    """Shared storage, validation, locking and persistence for vector indexes.

    Contract (all subclasses):
      * Vectors are copied on add; callers cannot mutate stored data.
      * NaN/inf components raise ValueError on add and on search.
      * Under the cosine metric a zero vector has no direction, so it raises
        ValueError on add and on search (no silent 0.0 similarity).
      * k must be a positive int (bool rejected).
      * 'dot' metric: score = dot product, distance = -dot (lower is better).
    """

    _METRICS = ('cosine', 'euclidean', 'dot')

    def __init__(self, dimension: int, metric: str = 'cosine'):
        if isinstance(dimension, bool) or not isinstance(dimension, int) or dimension <= 0:
            raise ValueError(f"dimension must be a positive int, got {dimension!r}")
        if metric not in self._METRICS:
            raise ValueError(f"Unsupported metric: {metric}")
        self._dimension = dimension
        self._metric = metric
        self._vectors: Dict[str, Dict[str, Any]] = {}
        self._lock = threading.RLock()
        self._stats = {
            'vectors_added': 0,
            'vectors_updated': 0,
            'vectors_deleted': 0,
            'searches_performed': 0,
            'total_search_time': 0.0,
        }

    # -- validation ---------------------------------------------------
    def _validate_vector(self, vector: Any, what: str) -> List[float]:
        return validate_vector(vector, self._dimension, self._metric, what)

    def validate_vector(self, vector: Any) -> List[float]:
        """Check ``vector`` exactly as ``add_vector`` would, without any write.

        Callers that persist a vector before feeding it to the index (e.g. the
        engine's ``__vec_docs`` table) should call this first so a vector the
        index would refuse is never stored.

        Returns:
            The vector as a new list of floats.

        Raises:
            ValueError: not a sequence of real numbers (bool refused), wrong
                dimension, a NaN/inf component, or a zero vector under cosine.
        """
        return self._validate_vector(vector, "Vector")

    @staticmethod
    def _validate_k(k: Any) -> int:
        if isinstance(k, bool) or not isinstance(k, int) or k <= 0:
            raise ValueError(f"k must be a positive int, got {k!r}")
        return k

    # -- metric helpers -----------------------------------------------
    def _distance_and_score(self, q: List[float], v: List[float]) -> Tuple[float, float]:
        if self._metric == 'cosine':
            sim = cosine_similarity(q, v)
            return 1.0 - sim, sim
        if self._metric == 'dot':
            d = dot_product(q, v)
            return -d, d
        dist = euclidean_distance(q, v)
        return dist, 1.0 / (1.0 + dist)

    def _result(self, vector_id: str, q: List[float]) -> Dict[str, Any]:
        vdata = self._vectors[vector_id]
        distance, score = self._distance_and_score(q, vdata['vector'])
        return {'vector_id': vector_id, 'distance': distance, 'score': score,
                'metadata': copy.deepcopy(vdata['metadata'])}  # AUD24-VEC-4: a deep copy

    @staticmethod
    def _check_filters(filters: Any) -> None:
        """AUD24-VEC-7b: ``filters`` must be None or a dict (fail closed)."""
        if filters is not None and not isinstance(filters, dict):
            raise ValueError("filters must be a dict")

    def _exact(self, q: List[float], k: int, filters: Optional[Dict[str, Any]]) -> List[Dict[str, Any]]:
        self._check_filters(filters)
        results = []
        for vid, vdata in self._vectors.items():
            if filters and not all(vdata['metadata'].get(f) == val for f, val in filters.items()):
                continue
            results.append(self._result(vid, q))
        results.sort(key=lambda r: r['distance'])
        return results[:k]

    # -- CRUD ---------------------------------------------------------
    def add_vector(self, vector_id: str, vector: List[float],
                   metadata: Optional[Dict[str, Any]] = None) -> None:
        """Add (or replace) a vector. The vector and metadata are copied."""
        validate_vector_id(vector_id)
        vec = self._validate_vector(vector, "Vector")
        meta = _copy_metadata(metadata)
        with self._lock:
            is_update = vector_id in self._vectors
            self._vectors[vector_id] = {
                'vector': vec,
                'metadata': meta,
                'added_at': time.time(),
            }
            self._stats['vectors_updated' if is_update else 'vectors_added'] += 1
            self._on_add(vector_id, vec, is_update)

    def _on_add(self, vector_id: str, vec: List[float], is_update: bool) -> None:
        pass

    def _on_delete(self, vector_id: str) -> None:
        pass

    def _on_load(self) -> None:
        pass

    def search(self, query_vector: List[float], k: int = 10,
               filters: Optional[Dict[str, Any]] = None) -> List[Dict[str, Any]]:
        """Return up to k nearest neighbours as dicts (vector_id, distance, score, metadata)."""
        q = self._validate_vector(query_vector, "Query vector")
        k = self._validate_k(k)
        self._check_filters(filters)
        with self._lock:
            start = time.time()
            results = self._search_impl(q, k, filters)
            self._stats['searches_performed'] += 1
            self._stats['total_search_time'] += time.time() - start
            return results

    def _search_impl(self, q, k, filters):
        return self._exact(q, k, filters)

    def delete_vector(self, vector_id: str) -> bool:
        """Delete a vector. Returns False if it was not present."""
        validate_vector_id(vector_id)
        with self._lock:
            if vector_id not in self._vectors:
                return False
            del self._vectors[vector_id]
            self._stats['vectors_deleted'] += 1
            self._on_delete(vector_id)
            return True

    def get_vector(self, vector_id: str) -> Optional[Dict[str, Any]]:
        """Get a copy of a stored vector and its metadata, or None."""
        validate_vector_id(vector_id)
        with self._lock:
            vdata = self._vectors.get(vector_id)
            if vdata is None:
                return None
            return {'vector_id': vector_id, 'vector': list(vdata['vector']),
                    'metadata': copy.deepcopy(vdata['metadata']), 'added_at': vdata['added_at']}

    def get_stats(self) -> Dict[str, Any]:
        """Return index statistics."""
        with self._lock:
            n = self._stats['searches_performed']
            return {**self._stats, 'total_vectors': len(self._vectors),
                    'dimension': self._dimension, 'metric': self._metric,
                    'avg_search_time': self._stats['total_search_time'] / n if n else 0}

    # ------------------------------------------------------------------
    # On-disk persistence
    # ------------------------------------------------------------------

    def _save_unlocked(self, filepath: str) -> None:
        """Serialize vectors and metadata to a file on disk.

        File layout:
        1. JSON header line (newline-terminated) with dimension, metric,
           stats, and vector count.
        2. Per-vector records:
           a. 4-byte big-endian uint32 = length of JSON meta blob
           b. JSON meta blob (UTF-8): {vector_id, metadata, added_at}
           c. dimension x 8-byte big-endian doubles (the vector floats)

        Args:
            filepath: Destination file path
        """
        dir_name = os.path.dirname(filepath)
        if dir_name:
            os.makedirs(dir_name, exist_ok=True)

        header = {
            'dimension': self._dimension,
            'metric': self._metric,
            'stats': dict(self._stats),
            'vector_count': len(self._vectors),
        }

        # AUD24-VEC-5: build in a temp file in the same directory, fsync,
        # os.replace, fsync the directory. A failure leaves the old file.
        fd, tmp = tempfile.mkstemp(prefix='.' + os.path.basename(filepath) + '.',
                                   suffix='.tmp', dir=dir_name or '.')
        try:
            with os.fdopen(fd, 'wb') as f:
                f.write(json.dumps(header).encode('utf-8') + b'\n')
                for vector_id, vdata in self._vectors.items():
                    meta = {
                        'vector_id': vector_id,
                        'metadata': vdata['metadata'],
                        'added_at': vdata['added_at'],
                    }
                    meta_bytes = json.dumps(meta).encode('utf-8')
                    f.write(struct.pack('>I', len(meta_bytes)))
                    f.write(meta_bytes)
                    f.write(struct.pack(f'>{self._dimension}d', *vdata['vector']))
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp, filepath)
        except BaseException:
            try:
                os.unlink(tmp)
            except OSError:
                pass
            raise
        try:
            dfd = os.open(dir_name or '.', os.O_RDONLY)
        except OSError:
            return
        try:
            os.fsync(dfd)
        except OSError:
            pass
        finally:
            os.close(dfd)

    def _load_unlocked(self, filepath: str) -> None:
        """Deserialize and restore state from a file on disk.

        Replaces the current in-memory contents.

        Args:
            filepath: Source file path

        Raises:
            FileNotFoundError: If *filepath* does not exist
            ValueError: If the file is corrupt or dimension/metric mismatch
        """
        with open(filepath, 'rb') as f:
            # Read header line
            header_line = f.readline()
            if not header_line:
                raise ValueError("Empty or corrupt vector index file")

            header = json.loads(header_line.decode('utf-8'))

            file_dim = header['dimension']
            file_metric = header['metric']

            if file_dim != self._dimension:
                raise ValueError(
                    f"Dimension mismatch: index has {self._dimension}, "
                    f"file has {file_dim}"
                )
            if file_metric != self._metric:
                raise ValueError(
                    f"Metric mismatch: index has '{self._metric}', "
                    f"file has '{file_metric}'"
                )

            vector_count = header['vector_count']
            restored_stats = header.get('stats', {})

            new_vectors: Dict[str, Dict[str, Any]] = {}
            double_size = 8  # bytes per float64

            for _ in range(vector_count):
                # Read length prefix
                len_bytes = f.read(4)
                if len(len_bytes) < 4:
                    raise ValueError("Unexpected end of file reading meta length")
                meta_len = struct.unpack('>I', len_bytes)[0]

                # Read meta blob
                meta_bytes = f.read(meta_len)
                if len(meta_bytes) < meta_len:
                    raise ValueError("Unexpected end of file reading meta blob")
                meta = json.loads(meta_bytes.decode('utf-8'))

                # Read vector floats
                vec_bytes = f.read(self._dimension * double_size)
                if len(vec_bytes) < self._dimension * double_size:
                    raise ValueError("Unexpected end of file reading vector data")
                vector = list(struct.unpack(f'>{self._dimension}d', vec_bytes))

                if not all(math.isfinite(x) for x in vector):
                    raise ValueError("Corrupt vector index file: non-finite vector")
                new_vectors[meta['vector_id']] = {
                    'vector': vector,
                    'metadata': meta.get('metadata', {}),
                    'added_at': meta.get('added_at', 0.0),
                }

            # Commit: replace in-memory state
            self._vectors = new_vectors
            self._stats = {
                'vectors_added': restored_stats.get('vectors_added', vector_count),
                'vectors_updated': restored_stats.get('vectors_updated', 0),
                'vectors_deleted': restored_stats.get('vectors_deleted', 0),
                'searches_performed': restored_stats.get('searches_performed', 0),
                'total_search_time': restored_stats.get('total_search_time', 0.0),
            }


    def save_to_disk(self, filepath: str) -> None:
        """Serialize vectors and metadata to *filepath* (see interface for format)."""
        with self._lock:
            self._save_unlocked(filepath)

    def load_from_disk(self, filepath: str) -> None:
        """Replace in-memory state with the contents of *filepath*.

        Raises:
            FileNotFoundError: If *filepath* does not exist
            ValueError: If the file is corrupt or dimension/metric mismatch
        """
        with self._lock:
            self._load_unlocked(filepath)
            self._on_load()


class BruteForceVectorIndex(_BaseVectorIndex):
    """Exact k-NN by linear scan. Metrics: 'cosine', 'euclidean', 'dot'."""


class HNSWVectorIndex(_BaseVectorIndex):
    """Hierarchical Navigable Small World graph for approximate k-NN.

    Implementation (Malkov & Yashunin 2016): each node gets a random level
    ``floor(-ln(U) * 1/ln(M))``; inserts descend greedily from the entry
    point, then run an ef_construction beam search per layer, choose up to
    M neighbours (2*M on layer 0) with the diversity heuristic, link both
    ways and prune. Search descends greedily, then beam-searches layer 0 with
    ``max(ef_search, k)``.

    Deletes and updates are tombstones: the old graph node stays as a
    routing node but is never returned. Once tombstones exceed
    ``COMPACT_RATIO`` (30%) of graph nodes the graph is rebuilt under the
    index lock. ``load_from_disk`` rebuilds the graph.
    Searches with ``filters`` use an exact scan over the matching vectors.
    """

    def __init__(self, dimension: int, metric: str = 'cosine', m: int = 16,
                 ef_construction: int = 200, ef_search: int = 50,
                 seed: Optional[int] = None):
        """Initialize HNSW index.

        Args:
            dimension: Vector dimension
            metric: 'cosine', 'euclidean' or 'dot'
            m: Max neighbours per node on upper layers (2*m on layer 0)
            ef_construction: Beam width during insert
            ef_search: Beam width during search (raised to k if smaller)
            seed: Optional RNG seed for reproducible level assignment
        """
        super().__init__(dimension, metric)
        for name, val in (('m', m), ('ef_construction', ef_construction), ('ef_search', ef_search)):
            if isinstance(val, bool) or not isinstance(val, int) or val <= 0:
                raise ValueError(f"{name} must be a positive int, got {val!r}")
        if m < 2:
            raise ValueError("m must be >= 2")
        self._m = m
        self._m0 = 2 * m
        self._ml = 1.0 / math.log(m)
        self._ef_construction = ef_construction
        self._ef_search = ef_search
        self._rng = random.Random(seed)
        self._dist_fn = self._make_dist_fn()
        self._auto_compactions = 0
        self._reset_graph()

    def _reset_graph(self) -> None:
        self._nodes: List[List[float]] = []        # node -> working vector
        self._node_ids: List[Optional[str]] = []   # node -> vector_id (None = tombstone)
        self._id_to_node: Dict[str, int] = {}
        self._links: List[List[List[int]]] = []    # node -> layer -> neighbours
        self._entry: Optional[int] = None
        self._max_layer = -1

    # -- distance on working vectors (cosine vectors are pre-normalised) --
    def _work(self, vec: List[float]) -> List[float]:
        if self._metric == 'cosine':
            n = math.hypot(*vec)  # > 0 and finite: validate_vector checks
            return [x / n for x in vec]
        return vec

    def _dist(self, a: List[float], b: List[float]) -> float:
        return self._dist_fn(a, b)

    def _make_dist_fn(self):
        """C-level distance (math.dist / math.sumprod): the build hotspot."""
        if self._metric in ('euclidean', 'cosine'):
            # Cosine vectors are unit-normalised, so L2 is monotone in
            # cosine distance (||a-b||^2 = 2 - 2cos); math.dist is the
            # fastest C distance. Only ranking uses it; results are rescored.
            return math.dist
        sp = getattr(math, 'sumprod', None) or (lambda a, b: sum(map(operator.mul, a, b)))
        isfinite = math.isfinite

        def neg_dot(a, b):
            d = sp(a, b)
            if not isfinite(d):  # overflow (nan from inf - inf): safe path
                d = dot_product(a, b)
            return -d
        return neg_dot

    def _search_layer(self, q: List[float], entries: List[int], ef: int, layer: int) -> List[Tuple[float, int]]:
        """Beam search on one layer; returns up to ef (dist, node) sorted ascending."""
        nodes, links, dist = self._nodes, self._links, self._dist_fn
        push, pop = heapq.heappush, heapq.heappop
        visited = set(entries)
        cand = [(dist(q, nodes[e]), e) for e in entries]
        heapq.heapify(cand)
        best = [(-d, e) for d, e in cand]  # max-heap
        heapq.heapify(best)
        while len(best) > ef:
            pop(best)
        bound = -best[0][0]
        while cand:
            d, c = pop(cand)
            if d > bound and len(best) >= ef:
                break
            fresh = [nb for nb in links[c][layer] if nb not in visited]
            visited.update(fresh)
            for nb in fresh:
                dn = dist(q, nodes[nb])
                if dn < bound or len(best) < ef:
                    push(cand, (dn, nb))
                    push(best, (-dn, nb))
                    if len(best) > ef:
                        pop(best)
                    bound = -best[0][0]
        best.sort(reverse=True)
        return [(-d, e) for d, e in best]

    def _select(self, cands: List[Tuple[float, int]], m: int) -> List[int]:
        """Diversity heuristic, back-filled with nearest discarded candidates."""
        nodes, dist = self._nodes, self._dist_fn
        chosen: List[int] = []
        chosen_vecs: List[List[float]] = []
        skipped: List[int] = []
        for d, c in cands:
            if len(chosen) >= m:
                break
            vc = nodes[c]
            for vs in chosen_vecs:
                if dist(vc, vs) <= d:
                    skipped.append(c)
                    break
            else:
                chosen.append(c)
                chosen_vecs.append(vc)
        for c in skipped:
            if len(chosen) >= m:
                break
            chosen.append(c)
        return chosen

    def _insert_node(self, vector_id: str, vec: List[float]) -> None:
        w = self._work(vec)
        node = len(self._nodes)
        level = int(-math.log(1.0 - self._rng.random()) * self._ml)
        self._nodes.append(w)
        self._node_ids.append(vector_id)
        self._links.append([[] for _ in range(level + 1)])
        self._id_to_node[vector_id] = node
        if self._entry is None:
            self._entry, self._max_layer = node, level
            return
        ep = [self._entry]
        for layer in range(self._max_layer, level, -1):
            ep = [self._search_layer(w, ep, 1, layer)[0][1]]
        for layer in range(min(level, self._max_layer), -1, -1):
            found = self._search_layer(w, ep, self._ef_construction, layer)
            mmax = self._m0 if layer == 0 else self._m
            neigh = self._select(found, self._m)
            self._links[node][layer] = neigh
            for nb in neigh:
                nl = self._links[nb][layer]
                nl.append(node)
                if len(nl) > mmax:
                    vnb = self._nodes[nb]
                    # Overflow: keep the mmax nearest (one distance per
                    # neighbour). Re-running the O(m^2) diversity heuristic
                    # here was the build hotspot.
                    dfn, nodes = self._dist_fn, self._nodes
                    scored = sorted((dfn(vnb, nodes[x]), x) for x in nl)
                    self._links[nb][layer] = [x for _, x in scored[:mmax]]
            ep = [n for _, n in found]
        if level > self._max_layer:
            self._entry, self._max_layer = node, level

    def _on_add(self, vector_id: str, vec: List[float], is_update: bool) -> None:
        if is_update:
            self._tombstone(vector_id)
        self._insert_node(vector_id, vec)
        self._maybe_compact()

    # Rebuild once tombstones exceed this fraction of graph nodes.
    COMPACT_RATIO = 0.3
    _COMPACT_MIN_NODES = 64

    def _maybe_compact(self) -> None:
        """Auto-compact (caller holds self._lock) when tombstones pile up."""
        total = len(self._nodes)
        dead = total - len(self._id_to_node)
        if total >= self._COMPACT_MIN_NODES and dead > self.COMPACT_RATIO * total:
            self._on_load()
            self._auto_compactions += 1

    def _tombstone(self, vector_id: str) -> None:
        node = self._id_to_node.pop(vector_id, None)
        if node is not None:
            self._node_ids[node] = None

    def _on_delete(self, vector_id: str) -> None:
        self._tombstone(vector_id)
        self._maybe_compact()

    def _on_load(self) -> None:
        self._reset_graph()
        for vid, vdata in self._vectors.items():
            self._insert_node(vid, vdata['vector'])

    def _search_impl(self, q, k, filters):
        if filters or self._entry is None:
            return self._exact(q, k, filters)
        w = self._work(q)
        ep = [self._entry]
        for layer in range(self._max_layer, 0, -1):
            ep = [self._search_layer(w, ep, 1, layer)[0][1]]
        live = len(self._id_to_node)
        ef = max(self._ef_search, k)
        # Widen the beam in proportion to the tombstone share (bounded by
        # auto-compaction at COMPACT_RATIO, so at most ~1.43x).
        if live < len(self._nodes):
            ef = int(math.ceil(ef * len(self._nodes) / max(live, 1)))
        ef = min(ef, len(self._nodes))
        found = self._search_layer(w, ep, ef, 0)
        out = []
        for _, n in found:
            vid = self._node_ids[n]
            if vid is None:
                continue
            out.append(self._result(vid, q))
            if len(out) >= k:
                break
        out.sort(key=lambda r: r['distance'])
        return out

    def get_stats(self) -> Dict[str, Any]:
        """Get index statistics, including graph shape."""
        with self._lock:
            stats = super().get_stats()
            stats.update({'index_type': 'HNSW', 'm': self._m,
                          'ef_construction': self._ef_construction,
                          'ef_search': self._ef_search,
                          'graph_nodes': len(self._nodes),
                          'tombstones': len(self._nodes) - len(self._id_to_node),
                          'max_layer': self._max_layer,
                          'auto_compactions': self._auto_compactions})
            return stats

    def set_ef_search(self, ef: int) -> None:
        """Set search-time beam width (higher = more accurate, slower)."""
        if isinstance(ef, bool) or not isinstance(ef, int) or ef <= 0:
            raise ValueError(f"ef must be a positive int, got {ef!r}")
        self._ef_search = ef

    def compact(self) -> int:
        """Rebuild the graph without tombstones. Returns tombstones removed."""
        with self._lock:
            removed = len(self._nodes) - len(self._id_to_node)
            self._on_load()
            return removed
