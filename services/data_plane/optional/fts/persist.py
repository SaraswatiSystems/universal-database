"""Supported, versioned save/load for :class:`FTSIndex` (no pickle).

File format ``dbtool-fts`` version 1 is two UTF-8 JSON texts separated by a
newline::

    {"format": "dbtool-fts", "version": 1, "checksum": "sha256:<hex>", "body_bytes": N}
    {"format": "dbtool-fts", "version": 1,
     "config": {"ranker", "k1", "b", "default_operator", "default_field",
                "highlight_pre_tag", "highlight_post_tag", "stop_words",
                "analyzer" (optional; "code", omitted for "standard")},
     "docs": [[doc_id, content, fields|null, metadata|null, source|null], ...],
     (config also has "analyzer_version", 2 since AUD25-FTS-3; a file
     without it, or with another version, is re-indexed on load and its
     stored analysis ignored; readers older than AUD25-FTS-3 refuse the
     new member, fail closed),
     "analysis": null | {"terms": [term, ...], "words": [word, ...],
                         "docs": {doc_id: {field: [[term_id, ...], [term_id, word_id, ...]]}}},
     "extra": <caller JSON or null>}

``analysis`` holds each document's analysed term sequence per field (the
default field first, then the document's fields in order) and its
(term, surface word) pairs, so loading rebuilds the postings without running
the analyzer.
The checksum covers the exact body bytes (``hmac-sha256:`` when saved with a
key). When ``analysis`` is null the documents are re-indexed. Loading parses JSON only (never
code), checks header, version, checksum, every value's type, the per-document
``fts/limits.py`` caps (doc id, text, fields, metadata) and the load caps below;
any problem raises :class:`FTSPersistError` and nothing is returned (fail
closed).

Load caps (all keyword arguments of :func:`read` / :func:`load`):
``max_bytes`` (file size, default 512 MiB; checked with ``fstat`` and the
header's ``body_bytes`` BEFORE the body is read, and only ``body_bytes`` are
read), ``max_docs`` (1,000,000), ``max_terms`` (vocabulary: distinct terms and
surface words, 10,000,000 each) and ``max_terms_per_doc`` (analysed terms in
one document over all its fields, 2,000,000).

``sha256`` detects corruption; only ``hmac-sha256`` (pass ``key=``) detects a
deliberate edit, because anyone can recompute a plain hash.
"""

import gc
import hashlib
import hmac
import json
import os
import tempfile
from collections import defaultdict
from typing import Any, Dict, List, Optional, Tuple

FORMAT = "dbtool-fts"
VERSION = 1
#: Refuse files larger than this unless the caller passes ``max_bytes``.
DEFAULT_MAX_BYTES = 512 * 1024 * 1024
#: Default load caps (see the module docstring).
DEFAULT_MAX_DOCS = 1_000_000
DEFAULT_MAX_TERMS = 10_000_000
DEFAULT_MAX_TERMS_PER_DOC = 2_000_000
_MAX_HEADER = 4096


class FTSPersistError(ValueError):
    """An index file could not be saved or is missing, corrupt, tampered or unsupported."""


def _canonical(obj: Any) -> bytes:
    # No sort_keys: field order matters (it fixes term positions); the
    # checksum covers the exact bytes, so no canonical form is needed.
    return json.dumps(obj, separators=(",", ":"),
                      ensure_ascii=False, allow_nan=False).encode("utf-8")


def _digest(data: bytes, key: Optional[bytes]) -> str:
    if key is None:
        return "sha256:" + hashlib.sha256(data).hexdigest()
    return "hmac-sha256:" + hmac.new(key, data, hashlib.sha256).hexdigest()


def _config_of(index: Any) -> Dict[str, Any]:
    from .analyzer import StopWordFilter, analyzer_name_of
    analyzer = index._analyzer
    name = analyzer_name_of(analyzer)
    if name is None:
        raise FTSPersistError(
            f"only StandardAnalyzer/CodeAnalyzer indexes can be saved, not {type(analyzer).__name__}")
    stops = None
    for f in getattr(analyzer, "_filters", []):
        if isinstance(f, StopWordFilter):
            words = f._stop_words
            if set(words) != set(StopWordFilter.DEFAULT_STOP_WORDS):
                stops = sorted(words)
    c = index._config
    out = {"ranker": c.ranker, "k1": c.k1, "b": c.b,
            "default_operator": c.default_operator, "default_field": c.default_field,
            "highlight_pre_tag": c.highlight_pre_tag,
            "highlight_post_tag": c.highlight_post_tag, "stop_words": stops}
    if name != "standard":
        # Only non-default analyzers add the member, so standard files stay
        # byte-compatible with older readers.
        out["analyzer"] = name
    from .analyzer import ANALYZER_VERSION
    out["analyzer_version"] = ANALYZER_VERSION
    return out


def _field_seqs(ii: Any, vocab: Dict[str, int]) -> Optional[Dict[str, List[int]]]:
    """doc -> term-id sequence (position order) of one single-field InvertedIndex."""
    seqs: Dict[str, List[int]] = {d: [-1] * n for d, n in ii._doc_lengths.items()}
    for term, pl in ii._index.items():
        tid = vocab.setdefault(term, len(vocab))
        for doc_id, p in pl._postings.items():
            seq = seqs.get(doc_id)
            if seq is None:
                return None
            for pos in p.positions:
                if not 0 <= pos < len(seq):
                    return None
                seq[pos] = tid
    return seqs


def _analysis(index: Any, docs: List[list], default_field: str) -> Optional[Dict[str, Any]]:
    """Analysed form of every doc so load skips the analyzer, or None (re-index)."""
    from .analyzer import analyzer_name_of
    if analyzer_name_of(index._analyzer) != "standard":
        # The term-id sequence stores one term per position; the code
        # analyzer puts several terms at one position, so it re-indexes.
        return None
    vocab: Dict[str, int] = {}
    words: Dict[str, int] = {}
    per_field: Dict[str, Dict[str, List[int]]] = {}
    for f, ii in index._field_indexes.items():
        seqs = _field_seqs(ii, vocab)
        if seqs is None:
            return None
        per_field[f] = seqs
    out: Dict[str, Any] = {}
    combined = index._index
    for doc_id, _content, fields, _m, _s in docs:
        names = [default_field] + list(fields or ())
        if default_field in (fields or {}):
            return None
        entry = {}
        total = 0
        for f in names:
            seq = per_field.get(f, {}).get(doc_id)
            ii = index._field_indexes.get(f)
            if seq is None or ii is None or -1 in seq:
                return None
            flat: List[int] = []
            for term, word in ii._doc_surfaces.get(doc_id, ()):
                flat.append(vocab.setdefault(term, len(vocab)))
                flat.append(words.setdefault(word, len(words)))
            entry[f] = [seq, flat]
            total += len(seq)
        if combined._doc_lengths.get(doc_id) != total:
            return None
        out[doc_id] = entry
    if len(combined._doc_lengths) != len(docs):
        return None
    return {"terms": list(vocab), "words": list(words), "docs": out}


def snapshot(index: Any, extra: Any = None) -> Dict[str, Any]:
    """Body of the file for ``index``, taken under its lock."""
    with index._lock:
        cfg = _config_of(index)
        docs = []
        for doc_id, data in index._documents.items():
            data = dict(data)
            meta = data.pop("_metadata", None)
            content = data.pop(cfg["default_field"], "")
            src = index._sources.get(doc_id)
            docs.append([doc_id, content, data or None, meta,
                         dict(src) if src else None])
        analysis = _analysis(index, docs, cfg["default_field"])
    return {"format": FORMAT, "version": VERSION, "config": cfg,
            "docs": docs, "analysis": analysis, "extra": extra}


def save(index: Any, path: str, key: Optional[bytes] = None, extra: Any = None) -> int:
    """Write ``index`` to ``path`` atomically (temp file, fsync, rename).

    Returns the number of documents written. Concurrent readers of ``path``
    see the old or the new file, never a torn one.
    """
    body = snapshot(index, extra)
    try:
        data = _canonical(body)
    except (TypeError, ValueError) as e:
        raise FTSPersistError(f"index is not JSON-serialisable: {e}") from None
    header = _canonical({"format": FORMAT, "version": VERSION,
                         "checksum": _digest(data, key), "body_bytes": len(data)})
    d = os.path.dirname(os.path.abspath(path))
    fd, tmp = tempfile.mkstemp(dir=d, prefix=".fts-", suffix=".tmp")
    try:
        with os.fdopen(fd, "wb") as f:
            f.write(header + b"\n" + data)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)
    except BaseException:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise
    try:
        dfd = os.open(d, os.O_RDONLY)
        try:
            os.fsync(dfd)
        finally:
            os.close(dfd)
    except OSError:
        pass
    return len(body["docs"])


def _reject_constant(name: str) -> Any:
    raise FTSPersistError(f"non-finite number {name} in index file")


def _loads(raw: bytes) -> Any:
    try:
        return json.loads(raw.decode("utf-8"), parse_constant=_reject_constant)
    except FTSPersistError:
        raise
    except (UnicodeDecodeError, ValueError, RecursionError):
        raise FTSPersistError("index file is not valid JSON (corrupt or not a dbtool-fts file)") from None


def _bad(msg: str) -> FTSPersistError:
    return FTSPersistError("invalid index file: " + msg)


def _cap(v: Any, name: str) -> int:
    if type(v) is not int or v < 0:
        raise FTSPersistError(f"{name} must be a non-negative int")
    return v


def read(path: str, key: Optional[bytes] = None,
         max_bytes: int = DEFAULT_MAX_BYTES, max_docs: int = DEFAULT_MAX_DOCS,
         max_terms: int = DEFAULT_MAX_TERMS,
         max_terms_per_doc: int = DEFAULT_MAX_TERMS_PER_DOC) -> Dict[str, Any]:
    """Read and verify ``path``; return the validated body.

    The header and its ``body_bytes`` are checked against the file size and
    ``max_bytes`` before any of the body is read.
    """
    _cap(max_bytes, "max_bytes")
    _cap(max_docs, "max_docs")
    _cap(max_terms, "max_terms")
    _cap(max_terms_per_doc, "max_terms_per_doc")
    try:
        with open(path, "rb") as f:
            size = os.fstat(f.fileno()).st_size
            if size > max_bytes:
                raise FTSPersistError(f"index file exceeds {max_bytes} bytes")
            head = f.readline(_MAX_HEADER + 1)
            if not head.endswith(b"\n"):
                raise FTSPersistError("not a dbtool-fts index file (no header)")
            hdr = _loads(head[:-1])
            if not isinstance(hdr, dict) or hdr.get("format") != FORMAT:
                raise FTSPersistError("not a dbtool-fts index file")
            if type(hdr.get("version")) is not int or hdr["version"] != VERSION:
                raise FTSPersistError(f"unsupported index file version {hdr.get('version')!r}")
            n = hdr.get("body_bytes")
            if type(n) is not int or n < 0 or len(head) + n != size:
                raise FTSPersistError("index file is truncated or has trailing data")
            data = f.read(n)
            if len(data) != n or f.read(1):
                raise FTSPersistError("index file changed while being read")
    except OSError as e:
        raise FTSPersistError(f"cannot read index file: {e.strerror or e}") from None
    checksum = hdr.get("checksum")
    if not isinstance(checksum, str):
        raise FTSPersistError("index file has no checksum")
    want_kind = "sha256:" if key is None else "hmac-sha256:"
    if not checksum.startswith(want_kind):
        raise FTSPersistError("index file signature kind does not match (key required or unexpected)")
    if not hmac.compare_digest(checksum, _digest(data, key)):
        raise FTSPersistError("index file checksum mismatch (corrupt or tampered)")
    obj = _loads(data)
    if not isinstance(obj, dict) or \
            set(obj) != {"format", "version", "config", "docs", "analysis", "extra"}:
        raise _bad("unexpected members")
    if obj["format"] != FORMAT or obj["version"] != VERSION:
        raise _bad("header and body disagree")
    cfg = obj["config"]
    _required = {"ranker", "default_operator", "default_field",
                 "highlight_pre_tag", "highlight_post_tag", "stop_words"}
    if not isinstance(cfg, dict) or not _required <= set(cfg) or \
            not set(cfg) <= _required | {"k1", "b", "analyzer", "analyzer_version"}:
        raise _bad("config members")
    # Older files may lack k1/b/analyzer: defaults (1.2, 0.75, "standard").
    cfg.setdefault("k1", 1.2)
    cfg.setdefault("b", 0.75)
    cfg.setdefault("analyzer", "standard")
    # Files written before AUD25-FTS-3 have no analyzer_version (= 1).
    cfg.setdefault("analyzer_version", 1)
    if type(cfg["analyzer_version"]) is not int or cfg["analyzer_version"] < 1:
        raise _bad("config.analyzer_version must be a positive integer")
    if cfg["analyzer"] not in ("standard", "code"):
        raise _bad("unsupported analyzer")
    if cfg["ranker"] not in ("bm25", "tfidf") or cfg["default_operator"] not in ("AND", "OR"):
        raise _bad("unsupported ranker or default_operator")
    for k in ("k1", "b"):
        if type(cfg[k]) not in (int, float):
            raise _bad(f"config.{k} must be a number")
    from .ranking import validate_bm25_params
    try:
        validate_bm25_params(cfg["k1"], cfg["b"])
    except (TypeError, ValueError) as e:
        raise _bad(str(e)) from None
    for k in ("default_field", "highlight_pre_tag", "highlight_post_tag"):
        if not isinstance(cfg[k], str):
            raise _bad(f"config.{k} must be a string")
    sw = cfg["stop_words"]
    if sw is not None and not (isinstance(sw, list) and all(isinstance(w, str) for w in sw)):
        raise _bad("config.stop_words must be a list of strings or null")
    docs = obj["docs"]
    if not isinstance(docs, list):
        raise _bad("docs must be a list")
    if len(docs) > max_docs:
        raise FTSPersistError(f"index file holds more than {max_docs} documents")
    an = obj["analysis"]
    if isinstance(an, dict):
        for k in ("terms", "words"):
            if isinstance(an.get(k), list) and len(an[k]) > max_terms:
                raise FTSPersistError(f"index file vocabulary exceeds {max_terms} {k}")
    for d in docs:
        if not (isinstance(d, list) and len(d) == 5):
            raise _bad("each doc must be [id, content, fields, metadata, source]")
        doc_id, content, fields, meta, src = d
        if not isinstance(doc_id, str) or not doc_id or not isinstance(content, str):
            raise _bad("doc id must be a non-empty string and content a string")
        for v, what in ((fields, "fields"), (meta, "metadata"), (src, "source")):
            if v is not None and not isinstance(v, dict):
                raise _bad(f"doc {what} must be an object or null")
        if fields and not all(isinstance(v, str) for v in fields.values()):
            raise _bad("doc field values must be strings")
    return obj


class _Builder:
    """Fill one InvertedIndex directly from term-id sequences (no analyzer)."""

    def __init__(self, ii: Any, field: str, terms: List[str]):
        from .inverted_index import PostingList
        self.ii, self.field, self.terms = ii, field, terms
        self.fidx = ii._field_indexes.setdefault(field, defaultdict(PostingList))

    @staticmethod
    def positions(seq: List[int]) -> Dict[int, List[int]]:
        """term id -> positions of ``seq``."""
        out: Dict[int, List[int]] = {}
        get = out.get
        for pos, tid in enumerate(seq):
            lst = get(tid)
            if lst is None:
                out[tid] = [pos]
            else:
                lst.append(pos)
        return out

    def add(self, doc_id: str, positions: Dict[int, List[int]], length: int,
            pairs: List[Tuple[str, str]]) -> None:
        from .analyzer import is_cjk_bigram
        from .inverted_index import Posting, PostingList
        ii, terms = self.ii, self.terms
        main, fidx, f = ii._index, self.fidx, self.field
        mget, fget = main.get, fidx.get
        for tid, pos in positions.items():
            term = terms[tid]
            pl = mget(term)
            if pl is None:
                pl = main[term] = PostingList()
            fpl = fget(term)
            if fpl is None:
                fpl = fidx[term] = PostingList()
            # The two lists share one Posting (identical content): FTSIndex
            # removes a document before re-adding it, so a loaded posting is
            # never mutated (TOOLSTORE-G9: halves per-term object churn).
            p = Posting(doc_id, len(pos), pos, f)
            pl._postings[doc_id] = p
            pl._doc_frequency += 1
            fpl._postings[doc_id] = p
            fpl._doc_frequency += 1
        ii._doc_lengths[doc_id] = length
        ii._doc_count += 1
        ii._total_terms += length
        bigrams = sum(len(pos) for tid, pos in positions.items()
                      if is_cjk_bigram(terms[tid]))
        if bigrams:
            ii._set_discount(doc_id, bigrams)
        if pairs:
            ii.add_surface_forms(doc_id, pairs)


def _ids(v: Any, n: int) -> bool:
    return isinstance(v, list) and all(type(x) is int and 0 <= x < n for x in v)


def _load_analysis(index: Any, docs: List[list], an: Any, default_field: str,
                   max_terms_per_doc: int = DEFAULT_MAX_TERMS_PER_DOC) -> None:
    from .inverted_index import InvertedIndex
    if not isinstance(an, dict) or set(an) != {"terms", "words", "docs"}:
        raise _bad("analysis members")
    terms, words, per_doc = an["terms"], an["words"], an["docs"]
    if not (isinstance(terms, list) and all(isinstance(t, str) for t in terms) and
            isinstance(words, list) and all(isinstance(w, str) for w in words) and
            isinstance(per_doc, dict)):
        raise _bad("analysis types")
    nt, nw = len(terms), len(words)
    if len(per_doc) != len(docs):
        raise _bad("analysis does not cover every document")
    combined = _Builder(index._index, default_field, terms)
    builders: Dict[str, _Builder] = {}
    for doc_id, _c, fields, _m, _s in docs:
        entry = per_doc.get(doc_id)
        names = [default_field] + list(fields or ())
        if not isinstance(entry, dict) or list(entry) != names:
            raise _bad("analysis fields do not match the document")
        all_seq: List[int] = []
        all_pairs = set()
        n_terms = 0
        for f in names:
            item = entry[f]
            if not (isinstance(item, list) and len(item) == 2 and _ids(item[0], nt)
                    and isinstance(item[1], list) and len(item[1]) % 2 == 0):
                raise _bad("analysis entry")
            seq, flat = item
            n_terms += len(seq)
            if n_terms > max_terms_per_doc:
                raise FTSPersistError(
                    f"index file document exceeds {max_terms_per_doc} terms")
            pairs = []
            for i in range(0, len(flat), 2):
                t, w = flat[i], flat[i + 1]
                if type(t) is not int or type(w) is not int or not (0 <= t < nt and 0 <= w < nw):
                    raise _bad("surface pair")
                pairs.append((terms[t], words[w]))
            b = builders.get(f)
            if b is None:
                b = builders[f] = _Builder(index._field_indexes.setdefault(f, InvertedIndex()),
                                           f, terms)
            pos = _Builder.positions(seq)
            b.add(doc_id, pos, len(seq), pairs)
            if len(names) == 1:
                combined.add(doc_id, pos, len(seq), pairs)
            else:
                all_seq.extend(seq)
                all_pairs.update(pairs)
        if len(names) > 1:
            combined.add(doc_id, _Builder.positions(all_seq), len(all_seq), list(all_pairs))


def _rewrite_best_effort(index: Any, path: str, key: Optional[bytes],
                         extra: Any, st0: os.stat_result) -> None:
    """Rewrite a re-indexed file in the current format; never raises (AUD25-FTS-F2)."""
    try:
        d = os.path.dirname(os.path.abspath(path))
        if not (os.access(path, os.W_OK) and os.access(d, os.W_OK)):
            return
        st1 = os.stat(path)
        if (st1.st_ino, st1.st_size, st1.st_mtime_ns) != \
                (st0.st_ino, st0.st_size, st0.st_mtime_ns):
            return  # changed by someone else since we read it
        mode = st1.st_mode & 0o777
        save(index, path, key=key, extra=extra)
        try:
            os.chmod(path, mode)
        except OSError:
            pass
    except Exception:  # best-effort: read-only fs, ENOSPC, unserialisable extra
        pass


def load(path: str, key: Optional[bytes] = None,
         max_bytes: int = DEFAULT_MAX_BYTES, max_docs: int = DEFAULT_MAX_DOCS,
         max_terms: int = DEFAULT_MAX_TERMS,
         max_terms_per_doc: int = DEFAULT_MAX_TERMS_PER_DOC,
         rewrite: bool = True) -> Tuple[Any, Any]:
    """Load ``path`` into a new FTSIndex; return (index, extra). Caps as in :func:`read`.

    AUD25-FTS-F2: when a standard-analyzer file had to be re-indexed (no
    stored analysis, or an older analyzer version) it is rewritten once in
    the current format (atomic, best-effort) so later loads are fast. The
    rewrite is skipped when ``rewrite`` is False, the file or its directory
    is not writable, or the file changed since it was read; any error while
    rewriting is ignored (the loaded index is still returned).
    """
    # TOOLSTORE-G9: loading allocates millions of acyclic containers; the
    # cyclic GC would rescan them repeatedly (most of the wall time at 100k
    # docs), so pause it for the load and restore the caller's setting.
    was_enabled = gc.isenabled()
    gc.disable()
    try:
        return _load(path, key, max_bytes, max_docs, max_terms, max_terms_per_doc, rewrite)
    finally:
        if was_enabled:
            gc.enable()


def _load(path: str, key: Optional[bytes], max_bytes: int, max_docs: int,
          max_terms: int, max_terms_per_doc: int,
          rewrite: bool = False) -> Tuple[Any, Any]:
    from .analyzer import ANALYZER_VERSION, analyzer_by_name, analyzer_name_of
    from .fts_index import FTSConfig, FTSIndex
    try:
        st0 = os.stat(path)
    except OSError:
        st0 = None
    body = read(path, key, max_bytes, max_docs, max_terms, max_terms_per_doc)
    cfg = dict(body["config"])
    stale = cfg.pop("analyzer_version") != ANALYZER_VERSION
    stops = cfg.pop("stop_words")
    analyzer = analyzer_by_name(cfg.pop("analyzer"), set(stops) if stops is not None else None)
    index = FTSIndex(FTSConfig(analyzer=analyzer, **cfg))
    docs = body["docs"]
    if body["analysis"] is None or analyzer_name_of(analyzer) != "standard" or stale:
        # AUD25-FTS-3: a file analysed by another analyzer version is
        # re-indexed from its documents so index and query sides agree.
        # Code-analyzer files always re-index (older FTS-Q2 files carried a
        # sequence analysis that cannot hold shared positions).
        try:
            index.bulk_add([{"id": i, "content": c, "fields": f, "metadata": m, "source": s}
                            for i, c, f, m, s in docs])
        except (ValueError, TypeError) as e:
            raise FTSPersistError(f"index file holds an invalid document: {e}") from None
        ii = index._index
        if len(ii._index) > max_terms:
            raise FTSPersistError(f"index file vocabulary exceeds {max_terms} terms")
        if ii._doc_lengths and max(ii._doc_lengths.values()) > max_terms_per_doc:
            raise FTSPersistError(f"index file document exceeds {max_terms_per_doc} terms")
        if rewrite and st0 is not None and analyzer_name_of(analyzer) == "standard":
            _rewrite_best_effort(index, path, key, body["extra"], st0)
        return index, body["extra"]
    seen = set()
    try:
        for doc_id, content, fields, meta, src in docs:
            if doc_id in seen:
                raise _bad("duplicate doc ids")
            seen.add(doc_id)
            src = FTSIndex._validate_doc_args(doc_id, content, fields, meta, src)
            data = {cfg["default_field"]: content}
            if fields:
                if cfg["default_field"] in fields:
                    raise _bad("field shadows the default field")
                data.update(fields)
            if meta:
                data["_metadata"] = meta
            index._documents[doc_id] = data
            if src is not None:
                index._sources[doc_id] = src
    except FTSPersistError:
        raise
    except (ValueError, TypeError) as e:
        raise FTSPersistError(f"index file holds an invalid document: {e}") from None
    _load_analysis(index, docs, body["analysis"], cfg["default_field"], max_terms_per_doc)
    return index, body["extra"]
