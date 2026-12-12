"""
FTS Index - Phase 16

High-level full-text search index combining all components.
"""

from dataclasses import dataclass, field
from typing import Dict, List, Optional, Any, Set, Callable, Tuple
import re
import threading

from .analyzer import (TextAnalyzer, StandardAnalyzer, Token, Tokenizer, fold_accents,
                       normalize_term)
from .inverted_index import InvertedIndex, PostingList
from .query_parser import (FTSQueryParser, FTSQuery, QueryExecutor, ExpansionBudget,
                           check_expanded_terms, lone_cjk_char)
from .analyzer import analyzer_by_name, analyzer_name_of
from .ranking import validate_bm25_params
from .ranking import TFIDFRanker, BM25Ranker, SearchResult, Highlighter, Ranker
from .limits import (validate_document, validate_limit, validate_offset,
                     validate_search_fields)


@dataclass
class FTSConfig:
    """Configuration for FTS index."""
    analyzer: TextAnalyzer = field(default_factory=StandardAnalyzer)
    ranker: str = "bm25"  # "bm25" or "tfidf"
    default_field: str = "_content"
    k1: float = 1.2  # BM25 parameter
    b: float = 0.75  # BM25 parameter
    default_operator: str = "AND"  # Default boolean operator
    highlight_pre_tag: str = "<em>"
    highlight_post_tag: str = "</em>"
    # Named built-in analyzer ("standard" or "code"); when set it replaces
    # ``analyzer``. "code" adds the word-delimiter filter (FTS-Q2, opt-in).
    analyzer_name: Optional[str] = None

    def __post_init__(self) -> None:
        validate_bm25_params(self.k1, self.b)
        if self.analyzer_name is not None:
            self.analyzer = analyzer_by_name(self.analyzer_name)


class FTSIndex:
    """
    Full-text search index.

    Provides document indexing and searching with ranking and highlighting.
    """

    def __init__(self, config: Optional[FTSConfig] = None):
        self._config = config or FTSConfig()
        self._index = InvertedIndex()
        self._analyzer = self._config.analyzer
        self._parser = FTSQueryParser(self._config.default_operator)
        self._executor = QueryExecutor(self._index, self._analyzer,
                                       field_index=self._resolve_field)

        # Initialize ranker
        if self._config.ranker == "bm25":
            self._ranker = BM25Ranker(k1=self._config.k1, b=self._config.b)
        else:
            self._ranker = TFIDFRanker()

        self._highlighter = Highlighter(
            pre_tag=self._config.highlight_pre_tag,
            post_tag=self._config.highlight_post_tag
        )

        # Document storage (for highlighting)
        self._documents: Dict[str, Dict[str, str]] = {}
        # Per-field postings (the combined index above serves fields=None)
        self._field_indexes: Dict[str, InvertedIndex] = {}
        # Per-doc source row link (table, key) for table-fed documents
        self._sources: Dict[str, Dict[str, Any]] = {}
        self._lock = threading.RLock()
        # AUD25-FTS-F1: surface word -> analysed terms, shared by highlights
        # (analysis is pure for a fixed analyzer; bounded, cleared when full).
        self._hl_memo: Dict[str, Any] = {}

    @property
    def analyzer_name(self) -> Optional[str]:
        """"standard", "code", or None for a custom analyzer."""
        return analyzer_name_of(self._analyzer)

    def add_document(
        self,
        doc_id: str,
        content: str,
        fields: Optional[Dict[str, str]] = None,
        metadata: Optional[Dict[str, Any]] = None,
        source: Optional[Dict[str, Any]] = None
    ) -> None:
        """
        Add a document to the index.

        Args:
            doc_id: Unique document identifier
            content: Main text content
            fields: Additional fields to index
            metadata: Document metadata (not indexed)
            source: Optional source-row link ``{'table': str, 'key': Any}``
                for documents fed from a table. Returned on search hits as
                ``SearchResult.source``; standalone docs get table/key None.

        Raises:
            ValueError: If ``source`` is not a dict with a non-empty 'table',
                or a cap in ``fts/limits.py`` is exceeded (doc_id length,
                content + field text size, field count/names, metadata size).
                Nothing is changed when it raises.
        """
        source = self._validate_doc_args(doc_id, content, fields, metadata, source)
        with self._lock:
            if source is not None:
                self._sources[doc_id] = source
            else:
                self._sources.pop(doc_id, None)
            # Store original document for highlighting
            doc_data = {self._config.default_field: content}
            if fields:
                doc_data.update(fields)
            if metadata:
                doc_data['_metadata'] = metadata
            self._documents[doc_id] = doc_data

            # Remove existing document first
            self._remove_from_indexes(doc_id)

            # Collect all terms from content and fields; also keep
            # per-field postings so search(fields=[...]) can restrict.
            # Positions come from the analyzer (identifier parts share the
            # whole token's position); the combined index continues each
            # field after the previous one, as before.
            all_terms, all_pos = self._analyzer.get_terms_with_positions(content)
            body_idx = self._field_index(self._config.default_field)
            body_idx.add_terms(
                doc_id, list(all_terms), self._config.default_field, list(all_pos))
            pairs = self._surface_pairs(content)
            body_idx.add_surface_forms(doc_id, pairs)
            self._index.add_surface_forms(doc_id, pairs)

            if fields:
                for field_name, field_value in fields.items():
                    terms, pos = self._analyzer.get_terms_with_positions(str(field_value))
                    base = all_pos[-1] + 1 if all_pos else 0
                    all_terms.extend(terms)
                    all_pos.extend(p + base for p in pos)
                    self._field_index(field_name).add_terms(
                        doc_id, terms, field_name, pos)
                    pairs = self._surface_pairs(str(field_value))
                    self._field_index(field_name).add_surface_forms(doc_id, pairs)
                    self._index.add_surface_forms(doc_id, pairs)

            # Index combined terms
            self._index.add_terms(doc_id, all_terms, self._config.default_field, all_pos)

    @staticmethod
    def _validate_doc_args(
        doc_id: str,
        content: str,
        fields: Optional[Dict[str, str]],
        metadata: Optional[Dict[str, Any]],
        source: Optional[Dict[str, Any]]
    ) -> Optional[Dict[str, Any]]:
        """Check every add/update argument; return the normalised source.

        Raises:
            ValueError: on any cap violation or a malformed ``source``.
        """
        validate_document(doc_id, content, fields, metadata)
        if source is None:
            return None
        if not isinstance(source, dict) or not isinstance(source.get('table'), str) \
                or not source['table']:
            raise ValueError("source must be a dict with a non-empty 'table' string")
        return {'table': source['table'], 'key': source.get('key')}

    def _snapshot_doc(self, doc_id: str) -> Optional[Dict[str, Any]]:
        """Capture what is needed to re-add ``doc_id`` (None if absent)."""
        data = self._documents.get(doc_id)
        if data is None:
            return None
        data = dict(data)
        metadata = data.pop('_metadata', None)
        content = data.pop(self._config.default_field, '')
        return {'content': content, 'fields': data or None,
                'metadata': metadata, 'source': self._sources.get(doc_id)}

    def _restore_doc(self, doc_id: str, snap: Optional[Dict[str, Any]]) -> None:
        """Put ``doc_id`` back to a snapshot from ``_snapshot_doc``."""
        self.remove_document(doc_id)
        if snap is not None:
            self.add_document(doc_id, snap['content'], snap['fields'],
                              snap['metadata'], snap['source'])

    def _surface_pairs(self, text: str) -> List[Tuple[str, str]]:
        """Map each indexed term to its folded, unstemmed surface word."""
        pairs = []
        memo: Dict[str, List[Tuple[str, str]]] = {}  # words repeat; analysis is pure
        for word in re.findall(r'\w+', text):
            got = memo.get(word)
            if got is None:
                got = memo[word] = self._word_surface_pairs(word)
            pairs.extend(got)
        return pairs

    # Sub-word pieces of an identifier: snake/kebab parts, camelCase humps,
    # acronyms and digit runs ("parseJSON2" -> parse, JSON, 2).
    _PART_RE = re.compile(r'[A-Z]+(?![a-z])|[A-Z]?[a-z]+|[0-9]+|[^\W\d_]+')

    def _word_surface_pairs(self, word: str) -> List[Tuple[str, str]]:
        """Pair each term of ``word`` with ITS OWN folded, unstemmed surface.

        A part term of an identifier (code analyzer: "error" from
        "check_error_at") gets the surface of that part, never the whole
        word's, so a prefix such as ``check*`` cannot match the part
        "error" through its parent's surface. Terms with no recoverable
        surface fall back to the term itself.
        """
        terms = self._analyzer.get_terms(word)
        if len(terms) <= 1:
            surface = normalize_term(word)
            return [(t, surface) for t in terms]
        candidates = [word] + self._PART_RE.findall(word)
        by_term: Dict[str, str] = {}
        for cand in candidates:
            ct = self._analyzer.get_terms(cand)
            if ct and ct[0] not in by_term:
                by_term[ct[0]] = normalize_term(cand)
        return [(t, by_term.get(t, t)) for t in terms]

    def remove_document(self, doc_id: str) -> bool:
        """Remove a document from the index."""
        with self._lock:
            self._documents.pop(doc_id, None)
            self._sources.pop(doc_id, None)
            return self._remove_from_indexes(doc_id)

    def _resolve_field(self, field_name: str) -> List[Tuple[InvertedIndex, Any]]:
        """Indexes a ``field:`` query leaf runs on (FTS-Q6).

        ``content`` keeps the per-document alias: a doc's real "content"
        field when it has one, else its body text. An unknown field
        resolves to nothing, so the leaf matches no document.
        """
        if field_name == 'content':
            out: List[Tuple[InvertedIndex, Any]] = []
            real = self._field_indexes.get('content')
            if real is not None:
                out.append((real, None))
            body = self._field_indexes.get(self._config.default_field)
            if body is not None:
                docs = self._documents
                out.append((body, lambda d: 'content' not in docs.get(d, {})))
            return out
        idx = self._field_indexes.get(field_name)
        return [(idx, None)] if idx is not None else []

    def _field_index(self, field_name: str) -> InvertedIndex:
        """Get or create the per-field inverted index."""
        idx = self._field_indexes.get(field_name)
        if idx is None:
            idx = InvertedIndex()
            self._field_indexes[field_name] = idx
        return idx

    def _remove_from_indexes(self, doc_id: str) -> bool:
        """Remove a document from the combined and per-field indexes."""
        for idx in self._field_indexes.values():
            idx.remove_document(doc_id)
        return self._index.remove_document(doc_id)

    def update_document(
        self,
        doc_id: str,
        content: str,
        fields: Optional[Dict[str, str]] = None,
        metadata: Optional[Dict[str, Any]] = None,
        source: Optional[Dict[str, Any]] = None
    ) -> None:
        """Update a document (remove and re-add). ``source`` as in add_document.

        Caps and ``source`` are checked before the old document is removed,
        so a rejected update leaves the existing document indexed."""
        # Validate everything (caps and source) before the old doc is removed.
        self._validate_doc_args(doc_id, content, fields, metadata, source)
        with self._lock:
            self.remove_document(doc_id)
            self.add_document(doc_id, content, fields, metadata, source)

    def search(
        self,
        query: str,
        limit: int = 10,
        offset: int = 0,
        fields: Optional[List[str]] = None,
        highlight: bool = True,
        min_score: float = 0.0
    ) -> List[SearchResult]:
        """
        Search the index.

        Args:
            query: Query string
            limit: Maximum results to return
            offset: Number of results to skip
            fields: Fields to search (None = all); a list/tuple of names.
                A name no document has matches nothing.
            highlight: Whether to generate highlights
            min_score: Minimum score threshold

        Returns:
            List of SearchResult objects

        Raises:
            ValueError: ``limit`` not an int in 1..MAX_SEARCH_LIMIT or
                ``offset`` not an int in 0..MAX_SEARCH_OFFSET (bool refused);
                ``fields`` not a list/tuple of strings; a bad query (fuzziness
                above 2, more than 16 wildcard/fuzzy terms, a non-finite or
                negative boost, expansion budget exceeded).
        """
        validate_limit(limit)
        validate_offset(offset)
        validate_search_fields(fields)
        with self._lock:
            # Parse query
            parsed = self._parser.parse(query)
            check_expanded_terms(parsed, self._analyzer)
            # AUD25-FTS-2: one budget/cache per query, shared by matching
            # and ranking so each wildcard/fuzzy expansion runs once.
            budget = ExpansionBudget()
            main_ex = QueryExecutor(self._index, self._analyzer,
                                    field_index=self._resolve_field, budget=budget)

            # Execute query to get matching doc IDs
            if fields:
                matching_docs = set()
                # FTS-Q6-F1: a field-qualified leaf runs on its own field, and
                # only if that field is inside the ``fields=`` restriction.
                allowed = set(fields)
                rf = (lambda f: self._resolve_field(f) if f in allowed else [])
                for field_name in fields:
                    if field_name == 'content':
                        # Public alias resolved per document: a doc's real
                        # "content" field when it has one, else its body
                        # text (stored under the default field).
                        real = self._field_indexes.get('content')
                        if real is not None:
                            matching_docs |= QueryExecutor(
                                real, self._analyzer, field_index=rf, budget=budget).execute(parsed)
                        body = self._field_indexes.get(
                            self._config.default_field)
                        if body is not None:
                            matching_docs |= {
                                d for d in QueryExecutor(
                                    body, self._analyzer, field_index=rf, budget=budget).execute(parsed)
                                if 'content' not in self._documents.get(d, {})
                            }
                        continue
                    idx = self._field_indexes.get(field_name)
                    if idx is not None:
                        matching_docs |= QueryExecutor(
                            idx, self._analyzer, field_index=rf, budget=budget).execute(parsed)
            else:
                matching_docs = main_ex.execute(parsed)

            if not matching_docs:
                return []

            # Extract search terms for ranking (field kept for highlights)
            weighted = self._extract_scoped_terms(parsed, main_ex)
            scoped_terms = [(f, t) for f, t, _w in weighted]
            search_terms = [t for _f, t in scoped_terms]

            # Score and rank results. AUD25-TESTS-F1: query boosts weight
            # each term; an unboosted query passes no weights so its
            # scores and result set are exactly the unweighted ones.
            results = self._ranker.score_all(
                search_terms, matching_docs, self._index,
                self._term_weights(weighted))

            # Filter by minimum score
            if min_score > 0:
                results = [r for r in results if r.score >= min_score]

            # Apply offset and limit
            results = results[offset:offset + limit]

            # Add highlights and metadata (per-search candidate regex cache)
            cand_cache: Dict[Tuple[str, ...], Any] = {}
            if highlight or True:  # Always add metadata
                for result in results:
                    doc_data = self._documents.get(result.doc_id, {})
                    result.metadata = doc_data.get('_metadata', {})
                    src = self._sources.get(result.doc_id)
                    result.source = dict(src) if src else {'table': None, 'key': None}

                    if highlight:
                        self._add_highlights(result, doc_data, scoped_terms, cand_cache)

            return results

    def _add_highlights(self, result: SearchResult, doc_data: Dict[str, Any],
                        scoped_terms: List[Tuple[Optional[str], str]],
                        cand_cache: Dict[Tuple[str, ...], Any]) -> None:
        """Fill ``result.highlights`` for the returned (top-k) documents only.

        AUD25-FTS-F4: a field-scoped term (``title:fox``) highlights only its
        own field; ``content:`` means the body unless the doc has a real
        ``content`` field. Unscoped terms highlight every field.
        """
        body_field = self._config.default_field
        has_content = 'content' in doc_data
        unscoped = [t for f, t in scoped_terms if f is None]
        for field_name, field_value in doc_data.items():
            out_name = field_name
            if field_name == body_field:
                # AUD25-FTS-1: the body text is highlighted under "content"
                # (or under the default field name when the doc has a real
                # "content" field).
                out_name = body_field if has_content else 'content'
            elif field_name.startswith('_'):
                continue
            if not isinstance(field_value, str):
                continue
            terms = list(unscoped)
            for f, t in scoped_terms:
                if f is None:
                    continue
                if f == field_name or (f == 'content' and not has_content
                                       and field_name == body_field):
                    terms.append(t)
            if not terms:
                continue
            key = tuple(terms)
            if key not in cand_cache:
                cand_cache[key] = self._highlight_candidates(terms)
            highlights = self._highlighter.highlight(
                field_value, terms, self._analyzer, memo=self._hl_memo,
                candidates=cand_cache[key])
            if highlights:
                result.highlights[out_name] = highlights

    #: Above this many surface words the candidate regex is not built.
    _HL_CAND_MAX = 2048
    _ASCII_WORD = re.compile(r'[A-Za-z0-9_]+\Z')

    def _highlight_candidates(self, terms: List[str]) -> Optional['re.Pattern']:
        """Regex of whole ASCII words that may analyse to one of ``terms`` (AUD25-FTS-F1).

        Built from the index's folded surface forms (every indexed word
        records one), so for ASCII text it finds every word the full scan
        would; hits are verified by the highlighter. None (full scan) for
        custom tokenizers, analyzers that split words into several terms
        (code analyzer) or a very large surface set.
        """
        an = self._analyzer
        tok = getattr(an, '_tokenizer', None)
        if (type(tok) is not Tokenizer or tok._pattern_src is not None
                or an.expands_terms):
            return None
        words: Set[str] = set()
        for term in terms:
            for t in an.get_terms(term):
                words.add(t)
                words |= self._index.get_surface_forms(t)
                if len(words) > self._HL_CAND_MAX:
                    return None
        words = {w for w in words if self._ASCII_WORD.match(w)}
        if not words:
            return re.compile(r'(?!)')
        alt = '|'.join(re.escape(w) for w in sorted(words, key=len, reverse=True))
        return re.compile(r'(?<![A-Za-z0-9_])(?:' + alt + r')(?![A-Za-z0-9_])',
                          re.IGNORECASE)

    def _extract_scoped_terms(self, query: FTSQuery, ex: QueryExecutor,
                              field_name: Optional[str] = None,
                              boost: float = 1.0
                              ) -> List[Tuple[Optional[str], str, float]]:
        """Like :meth:`_extract_terms` but each term carries its query field
        and its effective boost (the product of its own and its ancestors'
        ``^N`` boosts)."""
        fname = query.field or field_name
        eff = boost * query.boost
        qt = query.query_type.value
        if qt == "term":
            analyzed = self._analyzer.get_terms(query.value)
            ch = lone_cjk_char(self._analyzer, query.value) if len(analyzed) <= 1 else None
            if ch is not None:
                # AUD25-FTS-F3: rank a lone CJK character by its bigrams.
                analyzed = ex.matching_cjk_terms(ch)
            return [(fname, t, eff) for t in analyzed]
        if qt == "phrase":
            return [(fname, t, eff) for term in query.value
                    for t in self._analyzer.get_terms(term)]
        if qt == "wildcard":
            return [(fname, t, eff) for t in ex.matching_wildcard_terms(query.value)]
        if qt == "fuzzy":
            return [(fname, t, eff) for t in ex.matching_fuzzy_terms(query.value, query.fuzziness)]
        out: List[Tuple[Optional[str], str, float]] = []
        for child in query.children or ():
            out.extend(self._extract_scoped_terms(child, ex, fname, eff))
        return out

    @staticmethod
    def _term_weights(weighted: List[Tuple[Optional[str], str, float]]
                      ) -> Optional[List[float]]:
        """Per-term boosts for the ranker, or None when no term is boosted."""
        ws = [w for _f, _t, w in weighted]
        return ws if any(w != 1.0 for w in ws) else None

    def _extract_terms(self, query: FTSQuery, ex: QueryExecutor) -> List[str]:
        """Extract search terms from parsed query."""
        return [t for _f, t, _w in self._extract_scoped_terms(query, ex)]

    def search_simple(self, terms: List[str], limit: int = 10) -> List[SearchResult]:
        """
        Simple term search without query parsing.

        Args:
            terms: List of terms to search
            limit: Maximum results

        Returns:
            List of SearchResult objects
        """
        validate_limit(limit)
        with self._lock:
            analyzed = []
            for term in terms:
                analyzed.extend(self._analyzer.get_terms(term))

            if not analyzed:
                return []

            matching_docs = self._index.search_and(analyzed)
            results = self._ranker.score_all(analyzed, matching_docs, self._index)[:limit]
            for result in results:
                src = self._sources.get(result.doc_id)
                if src:
                    result.source = dict(src)
            return results

    def get_document(self, doc_id: str) -> Optional[Dict[str, Any]]:
        """Get a document by ID."""
        with self._lock:
            return self._documents.get(doc_id)

    def get_source(self, doc_id: str) -> Optional[Dict[str, Any]]:
        """Return the source row link ``{'table', 'key'}`` of a doc, or None."""
        with self._lock:
            src = self._sources.get(doc_id)
            return dict(src) if src else None

    def count(self) -> int:
        """Get number of indexed documents."""
        return self._index.doc_count

    def get_stats(self) -> Dict[str, Any]:
        """Get index statistics."""
        with self._lock:
            index_stats = self._index.get_stats()
            return {
                **index_stats,
                'ranker': self._config.ranker,
                'stored_documents': len(self._documents),
            }

    def suggest(
        self,
        prefix: str,
        field: Optional[str] = None,
        limit: int = 10
    ) -> List[str]:
        """
        Get term suggestions based on prefix.

        Args:
            prefix: Prefix to match
            field: Optional field to search
            limit: Maximum suggestions

        Returns:
            List of suggested terms
        """
        validate_limit(limit)
        with self._lock:
            prefix_lower = fold_accents(prefix.lower())
            suggestions = []

            for term in self._index.get_all_terms():
                if term.startswith(prefix_lower):
                    suggestions.append(term)

            # Sort by document frequency (more common = better)
            suggestions.sort(
                key=lambda t: self._index.get_doc_frequency(t),
                reverse=True
            )

            return suggestions[:limit]

    def more_like_this(
        self,
        doc_id: str,
        limit: int = 10,
        min_term_freq: int = 1,
        min_doc_freq: int = 1
    ) -> List[SearchResult]:
        """
        Find documents similar to a given document.

        Args:
            doc_id: Source document ID
            limit: Maximum results
            min_term_freq: Minimum term frequency in source doc
            min_doc_freq: Minimum document frequency

        Returns:
            List of similar documents
        """
        validate_limit(limit)
        with self._lock:
            doc_data = self._documents.get(doc_id)
            if not doc_data:
                return []

            # Get terms from source document
            content = doc_data.get(self._config.default_field, "")
            tokens = self._analyzer.analyze(content)

            # Count term frequencies
            term_freqs: Dict[str, int] = {}
            for token in tokens:
                term_freqs[token.text] = term_freqs.get(token.text, 0) + 1

            # Filter terms
            significant_terms = []
            for term, freq in term_freqs.items():
                if freq >= min_term_freq:
                    df = self._index.get_doc_frequency(term)
                    if df >= min_doc_freq:
                        significant_terms.append(term)

            if not significant_terms:
                return []

            # Search for similar documents
            matching_docs = self._index.search_or(significant_terms)
            matching_docs.discard(doc_id)  # Exclude source document

            results = self._ranker.score_all(significant_terms, matching_docs, self._index)

            return results[:limit]

    def explain(self, query: str, doc_id: str) -> Dict[str, Any]:
        """
        Explain the score calculation for a document.

        Args:
            query: Search query
            doc_id: Document to explain

        Returns:
            Explanation of score calculation
        """
        with self._lock:
            parsed = self._parser.parse(query)
            check_expanded_terms(parsed, self._analyzer)
            weighted = self._extract_scoped_terms(parsed, QueryExecutor(
                self._index, self._analyzer, budget=ExpansionBudget()))
            terms = [t for _f, t, _w in weighted]
            weights = self._term_weights(weighted)

            doc_length = self._index.get_doc_length(doc_id)
            avg_doc_length = self._index.avg_doc_length
            n = self._index.doc_count

            term_details = []
            for _f, term, w in weighted:
                tf = self._index.get_term_frequency(term, doc_id)
                df = self._index.get_doc_frequency(term)

                term_details.append({
                    'term': term,
                    'term_frequency': tf,
                    'document_frequency': df,
                    'idf': self._calculate_idf(df, n) if df > 0 else 0,
                    'boost': w,
                })

            total_score = self._ranker.score(terms, doc_id, self._index, weights)

            return {
                'doc_id': doc_id,
                'query': query,
                'total_score': total_score,
                'doc_length': doc_length,
                'avg_doc_length': avg_doc_length,
                # AUD25-FTS-F3: the lengths BM25 actually uses (CJK bigrams
                # count 0.5); equal to the raw lengths for non-CJK text.
                'norm_doc_length': (self._index.get_norm_length(doc_id)
                                    if hasattr(self._index, 'get_norm_length')
                                    else doc_length),
                'avg_norm_doc_length': getattr(self._index, 'avg_norm_length',
                                               avg_doc_length),
                'total_docs': n,
                'ranker': self._config.ranker,
                'terms': term_details,
            }

    def _calculate_idf(self, df: int, n: int) -> float:
        """Calculate IDF value."""
        import math
        if df == 0 or n == 0:
            return 0
        return math.log((n - df + 0.5) / (df + 0.5) + 1)

    def _edit_distance(self, s1: str, s2: str) -> int:
        """Calculate Levenshtein edit distance."""
        if len(s1) < len(s2):
            return self._edit_distance(s2, s1)

        if len(s2) == 0:
            return len(s1)

        previous_row = range(len(s2) + 1)
        for i, c1 in enumerate(s1):
            current_row = [i + 1]
            for j, c2 in enumerate(s2):
                insertions = previous_row[j + 1] + 1
                deletions = current_row[j] + 1
                substitutions = previous_row[j] + (c1 != c2)
                current_row.append(min(insertions, deletions, substitutions))
            previous_row = current_row

        return previous_row[-1]

    def clear(self) -> None:
        """Clear the entire index."""
        with self._lock:
            self._index.clear()
            self._field_indexes.clear()
            self._documents.clear()
            self._sources.clear()

    def bulk_add(self, documents: List[Dict[str, Any]], atomic: bool = True) -> int:
        """
        Add multiple documents in bulk.

        Args:
            documents: List of dicts with 'id', 'content', and optional
                'fields', 'metadata', 'source'. Entries without an 'id' are
                skipped.
            atomic: True (default) = all-or-nothing: every document is
                validated before any is applied, and if an apply fails
                partway the documents already applied in this call are
                rolled back (replaced documents are restored).
                False = per-document: documents before a failing one stay
                added and the error propagates.

        Returns:
            Number of documents added

        Raises:
            ValueError: on a cap violation or malformed ``source``; with
                ``atomic=True`` the index is unchanged.
        """
        if not atomic:
            count = 0
            for doc in documents:
                doc_id = doc.get('id')
                if doc_id:
                    self.add_document(doc_id, doc.get('content', ''), doc.get('fields'),
                                      doc.get('metadata'), doc.get('source'))
                    count += 1
            return count
        todo = []
        for doc in documents:
            doc_id = doc.get('id')
            if not doc_id:
                continue
            args = (doc_id, doc.get('content', ''), doc.get('fields'),
                    doc.get('metadata'), doc.get('source'))
            self._validate_doc_args(*args)
            todo.append(args)
        with self._lock:
            snaps: Dict[str, Optional[Dict[str, Any]]] = {}
            try:
                for args in todo:
                    if args[0] not in snaps:
                        snaps[args[0]] = self._snapshot_doc(args[0])
                    self.add_document(*args)
            except BaseException:
                for doc_id, snap in snaps.items():
                    self._restore_doc(doc_id, snap)
                raise
        return len(todo)

    # ------------------------------------------------------------------
    # Supported persistence (see fts/persist.py and docs/TOOL_API.md).
    # ------------------------------------------------------------------

    def save(self, path: str, key: Optional[bytes] = None, extra: Any = None) -> int:
        """Save the index to ``path`` in the versioned ``dbtool-fts`` JSON format.

        Thread-safe: documents are snapshotted under the index lock, the file
        is written atomically. ``key`` signs with HMAC-SHA256 (load then needs
        the same key); ``extra`` is caller JSON stored alongside.

        Returns:
            Number of documents written.

        Raises:
            FTSPersistError: custom analyzer or non-JSON metadata.
        """
        from .persist import save as _save
        return _save(self, path, key=key, extra=extra)

    @classmethod
    def load(cls, path: str, key: Optional[bytes] = None,
             max_bytes: Optional[int] = None, **caps: int) -> 'FTSIndex':
        """Load an index written by :meth:`save` (JSON only, never executes code).

        ``max_bytes`` defaults to ``persist.DEFAULT_MAX_BYTES`` (512 MiB);
        ``caps`` are ``max_docs``, ``max_terms``, ``max_terms_per_doc``
        (see ``fts/persist.py``).

        Raises:
            FTSPersistError: missing, corrupt, tampered (checksum/HMAC), wrong
                version or invalid content. Nothing is returned on failure.
        """
        from .persist import DEFAULT_MAX_BYTES, load as _load
        index, _extra = _load(path, key=key, max_bytes=max_bytes or DEFAULT_MAX_BYTES, **caps)
        return index
