"""
Inverted Index - Phase 16

Maps terms to document postings for efficient text search.
"""

from dataclasses import dataclass, field
from typing import Dict, List, Set, Optional, Any, Iterator, Tuple
from collections import defaultdict
import threading
import math

from .analyzer import is_cjk_bigram


@dataclass(slots=True)
class Posting:
    """
    A posting entry for a term in a document.

    Contains document ID and term frequency/positions.
    """
    doc_id: str
    term_frequency: int = 1
    positions: List[int] = field(default_factory=list)
    field_name: str = ""

    def add_position(self, position: int) -> None:
        """Add a position where the term occurs."""
        self.positions.append(position)
        self.term_frequency = len(self.positions)


class PostingList:
    """
    List of postings for a term.

    Maintains sorted order by document ID for efficient merging.
    """

    def __init__(self):
        self._postings: Dict[str, Posting] = {}
        self._doc_frequency = 0

    def add(self, doc_id: str, position: int, field_name: str = "") -> None:
        """Add a posting for a document."""
        if doc_id not in self._postings:
            self._postings[doc_id] = Posting(
                doc_id=doc_id,
                positions=[position],
                field_name=field_name
            )
            self._doc_frequency += 1
        else:
            self._postings[doc_id].add_position(position)

    def remove_doc(self, doc_id: str) -> bool:
        """Remove all postings for a document."""
        if doc_id in self._postings:
            del self._postings[doc_id]
            self._doc_frequency -= 1
            return True
        return False

    def get(self, doc_id: str) -> Optional[Posting]:
        """Get posting for a document."""
        return self._postings.get(doc_id)

    def contains(self, doc_id: str) -> bool:
        """Check if document has posting."""
        return doc_id in self._postings

    @property
    def doc_frequency(self) -> int:
        """Number of documents containing this term."""
        return self._doc_frequency

    def get_doc_ids(self) -> Set[str]:
        """Get all document IDs."""
        return set(self._postings.keys())

    def __iter__(self) -> Iterator[Posting]:
        """Iterate over postings."""
        return iter(self._postings.values())

    def __len__(self) -> int:
        return self._doc_frequency


class InvertedIndex:
    """
    Inverted index for full-text search.

    Maps terms to posting lists for efficient document retrieval.
    """

    def __init__(self):
        self._index: Dict[str, PostingList] = defaultdict(PostingList)
        self._doc_lengths: Dict[str, int] = {}  # doc_id -> num terms
        self._doc_count = 0
        self._total_terms = 0
        # AUD25-FTS-F3: CJK bigrams count 0.5 toward the BM25 length (a run
        # of n characters gives n-1 bigrams, about n/2 words). Only docs with
        # bigrams have an entry, so non-CJK lengths are unchanged.
        self._len_discount: Dict[str, float] = {}
        self._discount_total = 0.0
        self._lock = threading.RLock()

        # Field-specific indexes
        self._field_indexes: Dict[str, Dict[str, PostingList]] = {}

        # Indexed term (stem) -> folded, unstemmed surface forms; used by
        # wildcard/prefix queries so prefixes are matched without stemming.
        # Refcounted per document so removal/update prunes stale surfaces.
        self._surfaces: Dict[str, Dict[str, int]] = {}
        self._doc_surfaces: Dict[str, Set[Tuple[str, str]]] = {}

    def add_surface_forms(self, doc_id: str,
                          pairs: List[Tuple[str, str]]) -> None:
        """Record (indexed_term, folded_surface) pairs of doc_id."""
        with self._lock:
            owned = self._doc_surfaces.get(doc_id)
            if owned is None:
                # Fast path (bulk load, first add): no per-pair membership test.
                owned = self._doc_surfaces[doc_id] = set(pairs)
                surfaces = self._surfaces
                for term, surface in owned:
                    counts = surfaces.get(term)
                    if counts is None:
                        surfaces[term] = {surface: 1}
                    else:
                        counts[surface] = counts.get(surface, 0) + 1
                return
            for pair in pairs:
                if pair in owned:
                    continue
                owned.add(pair)
                term, surface = pair
                counts = self._surfaces.setdefault(term, {})
                counts[surface] = counts.get(surface, 0) + 1

    def _remove_surface_forms(self, doc_id: str) -> None:
        """Drop doc_id's surface refs; prune words no document holds."""
        for term, surface in self._doc_surfaces.pop(doc_id, ()):
            counts = self._surfaces.get(term)
            if counts is None or surface not in counts:
                continue
            counts[surface] -= 1
            if counts[surface] <= 0:
                del counts[surface]
                if not counts:
                    del self._surfaces[term]

    def surface_form_count(self) -> int:
        """Total distinct (term, surface) entries held (for diagnostics)."""
        with self._lock:
            return sum(len(c) for c in self._surfaces.values())

    def get_surface_forms(self, term: str) -> Set[str]:
        """Return folded surface forms seen for an indexed term."""
        with self._lock:
            return set(self._surfaces.get(term, ()))

    def add_document(
        self,
        doc_id: str,
        terms: List[str],
        field_name: str = "_default"
    ) -> None:
        """
        Add a document to the index.

        Args:
            doc_id: Unique document identifier
            terms: List of analyzed terms
            field_name: Optional field name for field-specific search
        """
        with self._lock:
            # Remove existing document first
            self.remove_document(doc_id)
            self.add_terms(doc_id, terms, field_name)

    def add_terms(
        self,
        doc_id: str,
        terms: List[str],
        field_name: str = "_default",
        positions: Optional[List[int]] = None
    ) -> None:
        """
        Add terms for a document without removing first.

        Used when caller has already removed the document. ``positions``
        (one per term, from the analyzer) lets several terms share a
        position; None means ``0, 1, 2, ...``.
        """
        if positions is None:
            positions = range(len(terms))
        elif len(positions) != len(terms):
            raise ValueError("positions must have one entry per term")
        with self._lock:
            # Track document
            if doc_id not in self._doc_lengths:
                self._doc_count += 1

            self._doc_lengths[doc_id] = len(terms)
            self._total_terms += len(terms)
            self._set_discount(doc_id, sum(1 for t in terms if is_cjk_bigram(t)))

            # Index terms with positions
            for position, term in zip(positions, terms):
                self._index[term].add(doc_id, position, field_name)

                # Field-specific index
                if field_name not in self._field_indexes:
                    self._field_indexes[field_name] = defaultdict(PostingList)
                self._field_indexes[field_name][term].add(doc_id, position, field_name)

    def remove_document(self, doc_id: str) -> bool:
        """Remove a document from the index."""
        with self._lock:
            self._remove_surface_forms(doc_id)
            self._set_discount(doc_id, 0)
            if doc_id not in self._doc_lengths:
                return False

            # Remove from main index
            terms_to_remove = []
            for term, posting_list in self._index.items():
                posting_list.remove_doc(doc_id)
                if posting_list.doc_frequency == 0:
                    terms_to_remove.append(term)

            for term in terms_to_remove:
                del self._index[term]

            # Remove from field indexes
            for field_name, field_index in self._field_indexes.items():
                terms_to_remove = []
                for term, posting_list in field_index.items():
                    posting_list.remove_doc(doc_id)
                    if posting_list.doc_frequency == 0:
                        terms_to_remove.append(term)
                for term in terms_to_remove:
                    del field_index[term]

            # Update stats
            self._total_terms -= self._doc_lengths.get(doc_id, 0)
            del self._doc_lengths[doc_id]
            self._doc_count -= 1

            return True

    def search_term(self, term: str, field_name: Optional[str] = None) -> PostingList:
        """
        Search for a single term.

        Args:
            term: Term to search for
            field_name: Optional field to search in

        Returns:
            PostingList of matching documents
        """
        with self._lock:
            if field_name and field_name in self._field_indexes:
                return self._field_indexes[field_name].get(term, PostingList())
            return self._index.get(term, PostingList())

    def search_and(self, terms: List[str], field_name: Optional[str] = None) -> Set[str]:
        """
        Search for documents containing ALL terms.

        Args:
            terms: Terms that must all be present
            field_name: Optional field to search in

        Returns:
            Set of matching document IDs
        """
        with self._lock:
            if not terms:
                return set()

            result = None
            for term in terms:
                posting_list = self.search_term(term, field_name)
                doc_ids = posting_list.get_doc_ids()

                if result is None:
                    result = doc_ids
                else:
                    result = result & doc_ids

                if not result:
                    break

            return result or set()

    def search_or(self, terms: List[str], field_name: Optional[str] = None) -> Set[str]:
        """
        Search for documents containing ANY term.

        Args:
            terms: Terms where at least one must be present
            field_name: Optional field to search in

        Returns:
            Set of matching document IDs
        """
        with self._lock:
            result = set()
            for term in terms:
                posting_list = self.search_term(term, field_name)
                result |= posting_list.get_doc_ids()
            return result

    def search_phrase(
        self,
        terms: List[str],
        slop: int = 0,
        field_name: Optional[str] = None,
        positions: Optional[List[int]] = None
    ) -> Set[str]:
        """
        Search for phrase (terms in sequence).

        Args:
            terms: Terms in order
            slop: Maximum allowed positions between terms (0 = exact)
            field_name: Optional field to search in
            positions: Analysed query position of each term (terms that
                share one must share a document position); None means
                ``0, 1, 2, ...``

        Returns:
            Set of matching document IDs
        """
        with self._lock:
            if not terms:
                return set()
            if positions is None:
                positions = list(range(len(terms)))
            elif len(positions) != len(terms):
                raise ValueError("positions must have one entry per term")

            if len(terms) == 1:
                return self.search_term(terms[0], field_name).get_doc_ids()

            # Get documents containing all terms
            candidates = self.search_and(terms, field_name)
            results = set()

            for doc_id in candidates:
                if self._check_phrase_in_doc(doc_id, terms, slop, field_name, positions):
                    results.add(doc_id)

            return results

    def _check_phrase_in_doc(
        self,
        doc_id: str,
        terms: List[str],
        slop: int,
        field_name: Optional[str],
        positions: Optional[List[int]] = None
    ) -> bool:
        """Check if phrase exists in document."""
        if positions is None:
            positions = list(range(len(terms)))
        # Group terms by query position: one set of document positions per
        # group (terms in a group must share a position), plus the gap.
        groups: List[Set[int]] = []
        gaps: List[int] = []
        last = None
        for term, qpos in zip(terms, positions):
            posting = self.search_term(term, field_name).get(doc_id)
            if not posting:
                return False
            if last is not None and qpos == last:
                groups[-1] &= set(posting.positions)
            else:
                gaps.append(0 if last is None else qpos - last)
                groups.append(set(posting.positions))
            last = qpos
        return self._positions_match_phrase(groups, slop, gaps)

    def _positions_match_phrase(
        self,
        term_positions: List[List[int]],
        slop: int,
        gaps: Optional[List[int]] = None
    ) -> bool:
        """Check if positions form a phrase.

        ``gaps[i]`` is the query distance from group i-1 to group i
        (default 1); a match needs ``gap <= next - prev <= gap + slop``.
        """
        if not term_positions:
            return True

        # Start with first term's positions
        current_positions = set(term_positions[0])

        for i in range(1, len(term_positions)):
            next_positions = term_positions[i]
            gap = gaps[i] if gaps is not None else 1
            valid_next = set()

            for pos in current_positions:
                for next_pos in next_positions:
                    # Check if next position is within slop distance
                    if gap <= (next_pos - pos) <= (gap + slop):
                        valid_next.add(next_pos)

            if not valid_next:
                return False
            current_positions = valid_next

        return True

    def get_term_frequency(self, term: str, doc_id: str) -> int:
        """Get term frequency in a document."""
        with self._lock:
            posting_list = self._index.get(term)
            if not posting_list:
                return 0
            posting = posting_list.get(doc_id)
            return posting.term_frequency if posting else 0

    def get_doc_frequency(self, term: str) -> int:
        """Get number of documents containing term."""
        with self._lock:
            posting_list = self._index.get(term)
            return posting_list.doc_frequency if posting_list else 0

    def get_doc_length(self, doc_id: str) -> int:
        """Get document length (number of terms)."""
        with self._lock:
            return self._doc_lengths.get(doc_id, 0)

    def _set_discount(self, doc_id: str, bigrams: int) -> None:
        """Record that ``doc_id`` holds ``bigrams`` CJK bigram terms (caller locks)."""
        old = self._len_discount.pop(doc_id, 0.0)
        self._discount_total -= old
        if bigrams:
            d = 0.5 * bigrams
            self._len_discount[doc_id] = d
            self._discount_total += d
        if not self._len_discount:
            self._discount_total = 0.0

    def get_norm_length(self, doc_id: str) -> float:
        """BM25 document length: terms, with CJK bigrams counted as 0.5."""
        with self._lock:
            n = self._doc_lengths.get(doc_id, 0)
            return n - self._len_discount[doc_id] if doc_id in self._len_discount else n

    @property
    def avg_norm_length(self) -> float:
        """Average :meth:`get_norm_length` over all documents."""
        with self._lock:
            if self._doc_count == 0:
                return 0.0
            if not self._len_discount:
                return self._total_terms / self._doc_count
            return (self._total_terms - self._discount_total) / self._doc_count

    @property
    def doc_count(self) -> int:
        """Total number of documents."""
        return self._doc_count

    @property
    def avg_doc_length(self) -> float:
        """Average document length."""
        if self._doc_count == 0:
            return 0.0
        return self._total_terms / self._doc_count

    @property
    def vocabulary_size(self) -> int:
        """Number of unique terms."""
        return len(self._index)

    def get_all_terms(self) -> List[str]:
        """Get all indexed terms."""
        with self._lock:
            return list(self._index.keys())

    def get_all_doc_ids(self) -> Set[str]:
        """Get all document IDs."""
        with self._lock:
            return set(self._doc_lengths.keys())

    def get_stats(self) -> Dict[str, Any]:
        """Get index statistics."""
        with self._lock:
            return {
                'doc_count': self._doc_count,
                'vocabulary_size': self.vocabulary_size,
                'total_terms': self._total_terms,
                'avg_doc_length': self.avg_doc_length,
                'field_count': len(self._field_indexes),
            }

    def clear(self) -> None:
        """Clear the entire index."""
        with self._lock:
            self._index.clear()
            self._doc_lengths.clear()
            self._field_indexes.clear()
            self._surfaces.clear()
            self._doc_surfaces.clear()
            self._doc_count = 0
            self._total_terms = 0
            self._len_discount.clear()
            self._discount_total = 0.0
