"""
Text Analyzer - Phase 16

Tokenization, stemming, and text normalization.
"""

from dataclasses import dataclass
from typing import List, Optional, Set, Callable, Tuple
from abc import ABC, abstractmethod
import re
import sys
import unicodedata


#: Version of the built-in analyzers' output. Bumped to 2 by AUD25-FTS-3
#: (NFC before tokenizing, combining marks are word characters, CJK bigrams
#: in the standard analyzer). Saved index files record it; a file with an
#: older (or no) version is re-indexed on load instead of trusting its
#: stored term sequences (see fts/persist.py).
ANALYZER_VERSION = 3


def _mark_ranges() -> str:
    """Regex class body for every combining mark (Unicode category M*)."""
    out = []
    start = None
    for c in range(sys.maxunicode + 2):
        is_mark = c <= sys.maxunicode and unicodedata.category(chr(c))[0] == 'M'
        if is_mark and start is None:
            start = c
        elif not is_mark and start is not None:
            out.append(re.escape(chr(start)) if start == c - 1 else
                       re.escape(chr(start)) + '-' + re.escape(chr(c - 1)))
            start = None
    return ''.join(out)


_WORD_CLASS: Optional[str] = None


def word_class() -> str:
    """Regex character class of word characters: ``\\w`` plus combining marks
    (Mn/Mc/Me), so NFD text and scripts with dependent vowel signs stay one
    word. Shared with the query parser. Built on first use (AUD25-FTS-F3:
    scanning every code point costs ~70 ms, so it is not done at import).
    """
    global _WORD_CLASS
    if _WORD_CLASS is None:
        _WORD_CLASS = '[\\w' + _mark_ranges() + ']'
    return _WORD_CLASS


def __getattr__(name: str):
    """Lazy module attribute ``WORD_CLASS`` (see :func:`word_class`)."""
    if name == 'WORD_CLASS':
        return word_class()
    raise AttributeError(name)


def is_cjk_char(text: str) -> bool:
    """True when ``text`` is exactly one Han/Hiragana/Katakana character."""
    return len(text) == 1 and _is_cjk(text)


def is_cjk_bigram(text: str) -> bool:
    """True when ``text`` is two Han/Hiragana/Katakana characters (a CJK bigram)."""
    return len(text) == 2 and _is_cjk(text[0]) and _is_cjk(text[1])


def _is_cjk(ch: str) -> bool:
    """Han, Hiragana or Katakana (incl. half-width and the prolonged sound mark)."""
    o = ord(ch)
    return (0x3040 <= o <= 0x30FF or 0x31F0 <= o <= 0x31FF or 0x3400 <= o <= 0x4DBF
            or 0x4E00 <= o <= 0x9FFF or 0xF900 <= o <= 0xFAFF or 0xFF66 <= o <= 0xFF9F
            or 0x20000 <= o <= 0x3134F)


def nfc(text: str) -> str:
    """NFC-normalise ``text`` (fast path for ASCII)."""
    return text if text.isascii() else unicodedata.normalize('NFC', text)


@dataclass
class Token:
    """Represents a token in text."""
    text: str
    position: int
    start_offset: int
    end_offset: int
    original: str = ""

    def __post_init__(self):
        if not self.original:
            self.original = self.text


class TokenFilter(ABC):
    """Base class for token filters."""

    @abstractmethod
    def filter(self, tokens: List[Token]) -> List[Token]:
        """Filter a list of tokens."""
        pass


def normalize_term(text: str) -> str:
    """Case-fold and accent-fold a term ("Straße" -> "strasse", "Résumé" -> "resume").

    Shared by indexing (LowercaseFilter) and query-side prefix/fuzzy lookups so
    both sides always normalize identically. FTS postings are in-memory and
    rebuilt from source rows on reopen, so no stored index needs a reindex.
    """
    return fold_accents(text.casefold())


def fold_accents(text: str) -> str:
    """
    Strip diacritics from Latin letters ("Résumé" -> "Resume").

    NFKD-decomposes, drops combining marks attached to a Latin base letter,
    then NFC-recomposes. Marks on non-Latin bases (e.g. Japanese dakuten,
    Hangul, Devanagari) are kept so those scripts still match exactly.

    Non-ASCII input is also case-folded (``str.casefold``: "ß" -> "ss"), so
    callers that pass lowercased query prefixes (wildcard, suggest) agree with
    the indexed form produced by :func:`normalize_term`.
    """
    if text.isascii():
        return text
    text = text.casefold()
    out = []
    base_latin = False
    for ch in unicodedata.normalize('NFKD', text):
        if unicodedata.combining(ch):
            if base_latin:
                continue
        else:
            o = ord(ch)
            base_latin = o < 0x0250 or 0x1E00 <= o <= 0x1EFF
        out.append(ch)
    return unicodedata.normalize('NFC', ''.join(out))


class LowercaseFilter(TokenFilter):
    """Case-folds tokens (ß -> ss) and folds Latin accents."""

    def filter(self, tokens: List[Token]) -> List[Token]:
        for token in tokens:
            token.text = normalize_term(token.text)
        return tokens


class StopWordFilter(TokenFilter):
    """Removes common stop words.

    Note: a query consisting only of stop words analyzes to no terms, so
    searches return ``[]`` silently (no error). This is intentional.
    """

    # Common English stop words
    DEFAULT_STOP_WORDS = frozenset([
        'a', 'an', 'and', 'are', 'as', 'at', 'be', 'by', 'for',
        'from', 'has', 'he', 'in', 'is', 'it', 'its', 'of', 'on',
        'that', 'the', 'to', 'was', 'were', 'will', 'with', 'the',
        'this', 'but', 'they', 'have', 'had', 'what', 'when', 'where',
        'who', 'which', 'why', 'how', 'all', 'each', 'every', 'both',
        'few', 'more', 'most', 'other', 'some', 'such', 'no', 'nor',
        'not', 'only', 'own', 'same', 'so', 'than', 'too', 'very',
        'can', 'just', 'should', 'now', 'i', 'me', 'my', 'we', 'our',
        'you', 'your', 'him', 'his', 'her', 'she', 'them', 'their',
    ])

    def __init__(self, stop_words: Optional[Set[str]] = None):
        self._stop_words = stop_words or self.DEFAULT_STOP_WORDS

    def filter(self, tokens: List[Token]) -> List[Token]:
        return [t for t in tokens if t.text.lower() not in self._stop_words]

    def add_stop_word(self, word: str) -> None:
        """Add a stop word."""
        self._stop_words = self._stop_words | {word.lower()}

    def remove_stop_word(self, word: str) -> None:
        """Remove a stop word."""
        self._stop_words = self._stop_words - {word.lower()}


class PorterStemmer(TokenFilter):
    """
    Porter Stemmer implementation.

    Reduces words to their root form for better matching.
    """

    def __init__(self):
        self._cache: dict = {}

    def filter(self, tokens: List[Token]) -> List[Token]:
        for token in tokens:
            token.text = self.stem(token.text)
        return tokens

    def stem(self, word: str) -> str:
        """Stem a single word."""
        if not word:
            return word

        word = word.lower()

        if word in self._cache:
            return self._cache[word]

        original = word

        # Step 1a
        if word.endswith('sses'):
            word = word[:-2]
        elif word.endswith('ies'):
            word = word[:-2]
        elif word.endswith('ss'):
            pass
        elif word.endswith('s'):
            word = word[:-1]

        # Step 1b
        if word.endswith('eed'):
            if self._measure(word[:-3]) > 0:
                word = word[:-1]
        elif word.endswith('ed'):
            if self._has_vowel(word[:-2]):
                word = word[:-2]
                word = self._step1b_fix(word)
        elif word.endswith('ing'):
            if self._has_vowel(word[:-3]):
                word = word[:-3]
                word = self._step1b_fix(word)

        # Step 1c
        if word.endswith('y') and self._has_vowel(word[:-1]):
            word = word[:-1] + 'i'

        # Step 2
        word = self._step2(word)

        # Step 3
        word = self._step3(word)

        # Step 4
        word = self._step4(word)

        # Step 5a
        if word.endswith('e'):
            m = self._measure(word[:-1])
            if m > 1 or (m == 1 and not self._cvc(word[:-1])):
                word = word[:-1]

        # Step 5b
        if word.endswith('ll') and self._measure(word[:-1]) > 1:
            word = word[:-1]

        self._cache[original] = word
        return word

    def _measure(self, word: str) -> int:
        """Calculate the measure (number of VC sequences)."""
        word = self._consonant_vowel_pattern(word)
        return word.count('vc')

    def _consonant_vowel_pattern(self, word: str) -> str:
        """Get consonant/vowel pattern."""
        pattern = []
        prev = None
        for i, char in enumerate(word):
            is_vowel = self._is_vowel(word, i)
            curr = 'v' if is_vowel else 'c'
            if curr != prev:
                pattern.append(curr)
            prev = curr
        return ''.join(pattern)

    def _is_vowel(self, word: str, i: int) -> bool:
        """Check if character at position is a vowel."""
        char = word[i].lower()
        if char in 'aeiou':
            return True
        if char == 'y' and i > 0:
            return not self._is_vowel(word, i - 1)
        return False

    def _has_vowel(self, word: str) -> bool:
        """Check if word contains a vowel."""
        for i in range(len(word)):
            if self._is_vowel(word, i):
                return True
        return False

    def _cvc(self, word: str) -> bool:
        """Check for consonant-vowel-consonant ending."""
        if len(word) < 3:
            return False
        if (not self._is_vowel(word, len(word) - 1) and
            self._is_vowel(word, len(word) - 2) and
            not self._is_vowel(word, len(word) - 3) and
            word[-1] not in 'wxy'):
            return True
        return False

    def _step1b_fix(self, word: str) -> str:
        """Fix word after step 1b."""
        if word.endswith(('at', 'bl', 'iz')):
            return word + 'e'
        if len(word) >= 2 and word[-1] == word[-2] and word[-1] not in 'lsz':
            return word[:-1]
        if self._measure(word) == 1 and self._cvc(word):
            return word + 'e'
        return word

    def _step2(self, word: str) -> str:
        """Step 2: map double suffixes to single ones."""
        suffixes = [
            ('ational', 'ate'), ('tional', 'tion'), ('enci', 'ence'),
            ('anci', 'ance'), ('izer', 'ize'), ('abli', 'able'),
            ('alli', 'al'), ('entli', 'ent'), ('eli', 'e'),
            ('ousli', 'ous'), ('ization', 'ize'), ('ation', 'ate'),
            ('ator', 'ate'), ('alism', 'al'), ('iveness', 'ive'),
            ('fulness', 'ful'), ('ousness', 'ous'), ('aliti', 'al'),
            ('iviti', 'ive'), ('biliti', 'ble'),
        ]
        for suffix, replacement in suffixes:
            if word.endswith(suffix):
                stem = word[:-len(suffix)]
                if self._measure(stem) > 0:
                    return stem + replacement
        return word

    def _step3(self, word: str) -> str:
        """Step 3: map common suffixes."""
        suffixes = [
            ('icate', 'ic'), ('ative', ''), ('alize', 'al'),
            ('iciti', 'ic'), ('ical', 'ic'), ('ful', ''), ('ness', ''),
        ]
        for suffix, replacement in suffixes:
            if word.endswith(suffix):
                stem = word[:-len(suffix)]
                if self._measure(stem) > 0:
                    return stem + replacement
        return word

    def _step4(self, word: str) -> str:
        """Step 4: remove suffixes."""
        suffixes = [
            'al', 'ance', 'ence', 'er', 'ic', 'able', 'ible', 'ant',
            'ement', 'ment', 'ent', 'ion', 'ou', 'ism', 'ate', 'iti',
            'ous', 'ive', 'ize',
        ]
        for suffix in suffixes:
            if word.endswith(suffix):
                stem = word[:-len(suffix)]
                if suffix == 'ion' and stem and stem[-1] in 'st':
                    if self._measure(stem) > 1:
                        return stem
                elif self._measure(stem) > 1:
                    return stem
        return word


class LengthFilter(TokenFilter):
    """Filters tokens by length."""

    def __init__(self, min_length: int = 2, max_length: int = 50,
                 keep_cjk_single: bool = False):
        """
        Args:
            keep_cjk_single: Keep one-character Han/Kana tokens even when
                ``min_length`` is 2 (a one-character CJK run is a word;
                AUD25-FTS-F3).
        """
        self._min = min_length
        self._max = max_length
        self._keep_cjk = keep_cjk_single

    def filter(self, tokens: List[Token]) -> List[Token]:
        lo, hi = self._min, self._max
        if self._keep_cjk:
            return [t for t in tokens
                    if lo <= len(t.text) <= hi or is_cjk_char(t.text)]
        return [t for t in tokens if lo <= len(t.text) <= hi]


class ASCIIFoldingFilter(TokenFilter):
    """Converts Unicode characters to ASCII equivalents."""

    def filter(self, tokens: List[Token]) -> List[Token]:
        for token in tokens:
            # Normalize to NFKD form and remove non-ASCII
            normalized = unicodedata.normalize('NFKD', token.text)
            token.text = normalized.encode('ASCII', 'ignore').decode('ASCII')
        return [t for t in tokens if t.text]


#: Parts emitted per identifier by :class:`WordDelimiterFilter` (extra parts dropped).
MAX_WORD_PARTS = 32


class WordDelimiterFilter(TokenFilter):
    """Splits identifier tokens into parts (opt-in; used by :class:`CodeAnalyzer`).

    A token with more than one part is emitted whole, followed by its parts,
    split on underscores, camelCase and letter/digit boundaries:
    ``check_error_at`` -> check_error_at, check, error, at; ``HTTPServer`` ->
    HTTPServer, HTTP, Server. Positions (Lucene word-delimiter style): the
    whole token and its first part share the token's position (increment 0),
    later parts take the following positions, and the next token comes after
    the last part. So ``"call check"`` and ``"check error"`` match
    ``call check_error_at``, and so does ``"check_error_at here"`` because a
    phrase is matched at the analysed query positions, which the same filter
    produces. At most :data:`MAX_WORD_PARTS` parts are kept per token. Run it
    before :class:`LowercaseFilter` (it needs the case).
    """

    _PART = re.compile(r'[A-Z]+(?![a-z])|[A-Z]?[a-z]+|[0-9]+|[^\W\d_]+', re.UNICODE)

    def filter(self, tokens: List[Token]) -> List[Token]:
        out: List[Token] = []
        shift = 0
        for t in tokens:
            base = t.position + shift
            parts: List[str] = []
            for m in self._PART.finditer(t.text):
                if len(parts) >= MAX_WORD_PARTS:
                    break
                parts.append(m.group())
            t.position = base
            out.append(t)
            if len(parts) > 1 or (parts and parts[0] != t.text):
                for i, p in enumerate(parts):
                    out.append(Token(text=p, position=base + i,
                                     start_offset=t.start_offset,
                                     end_offset=t.end_offset, original=t.original))
                shift += max(len(parts) - 1, 0)
        return out


class Tokenizer:
    """
    Text tokenizer.

    Splits text into tokens based on word boundaries.
    """

    def __init__(self, pattern: Optional[str] = None, cjk_bigrams: bool = False):
        """
        Args:
            pattern: Token regex; default is a run of word characters
                (``\\w`` plus combining marks, AUD25-FTS-3).
            cjk_bigrams: Split Han/Hiragana/Katakana runs inside a token into
                overlapping bigrams (a one-character run stays a unigram).

        Text is NFC-normalised before tokenizing; offsets refer to the NFC
        text (the highlighter normalises the same way).
        """
        self._pattern_src = pattern
        self._compiled = None
        self._cjk = cjk_bigrams

    @property
    def _pattern(self):
        """Compiled token regex (built on first use; see :func:`word_class`)."""
        if self._compiled is None:
            src = self._pattern_src if self._pattern_src is not None else word_class() + '+'
            self._compiled = re.compile(src, re.UNICODE)
        return self._compiled

    def spans(self, text: str):
        """Yield ``(piece, start, end)`` like :meth:`tokenize` without Token objects.

        ``text`` must already be NFC (offsets refer to it).
        """
        for match in self._pattern.finditer(text):
            if self._cjk:
                yield from self._pieces(match.group(), match.start())
            else:
                yield match.group(), match.start(), match.end()

    def _pieces(self, word: str, start: int):
        """(text, start, end) pieces of one matched word (CJK bigrams)."""
        if not self._cjk or word.isascii() or not any(_is_cjk(c) for c in word):
            yield word, start, start + len(word)
            return
        i, n = 0, len(word)
        while i < n:
            j = i
            cjk = _is_cjk(word[i])
            while j < n and _is_cjk(word[j]) == cjk:
                j += 1
            if not cjk or j - i == 1:
                yield word[i:j], start + i, start + j
            else:
                for k in range(i, j - 1):
                    yield word[k:k + 2], start + k, start + k + 2
            i = j

    def tokenize(self, text: str) -> List[Token]:
        """Tokenize text into tokens."""
        tokens = []
        position = 0
        text = nfc(text)

        for match in self._pattern.finditer(text):
            if self._cjk:
                for piece, a, b in self._pieces(match.group(), match.start()):
                    tokens.append(Token(text=piece, position=position,
                                        start_offset=a, end_offset=b, original=piece))
                    position += 1
                continue
            token = Token(
                text=match.group(),
                position=position,
                start_offset=match.start(),
                end_offset=match.end(),
                original=match.group()
            )
            tokens.append(token)
            position += 1

        return tokens


class NGramTokenizer(Tokenizer):
    """Generates n-gram tokens."""

    def __init__(self, min_gram: int = 2, max_gram: int = 3):
        super().__init__()
        self._min_gram = min_gram
        self._max_gram = max_gram

    def tokenize(self, text: str) -> List[Token]:
        tokens = []
        position = 0

        for n in range(self._min_gram, self._max_gram + 1):
            for i in range(len(text) - n + 1):
                ngram = text[i:i + n]
                if ngram.strip():
                    tokens.append(Token(
                        text=ngram,
                        position=position,
                        start_offset=i,
                        end_offset=i + n,
                        original=ngram
                    ))
                    position += 1

        return tokens


class TextAnalyzer:
    """
    Complete text analyzer pipeline.

    Combines tokenization and filtering for document analysis.
    """

    def __init__(
        self,
        tokenizer: Optional[Tokenizer] = None,
        filters: Optional[List[TokenFilter]] = None
    ):
        self._tokenizer = tokenizer or Tokenizer()
        self._filters = filters or [
            LowercaseFilter(),
            StopWordFilter(),
            PorterStemmer(),
            LengthFilter(min_length=2),
        ]

    def analyze(self, text: str) -> List[Token]:
        """Analyze text and return processed tokens."""
        # Tokenize
        tokens = self._tokenizer.tokenize(text)

        # Apply filters
        for filter in self._filters:
            tokens = filter.filter(tokens)

        return tokens

    def get_terms(self, text: str) -> List[str]:
        """Get list of terms from text."""
        return [t.text for t in self.analyze(text)]

    def get_terms_with_positions(self, text: str) -> Tuple[List[str], List[int]]:
        """Terms and their index positions.

        Tokens that share an analyzer position share an index position; any
        other step advances by one, so gaps (stop words, short tokens) close
        up. For analyzers without a word-delimiter filter this is exactly
        ``range(len(terms))``.
        """
        terms: List[str] = []
        positions: List[int] = []
        pos = -1
        prev = None
        for t in self.analyze(text):
            if prev is None or t.position != prev:
                pos += 1
            prev = t.position
            terms.append(t.text)
            positions.append(pos)
        return terms, positions

    @property
    def expands_terms(self) -> bool:
        """True when a filter can turn one token into several terms."""
        return any(isinstance(f, WordDelimiterFilter) for f in self._filters)

    def add_filter(self, filter: TokenFilter) -> None:
        """Add a filter to the pipeline."""
        self._filters.append(filter)

    def set_tokenizer(self, tokenizer: Tokenizer) -> None:
        """Set the tokenizer."""
        self._tokenizer = tokenizer


class SimpleAnalyzer(TextAnalyzer):
    """Simple analyzer with just lowercase and tokenization."""

    def __init__(self):
        super().__init__(
            tokenizer=Tokenizer(),
            filters=[LowercaseFilter()]
        )


class StandardAnalyzer(TextAnalyzer):
    """Standard analyzer with full processing pipeline.

    CJK (Han/Hiragana/Katakana) runs are indexed as overlapping bigrams, so a
    query for a substring of a run ("日本語" in "日本語のテキスト") matches:
    a multi-term query word is matched as a phrase (AUD25-FTS-3). A
    one-character run is kept as a unigram term, and BM25 counts each bigram
    as half a term toward document length (AUD25-FTS-F3).
    """

    def __init__(self, stop_words: Optional[Set[str]] = None):
        super().__init__(
            tokenizer=Tokenizer(cjk_bigrams=True),
            filters=[
                LowercaseFilter(),
                StopWordFilter(stop_words),
                PorterStemmer(),
                LengthFilter(min_length=2, keep_cjk_single=True),
            ]
        )


class KeywordAnalyzer(TextAnalyzer):
    """Keyword analyzer - no tokenization, just normalization."""

    def __init__(self):
        super().__init__(
            tokenizer=Tokenizer(r'.*'),
            filters=[LowercaseFilter()]
        )


class CodeStopWordFilter(StopWordFilter):
    """Small stopword list for the code profile (FTS-Q4).

    Only function words are dropped; content words that matter in code and
    engineering text (not, no, all, only, same, which, how, ...) are kept, and
    so are one-letter words such as ``a`` (identifiers).
    """

    DEFAULT_STOP_WORDS = frozenset([
        'an', 'and', 'are', 'be', 'for', 'from', 'of', 'or', 'that', 'the',
        'this', 'was', 'were', 'with',
    ])


class CodeAnalyzer(TextAnalyzer):
    """Code/engineering profile (opt-in, ``analyzer_name="code"``).

    :class:`WordDelimiterFilter` for identifiers (FTS-Q2), one-character
    tokens kept (FTS-Q3; whole identifiers ARE stemmed, consistently at index
    and query time, per the 2026-11-15 decision: no-stem cost MRR 0.902 to
    0.879), and the small
    :class:`CodeStopWordFilter` list (FTS-Q4).
    """

    def __init__(self, stop_words: Optional[Set[str]] = None):
        super().__init__(
            tokenizer=Tokenizer(),
            filters=[
                WordDelimiterFilter(),
                LowercaseFilter(),
                CodeStopWordFilter(stop_words),
                PorterStemmer(),
                LengthFilter(min_length=1),
            ]
        )


ANALYZERS = {"standard": StandardAnalyzer, "code": CodeAnalyzer}


def analyzer_by_name(name: str, stop_words: Optional[Set[str]] = None) -> TextAnalyzer:
    """Build a named analyzer ("standard" or "code"); raises ValueError otherwise."""
    if not isinstance(name, str) or name not in ANALYZERS:
        raise ValueError(f"unknown analyzer {name!r}; expected one of {sorted(ANALYZERS)}")
    return ANALYZERS[name](stop_words)


def analyzer_name_of(analyzer: TextAnalyzer) -> Optional[str]:
    """Name of a built-in analyzer instance, or None for custom analyzers."""
    for n, cls in ANALYZERS.items():
        if type(analyzer) is cls:
            return n
    return None
