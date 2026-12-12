"""
Chunking - Phase 25 (AI/LLM layer)

Splits documents into retrievable pieces.

Chunking is the foundation of retrieval quality because its mistakes are the
only unrecoverable ones: a reranker can fix a bad ranking, but nothing recovers
a fact that was cut in half. Everything downstream inherits these boundaries.

The default is recursive splitting at natural boundaries (paragraph, then line,
then sentence, then word) with overlap, which is the consensus baseline. Code is
split on syntactic boundaries instead, because a chunk ending mid-function is
close to useless for retrieval.
"""

import re
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Optional


# Approximate characters per token for English prose. Real tokenizers vary by
# model; this module stays dependency-free, so callers who need exact counts
# should pass their own `length_fn`.
CHARS_PER_TOKEN = 4

DEFAULT_SEPARATORS = ["\n\n", "\n", ". ", "? ", "! ", "; ", ", ", " "]

# Boundaries that start a new top-level construct in most C-like and Python-like
# languages. Used to avoid splitting a function in half.
CODE_BOUNDARY = re.compile(
    r"^(?:\s*)(?:"
    r"def\s+\w+|class\s+\w+|async\s+def\s+\w+"      # Python
    r"|(?:export\s+)?(?:async\s+)?function\s+\w+"    # JavaScript
    r"|(?:pub\s+)?(?:async\s+)?fn\s+\w+"             # Rust
    r"|func\s+\w+"                                    # Go
    r"|(?:public|private|protected|static|final|\s)*[\w<>\[\]]+\s+\w+\s*\([^)]*\)\s*\{"  # Java/C#
    r")",
    re.MULTILINE,
)


def estimate_tokens(text: str) -> int:
    """Approximate token count without a tokenizer dependency.

    Deliberately crude. It is used for budgeting, not billing.
    """
    if not text:
        return 0
    wide = sum(1 for ch in text if _is_wide(ch))
    narrow = len(text) - wide
    return max(1, wide + narrow // CHARS_PER_TOKEN)


def _is_wide(ch: str) -> bool:
    """CJK ideographs, kana, hangul and fullwidth forms: ~1 token each."""
    o = ord(ch)
    return (
        0x1100 <= o <= 0x11FF or 0x2E80 <= o <= 0x9FFF or 0xA960 <= o <= 0xA97F
        or 0xAC00 <= o <= 0xD7FF or 0xF900 <= o <= 0xFAFF or 0xFE30 <= o <= 0xFE4F
        or 0xFF00 <= o <= 0xFFEF or 0x20000 <= o <= 0x3FFFF
    )


@dataclass
class Chunk:
    """One retrievable piece of a document."""

    text: str
    index: int                       # position within the parent document
    start: int                       # character offset into the original text
    end: int
    document_id: Optional[str] = None
    metadata: Dict[str, Any] = field(default_factory=dict)

    @property
    def token_estimate(self) -> int:
        return estimate_tokens(self.text)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "text": self.text,
            "index": self.index,
            "start": self.start,
            "end": self.end,
            "document_id": self.document_id,
            "metadata": dict(self.metadata),
        }


class RecursiveChunker:
    """Split text at the largest natural boundary that fits the size budget.

    Tries separators in order, so a chunk breaks at a paragraph if it can, a
    line if it cannot, and only falls back to a hard character cut when a single
    "sentence" is itself oversized.

    Args:
        chunk_size: Target size in tokens.
        overlap: Tokens repeated between neighbouring chunks, so a fact sitting
            on a boundary appears whole in at least one of them.
        separators: Boundary strings, largest semantic unit first.
        length_fn: Token counter. Defaults to a character heuristic.
    """

    def __init__(
        self,
        chunk_size: int = 512,
        overlap: Optional[int] = None,
        separators: Optional[List[str]] = None,
        length_fn: Optional[Callable[[str], int]] = None,
    ):
        if chunk_size <= 0:
            raise ValueError("chunk_size must be positive")

        # Proportional by default (~12.5%), so shrinking chunk_size does not
        # trip a fixed default the caller never chose.
        if overlap is None:
            overlap = max(0, chunk_size // 8)
        if overlap < 0:
            raise ValueError("overlap must not be negative")
        if overlap >= chunk_size:
            raise ValueError(
                f"overlap ({overlap}) must be smaller than chunk_size ({chunk_size})"
            )

        self.chunk_size = chunk_size
        self.overlap = overlap
        self.separators = list(separators) if separators else list(DEFAULT_SEPARATORS)
        self._length = length_fn or estimate_tokens

    # ------------------------------------------------------------------ public

    def split(
        self,
        text: str,
        document_id: Optional[str] = None,
        metadata: Optional[Dict[str, Any]] = None,
    ) -> List[Chunk]:
        """Split `text` into overlapping chunks, preserving character offsets."""
        if not text or not text.strip():
            return []

        pieces = self._split_recursive(text, 0)
        merged = self._merge(pieces)

        base = dict(metadata) if metadata else {}
        return [
            Chunk(
                text=body,
                index=i,
                start=start,
                end=start + len(body),
                document_id=document_id,
                metadata=dict(base),
            )
            for i, (body, start) in enumerate(merged)
        ]

    # ----------------------------------------------------------------- private

    def _split_recursive(self, text: str, offset: int):
        """Break text down until every piece fits, tracking absolute offsets."""
        if self._length(text) <= self.chunk_size:
            return [(text, offset)]

        for sep in self.separators:
            if sep not in text:
                continue
            parts = [(p, o) for p, o in self._split_keeping_offsets(text, sep, offset) if p]
            # A separator occurring only at the very end yields the whole text
            # back unchanged. Recursing on that makes no progress and blows the
            # stack, so fall through to the next separator instead.
            if len(parts) <= 1:
                continue

            out = []
            for part, part_offset in parts:
                if self._length(part) <= self.chunk_size:
                    out.append((part, part_offset))
                else:
                    out.extend(self._split_recursive(part, part_offset))
            if out:
                return out

        # No separator helped: this is one oversized run, so cut it hard rather
        # than emit something the caller cannot embed.
        return self._hard_split(text, offset)

    @staticmethod
    def _split_keeping_offsets(text: str, sep: str, offset: int):
        """Split on `sep`, keeping the separator attached to the left piece."""
        out = []
        cursor = 0
        while True:
            found = text.find(sep, cursor)
            if found == -1:
                out.append((text[cursor:], offset + cursor))
                break
            end = found + len(sep)
            out.append((text[cursor:end], offset + cursor))
            cursor = end
        return out

    def _hard_split(self, text: str, offset: int):
        # Start from the prose estimate, then shrink so dense (e.g. CJK) text
        # still lands within the token budget.
        span = max(1, self.chunk_size * CHARS_PER_TOKEN)
        out = []
        i = 0
        while i < len(text):
            piece = text[i:i + span]
            while len(piece) > 1 and self._length(piece) > self.chunk_size:
                ratio = self.chunk_size / self._length(piece)
                piece = piece[:max(1, min(len(piece) - 1, int(len(piece) * ratio)))]
            out.append((piece, offset + i))
            i += len(piece)
        return out

    def _merge(self, pieces):
        """Pack small pieces up to the budget, then carry overlap forward."""
        if not pieces:
            return []

        merged = []
        current, current_start = "", pieces[0][1]

        for body, start in pieces:
            candidate = current + body
            if current and self._length(candidate) > self.chunk_size:
                merged.append((current, current_start))
                tail, tail_offset = self._overlap_tail(current, current_start)
                current = tail + body
                current_start = tail_offset if tail else start
            else:
                if not current:
                    current_start = start
                current = candidate

        if current.strip():
            merged.append((current, current_start))
        return merged

    def _overlap_tail(self, text: str, start: int):
        """The trailing slice of `text` to repeat at the head of the next chunk."""
        if self.overlap <= 0:
            return "", start
        span = self.overlap * CHARS_PER_TOKEN
        if len(text) <= span:
            return text, start
        cut = len(text) - span
        # Prefer a whitespace boundary so the overlap does not begin mid-word.
        space = text.find(" ", cut)
        if space != -1 and space - cut < span // 2:
            cut = space + 1
        return text[cut:], start + cut


class CodeChunker:
    """Split source code on syntactic boundaries rather than token counts.

    A chunk that ends halfway through a function retrieves poorly: the signature
    and the body land in different chunks, so neither matches a question about
    what the function does. This keeps top-level constructs intact, and only
    falls back to recursive splitting for a single construct that is itself
    larger than the budget.
    """

    def __init__(self, chunk_size: int = 512, length_fn: Optional[Callable[[str], int]] = None):
        self.chunk_size = chunk_size
        self._length = length_fn or estimate_tokens
        # No overlap: repeating code confuses retrieval more than it helps.
        self._fallback = RecursiveChunker(
            chunk_size=chunk_size, overlap=0,
            separators=["\n\n", "\n", " "], length_fn=length_fn,
        )

    def split(
        self,
        code: str,
        document_id: Optional[str] = None,
        metadata: Optional[Dict[str, Any]] = None,
    ) -> List[Chunk]:
        if not code or not code.strip():
            return []

        starts = [m.start() for m in CODE_BOUNDARY.finditer(code)]
        if not starts:
            return self._fallback.split(code, document_id, metadata)

        # Keep any preamble (imports, module docstring) as its own unit.
        if starts[0] != 0:
            starts.insert(0, 0)

        base = dict(metadata) if metadata else {}
        chunks: List[Chunk] = []
        for i, start in enumerate(starts):
            end = starts[i + 1] if i + 1 < len(starts) else len(code)
            body = code[start:end]
            if not body.strip():
                continue

            if self._length(body) <= self.chunk_size:
                chunks.append(Chunk(text=body, index=len(chunks), start=start,
                                    end=end, document_id=document_id,
                                    metadata=dict(base)))
            else:
                # One construct larger than the budget; split it, but keep the
                # offsets absolute so callers can still locate it in the file.
                for piece in self._fallback.split(body, document_id, base):
                    chunks.append(Chunk(
                        text=piece.text, index=len(chunks),
                        start=start + piece.start, end=start + piece.end,
                        document_id=document_id, metadata=dict(base),
                    ))
        return chunks


class SemanticChunker:
    """Start a new chunk where meaning shifts.

    Embeds sentence by sentence and breaks when cosine similarity between
    neighbours falls below `threshold`. Costs one embedding per sentence at
    ingest, which is why `RecursiveChunker` remains the default — use this when
    boundary quality is worth the ingest cost.

    Args:
        embed_fn: Maps a list of texts to a list of vectors. Injected so this
            module stays dependency-free.
        threshold: Similarity below which a new chunk begins.
        max_tokens: Hard ceiling, so a uniform document still gets split.
    """

    def __init__(
        self,
        embed_fn: Callable[[List[str]], List[List[float]]],
        threshold: float = 0.5,
        max_tokens: int = 512,
        length_fn: Optional[Callable[[str], int]] = None,
    ):
        if not 0.0 <= threshold <= 1.0:
            raise ValueError("threshold must be between 0 and 1")
        self._embed = embed_fn
        self.threshold = threshold
        self.max_tokens = max_tokens
        self._length = length_fn or estimate_tokens

    @staticmethod
    def _cosine(a: List[float], b: List[float]) -> float:
        dot = sum(x * y for x, y in zip(a, b))
        na = sum(x * x for x in a) ** 0.5
        nb = sum(y * y for y in b) ** 0.5
        if na == 0 or nb == 0:
            return 0.0
        return dot / (na * nb)

    def split(
        self,
        text: str,
        document_id: Optional[str] = None,
        metadata: Optional[Dict[str, Any]] = None,
    ) -> List[Chunk]:
        if not text or not text.strip():
            return []

        sentences = self._sentences(text)
        if len(sentences) <= 1:
            return RecursiveChunker(chunk_size=self.max_tokens).split(
                text, document_id, metadata
            )

        vectors = self._embed([s for s, _ in sentences])
        base = dict(metadata) if metadata else {}
        chunks: List[Chunk] = []
        current, current_start = sentences[0][0], sentences[0][1]

        for i in range(1, len(sentences)):
            body, start = sentences[i]
            similarity = self._cosine(vectors[i - 1], vectors[i])
            too_long = self._length(current + body) > self.max_tokens

            if similarity < self.threshold or too_long:
                chunks.append(Chunk(
                    text=current, index=len(chunks), start=current_start,
                    end=current_start + len(current), document_id=document_id,
                    metadata=dict(base),
                ))
                current, current_start = body, start
            else:
                current += body

        if current.strip():
            chunks.append(Chunk(
                text=current, index=len(chunks), start=current_start,
                end=current_start + len(current), document_id=document_id,
                metadata=dict(base),
            ))
        return chunks

    @staticmethod
    def _sentences(text: str):
        """Naive sentence split that keeps absolute offsets."""
        out, cursor = [], 0
        for match in re.finditer(r"[^.!?\n]+(?:[.!?]+|\n+|$)", text):
            body = match.group(0)
            if body.strip():
                out.append((body, match.start()))
            cursor = match.end()
        if cursor < len(text) and text[cursor:].strip():
            out.append((text[cursor:], cursor))
        return out
